use std::path::Path;
use std::sync::Arc;

use rcgen::{BasicConstraints, CertificateParams, DistinguishedName, DnType, IsCa, KeyPair};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use tonic::transport::{
    Certificate as TonicCertificate, ClientTlsConfig, Identity, ServerTlsConfig,
};

use crate::config::TlsConfig;
use crate::AuthError;

#[allow(deprecated)]
fn ring_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// Install the `ring` rustls crypto provider idempotently across threads/tests.
#[allow(deprecated)]
pub fn ensure_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// PEM-encoded TLS/mTLS certificate bundle for server and test clients.
#[derive(Debug, Clone)]
pub struct TlsMaterial {
    pub ca_cert_pem: String,
    pub server_cert_pem: String,
    pub server_key_pem: String,
    pub client_cert_pem: Option<String>,
    pub client_key_pem: Option<String>,
    pub require_client_cert: bool,
}

impl TlsMaterial {
    /// Generate an offline self-signed local CA + server certificate (and optional client cert for mTLS).
    pub fn generate_self_signed(
        san_hosts: &[String],
        with_client_mtls: bool,
        require_client_cert: bool,
    ) -> Result<Self, AuthError> {
        let mut ca_params = CertificateParams::new(Vec::<String>::new())
            .map_err(|e| AuthError::Tls(e.to_string()))?;
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let mut ca_dn = DistinguishedName::new();
        ca_dn.push(DnType::CommonName, "zerobus-local-ca");
        ca_params.distinguished_name = ca_dn;

        let ca_key = KeyPair::generate().map_err(|e| AuthError::Tls(e.to_string()))?;
        let ca_cert = ca_params
            .self_signed(&ca_key)
            .map_err(|e| AuthError::Tls(e.to_string()))?;

        let hosts = if san_hosts.is_empty() {
            vec!["localhost".to_string(), "127.0.0.1".to_string()]
        } else {
            san_hosts.to_vec()
        };
        let mut srv_params =
            CertificateParams::new(hosts).map_err(|e| AuthError::Tls(e.to_string()))?;
        let mut srv_dn = DistinguishedName::new();
        srv_dn.push(DnType::CommonName, "zerobusd.local");
        srv_params.distinguished_name = srv_dn;
        let srv_key = KeyPair::generate().map_err(|e| AuthError::Tls(e.to_string()))?;
        let srv_cert = srv_params
            .signed_by(&srv_key, &ca_cert, &ca_key)
            .map_err(|e| AuthError::Tls(e.to_string()))?;

        let (client_cert_pem, client_key_pem) = if with_client_mtls {
            let mut cli_params = CertificateParams::new(vec!["sp-agent-ingest".to_string()])
                .map_err(|e| AuthError::Tls(e.to_string()))?;
            let mut cli_dn = DistinguishedName::new();
            cli_dn.push(DnType::CommonName, "sp-agent-ingest");
            cli_params.distinguished_name = cli_dn;
            let cli_key = KeyPair::generate().map_err(|e| AuthError::Tls(e.to_string()))?;
            let cli_cert = cli_params
                .signed_by(&cli_key, &ca_cert, &ca_key)
                .map_err(|e| AuthError::Tls(e.to_string()))?;
            (Some(cli_cert.pem()), Some(cli_key.serialize_pem()))
        } else {
            (None, None)
        };

        Ok(Self {
            ca_cert_pem: ca_cert.pem(),
            server_cert_pem: srv_cert.pem(),
            server_key_pem: srv_key.serialize_pem(),
            client_cert_pem,
            client_key_pem,
            require_client_cert,
        })
    }

    /// Load TLS material from `zerobus.toml` `[server.tls]`, or auto-generate if `auto_self_signed` is true.
    pub fn from_config(cfg: &TlsConfig) -> Result<Option<Self>, AuthError> {
        if !cfg.enabled {
            return Ok(None);
        }
        if cfg.auto_self_signed {
            return Self::generate_self_signed(
                &["localhost".to_string(), "127.0.0.1".to_string()],
                cfg.require_client_cert,
                cfg.require_client_cert,
            )
            .map(Some);
        }

        let cert_path = cfg
            .cert_path
            .as_deref()
            .ok_or_else(|| AuthError::Tls("server.tls.cert_path missing".into()))?;
        let key_path = cfg
            .key_path
            .as_deref()
            .ok_or_else(|| AuthError::Tls("server.tls.key_path missing".into()))?;

        let server_cert_pem = std::fs::read_to_string(Path::new(cert_path))
            .map_err(|e| AuthError::Tls(format!("failed reading {cert_path}: {e}")))?;
        let server_key_pem = std::fs::read_to_string(Path::new(key_path))
            .map_err(|e| AuthError::Tls(format!("failed reading {key_path}: {e}")))?;
        let ca_cert_pem = if let Some(ca_path) = cfg.client_ca_path.as_deref() {
            std::fs::read_to_string(Path::new(ca_path))
                .map_err(|e| AuthError::Tls(format!("failed reading {ca_path}: {e}")))?
        } else {
            server_cert_pem.clone()
        };

        Ok(Some(Self {
            ca_cert_pem,
            server_cert_pem,
            server_key_pem,
            client_cert_pem: None,
            client_key_pem: None,
            require_client_cert: cfg.require_client_cert,
        }))
    }

    /// Build a `rustls::ServerConfig` (with HTTP/1.1 + HTTP/2 ALPN and optional mTLS client verifier).
    pub fn build_rustls_server_config(&self) -> Result<Arc<ServerConfig>, AuthError> {
        ensure_crypto_provider();
        let certs = parse_certs(&self.server_cert_pem)?;
        let key = parse_private_key(&self.server_key_pem)?;

        let provider = ring_provider();
        let mut config = if self.require_client_cert {
            let mut roots = RootCertStore::empty();
            for ca in parse_certs(&self.ca_cert_pem)? {
                roots.add(ca).map_err(|e| AuthError::Tls(e.to_string()))?;
            }
            let verifier =
                WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone())
                    .build()
                    .map_err(|e| AuthError::Tls(e.to_string()))?;
            ServerConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|e| AuthError::Tls(e.to_string()))?
                .with_client_cert_verifier(verifier)
                .with_single_cert(certs, key)
                .map_err(|e| AuthError::Tls(e.to_string()))?
        } else {
            ServerConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|e| AuthError::Tls(e.to_string()))?
                .with_no_client_auth()
                .with_single_cert(certs, key)
                .map_err(|e| AuthError::Tls(e.to_string()))?
        };
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Ok(Arc::new(config))
    }

    /// Build a `rustls::ClientConfig` trusting this bundle's CA (and presenting client cert if available).
    pub fn build_rustls_client_config(
        &self,
        present_client_cert: bool,
    ) -> Result<ClientConfig, AuthError> {
        ensure_crypto_provider();
        let mut roots = RootCertStore::empty();
        for ca in parse_certs(&self.ca_cert_pem)? {
            roots.add(ca).map_err(|e| AuthError::Tls(e.to_string()))?;
        }
        let provider = ring_provider();
        let builder = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| AuthError::Tls(e.to_string()))?
            .with_root_certificates(roots);
        if present_client_cert {
            if let (Some(cert_pem), Some(key_pem)) = (&self.client_cert_pem, &self.client_key_pem) {
                let certs = parse_certs(cert_pem)?;
                let key = parse_private_key(key_pem)?;
                return builder
                    .with_client_auth_cert(certs, key)
                    .map_err(|e| AuthError::Tls(e.to_string()));
            }
        }
        Ok(builder.with_no_client_auth())
    }

    /// Build a `tonic::transport::ServerTlsConfig` for gRPC / Arrow Flight listeners.
    pub fn build_tonic_server_tls(&self) -> ServerTlsConfig {
        let identity = Identity::from_pem(&self.server_cert_pem, &self.server_key_pem);
        let cfg = ServerTlsConfig::new().identity(identity);
        if self.require_client_cert {
            cfg.client_ca_root(TonicCertificate::from_pem(&self.ca_cert_pem))
        } else {
            cfg
        }
    }

    /// Build a `tonic::transport::ClientTlsConfig` for gRPC / Flight clients.
    pub fn build_tonic_client_tls(
        &self,
        domain_name: &str,
        present_client_cert: bool,
    ) -> ClientTlsConfig {
        let mut cfg = ClientTlsConfig::new()
            .ca_certificate(TonicCertificate::from_pem(&self.ca_cert_pem))
            .domain_name(domain_name.to_string());
        if present_client_cert {
            if let (Some(cert), Some(key)) = (&self.client_cert_pem, &self.client_key_pem) {
                cfg = cfg.identity(Identity::from_pem(cert, key));
            }
        }
        cfg
    }
}

fn parse_certs(pem: &str) -> Result<Vec<CertificateDer<'static>>, AuthError> {
    CertificateDer::pem_slice_iter(pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| AuthError::Tls(format!("invalid PEM certificate: {e}")))
}

fn parse_private_key(pem: &str) -> Result<PrivateKeyDer<'static>, AuthError> {
    PrivateKeyDer::from_pem_slice(pem.as_bytes())
        .map_err(|e| AuthError::Tls(format!("invalid PEM private key: {e}")))
}

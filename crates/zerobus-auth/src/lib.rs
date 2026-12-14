//! MinIO-style TLS/mTLS, local OAuth 2.0 JWT issuer, and Unity Catalog RBAC evaluator.

pub mod config;
pub mod jwt;
pub mod rbac;
pub mod tls;

use thiserror::Error;

pub use config::{
    AuthConfig, ConfigError, PrincipalPolicy, ServerConfig, StorageConfig, TableConfig, TlsConfig,
    ZerobusConfig,
};
pub use jwt::{Claims, OAuthTokenRequest, OAuthTokenResponse, TokenService};
pub use rbac::{
    build_zerobus_authorization_details, has_ingest_access, has_read_access, AuthManager, Privilege,
};
pub use tls::{ensure_crypto_provider, TlsMaterial};

/// Authentication, authorization, and TLS errors mapped to HTTP 401/403 and gRPC UNAUTHENTICATED/PERMISSION_DENIED.
#[derive(Debug, Error)]
pub enum AuthError {
    #[error("unauthenticated principal")]
    Unauthenticated,
    #[error("unsupported OAuth grant_type '{0}'")]
    UnsupportedGrantType(String),
    #[error("invalid authorization_details: {0}")]
    InvalidAuthorizationDetails(String),
    #[error("invalid or expired token: {0}")]
    InvalidToken(String),
    #[error("failed to issue token: {0}")]
    TokenIssue(String),
    #[error("permission denied: missing {privilege:?} on {resource}")]
    PermissionDenied {
        privilege: Privilege,
        resource: String,
    },
    #[error("Authorization token is missing SELECT privilege for a table {table}. Error Code: 4, Error State: 0.")]
    TokenScopeMissingPrivilege { table: String },
    #[error("This API is disabled for users without the databricks-sql-access or workspace-access or workspace-consume entitlements. Contact your administrator for more information.")]
    ForbiddenWorkspaceApi,
    #[error("TLS configuration error: {0}")]
    Tls(String),
}

impl AuthError {
    /// Convert to an appropriate `tonic::Status` (`UNAUTHENTICATED` or `PERMISSION_DENIED`).
    pub fn to_grpc_status(&self) -> tonic::Status {
        match self {
            Self::Unauthenticated
            | Self::InvalidToken(_)
            | Self::UnsupportedGrantType(_)
            | Self::InvalidAuthorizationDetails(_) => {
                tonic::Status::unauthenticated(self.to_string())
            }
            Self::PermissionDenied { .. }
            | Self::TokenScopeMissingPrivilege { .. }
            | Self::ForbiddenWorkspaceApi => tonic::Status::permission_denied(self.to_string()),
            Self::TokenIssue(_) | Self::Tls(_) => tonic::Status::internal(self.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zerobus_proto::TableIdentifier;

    fn sample_auth_config() -> AuthConfig {
        AuthConfig {
            issuer: "https://localhost:8080/oidc/v1/token".into(),
            jwt_secret: "test-signing-secret-32-bytes-long!!".into(),
            require_auth: true,
            token_ttl_secs: 3600,
        }
    }

    fn sample_principal() -> PrincipalPolicy {
        PrincipalPolicy {
            client_id: "sp-agent-ingest".into(),
            client_secret: "local-dev-secret".into(),
            grants: vec![
                "USE_CATALOG:main".into(),
                "USE_SCHEMA:main.telemetry".into(),
                "MODIFY:main.telemetry.events".into(),
                "SELECT:main.telemetry.events".into(),
            ],
            workspace_access: true,
        }
    }

    #[test]
    fn enforces_four_uc_ingest_privileges() {
        let tbl = TableIdentifier::parse("main.telemetry.events").unwrap();
        let ok = sample_principal();
        assert!(has_ingest_access(&ok, &tbl).is_ok());

        let missing_modify = PrincipalPolicy {
            grants: vec![
                "USE_CATALOG:main".into(),
                "USE_SCHEMA:main.telemetry".into(),
                "SELECT:main.telemetry.events".into(),
            ],
            ..ok
        };
        assert!(matches!(
            has_ingest_access(&missing_modify, &tbl),
            Err(AuthError::PermissionDenied {
                privilege: Privilege::Modify,
                ..
            })
        ));
    }

    #[test]
    fn oauth_client_credentials_and_jwt_verification() {
        let mgr = AuthManager::new(&sample_auth_config(), vec![sample_principal()]);
        let tok = mgr
            .exchange_client_credentials(
                &OAuthTokenRequest {
                    grant_type: "client_credentials".into(),
                    client_id: Some("sp-agent-ingest".into()),
                    client_secret: Some("local-dev-secret".into()),
                    scope: Some("all-apis".into()),
                    resource: None,
                    authorization_details: None,
                },
                None,
            )
            .unwrap();

        let tbl = TableIdentifier::parse("main.telemetry.events").unwrap();
        let sub = mgr
            .authorize_ingest(Some(&format!("Bearer {}", tok.access_token)), &tbl)
            .unwrap();
        assert_eq!(sub.as_deref(), Some("sp-agent-ingest"));

        // Bad secret fails
        let bad = mgr.exchange_client_credentials(
            &OAuthTokenRequest {
                grant_type: "client_credentials".into(),
                client_id: Some("sp-agent-ingest".into()),
                client_secret: Some("wrong-secret".into()),
                scope: None,
                resource: None,
                authorization_details: None,
            },
            None,
        );
        assert!(matches!(bad, Err(AuthError::Unauthenticated)));

        // Expired token fails
        let expired = mgr
            .token_service()
            .mint_token_with_ttl("sp-agent-ingest", None, None, -10)
            .unwrap();
        assert!(matches!(
            mgr.authorize_ingest(Some(&expired.access_token), &tbl),
            Err(AuthError::InvalidToken(_))
        ));
    }

    #[test]
    fn generates_valid_self_signed_tls_and_mtls_configs() {
        let tls = TlsMaterial::generate_self_signed(
            &["localhost".into(), "127.0.0.1".into()],
            true,
            true,
        )
        .unwrap();
        assert!(tls.build_rustls_server_config().is_ok());
        assert!(tls.build_rustls_client_config(true).is_ok());
        assert!(tls.build_rustls_client_config(false).is_ok());
    }

    #[test]
    fn applies_zerobus_env_overrides() {
        let mut cfg = ZerobusConfig::from_toml_str(
            r#"
            [server]
            [storage]
            root = "./local"
            [auth]
            issuer = "https://localhost:8080/oidc/v1/token"
            jwt_secret = "old"
            "#,
        )
        .unwrap();

        cfg.apply_env_overrides_from(|k| match k {
            "ZEROBUS_BIND_HTTP" => Some("0.0.0.0:9999".into()),
            "ZEROBUS_STORAGE_ROOT" => Some("s3://zerobus-warehouse".into()),
            "ZEROBUS_S3_ENDPOINT" => Some("http://minio:9000".into()),
            "ZEROBUS_S3_ALLOW_HTTP" => Some("true".into()),
            "ZEROBUS_JWT_SECRET" => Some("prod-secret".into()),
            "ZEROBUS_REQUIRE_AUTH" => Some("false".into()),
            _ => None,
        });

        assert_eq!(cfg.server.bind_http, "0.0.0.0:9999");
        assert_eq!(cfg.storage.root, "s3://zerobus-warehouse");
        assert_eq!(
            cfg.storage.s3_endpoint.as_deref(),
            Some("http://minio:9000")
        );
        assert!(cfg.storage.s3_allow_http);
        assert_eq!(cfg.auth.jwt_secret, "prod-secret");
        assert!(!cfg.auth.require_auth);
    }

    #[test]
    fn enforces_zerobus_authorization_details_at_token_exchange() {
        let mut ro = sample_principal();
        ro.client_id = "sp-readonly".into();
        ro.client_secret = "ro-secret".into();
        ro.grants = vec![
            "USE_CATALOG:main".into(),
            "USE_SCHEMA:main.telemetry".into(),
            "SELECT:main.telemetry.events".into(),
        ];

        let mgr = AuthManager::new(&sample_auth_config(), vec![sample_principal(), ro]);
        let tbl = TableIdentifier::parse("main.telemetry.events").unwrap();
        let details = build_zerobus_authorization_details(&tbl);

        // Ingest principal holds MODIFY + SELECT + USE_CATALOG + USE_SCHEMA
        let ok = mgr.exchange_client_credentials(
            &OAuthTokenRequest {
                grant_type: "client_credentials".into(),
                client_id: Some("sp-agent-ingest".into()),
                client_secret: Some("local-dev-secret".into()),
                scope: Some("all-apis".into()),
                resource: Some("api://databricks/workspaces/123/zerobusDirectWriteApi".into()),
                authorization_details: Some(details.clone()),
            },
            None,
        );
        assert!(ok.is_ok());

        // Readonly principal lacks MODIFY and must be rejected at /oidc/v1/token
        let denied = mgr.exchange_client_credentials(
            &OAuthTokenRequest {
                grant_type: "client_credentials".into(),
                client_id: Some("sp-readonly".into()),
                client_secret: Some("ro-secret".into()),
                scope: Some("all-apis".into()),
                resource: None,
                authorization_details: Some(details),
            },
            None,
        );
        assert!(matches!(
            denied,
            Err(AuthError::InvalidAuthorizationDetails(_))
        ));
    }
}

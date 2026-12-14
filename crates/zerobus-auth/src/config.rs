use std::path::Path;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Top-level `zerobus.toml` configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ZerobusConfig {
    pub server: ServerConfig,
    pub storage: StorageConfig,
    pub auth: AuthConfig,
    #[serde(default)]
    pub principals: Vec<PrincipalPolicy>,
    #[serde(default)]
    pub tables: Vec<TableConfig>,
}

impl ZerobusConfig {
    /// Zero-config local developer defaults binding to `127.0.0.1` with demo principals and telemetry tables.
    pub fn default_local_dev() -> Self {
        Self {
            server: ServerConfig {
                bind_grpc: default_bind_grpc(),
                bind_http: default_bind_http(),
                bind_otlp: default_bind_otlp(),
                bind_kafka: default_bind_kafka(),
                bind_mqtt: default_bind_mqtt(),
                tls: None,
            },
            storage: StorageConfig {
                root: "./.zerobus-data".to_string(),
                flush_interval_ms: 250,
                max_batch_rows: default_max_batch_rows(),
                s3_endpoint: None,
                s3_region: None,
                s3_access_key_id: None,
                s3_secret_access_key: None,
                s3_allow_http: false,
            },
            auth: AuthConfig {
                issuer: "http://127.0.0.1:8080/oidc/v1/token".to_string(),
                jwt_secret: "dev-only-local-signing-secret-change-me".to_string(),
                require_auth: default_require_auth(),
                token_ttl_secs: default_token_ttl_secs(),
            },
            principals: vec![
                PrincipalPolicy {
                    client_id: "sp-agent-ingest".to_string(),
                    client_secret: "local-dev-secret".to_string(),
                    grants: vec![
                        "USE_CATALOG:main".to_string(),
                        "USE_SCHEMA:main.telemetry".to_string(),
                        "MODIFY:main.telemetry.*".to_string(),
                        "SELECT:main.telemetry.*".to_string(),
                    ],
                    workspace_access: true,
                },
                PrincipalPolicy {
                    client_id: "sp-readonly".to_string(),
                    client_secret: "readonly-secret".to_string(),
                    grants: vec![
                        "USE_CATALOG:main".to_string(),
                        "USE_SCHEMA:main.telemetry".to_string(),
                        "SELECT:main.telemetry.*".to_string(),
                    ],
                    workspace_access: true,
                },
            ],
            tables: vec![
                TableConfig {
                    full_name: "main.telemetry.events".to_string(),
                    format: default_table_format(),
                    schema_sql: None,
                    schema_json: None,
                    otlp_traces: false,
                },
                TableConfig {
                    full_name: "main.telemetry.otel_traces".to_string(),
                    format: default_table_format(),
                    schema_sql: None,
                    schema_json: None,
                    otlp_traces: true,
                },
            ],
        }
    }

    pub fn from_toml_str(raw: &str) -> Result<Self, ConfigError> {
        toml::from_str(raw).map_err(|e| ConfigError::Parse(e.to_string()))
    }

    pub fn from_file(path: &Path) -> Result<Self, ConfigError> {
        let raw = std::fs::read_to_string(path).map_err(|e| ConfigError::Io {
            path: path.display().to_string(),
            source: e,
        })?;
        Self::from_toml_str(&raw)
    }

    /// Apply `ZEROBUS_*` environment variable overrides for containerized/12-factor deployments.
    pub fn apply_env_overrides(&mut self) {
        self.apply_env_overrides_from(|key| std::env::var(key).ok());
    }

    /// Apply `ZEROBUS_*` overrides using a custom lookup function (deterministic for unit tests).
    pub fn apply_env_overrides_from<F>(&mut self, lookup: F)
    where
        F: Fn(&str) -> Option<String>,
    {
        let non_empty = |key: &str| lookup(key).filter(|v| !v.trim().is_empty());

        if let Some(v) = non_empty("ZEROBUS_BIND_GRPC") {
            self.server.bind_grpc = v;
        }
        if let Some(v) = non_empty("ZEROBUS_BIND_HTTP") {
            self.server.bind_http = v;
        }
        if let Some(v) = non_empty("ZEROBUS_BIND_OTLP") {
            self.server.bind_otlp = v;
        }
        if let Some(v) = non_empty("ZEROBUS_BIND_KAFKA") {
            self.server.bind_kafka = v;
        }
        if let Some(v) = non_empty("ZEROBUS_BIND_MQTT") {
            self.server.bind_mqtt = v;
        }
        if let Some(v) = non_empty("ZEROBUS_STORAGE_ROOT") {
            self.storage.root = v;
        }
        if let Some(v) = non_empty("ZEROBUS_S3_ENDPOINT") {
            self.storage.s3_endpoint = Some(v);
        }
        if let Some(v) = non_empty("ZEROBUS_S3_REGION") {
            self.storage.s3_region = Some(v);
        }
        if let Some(v) = non_empty("ZEROBUS_S3_ACCESS_KEY_ID") {
            self.storage.s3_access_key_id = Some(v);
        }
        if let Some(v) = non_empty("ZEROBUS_S3_SECRET_ACCESS_KEY") {
            self.storage.s3_secret_access_key = Some(v);
        }
        if let Some(v) = non_empty("ZEROBUS_S3_ALLOW_HTTP") {
            if let Ok(b) = v.to_ascii_lowercase().parse::<bool>() {
                self.storage.s3_allow_http = b;
            }
        }
        if let Some(v) = non_empty("ZEROBUS_JWT_SECRET") {
            self.auth.jwt_secret = v;
        }
        if let Some(v) = non_empty("ZEROBUS_AUTH_ISSUER") {
            self.auth.issuer = v;
        }
        if let Some(v) = non_empty("ZEROBUS_REQUIRE_AUTH") {
            if let Ok(b) = v.to_ascii_lowercase().parse::<bool>() {
                self.auth.require_auth = b;
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    #[serde(default = "default_bind_grpc")]
    pub bind_grpc: String,
    #[serde(default = "default_bind_http")]
    pub bind_http: String,
    #[serde(default = "default_bind_otlp")]
    pub bind_otlp: String,
    #[serde(default = "default_bind_kafka")]
    pub bind_kafka: String,
    #[serde(default = "default_bind_mqtt")]
    pub bind_mqtt: String,
    #[serde(default)]
    pub tls: Option<TlsConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TlsConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub cert_path: Option<String>,
    #[serde(default)]
    pub key_path: Option<String>,
    #[serde(default)]
    pub client_ca_path: Option<String>,
    #[serde(default)]
    pub require_client_cert: bool,
    #[serde(default)]
    pub auto_self_signed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    pub root: String,
    #[serde(default = "default_flush_interval_ms")]
    pub flush_interval_ms: u64,
    #[serde(default = "default_max_batch_rows")]
    pub max_batch_rows: usize,
    #[serde(default)]
    pub s3_endpoint: Option<String>,
    #[serde(default)]
    pub s3_region: Option<String>,
    #[serde(default)]
    pub s3_access_key_id: Option<String>,
    #[serde(default)]
    pub s3_secret_access_key: Option<String>,
    #[serde(default)]
    pub s3_allow_http: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthConfig {
    pub issuer: String,
    pub jwt_secret: String,
    #[serde(default = "default_require_auth")]
    pub require_auth: bool,
    #[serde(default = "default_token_ttl_secs")]
    pub token_ttl_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrincipalPolicy {
    pub client_id: String,
    pub client_secret: String,
    #[serde(default)]
    pub grants: Vec<String>,
    #[serde(default = "default_true")]
    pub workspace_access: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableConfig {
    pub full_name: String,
    #[serde(default = "default_table_format")]
    pub format: String,
    #[serde(default)]
    pub schema_sql: Option<String>,
    #[serde(default)]
    pub schema_json: Option<String>,
    #[serde(default)]
    pub otlp_traces: bool,
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("failed to read config '{path}': {source}")]
    Io {
        path: String,
        source: std::io::Error,
    },
    #[error("failed to parse TOML config: {0}")]
    Parse(String),
}

fn default_bind_grpc() -> String {
    "127.0.0.1:50051".to_string()
}

fn default_bind_http() -> String {
    "127.0.0.1:8080".to_string()
}

fn default_bind_otlp() -> String {
    "127.0.0.1:4317".to_string()
}

fn default_bind_kafka() -> String {
    "127.0.0.1:9092".to_string()
}

fn default_bind_mqtt() -> String {
    "127.0.0.1:1883".to_string()
}

fn default_flush_interval_ms() -> u64 {
    500
}

fn default_max_batch_rows() -> usize {
    10_000
}

fn default_require_auth() -> bool {
    true
}

fn default_token_ttl_secs() -> u64 {
    3600
}

fn default_table_format() -> String {
    "delta".to_string()
}

fn default_true() -> bool {
    true
}

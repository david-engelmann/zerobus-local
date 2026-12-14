use std::path::Path;

use tempfile::TempDir;
use zerobus_auth::{PrincipalPolicy, TableConfig, ZerobusConfig};
use zerobus_proto::{TableIdentifier, TableSchema};
use zerobus_sink::TableInspection;

use crate::{start_zerobus_server, FaultController, FaultMode, RunningZerobusServer};

/// Builder for spawning an isolated, ephemeral in-process [`ZerobusTestServer`].
pub struct ZerobusTestServerBuilder {
    config: ZerobusConfig,
    extra_schemas: Vec<TableSchema>,
    fault: FaultController,
}

impl Default for ZerobusTestServerBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl ZerobusTestServerBuilder {
    /// Start configuring an ephemeral `ZerobusTestServer` bound to `127.0.0.1:0`.
    pub fn new() -> Self {
        let mut config = ZerobusConfig::default_local_dev();
        config.server.bind_grpc = "127.0.0.1:0".to_string();
        config.server.bind_http = "127.0.0.1:0".to_string();
        config.server.bind_otlp = "127.0.0.1:0".to_string();
        config.server.bind_kafka = "127.0.0.1:0".to_string();
        config.server.bind_mqtt = "127.0.0.1:0".to_string();
        Self {
            config,
            extra_schemas: Vec::new(),
            fault: FaultController::default(),
        }
    }

    /// Enable or disable authentication enforcement on the test server.
    pub fn require_auth(mut self, require: bool) -> Self {
        self.config.auth.require_auth = require;
        self
    }

    /// Register an additional principal policy.
    pub fn with_principal(mut self, policy: PrincipalPolicy) -> Self {
        self.config.principals.push(policy);
        self
    }

    /// Register an additional Delta table schema (and grant `sp-agent-ingest` full privileges if present).
    pub fn with_table(mut self, schema: TableSchema) -> Self {
        let name = schema.table.full_name();
        if let Some(sp) = self
            .config
            .principals
            .iter_mut()
            .find(|p| p.client_id == "sp-agent-ingest")
        {
            sp.grants
                .push(format!("USE_CATALOG:{}", schema.table.catalog));
            sp.grants.push(format!(
                "USE_SCHEMA:{}.{}",
                schema.table.catalog, schema.table.schema
            ));
            sp.grants.push(format!("MODIFY:{name}"));
            sp.grants.push(format!("SELECT:{name}"));
        }
        self.extra_schemas.push(schema);
        self
    }

    /// Set a raw `TableConfig` entry.
    pub fn with_table_config(mut self, table: TableConfig) -> Self {
        self.config.tables.push(table);
        self
    }

    /// Set an initial fault injection mode.
    pub fn with_fault(mut self, mode: FaultMode) -> Self {
        self.fault = FaultController::new(mode);
        self
    }

    /// Bind all 5 protocol listeners on `127.0.0.1:0` backed by an isolated temporary Delta directory.
    pub async fn start(mut self) -> Result<ZerobusTestServer, String> {
        let dir = TempDir::new().map_err(|e| format!("create test tempdir failed: {e}"))?;
        self.config.storage.root = dir.path().to_string_lossy().to_string();
        self.config.storage.flush_interval_ms = 25;

        let server = start_zerobus_server(&self.config, None, self.fault.clone(), None).await?;
        for schema in self.extra_schemas {
            server
                .pipeline
                .sink
                .register_table(schema)
                .await
                .map_err(|e| format!("register extra test table failed: {e}"))?;
        }

        Ok(ZerobusTestServer {
            dir,
            server,
            fault: self.fault,
        })
    }
}

/// Self-contained in-process `zerobusd` harness for Rust integration tests.
pub struct ZerobusTestServer {
    dir: TempDir,
    server: RunningZerobusServer,
    fault: FaultController,
}

impl ZerobusTestServer {
    /// Start an ephemeral multi-protocol `zerobusd` instance with default dev tables and principals.
    pub async fn start() -> Result<Self, String> {
        ZerobusTestServerBuilder::new().start().await
    }

    /// Start building a customized `ZerobusTestServer`.
    pub fn builder() -> ZerobusTestServerBuilder {
        ZerobusTestServerBuilder::new()
    }

    /// Base HTTP URI for gRPC and Arrow Flight frontends (e.g. `http://127.0.0.1:<port>`).
    pub fn grpc_endpoint(&self) -> String {
        format!("http://{}", self.server.addrs.grpc_addr)
    }

    /// Base HTTP URI for REST, Unity Catalog, OAuth, and Console UI (`http://127.0.0.1:<port>`).
    pub fn http_url(&self) -> String {
        format!("http://{}", self.server.addrs.http_addr)
    }

    /// Default ingest principal client ID (`sp-agent-ingest`).
    pub fn client_id(&self) -> &'static str {
        "sp-agent-ingest"
    }

    /// Default ingest principal secret (`local-dev-secret`).
    pub fn client_secret(&self) -> &'static str {
        "local-dev-secret"
    }

    /// Root directory where Delta Lake tables and stream state reside.
    pub fn storage_dir(&self) -> &Path {
        self.dir.path()
    }

    /// Mint a signed OAuth 2.0 Bearer JWT directly for `client_id`.
    pub fn mint_token(&self, client_id: &str) -> Result<String, String> {
        self.server
            .pipeline
            .auth
            .mint_for_client(client_id)
            .map(|tok| tok.access_token)
            .map_err(|e| e.to_string())
    }

    /// Inspect committed Delta table rows and metadata via `delta-rs`.
    pub async fn inspect(&self, table: &str, limit: usize) -> Result<TableInspection, String> {
        let id = TableIdentifier::parse(table).map_err(|e| e.to_string())?;
        self.server
            .pipeline
            .sink
            .inspect_table(&id, limit)
            .await
            .map_err(|e| e.to_string())
    }

    /// Update the active runtime fault injection mode.
    pub fn set_fault(&self, mode: FaultMode) {
        self.fault.set(mode);
    }

    /// Gracefully shut down all listeners and flush pending Delta batches.
    pub async fn shutdown(self) {
        self.server.shutdown().await;
    }
}

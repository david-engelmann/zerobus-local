use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use arrow::array::RecordBatch;
use axum::http::StatusCode;
use serde_json::Value;
use thiserror::Error;
use tokio::sync::watch;
use tonic::Status;
use zerobus_auth::{AuthError, AuthManager};
use zerobus_proto::{ProtoError, SchemaValidationCause, TableIdentifier, TableSchema, UcTableInfo};
use zerobus_sink::{CommitAck, PersistentStreamStore, SinkError, TableInspection, TableSink};
use zerobus_vcr::{VcrInteraction, VcrRecorder};

use crate::fault::{FaultController, FaultMode};
use crate::metrics::MetricsRegistry;
use crate::server::BoundAddresses;

/// Unified errors from the validated ingest pipeline, mapped to protocol-native error frames.
#[derive(Debug, Error)]
pub enum PipelineError {
    #[error(transparent)]
    Auth(#[from] AuthError),
    #[error("schema validation failed: {0:?}")]
    SchemaValidation(SchemaValidationCause),
    #[error("table '{0}' not found")]
    TableNotFound(String),
    #[error("bad request: {0}")]
    BadRequest(String),
    #[error("stream dropped by fault injector")]
    StreamDropped,
    #[error("internal storage error: {0}")]
    Internal(String),
}

impl From<ProtoError> for PipelineError {
    fn from(err: ProtoError) -> Self {
        match err {
            ProtoError::SchemaValidation(cause) => Self::SchemaValidation(cause),
            other => Self::BadRequest(other.to_string()),
        }
    }
}

impl From<SinkError> for PipelineError {
    fn from(err: SinkError) -> Self {
        match err {
            SinkError::Proto(p) => p.into(),
            SinkError::TableNotFound(name) => Self::TableNotFound(name),
            SinkError::InvalidPayload(msg) => Self::BadRequest(msg),
            SinkError::Arrow(msg) | SinkError::Storage(msg) => Self::Internal(msg),
        }
    }
}

impl PipelineError {
    pub fn to_grpc_status(&self) -> Status {
        match self {
            Self::Auth(a) => a.to_grpc_status(),
            Self::SchemaValidation(cause) => cause.to_grpc_status(),
            Self::TableNotFound(name) => Status::not_found(format!("table '{name}' not found")),
            Self::BadRequest(msg) => Status::invalid_argument(msg.clone()),
            Self::StreamDropped => Status::unavailable("stream dropped by fault injector"),
            Self::Internal(msg) => Status::internal(msg.clone()),
        }
    }

    pub fn http_status_and_body(&self) -> (StatusCode, Value) {
        match self {
            Self::Auth(AuthError::ForbiddenWorkspaceApi) => (
                StatusCode::FORBIDDEN,
                serde_json::json!({
                    "error_code": 403,
                    "message": format!("{} [ReqId: {}]", self.to_string(), uuid::Uuid::new_v4()),
                }),
            ),
            Self::Auth(
                AuthError::PermissionDenied { .. } | AuthError::TokenScopeMissingPrivilege { .. },
            ) => (
                StatusCode::FORBIDDEN,
                serde_json::json!({
                    "error_code": "PERMISSION_DENIED",
                    "message": self.to_string(),
                }),
            ),
            Self::Auth(_) => (
                StatusCode::UNAUTHORIZED,
                serde_json::json!({
                    "error_code": "UNAUTHENTICATED",
                    "message": self.to_string(),
                }),
            ),
            Self::SchemaValidation(cause) => (
                StatusCode::BAD_REQUEST,
                serde_json::json!({
                    "error_code": "SCHEMA_VALIDATION_FAILED",
                    "cause": serde_json::to_value(cause).unwrap_or_else(|_| Value::String(format!("{cause:?}"))),
                    "message": self.to_string(),
                }),
            ),
            Self::TableNotFound(name) => (
                StatusCode::NOT_FOUND,
                serde_json::json!({
                    "error_code": "TABLE_DOES_NOT_EXIST",
                    "message": format!("table '{name}' not found"),
                }),
            ),
            Self::BadRequest(msg) => (
                StatusCode::BAD_REQUEST,
                serde_json::json!({
                    "error_code": "INVALID_PARAMETER_VALUE",
                    "message": msg,
                }),
            ),
            Self::StreamDropped => (
                StatusCode::SERVICE_UNAVAILABLE,
                serde_json::json!({
                    "error_code": "STREAM_DROPPED",
                    "message": self.to_string(),
                }),
            ),
            Self::Internal(msg) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                serde_json::json!({
                    "error_code": "INTERNAL_ERROR",
                    "message": msg,
                }),
            ),
        }
    }
}

/// Optional live VCR cassette target attached to `IngestPipeline`.
#[derive(Clone)]
pub struct VcrCaptureTarget {
    pub recorder: Arc<Mutex<VcrRecorder>>,
    pub output_path: PathBuf,
}

/// Shared ingest orchestrator enforcing Auth + UC RBAC + Fault Injection + ACID Delta Sink.
#[derive(Clone)]
pub struct IngestPipeline {
    pub auth: Arc<AuthManager>,
    pub sink: Arc<dyn TableSink>,
    pub streams: Arc<PersistentStreamStore>,
    pub fault: FaultController,
    pub default_otlp_table: TableIdentifier,
    pub metrics: Arc<MetricsRegistry>,
    pub vcr_capture: Option<VcrCaptureTarget>,
    pub endpoints: Arc<OnceLock<BoundAddresses>>,
    pub shutdown_rx: Arc<OnceLock<watch::Receiver<bool>>>,
}

impl IngestPipeline {
    pub fn new(
        auth: Arc<AuthManager>,
        sink: Arc<dyn TableSink>,
        streams: Arc<PersistentStreamStore>,
        fault: FaultController,
        default_otlp_table: TableIdentifier,
    ) -> Self {
        Self {
            auth,
            sink,
            streams,
            fault,
            default_otlp_table,
            metrics: Arc::new(MetricsRegistry::new()),
            vcr_capture: None,
            endpoints: Arc::new(OnceLock::new()),
            shutdown_rx: Arc::new(OnceLock::new()),
        }
    }

    pub fn with_vcr_capture(mut self, output_path: PathBuf) -> Self {
        let recorder = VcrRecorder::new("Live HTTP capture recorded by zerobusd");
        self.vcr_capture = Some(VcrCaptureTarget {
            recorder: Arc::new(Mutex::new(recorder)),
            output_path,
        });
        self
    }

    pub fn record_vcr_interaction(&self, interaction: VcrInteraction) {
        if let Some(target) = &self.vcr_capture {
            if let Ok(mut guard) = target.recorder.lock() {
                guard.record(interaction);
            }
        }
    }

    pub fn flush_vcr_to_disk(&self) -> Result<(), String> {
        if let Some(target) = &self.vcr_capture {
            let guard = target
                .recorder
                .lock()
                .map_err(|_| "VCR recorder mutex poisoned".to_string())?;
            guard
                .save_to_file(&target.output_path)
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    fn record_auth_error(&self, err: &AuthError) {
        match err {
            AuthError::PermissionDenied { .. } => self.metrics.inc_rbac_denial(),
            _ => self.metrics.inc_auth_failure(),
        }
    }

    fn track_result(&self, res: &Result<CommitAck, PipelineError>) {
        match res {
            Ok(ack) => self.metrics.inc_ingest_success(ack.rows_committed),
            Err(PipelineError::SchemaValidation(_)) => self.metrics.inc_schema_rejection(),
            Err(_) => {}
        }
    }

    pub fn authorize_ingest(
        &self,
        bearer: Option<&str>,
        table: &TableIdentifier,
    ) -> Result<Option<String>, PipelineError> {
        self.auth.authorize_ingest(bearer, table).map_err(|e| {
            self.record_auth_error(&e);
            PipelineError::Auth(e)
        })
    }

    pub fn authorize_read(
        &self,
        bearer: Option<&str>,
        table: &TableIdentifier,
    ) -> Result<Option<String>, PipelineError> {
        self.auth.authorize_read(bearer, table).map_err(|e| {
            self.record_auth_error(&e);
            PipelineError::Auth(e)
        })
    }

    async fn pre_sink_fault_check(&self) -> Result<(), PipelineError> {
        match self.fault.get() {
            FaultMode::None => Ok(()),
            FaultMode::SchemaReject => {
                self.metrics.inc_fault_injection();
                self.metrics.inc_schema_rejection();
                Err(PipelineError::SchemaValidation(
                    SchemaValidationCause::Unknown(
                        "injected deterministic schema-reject fault".into(),
                    ),
                ))
            }
            FaultMode::DropStream => {
                self.metrics.inc_fault_injection();
                Err(PipelineError::StreamDropped)
            }
            FaultMode::DelayAckMs(ms) => {
                self.metrics.inc_fault_injection();
                tokio::time::sleep(Duration::from_millis(ms)).await;
                Ok(())
            }
            FaultMode::CloseStreamMs(_) => Ok(()),
        }
    }

    /// Create and initialize a new Delta table dynamically via UC REST/CLI APIs.
    pub async fn create_uc_table(
        &self,
        bearer: Option<&str>,
        schema: TableSchema,
    ) -> Result<UcTableInfo, PipelineError> {
        self.authorize_ingest(bearer, &schema.table)?;
        let table_id = schema.table.clone();
        self.sink.register_table(schema).await?;
        let registered = self.sink.get_table_schema(&table_id).await?;
        let location = self.sink.table_location(&table_id).await?;
        Ok(registered.to_uc_table_info(&location))
    }

    /// Drop an existing table dynamically via UC REST/CLI APIs.
    pub async fn drop_uc_table(
        &self,
        bearer: Option<&str>,
        table: &TableIdentifier,
    ) -> Result<(), PipelineError> {
        self.authorize_ingest(bearer, table)?;
        self.sink.drop_table(table).await.map_err(Into::into)
    }

    pub async fn get_uc_table_info(
        &self,
        bearer: Option<&str>,
        table: &TableIdentifier,
    ) -> Result<UcTableInfo, PipelineError> {
        self.auth
            .authorize_uc_metadata(bearer, table)
            .map_err(|e| {
                self.record_auth_error(&e);
                PipelineError::Auth(e)
            })?;
        let schema = self.sink.get_table_schema(table).await?;
        let location = self.sink.table_location(table).await?;
        Ok(schema.to_uc_table_info(&location))
    }

    pub async fn list_uc_tables(
        &self,
        bearer: Option<&str>,
    ) -> Result<Vec<UcTableInfo>, PipelineError> {
        let tables = self.sink.list_tables().await;
        if self.auth.require_auth() {
            if let Err(err) = self.auth.authenticate_bearer(bearer) {
                self.record_auth_error(&err);
                return Err(PipelineError::Auth(err));
            }
        }
        let mut out = Vec::new();
        for table in tables {
            if self.auth.authorize_read(bearer, &table).is_ok() {
                if let (Ok(schema), Ok(location)) = (
                    self.sink.get_table_schema(&table).await,
                    self.sink.table_location(&table).await,
                ) {
                    out.push(schema.to_uc_table_info(&location));
                }
            }
        }
        out.sort_by(|a, b| a.full_name.cmp(&b.full_name));
        Ok(out)
    }

    pub async fn inspect_uc_table(
        &self,
        bearer: Option<&str>,
        table: &TableIdentifier,
        limit: usize,
    ) -> Result<TableInspection, PipelineError> {
        self.authorize_read(bearer, table)?;
        self.sink
            .inspect_table(table, limit)
            .await
            .map_err(Into::into)
    }

    pub async fn ingest_json(
        &self,
        bearer: Option<&str>,
        table: &TableIdentifier,
        rows: &[Value],
    ) -> Result<CommitAck, PipelineError> {
        self.authorize_ingest(bearer, table)?;
        self.pre_sink_fault_check().await?;
        let res = self.sink.ingest_json(table, rows).await.map_err(Into::into);
        self.track_result(&res);
        res
    }

    pub async fn ingest_arrow(
        &self,
        bearer: Option<&str>,
        table: &TableIdentifier,
        batch: RecordBatch,
    ) -> Result<CommitAck, PipelineError> {
        self.authorize_ingest(bearer, table)?;
        self.pre_sink_fault_check().await?;
        let res = self
            .sink
            .ingest_arrow(table, batch)
            .await
            .map_err(Into::into);
        self.track_result(&res);
        res
    }

    pub async fn ingest_proto(
        &self,
        bearer: Option<&str>,
        table: &TableIdentifier,
        descriptor_bytes: Option<&[u8]>,
        records: &[Vec<u8>],
    ) -> Result<CommitAck, PipelineError> {
        self.authorize_ingest(bearer, table)?;
        self.pre_sink_fault_check().await?;
        let res = self
            .sink
            .ingest_proto(table, descriptor_bytes, records)
            .await
            .map_err(Into::into);
        self.track_result(&res);
        res
    }

    pub async fn ingest_avro(
        &self,
        bearer: Option<&str>,
        table: &TableIdentifier,
        avro_schema_json: &str,
        records: &[Vec<u8>],
    ) -> Result<CommitAck, PipelineError> {
        self.authorize_ingest(bearer, table)?;
        self.pre_sink_fault_check().await?;
        let res = self
            .sink
            .ingest_avro(table, avro_schema_json, records)
            .await
            .map_err(Into::into);
        self.track_result(&res);
        res
    }
}

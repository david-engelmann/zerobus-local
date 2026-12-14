use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow::array::{
    Array, BinaryArray, BooleanArray, Date32Array, Float32Array, Float64Array, Int32Array,
    Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow::datatypes::DataType as ArrowDataType;
use async_trait::async_trait;
use base64::Engine;
use chrono::DateTime;
use deltalake::kernel::transaction::{CommitBuilder, TableReference};
use deltalake::kernel::{Action, DataType as KernelDataType, PrimitiveType, Remove, StructField};
use deltalake::operations::create::CreateBuilder;
use deltalake::protocol::{DeltaOperation, SaveMode};
use deltalake::writer::{DeltaWriter, RecordBatchWriter};
use deltalake::DeltaTable;
use object_store::ObjectStoreExt;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::sync::{mpsc, oneshot, RwLock};
use tokio::task::JoinHandle;
use tracing::{debug, error};
use url::Url;
use zerobus_auth::StorageConfig;
use zerobus_proto::{ColumnType, TableIdentifier, TableSchema};

use crate::traits::{CommitAck, TableInspection, TableSink};
use crate::validator::{
    decode_avro_record, decode_proto_record, validate_and_convert_json_batch, validate_arrow_batch,
    validate_avro_schema,
};
use crate::SinkError;

const WORKER_CHANNEL_CAPACITY: usize = 256;

/// Configuration for `DeltaTableSink` supporting local filesystem and S3/MinIO/R2 object storage.
#[derive(Debug, Clone)]
pub struct DeltaSinkConfig {
    pub root: String,
    pub flush_interval_ms: u64,
    pub max_batch_rows: usize,
    pub storage_options: HashMap<String, String>,
}

impl DeltaSinkConfig {
    pub fn from_storage_config(cfg: &StorageConfig) -> Self {
        let mut storage_options = HashMap::new();
        if let Some(ep) = &cfg.s3_endpoint {
            storage_options.insert("AWS_ENDPOINT_URL".to_string(), ep.clone());
        }
        if let Some(region) = &cfg.s3_region {
            storage_options.insert("AWS_REGION".to_string(), region.clone());
        }
        if let Some(ak) = &cfg.s3_access_key_id {
            storage_options.insert("AWS_ACCESS_KEY_ID".to_string(), ak.clone());
        }
        if let Some(sk) = &cfg.s3_secret_access_key {
            storage_options.insert("AWS_SECRET_ACCESS_KEY".to_string(), sk.clone());
        }
        if cfg.s3_allow_http {
            storage_options.insert("AWS_ALLOW_HTTP".to_string(), "true".to_string());
        }

        Self {
            root: cfg.root.clone(),
            flush_interval_ms: cfg.flush_interval_ms.max(10),
            max_batch_rows: cfg.max_batch_rows.max(1),
            storage_options,
        }
    }

    pub fn table_uri(&self, table: &TableIdentifier) -> Result<Url, SinkError> {
        if self.root.starts_with("s3://")
            || self.root.starts_with("s3a://")
            || self.root.starts_with("file://")
        {
            let trimmed = self.root.trim_end_matches('/');
            let uri = format!(
                "{trimmed}/{}/{}/{}",
                table.catalog, table.schema, table.table
            );
            Url::parse(&uri)
                .map_err(|e| SinkError::Storage(format!("invalid table URI {uri}: {e}")))
        } else {
            let base = PathBuf::from(&self.root);
            let abs_base = if base.is_absolute() {
                base
            } else {
                std::env::current_dir()
                    .map_err(|e| SinkError::Storage(e.to_string()))?
                    .join(base)
            };
            let table_dir = abs_base
                .join(&table.catalog)
                .join(&table.schema)
                .join(&table.table);
            std::fs::create_dir_all(&table_dir)
                .map_err(|e| SinkError::Storage(format!("mkdir {}: {e}", table_dir.display())))?;
            Url::from_directory_path(&table_dir).map_err(|()| {
                SinkError::Storage(format!("invalid directory URL: {}", table_dir.display()))
            })
        }
    }
}

enum WorkerCommand {
    Append {
        batch: RecordBatch,
        ack_tx: oneshot::Sender<Result<CommitAck, SinkError>>,
    },
    Flush {
        done_tx: oneshot::Sender<Result<(), SinkError>>,
    },
    Shutdown {
        done_tx: oneshot::Sender<Result<(), SinkError>>,
    },
}

struct RegisteredTable {
    schema: TableSchema,
    uri: Url,
    tx: mpsc::Sender<WorkerCommand>,
    handle: JoinHandle<()>,
}

/// Batched ACID `delta-rs` sink with bounded per-table channels and graceful flush/shutdown.
pub struct DeltaTableSink {
    config: DeltaSinkConfig,
    tables: RwLock<HashMap<String, RegisteredTable>>,
}

impl DeltaTableSink {
    pub fn new(config: DeltaSinkConfig) -> Self {
        Self {
            config,
            tables: RwLock::new(HashMap::new()),
        }
    }

    /// Create or open a Delta table on disk/object_store and verify its schema matches.
    async fn ensure_delta_table(
        uri: &Url,
        schema: &TableSchema,
        storage_options: &HashMap<String, String>,
    ) -> Result<DeltaTable, SinkError> {
        if uri.scheme() == "file" {
            if let Ok(path) = uri.to_file_path() {
                let delta_log = path.join("_delta_log");
                if delta_log.exists() {
                    return deltalake::open_table_with_storage_options(
                        uri.clone(),
                        storage_options.clone(),
                    )
                    .await
                    .map_err(|e| SinkError::Storage(e.to_string()));
                }
            }
        } else if let Ok(existing) =
            deltalake::open_table_with_storage_options(uri.clone(), storage_options.clone()).await
        {
            return Ok(existing);
        }

        let columns: Vec<StructField> = schema
            .columns
            .iter()
            .map(|c| StructField::new(&c.name, column_type_to_kernel(c.col_type), c.nullable))
            .collect();

        CreateBuilder::new()
            .with_location(uri.to_string())
            .with_table_name(schema.table.full_name())
            .with_columns(columns)
            .with_save_mode(SaveMode::Ignore)
            .with_storage_options(storage_options.clone())
            .await
            .map_err(|e| SinkError::Storage(format!("failed creating Delta table: {e}")))
    }

    async fn enqueue_batch(
        &self,
        table: &TableIdentifier,
        batch: RecordBatch,
    ) -> Result<CommitAck, SinkError> {
        let key = table.full_name();
        let tx = {
            let guard = self.tables.read().await;
            let entry = guard
                .get(&key)
                .ok_or_else(|| SinkError::TableNotFound(key.clone()))?;
            entry.tx.clone()
        };

        let (ack_tx, ack_rx) = oneshot::channel();
        tx.send(WorkerCommand::Append { batch, ack_tx })
            .await
            .map_err(|_| SinkError::Storage("table worker channel closed".into()))?;
        ack_rx
            .await
            .map_err(|_| SinkError::Storage("table worker dropped ack channel".into()))?
    }
}

#[async_trait]
impl TableSink for DeltaTableSink {
    async fn register_table(&self, schema: TableSchema) -> Result<(), SinkError> {
        let key = schema.table.full_name();
        {
            let guard = self.tables.read().await;
            if guard.contains_key(&key) {
                return Ok(());
            }
        }

        let uri = self.config.table_uri(&schema.table)?;
        let table = Self::ensure_delta_table(&uri, &schema, &self.config.storage_options).await?;

        let (tx, rx) = mpsc::channel(WORKER_CHANNEL_CAPACITY);
        let handle = spawn_table_worker(
            schema.table.clone(),
            table,
            rx,
            Duration::from_millis(self.config.flush_interval_ms),
            self.config.max_batch_rows,
        );

        let mut guard = self.tables.write().await;
        if let Some(existing) = guard.get(&key) {
            let _ = existing;
            drop(tx);
            return Ok(());
        }
        guard.insert(
            key,
            RegisteredTable {
                schema,
                uri,
                tx,
                handle,
            },
        );
        Ok(())
    }

    async fn get_table_schema(&self, table: &TableIdentifier) -> Result<TableSchema, SinkError> {
        let key = table.full_name();
        let guard = self.tables.read().await;
        guard
            .get(&key)
            .map(|entry| entry.schema.clone())
            .ok_or(SinkError::TableNotFound(key))
    }

    async fn list_tables(&self) -> Vec<TableIdentifier> {
        let guard = self.tables.read().await;
        guard.values().map(|e| e.schema.table.clone()).collect()
    }

    async fn table_location(&self, table: &TableIdentifier) -> Result<String, SinkError> {
        let key = table.full_name();
        let guard = self.tables.read().await;
        guard
            .get(&key)
            .map(|e| e.uri.to_string())
            .ok_or(SinkError::TableNotFound(key))
    }

    async fn ingest_json(
        &self,
        table: &TableIdentifier,
        rows: &[Value],
    ) -> Result<CommitAck, SinkError> {
        let schema = self.get_table_schema(table).await?;
        let batch = validate_and_convert_json_batch(&schema, rows)?;
        if batch.num_rows() == 0 {
            return Ok(CommitAck {
                table: table.clone(),
                rows_committed: 0,
                durable_offset: 0,
                delta_version: 0,
            });
        }
        self.enqueue_batch(table, batch).await
    }

    async fn ingest_arrow(
        &self,
        table: &TableIdentifier,
        batch: RecordBatch,
    ) -> Result<CommitAck, SinkError> {
        let schema = self.get_table_schema(table).await?;
        let validated = validate_arrow_batch(&schema, &batch)?;
        if validated.num_rows() == 0 {
            return Ok(CommitAck {
                table: table.clone(),
                rows_committed: 0,
                durable_offset: 0,
                delta_version: 0,
            });
        }
        self.enqueue_batch(table, validated).await
    }

    async fn ingest_proto(
        &self,
        table: &TableIdentifier,
        descriptor_bytes: Option<&[u8]>,
        records: &[Vec<u8>],
    ) -> Result<CommitAck, SinkError> {
        let schema = self.get_table_schema(table).await?;
        let mut json_rows = Vec::with_capacity(records.len());
        for rec in records {
            json_rows.push(decode_proto_record(&schema, descriptor_bytes, rec)?);
        }
        let batch = validate_and_convert_json_batch(&schema, &json_rows)?;
        if batch.num_rows() == 0 {
            return Ok(CommitAck {
                table: table.clone(),
                rows_committed: 0,
                durable_offset: 0,
                delta_version: 0,
            });
        }
        self.enqueue_batch(table, batch).await
    }

    async fn ingest_avro(
        &self,
        table: &TableIdentifier,
        avro_schema_json: &str,
        records: &[Vec<u8>],
    ) -> Result<CommitAck, SinkError> {
        let schema = self.get_table_schema(table).await?;
        let parsed_avro = validate_avro_schema(&schema, avro_schema_json)?;
        let mut json_rows = Vec::with_capacity(records.len());
        for rec in records {
            json_rows.push(decode_avro_record(&schema, &parsed_avro, rec)?);
        }
        let batch = validate_and_convert_json_batch(&schema, &json_rows)?;
        if batch.num_rows() == 0 {
            return Ok(CommitAck {
                table: table.clone(),
                rows_committed: 0,
                durable_offset: 0,
                delta_version: 0,
            });
        }
        self.enqueue_batch(table, batch).await
    }

    async fn drop_table(&self, table: &TableIdentifier) -> Result<(), SinkError> {
        let key = table.full_name();
        let entry = {
            let mut guard = self.tables.write().await;
            guard
                .remove(&key)
                .ok_or_else(|| SinkError::TableNotFound(key.clone()))?
        };
        let (done_tx, done_rx) = oneshot::channel();
        if entry
            .tx
            .send(WorkerCommand::Shutdown { done_tx })
            .await
            .is_ok()
        {
            let _ = done_rx.await;
        }
        let _ = entry.handle.await;

        if entry.uri.scheme() == "file" {
            if let Ok(path) = entry.uri.to_file_path() {
                if path.exists() {
                    std::fs::remove_dir_all(&path).map_err(|e| {
                        SinkError::Storage(format!(
                            "failed removing table dir {}: {e}",
                            path.display()
                        ))
                    })?;
                }
            }
        }
        Ok(())
    }

    async fn read_rows(
        &self,
        table: &TableIdentifier,
        limit: usize,
    ) -> Result<Vec<Value>, SinkError> {
        self.flush_all().await?;
        let uri = {
            let key = table.full_name();
            let guard = self.tables.read().await;
            guard
                .get(&key)
                .map(|e| e.uri.clone())
                .ok_or(SinkError::TableNotFound(key))?
        };
        read_delta_table_rows(&uri, &self.config.storage_options, limit).await
    }

    async fn inspect_table(
        &self,
        table: &TableIdentifier,
        limit: usize,
    ) -> Result<TableInspection, SinkError> {
        self.flush_all().await?;
        let uri = {
            let key = table.full_name();
            let guard = self.tables.read().await;
            guard
                .get(&key)
                .map(|e| e.uri.clone())
                .ok_or(SinkError::TableNotFound(key))?
        };
        inspect_delta_table(table, &uri, &self.config.storage_options, limit).await
    }

    async fn flush_all(&self) -> Result<(), SinkError> {
        let txs: Vec<mpsc::Sender<WorkerCommand>> = {
            let guard = self.tables.read().await;
            guard.values().map(|e| e.tx.clone()).collect()
        };
        for tx in txs {
            let (done_tx, done_rx) = oneshot::channel();
            if tx.send(WorkerCommand::Flush { done_tx }).await.is_ok() {
                let _ = done_rx.await;
            }
        }
        Ok(())
    }

    async fn shutdown(&self) -> Result<(), SinkError> {
        let entries: Vec<(mpsc::Sender<WorkerCommand>, JoinHandle<()>)> = {
            let mut guard = self.tables.write().await;
            guard
                .drain()
                .map(|(_, entry)| (entry.tx, entry.handle))
                .collect()
        };
        for (tx, handle) in entries {
            let (done_tx, done_rx) = oneshot::channel();
            if tx.send(WorkerCommand::Shutdown { done_tx }).await.is_ok() {
                let _ = done_rx.await;
            }
            let _ = handle.await;
        }
        Ok(())
    }
}

fn spawn_table_worker(
    table_id: TableIdentifier,
    mut delta_table: DeltaTable,
    mut rx: mpsc::Receiver<WorkerCommand>,
    flush_interval: Duration,
    max_batch_rows: usize,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut pending: Vec<(RecordBatch, oneshot::Sender<Result<CommitAck, SinkError>>)> =
            Vec::new();
        let mut pending_rows = 0usize;
        let mut durable_offset = 0u64;
        let mut interval = tokio::time::interval(flush_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                cmd = rx.recv() => {
                    match cmd {
                        Some(WorkerCommand::Append { batch, ack_tx }) => {
                            pending_rows += batch.num_rows();
                            pending.push((batch, ack_tx));
                            if pending_rows >= max_batch_rows || rx.is_empty() {
                                flush_pending(
                                    &table_id,
                                    &mut delta_table,
                                    &mut pending,
                                    &mut pending_rows,
                                    &mut durable_offset,
                                ).await;
                            }
                        }
                        Some(WorkerCommand::Flush { done_tx }) => {
                            flush_pending(
                                &table_id,
                                &mut delta_table,
                                &mut pending,
                                &mut pending_rows,
                                &mut durable_offset,
                            ).await;
                            let _ = done_tx.send(Ok(()));
                        }
                        Some(WorkerCommand::Shutdown { done_tx }) => {
                            flush_pending(
                                &table_id,
                                &mut delta_table,
                                &mut pending,
                                &mut pending_rows,
                                &mut durable_offset,
                            ).await;
                            let _ = done_tx.send(Ok(()));
                            break;
                        }
                        None => {
                            flush_pending(
                                &table_id,
                                &mut delta_table,
                                &mut pending,
                                &mut pending_rows,
                                &mut durable_offset,
                            ).await;
                            break;
                        }
                    }
                }
                _ = interval.tick(), if !pending.is_empty() => {
                    flush_pending(
                        &table_id,
                        &mut delta_table,
                        &mut pending,
                        &mut pending_rows,
                        &mut durable_offset,
                    ).await;
                }
            }
        }
    })
}

async fn flush_pending(
    table_id: &TableIdentifier,
    delta_table: &mut DeltaTable,
    pending: &mut Vec<(RecordBatch, oneshot::Sender<Result<CommitAck, SinkError>>)>,
    pending_rows: &mut usize,
    durable_offset: &mut u64,
) {
    if pending.is_empty() {
        return;
    }

    let items = std::mem::take(pending);
    *pending_rows = 0;

    let mut row_counts = Vec::with_capacity(items.len());
    let mut acks = Vec::with_capacity(items.len());
    let mut batches = Vec::with_capacity(items.len());
    for (batch, ack_tx) in items {
        row_counts.push(batch.num_rows());
        batches.push(batch);
        acks.push(ack_tx);
    }

    let commit_result = commit_batches_to_delta(delta_table, batches).await;
    match commit_result {
        Ok(version) => {
            for (rows, ack_tx) in row_counts.into_iter().zip(acks) {
                *durable_offset += rows as u64;
                let _ = ack_tx.send(Ok(CommitAck {
                    table: table_id.clone(),
                    rows_committed: rows,
                    durable_offset: *durable_offset,
                    delta_version: version,
                }));
            }
        }
        Err(err) => {
            error!(table = %table_id.full_name(), error = %err, "Delta commit failed");
            let msg = err.to_string();
            for ack_tx in acks {
                let _ = ack_tx.send(Err(SinkError::Storage(msg.clone())));
            }
        }
    }
}

async fn commit_batches_to_delta(
    delta_table: &mut DeltaTable,
    batches: Vec<RecordBatch>,
) -> Result<i64, SinkError> {
    let mut writer = RecordBatchWriter::for_table(delta_table)
        .map_err(|e| SinkError::Storage(format!("delta writer init failed: {e}")))?;
    for batch in batches {
        writer
            .write(batch)
            .await
            .map_err(|e| SinkError::Storage(format!("delta writer write failed: {e}")))?;
    }
    let version = writer
        .flush_and_commit(delta_table)
        .await
        .map_err(|e| SinkError::Storage(format!("delta flush_and_commit failed: {e}")))?;
    let version_i64 = i64::try_from(version).unwrap_or(i64::MAX);
    debug!(version = version_i64, "committed ACID Delta version");
    Ok(version_i64)
}

/// Inspect a Delta table's version, active Parquet file count, columns, and sample rows.
pub async fn inspect_delta_table(
    table_id: &TableIdentifier,
    uri: &Url,
    storage_options: &HashMap<String, String>,
    limit: usize,
) -> Result<TableInspection, SinkError> {
    let table = deltalake::open_table_with_storage_options(uri.clone(), storage_options.clone())
        .await
        .map_err(|e| SinkError::Storage(format!("open_table failed: {e}")))?;

    let version = table
        .version()
        .map(|v| i64::try_from(v).unwrap_or(i64::MAX))
        .unwrap_or(0);
    let snapshot = table
        .snapshot()
        .map_err(|e| SinkError::Storage(format!("snapshot failed: {e}")))?;
    let columns: Vec<String> = snapshot
        .schema()
        .fields()
        .map(|f| f.name().clone())
        .collect();
    let paths: Vec<deltalake::Path> = snapshot
        .log_data()
        .into_iter()
        .map(|add| add.object_store_path())
        .collect();
    let file_count = paths.len();

    let rows = read_parquet_paths(&table, &paths, limit).await?;
    Ok(TableInspection {
        table: table_id.full_name(),
        version,
        file_count,
        columns,
        rows,
    })
}

/// Read rows back directly from an existing Delta table via `delta-rs` + Parquet reader.
pub async fn read_delta_table_rows(
    uri: &Url,
    storage_options: &HashMap<String, String>,
    limit: usize,
) -> Result<Vec<Value>, SinkError> {
    let table = deltalake::open_table_with_storage_options(uri.clone(), storage_options.clone())
        .await
        .map_err(|e| SinkError::Storage(format!("open_table failed: {e}")))?;

    let snapshot = table
        .snapshot()
        .map_err(|e| SinkError::Storage(format!("snapshot failed: {e}")))?;
    let paths: Vec<deltalake::Path> = snapshot
        .log_data()
        .into_iter()
        .map(|add| add.object_store_path())
        .collect();

    read_parquet_paths(&table, &paths, limit).await
}

async fn read_parquet_paths(
    table: &DeltaTable,
    paths: &[deltalake::Path],
    limit: usize,
) -> Result<Vec<Value>, SinkError> {
    let store = table.object_store();
    let mut rows = Vec::new();
    for path in paths {
        if limit > 0 && rows.len() >= limit {
            break;
        }
        let get_res = store
            .get(path)
            .await
            .map_err(|e| SinkError::Storage(format!("object_store get {path}: {e}")))?;
        let bytes = get_res
            .bytes()
            .await
            .map_err(|e| SinkError::Storage(format!("object_store bytes {path}: {e}")))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .map_err(|e| SinkError::Storage(format!("parquet reader init: {e}")))?;
        let reader = builder
            .build()
            .map_err(|e| SinkError::Storage(format!("parquet reader build: {e}")))?;
        for batch_res in reader {
            let batch =
                batch_res.map_err(|e| SinkError::Storage(format!("parquet batch read: {e}")))?;
            let batch_rows = record_batch_to_json_rows(&batch)?;
            for row in batch_rows {
                rows.push(row);
                if limit > 0 && rows.len() >= limit {
                    break;
                }
            }
            if limit > 0 && rows.len() >= limit {
                break;
            }
        }
    }
    Ok(rows)
}

/// Convert an Arrow `RecordBatch` to `Vec<serde_json::Value>` for inspection and test assertions.
pub fn record_batch_to_json_rows(batch: &RecordBatch) -> Result<Vec<Value>, SinkError> {
    let schema = batch.schema();
    let mut rows = Vec::with_capacity(batch.num_rows());
    for row_idx in 0..batch.num_rows() {
        let mut obj = Map::new();
        for (col_idx, field) in schema.fields().iter().enumerate() {
            let col = batch.column(col_idx);
            let val = array_value_to_json(col.as_ref(), row_idx)?;
            obj.insert(field.name().clone(), val);
        }
        rows.push(Value::Object(obj));
    }
    Ok(rows)
}

fn array_value_to_json(array: &dyn Array, row_idx: usize) -> Result<Value, SinkError> {
    if array.is_null(row_idx) {
        return Ok(Value::Null);
    }
    match array.data_type() {
        ArrowDataType::Utf8 => {
            let arr = array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| SinkError::Arrow("expected StringArray".into()))?;
            Ok(Value::String(arr.value(row_idx).to_string()))
        }
        ArrowDataType::Int32 => {
            let arr = array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| SinkError::Arrow("expected Int32Array".into()))?;
            Ok(Value::from(arr.value(row_idx)))
        }
        ArrowDataType::Int64 => {
            let arr = array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| SinkError::Arrow("expected Int64Array".into()))?;
            Ok(Value::from(arr.value(row_idx)))
        }
        ArrowDataType::Float32 => {
            let arr = array
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or_else(|| SinkError::Arrow("expected Float32Array".into()))?;
            Ok(serde_json::Number::from_f64(arr.value(row_idx) as f64)
                .map(Value::Number)
                .unwrap_or(Value::Null))
        }
        ArrowDataType::Float64 => {
            let arr = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| SinkError::Arrow("expected Float64Array".into()))?;
            Ok(serde_json::Number::from_f64(arr.value(row_idx))
                .map(Value::Number)
                .unwrap_or(Value::Null))
        }
        ArrowDataType::Boolean => {
            let arr = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| SinkError::Arrow("expected BooleanArray".into()))?;
            Ok(Value::Bool(arr.value(row_idx)))
        }
        ArrowDataType::Timestamp(_, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or_else(|| SinkError::Arrow("expected TimestampMicrosecondArray".into()))?;
            let micros = arr.value(row_idx);
            let s = DateTime::from_timestamp_micros(micros)
                .map(|dt| dt.to_rfc3339())
                .unwrap_or_else(|| micros.to_string());
            Ok(Value::String(s))
        }
        ArrowDataType::Date32 => {
            let arr = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(|| SinkError::Arrow("expected Date32Array".into()))?;
            Ok(Value::from(arr.value(row_idx)))
        }
        ArrowDataType::Binary => {
            let arr = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| SinkError::Arrow("expected BinaryArray".into()))?;
            Ok(Value::String(
                base64::engine::general_purpose::STANDARD.encode(arr.value(row_idx)),
            ))
        }
        other => Err(SinkError::Arrow(format!(
            "unsupported Arrow type {other:?} during inspection"
        ))),
    }
}

fn column_type_to_kernel(col_type: ColumnType) -> KernelDataType {
    let prim = match col_type {
        ColumnType::String | ColumnType::Json => PrimitiveType::String,
        ColumnType::Int => PrimitiveType::Integer,
        ColumnType::BigInt => PrimitiveType::Long,
        ColumnType::Float => PrimitiveType::Float,
        ColumnType::Double => PrimitiveType::Double,
        ColumnType::Boolean => PrimitiveType::Boolean,
        ColumnType::Timestamp => PrimitiveType::Timestamp,
        ColumnType::Date => PrimitiveType::Date,
        ColumnType::Binary => PrimitiveType::Binary,
    };
    KernelDataType::Primitive(prim)
}

/// Resolve a local or `s3://` table URL directly from a [`StorageConfig`] and [`TableIdentifier`].
pub fn resolve_table_url(
    cfg: &StorageConfig,
    table: &TableIdentifier,
) -> Result<(Url, HashMap<String, String>), SinkError> {
    let sink_cfg = DeltaSinkConfig::from_storage_config(cfg);
    let uri = sink_cfg.table_uri(table)?;
    Ok((uri, sink_cfg.storage_options))
}

/// Helper to check whether a local Delta table directory already has `_delta_log`.
pub fn local_delta_exists(root: &Path, table: &TableIdentifier) -> bool {
    root.join(&table.catalog)
        .join(&table.schema)
        .join(&table.table)
        .join("_delta_log")
        .exists()
}

/// Summary of an atomic Parquet bin-packing compaction (`OPTIMIZE`) on a Delta table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactionReport {
    pub table: String,
    pub version_before: i64,
    pub version_after: i64,
    pub files_before: usize,
    pub files_after: usize,
    pub rows_compacted: usize,
}

/// Atomically compact active small Parquet files of a Delta table into a single Parquet file.
pub async fn compact_delta_table(
    table_id: &TableIdentifier,
    uri: &Url,
    storage_options: &HashMap<String, String>,
) -> Result<CompactionReport, SinkError> {
    let table = deltalake::open_table_with_storage_options(uri.clone(), storage_options.clone())
        .await
        .map_err(|e| SinkError::Storage(format!("open_table failed: {e}")))?;

    let version_before = table
        .version()
        .map(|v| i64::try_from(v).unwrap_or(i64::MAX))
        .unwrap_or(0);
    let snapshot = table
        .snapshot()
        .map_err(|e| SinkError::Storage(format!("snapshot failed: {e}")))?;

    let active_files: Vec<(String, deltalake::Path, i64)> = snapshot
        .log_data()
        .into_iter()
        .map(|view| {
            (
                view.path().to_string(),
                view.object_store_path(),
                view.size(),
            )
        })
        .collect();
    let files_before = active_files.len();
    if files_before <= 1 {
        return Ok(CompactionReport {
            table: table_id.full_name(),
            version_before,
            version_after: version_before,
            files_before,
            files_after: files_before,
            rows_compacted: 0,
        });
    }

    let store = table.object_store();
    let mut batches = Vec::new();
    let mut rows_compacted = 0usize;
    for (_, path, _) in &active_files {
        let get_res = store
            .get(path)
            .await
            .map_err(|e| SinkError::Storage(format!("object_store get {path}: {e}")))?;
        let bytes = get_res
            .bytes()
            .await
            .map_err(|e| SinkError::Storage(format!("object_store bytes {path}: {e}")))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .map_err(|e| SinkError::Storage(format!("parquet reader init: {e}")))?;
        let reader = builder
            .build()
            .map_err(|e| SinkError::Storage(format!("parquet reader build: {e}")))?;
        for batch_res in reader {
            let batch =
                batch_res.map_err(|e| SinkError::Storage(format!("parquet batch read: {e}")))?;
            if batch.num_rows() > 0 {
                rows_compacted += batch.num_rows();
                batches.push(batch);
            }
        }
    }

    let mut writer = RecordBatchWriter::for_table(&table)
        .map_err(|e| SinkError::Storage(format!("compaction writer init failed: {e}")))?;
    for batch in batches {
        writer
            .write(batch)
            .await
            .map_err(|e| SinkError::Storage(format!("compaction write failed: {e}")))?;
    }
    let added = writer
        .flush()
        .await
        .map_err(|e| SinkError::Storage(format!("compaction flush failed: {e}")))?;

    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let mut actions: Vec<Action> = Vec::with_capacity(added.len() + active_files.len());
    let files_after = added.len();
    for mut add in added {
        add.data_change = false;
        actions.push(Action::Add(add));
    }
    for (raw_path, _, size) in active_files {
        actions.push(Action::Remove(Remove {
            path: raw_path,
            data_change: false,
            deletion_timestamp: Some(now_ms),
            extended_file_metadata: Some(true),
            partition_values: Some(HashMap::new()),
            size: Some(size),
            ..Default::default()
        }));
    }

    let finalized = CommitBuilder::default()
        .with_actions(actions)
        .build(
            Some(snapshot.snapshot() as &dyn TableReference),
            table.log_store(),
            DeltaOperation::Optimize {
                target_size: 128 * 1024 * 1024,
                predicate: None,
            },
        )
        .await
        .map_err(|e| SinkError::Storage(format!("compaction commit failed: {e}")))?;

    let version_after = i64::try_from(finalized.version()).unwrap_or(i64::MAX);
    Ok(CompactionReport {
        table: table_id.full_name(),
        version_before,
        version_after,
        files_before,
        files_after,
        rows_compacted,
    })
}

/// Summary of a Delta `VACUUM` operation removing unreferenced stale Parquet files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VacuumReport {
    pub table: String,
    pub dry_run: bool,
    pub retention_hours: u64,
    pub files_deleted: Vec<String>,
}

/// Remove unreferenced Parquet files older than `retention_hours` from a Delta table.
pub async fn vacuum_delta_table(
    table_id: &TableIdentifier,
    uri: &Url,
    storage_options: &HashMap<String, String>,
    retention_hours: u64,
    dry_run: bool,
) -> Result<VacuumReport, SinkError> {
    let table = deltalake::open_table_with_storage_options(uri.clone(), storage_options.clone())
        .await
        .map_err(|e| SinkError::Storage(format!("open_table failed: {e}")))?;

    let retention = chrono::Duration::hours(i64::try_from(retention_hours).unwrap_or(i64::MAX));
    let (_updated, metrics) = table
        .vacuum()
        .with_retention_period(retention)
        .with_enforce_retention_duration(retention_hours >= 168)
        .with_dry_run(dry_run)
        .await
        .map_err(|e| SinkError::Storage(format!("vacuum failed: {e}")))?;

    Ok(VacuumReport {
        table: table_id.full_name(),
        dry_run: metrics.dry_run,
        retention_hours,
        files_deleted: metrics.files_deleted,
    })
}

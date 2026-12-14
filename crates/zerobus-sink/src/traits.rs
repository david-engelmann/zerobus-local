use arrow::array::RecordBatch;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use zerobus_proto::{TableIdentifier, TableSchema};

use crate::SinkError;

/// Durable commit acknowledgment returned once a batch has landed in ACID storage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitAck {
    pub table: TableIdentifier,
    pub rows_committed: usize,
    pub durable_offset: u64,
    pub delta_version: i64,
}

/// Snapshot metadata + sample rows returned by Delta inspection APIs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableInspection {
    pub table: String,
    pub version: i64,
    pub file_count: usize,
    pub columns: Vec<String>,
    pub rows: Vec<Value>,
}

/// Core table sink contract implemented by `DeltaTableSink` (and pluggable Iceberg/relay sinks).
#[async_trait]
pub trait TableSink: Send + Sync {
    async fn register_table(&self, schema: TableSchema) -> Result<(), SinkError>;
    async fn get_table_schema(&self, table: &TableIdentifier) -> Result<TableSchema, SinkError>;
    async fn list_tables(&self) -> Vec<TableIdentifier>;
    async fn table_location(&self, table: &TableIdentifier) -> Result<String, SinkError>;

    async fn ingest_json(
        &self,
        table: &TableIdentifier,
        rows: &[Value],
    ) -> Result<CommitAck, SinkError>;

    async fn ingest_arrow(
        &self,
        table: &TableIdentifier,
        batch: RecordBatch,
    ) -> Result<CommitAck, SinkError>;

    async fn ingest_proto(
        &self,
        table: &TableIdentifier,
        descriptor_bytes: Option<&[u8]>,
        records: &[Vec<u8>],
    ) -> Result<CommitAck, SinkError>;

    async fn ingest_avro(
        &self,
        table: &TableIdentifier,
        avro_schema_json: &str,
        records: &[Vec<u8>],
    ) -> Result<CommitAck, SinkError>;

    async fn drop_table(&self, table: &TableIdentifier) -> Result<(), SinkError>;

    async fn read_rows(
        &self,
        table: &TableIdentifier,
        limit: usize,
    ) -> Result<Vec<Value>, SinkError>;

    async fn inspect_table(
        &self,
        table: &TableIdentifier,
        limit: usize,
    ) -> Result<TableInspection, SinkError>;

    async fn flush_all(&self) -> Result<(), SinkError>;
    async fn shutdown(&self) -> Result<(), SinkError>;
}

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use zerobus_proto::{TableIdentifier, TableSchema};

use crate::traits::CommitAck;
use crate::SinkError;

/// Configuration for optional Apache Iceberg REST catalog targets.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcebergCatalogConfig {
    pub rest_uri: String,
    pub warehouse: String,
    #[serde(default)]
    pub bearer_token: Option<String>,
}

/// Trait enabling pluggable Apache Iceberg table commits alongside Delta Lake.
#[async_trait]
pub trait IcebergTableSink: Send + Sync {
    async fn ensure_iceberg_table(&self, schema: &TableSchema) -> Result<(), SinkError>;
    async fn commit_iceberg_json(
        &self,
        table: &TableIdentifier,
        rows: &[Value],
    ) -> Result<CommitAck, SinkError>;
}

/// Reference Iceberg REST catalog stub reserved for Iceberg backend implementations.
pub struct IcebergRestSinkStub {
    pub config: IcebergCatalogConfig,
}

impl IcebergRestSinkStub {
    pub fn new(config: IcebergCatalogConfig) -> Self {
        Self { config }
    }
}

#[async_trait]
impl IcebergTableSink for IcebergRestSinkStub {
    async fn ensure_iceberg_table(&self, schema: &TableSchema) -> Result<(), SinkError> {
        Err(SinkError::Storage(format!(
            "Iceberg REST catalog backend not enabled for {} at {}",
            schema.table.full_name(),
            self.config.rest_uri
        )))
    }

    async fn commit_iceberg_json(
        &self,
        table: &TableIdentifier,
        _rows: &[Value],
    ) -> Result<CommitAck, SinkError> {
        Err(SinkError::Storage(format!(
            "Iceberg REST commit not enabled for {}",
            table.full_name()
        )))
    }
}

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use zerobus_proto::TableIdentifier;

use crate::traits::TableSink;
use crate::SinkError;

/// Store-and-forward edge relay trait for buffering batches offline and draining when upstream recovers.
#[async_trait]
pub trait EdgeRelaySink: Send + Sync {
    async fn spool_json(&self, table: &TableIdentifier, rows: &[Value]) -> Result<u64, SinkError>;
    async fn drain_to(&self, target: &dyn TableSink) -> Result<usize, SinkError>;
}

#[derive(Debug, Serialize, Deserialize)]
struct SpooledBatch {
    table: String,
    rows: Vec<Value>,
}

/// Durable local-disk NDJSON/JSON batch queue implementing [`EdgeRelaySink`].
pub struct FileEdgeRelay {
    spool_dir: PathBuf,
    seq: AtomicU64,
}

impl FileEdgeRelay {
    pub fn new(spool_dir: impl AsRef<Path>) -> Result<Self, SinkError> {
        let dir = spool_dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)
            .map_err(|e| SinkError::Storage(format!("failed creating spool dir: {e}")))?;
        Ok(Self {
            spool_dir: dir,
            seq: AtomicU64::new(1),
        })
    }
}

#[async_trait]
impl EdgeRelaySink for FileEdgeRelay {
    async fn spool_json(&self, table: &TableIdentifier, rows: &[Value]) -> Result<u64, SinkError> {
        let seq = self.seq.fetch_add(1, Ordering::SeqCst);
        let file = self.spool_dir.join(format!("{seq:020}.json"));
        let payload = SpooledBatch {
            table: table.full_name(),
            rows: rows.to_vec(),
        };
        let bytes = serde_json::to_vec(&payload)
            .map_err(|e| SinkError::Storage(format!("relay serialize failed: {e}")))?;
        tokio::fs::write(&file, bytes)
            .await
            .map_err(|e| SinkError::Storage(format!("relay write failed: {e}")))?;
        Ok(seq)
    }

    async fn drain_to(&self, target: &dyn TableSink) -> Result<usize, SinkError> {
        let mut entries: Vec<PathBuf> = std::fs::read_dir(&self.spool_dir)
            .map_err(|e| SinkError::Storage(format!("relay read_dir failed: {e}")))?
            .filter_map(|res| res.ok().map(|e| e.path()))
            .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("json"))
            .collect();
        entries.sort();

        let mut total_rows = 0usize;
        for path in entries {
            let bytes = tokio::fs::read(&path)
                .await
                .map_err(|e| SinkError::Storage(format!("relay read failed: {e}")))?;
            let batch: SpooledBatch = serde_json::from_slice(&bytes)
                .map_err(|e| SinkError::Storage(format!("relay decode failed: {e}")))?;
            let table = TableIdentifier::parse(&batch.table)?;
            let ack = target.ingest_json(&table, &batch.rows).await?;
            total_rows += ack.rows_committed;
            tokio::fs::remove_file(&path)
                .await
                .map_err(|e| SinkError::Storage(format!("relay cleanup failed: {e}")))?;
        }
        Ok(total_rows)
    }
}

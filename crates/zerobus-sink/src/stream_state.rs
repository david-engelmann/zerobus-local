use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::SinkError;

/// Persistent state for a resumable `PersistentStream` session.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PersistentStreamRecord {
    pub stream_id: String,
    pub table_name: String,
    pub record_type: i32,
    #[serde(default)]
    pub descriptor_proto: Option<Vec<u8>>,
    #[serde(default)]
    pub avro_schema_json: Option<String>,
    #[serde(default)]
    pub last_committed_offset: Option<i64>,
    #[serde(default)]
    pub retired: bool,
}

/// Parameters for creating a new durable `PersistentStream` session.
#[derive(Debug, Clone)]
pub struct NewPersistentStream {
    pub table_name: String,
    pub record_type: i32,
    pub descriptor_proto: Option<Vec<u8>>,
    pub avro_schema_json: Option<String>,
}

/// Crash-safe store for `PersistentStream` watermarks and retirement state.
///
/// For local storage paths (`file://` or directory path), each stream record is
/// persisted atomically via temp-file + `sync_all()` + rename under
/// `<storage_root>/_zerobus_streams/`. For remote object-store roots (`s3://`),
/// state is maintained in memory.
pub struct PersistentStreamStore {
    dir: Option<PathBuf>,
    records: RwLock<HashMap<String, PersistentStreamRecord>>,
}

impl PersistentStreamStore {
    /// Open or initialize a `PersistentStreamStore` rooted alongside `storage_root`.
    pub fn open(storage_root: &str) -> Result<Self, SinkError> {
        let dir = resolve_stream_dir(storage_root)?;
        let mut loaded = HashMap::new();
        if let Some(ref d) = dir {
            std::fs::create_dir_all(d)
                .map_err(|e| SinkError::Storage(format!("create stream state dir: {e}")))?;
            let entries = std::fs::read_dir(d)
                .map_err(|e| SinkError::Storage(format!("read stream state dir: {e}")))?;
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().and_then(|s| s.to_str()) != Some("json") {
                    continue;
                }
                let raw = std::fs::read(&path).map_err(|e| {
                    SinkError::Storage(format!("read stream state {}: {e}", path.display()))
                })?;
                let rec: PersistentStreamRecord = serde_json::from_slice(&raw).map_err(|e| {
                    SinkError::Storage(format!("decode stream state {}: {e}", path.display()))
                })?;
                loaded.insert(rec.stream_id.clone(), rec);
            }
        }
        Ok(Self {
            dir,
            records: RwLock::new(loaded),
        })
    }

    /// Create and durably persist a new persistent stream.
    pub async fn create_stream(
        &self,
        params: NewPersistentStream,
    ) -> Result<PersistentStreamRecord, SinkError> {
        let stream_id = Uuid::new_v4().to_string();
        let rec = PersistentStreamRecord {
            stream_id: stream_id.clone(),
            table_name: params.table_name,
            record_type: params.record_type,
            descriptor_proto: params.descriptor_proto,
            avro_schema_json: params.avro_schema_json,
            last_committed_offset: None,
            retired: false,
        };
        let mut guard = self.records.write().await;
        self.persist_record(&rec)?;
        guard.insert(stream_id, rec.clone());
        Ok(rec)
    }

    /// Look up an existing stream by `stream_id`.
    pub async fn get_stream(&self, stream_id: &str) -> Option<PersistentStreamRecord> {
        let guard = self.records.read().await;
        guard.get(stream_id).cloned()
    }

    /// Atomically advance `last_committed_offset` after a durable Delta commit.
    pub async fn commit_offset(
        &self,
        stream_id: &str,
        offset_id: i64,
    ) -> Result<PersistentStreamRecord, SinkError> {
        let mut guard = self.records.write().await;
        let rec = guard.get_mut(stream_id).ok_or_else(|| {
            SinkError::InvalidPayload(format!("persistent stream '{stream_id}' not found"))
        })?;
        let next_offset = rec
            .last_committed_offset
            .map(|prev| prev.max(offset_id))
            .unwrap_or(offset_id);
        rec.last_committed_offset = Some(next_offset);
        let cloned = rec.clone();
        self.persist_record(&cloned)?;
        Ok(cloned)
    }

    /// Idempotently retire an existing persistent stream.
    ///
    /// Returns `Ok(true)` if the stream exists (verifying `table_name` if supplied)
    /// and `Ok(false)` if `stream_id` does not exist.
    pub async fn retire_stream(
        &self,
        stream_id: &str,
        table_name: Option<&str>,
    ) -> Result<bool, SinkError> {
        let mut guard = self.records.write().await;
        let Some(rec) = guard.get_mut(stream_id) else {
            return Ok(false);
        };
        if let Some(expected_table) = table_name {
            if rec.table_name != expected_table {
                return Err(SinkError::InvalidPayload(format!(
                    "stream '{stream_id}' belongs to table '{}', not '{expected_table}'",
                    rec.table_name
                )));
            }
        }
        if !rec.retired {
            rec.retired = true;
            let cloned = rec.clone();
            self.persist_record(&cloned)?;
        }
        Ok(true)
    }

    fn persist_record(&self, rec: &PersistentStreamRecord) -> Result<(), SinkError> {
        let Some(ref dir) = self.dir else {
            return Ok(());
        };
        let bytes = serde_json::to_vec_pretty(rec)
            .map_err(|e| SinkError::Storage(format!("serialize stream state: {e}")))?;
        let safe_id = rec
            .stream_id
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect::<String>();
        let final_path = dir.join(format!("{safe_id}.json"));
        let tmp_path = dir.join(format!("{safe_id}.json.tmp"));
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_path)
            .map_err(|e| {
                SinkError::Storage(format!(
                    "open temp stream state {}: {e}",
                    tmp_path.display()
                ))
            })?;
        file.write_all(&bytes).map_err(|e| {
            SinkError::Storage(format!(
                "write temp stream state {}: {e}",
                tmp_path.display()
            ))
        })?;
        file.sync_all().map_err(|e| {
            SinkError::Storage(format!(
                "sync temp stream state {}: {e}",
                tmp_path.display()
            ))
        })?;
        drop(file);
        std::fs::rename(&tmp_path, &final_path).map_err(|e| {
            SinkError::Storage(format!("commit stream state {}: {e}", final_path.display()))
        })?;
        Ok(())
    }
}

fn resolve_stream_dir(storage_root: &str) -> Result<Option<PathBuf>, SinkError> {
    if storage_root.starts_with("s3://") || storage_root.starts_with("s3a://") {
        return Ok(None);
    }
    let root_path = if storage_root.starts_with("file://") {
        let url = url::Url::parse(storage_root)
            .map_err(|e| SinkError::Storage(format!("invalid file URI {storage_root}: {e}")))?;
        url.to_file_path().map_err(|()| {
            SinkError::Storage(format!("invalid local storage URI: {storage_root}"))
        })?
    } else {
        let p = Path::new(storage_root);
        if p.is_absolute() {
            p.to_path_buf()
        } else {
            std::env::current_dir()
                .map_err(|e| SinkError::Storage(e.to_string()))?
                .join(p)
        }
    };
    Ok(Some(root_path.join("_zerobus_streams")))
}

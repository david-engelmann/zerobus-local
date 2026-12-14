use serde::{Deserialize, Serialize};

/// Metadata carried in `FlightDescriptor.cmd` (JSON) when not encoded in `FlightDescriptor.path`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlightIngestMetadata {
    pub table_name: String,
    #[serde(default)]
    pub stream_id: Option<String>,
    #[serde(default)]
    pub lane_id: Option<u32>,
}

/// Ack payload returned inside Arrow Flight `PutResult.app_metadata`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlightIngestAck {
    pub table_name: String,
    pub rows_committed: usize,
    pub durable_offset: u64,
    pub delta_version: i64,
    #[serde(default)]
    pub lane_id: Option<u32>,
}

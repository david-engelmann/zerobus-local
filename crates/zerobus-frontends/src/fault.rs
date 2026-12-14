use std::sync::{Arc, RwLock};

use thiserror::Error;

/// Deterministic fault-injection modes configurable via `zerobusd serve --fault ...` or `/api/2.1/zerobus/fault`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultMode {
    None,
    SchemaReject,
    DropStream,
    DelayAckMs(u64),
    CloseStreamMs(u64),
}

impl FaultMode {
    /// Parse CLI/API fault strings (`none`, `schema-reject`, `drop-stream`, `delay-ack:<N>ms`, `close-stream:<N>ms`).
    pub fn parse(raw: &str) -> Result<Self, FaultParseError> {
        let s = raw.trim().to_ascii_lowercase();
        if s.is_empty() || s == "none" {
            return Ok(Self::None);
        }
        if s == "schema-reject" {
            return Ok(Self::SchemaReject);
        }
        if s == "drop-stream" {
            return Ok(Self::DropStream);
        }
        if s == "close-stream" {
            return Ok(Self::CloseStreamMs(5000));
        }
        if let Some(rest) = s.strip_prefix("delay-ack:") {
            let ms_str = rest.strip_suffix("ms").unwrap_or(rest);
            let ms: u64 = ms_str
                .parse()
                .map_err(|_| FaultParseError(raw.to_string()))?;
            return Ok(Self::DelayAckMs(ms));
        }
        if let Some(rest) = s.strip_prefix("close-stream:") {
            let ms_str = rest.strip_suffix("ms").unwrap_or(rest);
            let ms: u64 = ms_str
                .parse()
                .map_err(|_| FaultParseError(raw.to_string()))?;
            return Ok(Self::CloseStreamMs(ms));
        }
        Err(FaultParseError(raw.to_string()))
    }

    /// Canonical string representation of the active fault mode.
    pub fn as_str(&self) -> String {
        match self {
            Self::None => "none".to_string(),
            Self::SchemaReject => "schema-reject".to_string(),
            Self::DropStream => "drop-stream".to_string(),
            Self::DelayAckMs(ms) => format!("delay-ack:{ms}ms"),
            Self::CloseStreamMs(ms) => format!("close-stream:{ms}ms"),
        }
    }
}

#[derive(Debug, Error)]
#[error(
    "invalid fault specification '{0}', expected none | schema-reject | drop-stream | delay-ack:<N>ms | close-stream:<N>ms"
)]
pub struct FaultParseError(pub String);

/// Thread-safe runtime fault controller shared across all protocol frontends.
#[derive(Debug, Clone)]
pub struct FaultController {
    mode: Arc<RwLock<FaultMode>>,
}

impl Default for FaultController {
    fn default() -> Self {
        Self::new(FaultMode::None)
    }
}

impl FaultController {
    pub fn new(initial: FaultMode) -> Self {
        Self {
            mode: Arc::new(RwLock::new(initial)),
        }
    }

    pub fn get(&self) -> FaultMode {
        self.mode.read().map(|g| *g).unwrap_or(FaultMode::None)
    }

    pub fn set(&self, mode: FaultMode) {
        if let Ok(mut guard) = self.mode.write() {
            *guard = mode;
        }
    }
}

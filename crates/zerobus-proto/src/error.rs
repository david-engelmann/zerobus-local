use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use tonic::{Code, Status};
use tonic_types::{ErrorDetails, StatusExt};

pub const ZEROBUS_ERROR_DOMAIN: &str = "zerobus.databricks.com";
pub const SCHEMA_VALIDATION_REASON: &str = "SCHEMA_VALIDATION_FAILED";

/// Three-level Unity Catalog table identifier (`catalog.schema.table`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TableIdentifier {
    pub catalog: String,
    pub schema: String,
    pub table: String,
}

impl TableIdentifier {
    /// Parse a dotted three-level identifier such as `main.telemetry.events`.
    pub fn parse(full_name: &str) -> Result<Self, ProtoError> {
        let trimmed = full_name.trim().trim_matches('`');
        let parts: Vec<&str> = trimmed.split('.').collect();
        if parts.len() != 3 || parts.iter().any(|p| p.trim().is_empty()) {
            return Err(ProtoError::InvalidTableName(full_name.to_string()));
        }
        Ok(Self {
            catalog: parts[0].trim_matches('`').to_string(),
            schema: parts[1].trim_matches('`').to_string(),
            table: parts[2].trim_matches('`').to_string(),
        })
    }

    pub fn full_name(&self) -> String {
        format!("{}.{}.{}", self.catalog, self.schema, self.table)
    }
}

/// Machine-readable schema validation causes returned by Zerobus on rejection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "cause",
    content = "details",
    rename_all = "SCREAMING_SNAKE_CASE"
)]
pub enum SchemaValidationCause {
    FieldNotInTable {
        column: String,
    },
    MissingRequiredColumn {
        column: String,
    },
    TypeIncompatible {
        column: String,
        expected: String,
        actual: String,
    },
    NullConstraintViolation {
        column: String,
    },
    FieldOutOfOrder {
        column: String,
        expected_index: usize,
        actual_index: usize,
    },
    FieldCountMismatch {
        expected: usize,
        actual: usize,
    },
    Unknown(String),
}

impl SchemaValidationCause {
    pub fn kind_token(&self) -> &'static str {
        match self {
            Self::FieldNotInTable { .. } => "FIELD_NOT_IN_TABLE",
            Self::MissingRequiredColumn { .. } => "MISSING_REQUIRED_COLUMN",
            Self::TypeIncompatible { .. } => "TYPE_INCOMPATIBLE",
            Self::NullConstraintViolation { .. } => "NULL_CONSTRAINT_VIOLATION",
            Self::FieldOutOfOrder { .. } => "FIELD_OUT_OF_ORDER",
            Self::FieldCountMismatch { .. } => "FIELD_COUNT_MISMATCH",
            Self::Unknown(_) => "UNKNOWN",
        }
    }

    /// Encode this cause into a `tonic::Status` carrying `google.rpc.ErrorInfo` metadata.
    pub fn to_grpc_status(&self) -> Status {
        let mut metadata = HashMap::new();
        metadata.insert("cause".to_string(), self.kind_token().to_string());
        match self {
            Self::FieldNotInTable { column }
            | Self::MissingRequiredColumn { column }
            | Self::NullConstraintViolation { column } => {
                metadata.insert("column".to_string(), column.clone());
            }
            Self::TypeIncompatible {
                column,
                expected,
                actual,
            } => {
                metadata.insert("column".to_string(), column.clone());
                metadata.insert("expected".to_string(), expected.clone());
                metadata.insert("actual".to_string(), actual.clone());
            }
            Self::FieldOutOfOrder {
                column,
                expected_index,
                actual_index,
            } => {
                metadata.insert("column".to_string(), column.clone());
                metadata.insert("expected_index".to_string(), expected_index.to_string());
                metadata.insert("actual_index".to_string(), actual_index.to_string());
            }
            Self::FieldCountMismatch { expected, actual } => {
                metadata.insert("expected".to_string(), expected.to_string());
                metadata.insert("actual".to_string(), actual.to_string());
            }
            Self::Unknown(detail) => {
                metadata.insert("detail".to_string(), detail.clone());
            }
        }

        let mut details = ErrorDetails::new();
        details.set_error_info(SCHEMA_VALIDATION_REASON, ZEROBUS_ERROR_DOMAIN, metadata);
        Status::with_error_details(
            Code::InvalidArgument,
            format!("schema validation failed: {self:?}"),
            details,
        )
    }

    /// Extract a typed `SchemaValidationCause` from a gRPC `Status` if `ErrorInfo` is present.
    pub fn from_grpc_status(status: &Status) -> Option<Self> {
        let details = status.get_error_details();
        let info = details.error_info()?;
        if info.reason != SCHEMA_VALIDATION_REASON {
            return None;
        }
        let meta = &info.metadata;
        let cause = meta.get("cause").map(String::as_str).unwrap_or("UNKNOWN");
        Some(match cause {
            "FIELD_NOT_IN_TABLE" => Self::FieldNotInTable {
                column: meta.get("column").cloned().unwrap_or_default(),
            },
            "MISSING_REQUIRED_COLUMN" => Self::MissingRequiredColumn {
                column: meta.get("column").cloned().unwrap_or_default(),
            },
            "NULL_CONSTRAINT_VIOLATION" => Self::NullConstraintViolation {
                column: meta.get("column").cloned().unwrap_or_default(),
            },
            "TYPE_INCOMPATIBLE" => Self::TypeIncompatible {
                column: meta.get("column").cloned().unwrap_or_default(),
                expected: meta.get("expected").cloned().unwrap_or_default(),
                actual: meta.get("actual").cloned().unwrap_or_default(),
            },
            "FIELD_OUT_OF_ORDER" => Self::FieldOutOfOrder {
                column: meta.get("column").cloned().unwrap_or_default(),
                expected_index: meta
                    .get("expected_index")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or_default(),
                actual_index: meta
                    .get("actual_index")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or_default(),
            },
            "FIELD_COUNT_MISMATCH" => Self::FieldCountMismatch {
                expected: meta
                    .get("expected")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or_default(),
                actual: meta
                    .get("actual")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or_default(),
            },
            other => Self::Unknown(
                meta.get("detail")
                    .cloned()
                    .unwrap_or_else(|| other.to_string()),
            ),
        })
    }
}

/// Errors produced by `zerobus-proto` parsing and schema conversion helpers.
#[derive(Debug, Error)]
pub enum ProtoError {
    #[error("invalid three-level table name '{0}', expected catalog.schema.table")]
    InvalidTableName(String),
    #[error("schema validation failed: {0:?}")]
    SchemaValidation(SchemaValidationCause),
    #[error("invalid DDL or schema definition: {0}")]
    InvalidSchema(String),
    #[error("unsupported column type '{0}'")]
    UnsupportedType(String),
}

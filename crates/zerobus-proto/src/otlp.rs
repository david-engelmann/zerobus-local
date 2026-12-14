use crate::error::TableIdentifier;
use crate::schema::{ColumnSchema, ColumnType, TableSchema};

/// Returns the canonical Databricks Unified Trace Table Delta schema for OTLP span ingestion.
///
/// Columns: `trace_id`, `span_id`, `parent_span_id`, `name`, `start_time`, `end_time`,
/// `status`, `attributes`, `events`, `resource`.
pub fn otlp_unified_trace_schema(table: TableIdentifier) -> TableSchema {
    TableSchema {
        table,
        columns: vec![
            ColumnSchema {
                name: "trace_id".into(),
                col_type: ColumnType::String,
                nullable: false,
            },
            ColumnSchema {
                name: "span_id".into(),
                col_type: ColumnType::String,
                nullable: false,
            },
            ColumnSchema {
                name: "parent_span_id".into(),
                col_type: ColumnType::String,
                nullable: true,
            },
            ColumnSchema {
                name: "name".into(),
                col_type: ColumnType::String,
                nullable: false,
            },
            ColumnSchema {
                name: "start_time".into(),
                col_type: ColumnType::Timestamp,
                nullable: false,
            },
            ColumnSchema {
                name: "end_time".into(),
                col_type: ColumnType::Timestamp,
                nullable: false,
            },
            ColumnSchema {
                name: "status".into(),
                col_type: ColumnType::String,
                nullable: false,
            },
            ColumnSchema {
                name: "attributes".into(),
                col_type: ColumnType::Json,
                nullable: false,
            },
            ColumnSchema {
                name: "events".into(),
                col_type: ColumnType::Json,
                nullable: false,
            },
            ColumnSchema {
                name: "resource".into(),
                col_type: ColumnType::Json,
                nullable: false,
            },
        ],
    }
}

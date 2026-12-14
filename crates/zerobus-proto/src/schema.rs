use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema as ArrowSchema, TimeUnit};
use prost_types::field_descriptor_proto::{Label, Type as ProtoFieldType};
use prost_types::{DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet};
use serde::{Deserialize, Serialize};

use crate::error::{ProtoError, TableIdentifier};

/// Supported Unity Catalog / Delta column types mapped across SQL DDL, Arrow, and Protobuf.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ColumnType {
    String,
    Int,
    BigInt,
    Float,
    Double,
    Boolean,
    Timestamp,
    Date,
    Binary,
    Json,
}

impl ColumnType {
    /// Parse a SQL or Unity Catalog type name (case-insensitive).
    pub fn parse(raw: &str) -> Result<Self, ProtoError> {
        let normalized = raw.trim().to_ascii_uppercase();
        let base = normalized.split('(').next().unwrap_or(&normalized).trim();
        match base {
            "STRING" | "VARCHAR" | "CHAR" | "TEXT" | "UTF8" => Ok(Self::String),
            "INT" | "INTEGER" | "INT32" => Ok(Self::Int),
            "BIGINT" | "LONG" | "INT64" => Ok(Self::BigInt),
            "FLOAT" | "FLOAT32" => Ok(Self::Float),
            "DOUBLE" | "FLOAT64" => Ok(Self::Double),
            "BOOLEAN" | "BOOL" => Ok(Self::Boolean),
            "TIMESTAMP" | "TIMESTAMP_NTZ" => Ok(Self::Timestamp),
            "DATE" => Ok(Self::Date),
            "BINARY" | "BYTES" => Ok(Self::Binary),
            "JSON" | "VARIANT" => Ok(Self::Json),
            _ => Err(ProtoError::UnsupportedType(raw.to_string())),
        }
    }

    pub fn sql_name(self) -> &'static str {
        match self {
            Self::String => "STRING",
            Self::Int => "INT",
            Self::BigInt => "BIGINT",
            Self::Float => "FLOAT",
            Self::Double => "DOUBLE",
            Self::Boolean => "BOOLEAN",
            Self::Timestamp => "TIMESTAMP",
            Self::Date => "DATE",
            Self::Binary => "BINARY",
            Self::Json => "STRING",
        }
    }

    pub fn to_arrow(self) -> DataType {
        match self {
            Self::String | Self::Json => DataType::Utf8,
            Self::Int => DataType::Int32,
            Self::BigInt => DataType::Int64,
            Self::Float => DataType::Float32,
            Self::Double => DataType::Float64,
            Self::Boolean => DataType::Boolean,
            Self::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            Self::Date => DataType::Date32,
            Self::Binary => DataType::Binary,
        }
    }

    pub fn from_arrow(dt: &DataType) -> Result<Self, ProtoError> {
        match dt {
            DataType::Utf8 | DataType::LargeUtf8 => Ok(Self::String),
            DataType::Int32 | DataType::Int16 | DataType::Int8 => Ok(Self::Int),
            DataType::Int64 | DataType::UInt32 | DataType::UInt64 => Ok(Self::BigInt),
            DataType::Float32 => Ok(Self::Float),
            DataType::Float64 => Ok(Self::Double),
            DataType::Boolean => Ok(Self::Boolean),
            DataType::Timestamp(_, _) => Ok(Self::Timestamp),
            DataType::Date32 | DataType::Date64 => Ok(Self::Date),
            DataType::Binary | DataType::LargeBinary => Ok(Self::Binary),
            other => Err(ProtoError::UnsupportedType(format!("{other:?}"))),
        }
    }

    pub fn proto2_type_name(self) -> &'static str {
        match self {
            Self::String | Self::Json | Self::Date => "string",
            Self::Int => "int32",
            Self::BigInt | Self::Timestamp => "int64",
            Self::Float => "float",
            Self::Double => "double",
            Self::Boolean => "bool",
            Self::Binary => "bytes",
        }
    }

    pub fn rust_type_name(self) -> &'static str {
        match self {
            Self::String | Self::Json | Self::Date => "String",
            Self::Int => "i32",
            Self::BigInt | Self::Timestamp => "i64",
            Self::Float => "f32",
            Self::Double => "f64",
            Self::Boolean => "bool",
            Self::Binary => "Vec<u8>",
        }
    }

    pub fn proto_field_type(self) -> ProtoFieldType {
        match self {
            Self::String | Self::Json | Self::Date => ProtoFieldType::String,
            Self::Int => ProtoFieldType::Int32,
            Self::BigInt | Self::Timestamp => ProtoFieldType::Int64,
            Self::Float => ProtoFieldType::Float,
            Self::Double => ProtoFieldType::Double,
            Self::Boolean => ProtoFieldType::Bool,
            Self::Binary => ProtoFieldType::Bytes,
        }
    }
}

/// Column definition inside a [`TableSchema`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnSchema {
    pub name: String,
    pub col_type: ColumnType,
    pub nullable: bool,
}

/// Canonical table schema shared across frontends, Delta sink, UC metadata, and codegen.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSchema {
    pub table: TableIdentifier,
    pub columns: Vec<ColumnSchema>,
}

impl TableSchema {
    /// Convert to an Arrow `Schema`.
    pub fn to_arrow_schema(&self) -> ArrowSchema {
        let fields: Vec<Field> = self
            .columns
            .iter()
            .map(|c| Field::new(&c.name, c.col_type.to_arrow(), c.nullable))
            .collect();
        ArrowSchema::new(fields)
    }

    /// Parse a SQL `CREATE TABLE` DDL statement into a [`TableSchema`].
    pub fn from_sql_ddl(
        ddl: &str,
        override_table: Option<&TableIdentifier>,
    ) -> Result<Self, ProtoError> {
        let cleaned = strip_sql_comments(ddl);
        let open_paren = cleaned
            .find('(')
            .ok_or_else(|| ProtoError::InvalidSchema("missing '(' in CREATE TABLE".into()))?;
        let close_paren = find_matching_paren(&cleaned, open_paren)
            .ok_or_else(|| ProtoError::InvalidSchema("unclosed '(' in CREATE TABLE".into()))?;

        let header = cleaned[..open_paren].trim();
        let table = if let Some(tbl) = override_table {
            tbl.clone()
        } else {
            let token = header
                .split_whitespace()
                .last()
                .ok_or_else(|| ProtoError::InvalidSchema("missing table name in DDL".into()))?;
            TableIdentifier::parse(token)?
        };

        let body = &cleaned[open_paren + 1..close_paren];
        let mut columns = Vec::new();
        for raw_col in split_top_level_commas(body) {
            let line = raw_col.trim();
            if line.is_empty() {
                continue;
            }
            let upper = line.to_ascii_uppercase();
            if upper.starts_with("CONSTRAINT ")
                || upper.starts_with("PRIMARY KEY")
                || upper.starts_with("PARTITIONED ")
            {
                continue;
            }
            let mut tokens = line.split_whitespace();
            let raw_name = tokens
                .next()
                .ok_or_else(|| ProtoError::InvalidSchema(format!("empty column spec: {line}")))?;
            let name = raw_name.trim_matches('`').trim_matches('"').to_string();
            let raw_type = tokens
                .next()
                .ok_or_else(|| ProtoError::InvalidSchema(format!("missing type for '{name}'")))?;
            let col_type = ColumnType::parse(raw_type)?;
            let rest: String = tokens.collect::<Vec<_>>().join(" ").to_ascii_uppercase();
            let nullable = !rest.contains("NOT NULL");
            columns.push(ColumnSchema {
                name,
                col_type,
                nullable,
            });
        }

        if columns.is_empty() {
            return Err(ProtoError::InvalidSchema(
                "DDL did not define any columns".into(),
            ));
        }

        Ok(Self { table, columns })
    }

    /// Parse a JSON schema definition (`{"columns": [{"name": ..., "type": ..., "nullable": ...}]}`
    /// or UC table JSON).
    pub fn from_json_schema(
        value: &serde_json::Value,
        override_table: Option<&TableIdentifier>,
    ) -> Result<Self, ProtoError> {
        if value.get("full_name").is_some() || value.get("catalog_name").is_some() {
            let mut parsed = crate::uc::ProtoSchema::from_uc_json(value)?;
            if let Some(tbl) = override_table {
                parsed.table = tbl.clone();
            }
            return Ok(parsed);
        }

        let table = if let Some(tbl) = override_table {
            tbl.clone()
        } else if let Some(name) = value.get("table").and_then(|v| v.as_str()) {
            TableIdentifier::parse(name)?
        } else {
            return Err(ProtoError::InvalidSchema(
                "missing table identifier in JSON schema".into(),
            ));
        };

        let cols_val = value
            .get("columns")
            .and_then(|v| v.as_array())
            .ok_or_else(|| ProtoError::InvalidSchema("missing 'columns' array".into()))?;

        let mut columns = Vec::with_capacity(cols_val.len());
        for c in cols_val {
            let name = c
                .get("name")
                .and_then(|v| v.as_str())
                .ok_or_else(|| ProtoError::InvalidSchema("column missing 'name'".into()))?
                .to_string();
            let ty_str = c
                .get("type")
                .or_else(|| c.get("type_name"))
                .and_then(|v| v.as_str())
                .ok_or_else(|| {
                    ProtoError::InvalidSchema(format!("column '{name}' missing 'type'"))
                })?;
            let col_type = ColumnType::parse(ty_str)?;
            let nullable = c.get("nullable").and_then(|v| v.as_bool()).unwrap_or(true);
            columns.push(ColumnSchema {
                name,
                col_type,
                nullable,
            });
        }

        if columns.is_empty() {
            return Err(ProtoError::InvalidSchema(
                "JSON schema did not define any columns".into(),
            ));
        }

        Ok(Self { table, columns })
    }

    /// Generate a proto2 `.proto` schema string compatible with Databricks Zerobus Protobuf ingest.
    pub fn to_proto2_source(&self) -> String {
        let msg_name = to_pascal_case(&self.table.table);
        let package = format!(
            "zerobus.{}.{}",
            sanitize_ident(&self.table.catalog),
            sanitize_ident(&self.table.schema)
        );
        let mut out =
            format!("syntax = \"proto2\";\n\npackage {package};\n\nmessage {msg_name} {{\n");
        for (idx, col) in self.columns.iter().enumerate() {
            let label = if col.nullable { "optional" } else { "required" };
            let tag = idx + 1;
            out.push_str(&format!(
                "  {label} {} {} = {tag};\n",
                col.col_type.proto2_type_name(),
                col.name
            ));
        }
        out.push_str("}\n");
        out
    }

    /// Generate a `prost_types::FileDescriptorSet` offline without invoking `protoc`.
    pub fn to_proto_file_descriptor_set(&self) -> FileDescriptorSet {
        let msg_name = to_pascal_case(&self.table.table);
        let package = format!(
            "zerobus.{}.{}",
            sanitize_ident(&self.table.catalog),
            sanitize_ident(&self.table.schema)
        );
        let fields: Vec<FieldDescriptorProto> = self
            .columns
            .iter()
            .enumerate()
            .map(|(idx, col)| FieldDescriptorProto {
                name: Some(col.name.clone()),
                number: Some((idx + 1) as i32),
                label: Some(if col.nullable {
                    Label::Optional as i32
                } else {
                    Label::Required as i32
                }),
                r#type: Some(col.col_type.proto_field_type() as i32),
                json_name: Some(col.name.clone()),
                ..Default::default()
            })
            .collect();

        let message = DescriptorProto {
            name: Some(msg_name),
            field: fields,
            ..Default::default()
        };

        let file = FileDescriptorProto {
            name: Some(format!("{}.proto", sanitize_ident(&self.table.table))),
            package: Some(package),
            syntax: Some("proto2".to_string()),
            message_type: vec![message],
            ..Default::default()
        };

        FileDescriptorSet { file: vec![file] }
    }
}

pub fn to_pascal_case(raw: &str) -> String {
    raw.split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|part| !part.is_empty())
        .map(|part| {
            let mut chars = part.chars();
            match chars.next() {
                Some(first) => {
                    let mut s = String::new();
                    s.push(first.to_ascii_uppercase());
                    s.push_str(&chars.as_str().to_ascii_lowercase());
                    s
                }
                None => String::new(),
            }
        })
        .collect()
}

fn sanitize_ident(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect()
}

fn strip_sql_comments(ddl: &str) -> String {
    ddl.lines()
        .map(|line| match line.find("--") {
            Some(idx) => &line[..idx],
            None => line,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn find_matching_paren(s: &str, open_idx: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (offset, ch) in s[open_idx..].char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(open_idx + offset);
                }
            }
            _ => {}
        }
    }
    None
}

fn split_top_level_commas(s: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;
    for (idx, ch) in s.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                parts.push(&s[start..idx]);
                start = idx + 1;
            }
            _ => {}
        }
    }
    parts.push(&s[start..]);
    parts
}

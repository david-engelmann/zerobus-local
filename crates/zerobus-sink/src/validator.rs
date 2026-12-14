use std::collections::{HashMap, HashSet};
use std::io::Cursor;
use std::sync::Arc;

use apache_avro::{
    reader::datum::GenericDatumReader, types::Value as AvroValue, Schema as AvroSchema,
};
use arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Float32Array, Float64Array,
    Int32Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, TimeUnit};
use base64::Engine;
use chrono::{DateTime, NaiveDate, NaiveDateTime};
use prost::Message;
use prost_types::FileDescriptorSet;
use serde_json::{Map, Value};
use zerobus_proto::{ColumnType, ProtoError, SchemaValidationCause, TableSchema};

use crate::SinkError;

/// Strictly validate JSON objects against `schema` and convert to an Arrow `RecordBatch`.
pub fn validate_and_convert_json_batch(
    schema: &TableSchema,
    rows: &[Value],
) -> Result<RecordBatch, SinkError> {
    let arrow_schema = Arc::new(schema.to_arrow_schema());
    if rows.is_empty() {
        return Ok(RecordBatch::new_empty(arrow_schema));
    }

    let known_columns: HashSet<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();

    // First pass: check unknown fields, missing required fields, and null violations.
    for row in rows {
        let obj = row.as_object().ok_or_else(|| {
            SinkError::InvalidPayload("expected JSON object for record".to_string())
        })?;
        for key in obj.keys() {
            if !known_columns.contains(key.as_str()) {
                return Err(
                    ProtoError::SchemaValidation(SchemaValidationCause::FieldNotInTable {
                        column: key.clone(),
                    })
                    .into(),
                );
            }
        }
        for col in &schema.columns {
            match obj.get(&col.name) {
                None if !col.nullable => {
                    return Err(ProtoError::SchemaValidation(
                        SchemaValidationCause::MissingRequiredColumn {
                            column: col.name.clone(),
                        },
                    )
                    .into());
                }
                Some(Value::Null) if !col.nullable => {
                    return Err(ProtoError::SchemaValidation(
                        SchemaValidationCause::NullConstraintViolation {
                            column: col.name.clone(),
                        },
                    )
                    .into());
                }
                _ => {}
            }
        }
    }

    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(schema.columns.len());
    for col in &schema.columns {
        let col_values: Vec<Option<&Value>> = rows
            .iter()
            .map(|r| r.as_object().and_then(|o| o.get(&col.name)))
            .collect();
        arrays.push(build_arrow_column(&col.name, col.col_type, &col_values)?);
    }

    RecordBatch::try_new(arrow_schema, arrays).map_err(|e| SinkError::Arrow(e.to_string()))
}

/// Strictly validate an incoming Arrow `RecordBatch` against `schema` and project columns in table order.
pub fn validate_arrow_batch(
    schema: &TableSchema,
    batch: &RecordBatch,
) -> Result<RecordBatch, SinkError> {
    let batch_schema = batch.schema();
    let expected_cols: HashMap<&str, (usize, &zerobus_proto::ColumnSchema)> = schema
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| (c.name.as_str(), (i, c)))
        .collect();

    for field in batch_schema.fields() {
        if !expected_cols.contains_key(field.name().as_str()) {
            return Err(
                ProtoError::SchemaValidation(SchemaValidationCause::FieldNotInTable {
                    column: field.name().clone(),
                })
                .into(),
            );
        }
    }

    let mut projected: Vec<ArrayRef> = Vec::with_capacity(schema.columns.len());
    for col in &schema.columns {
        match batch.column_by_name(&col.name) {
            None => {
                if !col.nullable {
                    return Err(ProtoError::SchemaValidation(
                        SchemaValidationCause::MissingRequiredColumn {
                            column: col.name.clone(),
                        },
                    )
                    .into());
                }
                projected.push(arrow::array::new_null_array(
                    &col.col_type.to_arrow(),
                    batch.num_rows(),
                ));
            }
            Some(array) => {
                if !col.nullable && array.null_count() > 0 {
                    return Err(ProtoError::SchemaValidation(
                        SchemaValidationCause::NullConstraintViolation {
                            column: col.name.clone(),
                        },
                    )
                    .into());
                }
                let actual_dt = array.data_type();
                let expected_dt = col.col_type.to_arrow();
                if !arrow_types_compatible(&expected_dt, actual_dt) {
                    return Err(ProtoError::SchemaValidation(
                        SchemaValidationCause::TypeIncompatible {
                            column: col.name.clone(),
                            expected: col.col_type.sql_name().to_string(),
                            actual: format!("{actual_dt:?}"),
                        },
                    )
                    .into());
                }
                let normalized = normalize_arrow_column(array, &expected_dt)?;
                projected.push(normalized);
            }
        }
    }

    let target_schema = Arc::new(schema.to_arrow_schema());
    RecordBatch::try_new(target_schema, projected).map_err(|e| SinkError::Arrow(e.to_string()))
}

/// Decode a Protobuf wire-encoded record into a JSON object mapped to `schema` fields.
///
/// Field numbers map either via `descriptor_proto` (if provided) or sequentially `1..=columns.len()`.
pub fn decode_proto_record(
    schema: &TableSchema,
    descriptor_bytes: Option<&[u8]>,
    payload: &[u8],
) -> Result<Value, SinkError> {
    let field_num_to_name = build_field_number_map(schema, descriptor_bytes)?;
    let col_types: HashMap<&str, ColumnType> = schema
        .columns
        .iter()
        .map(|c| (c.name.as_str(), c.col_type))
        .collect();

    let mut obj = Map::new();
    let mut cursor = 0usize;
    while cursor < payload.len() {
        let tag = read_varint(payload, &mut cursor)?;
        let field_number = (tag >> 3) as i32;
        let wire_type = (tag & 0x07) as u8;

        let Some(col_name) = field_num_to_name.get(&field_number) else {
            return Err(
                ProtoError::SchemaValidation(SchemaValidationCause::FieldNotInTable {
                    column: format!("field#{field_number}"),
                })
                .into(),
            );
        };
        let col_type = col_types
            .get(col_name.as_str())
            .copied()
            .unwrap_or(ColumnType::String);

        let val = match wire_type {
            0 => {
                let raw = read_varint(payload, &mut cursor)?;
                match col_type {
                    ColumnType::Boolean => Value::Bool(raw != 0),
                    ColumnType::Int => Value::from(raw as i32),
                    ColumnType::BigInt | ColumnType::Timestamp | ColumnType::Date => {
                        Value::from(raw as i64)
                    }
                    other => {
                        return Err(ProtoError::SchemaValidation(
                            SchemaValidationCause::TypeIncompatible {
                                column: col_name.clone(),
                                expected: other.sql_name().to_string(),
                                actual: "PROTO_VARINT".to_string(),
                            },
                        )
                        .into());
                    }
                }
            }
            1 => {
                if cursor + 8 > payload.len() {
                    return Err(SinkError::InvalidPayload(
                        "truncated 64-bit protobuf field".into(),
                    ));
                }
                let bytes: [u8; 8] = payload[cursor..cursor + 8]
                    .try_into()
                    .map_err(|_| SinkError::InvalidPayload("invalid 64-bit slice".into()))?;
                cursor += 8;
                match col_type {
                    ColumnType::Double => {
                        let f = f64::from_le_bytes(bytes);
                        serde_json::Number::from_f64(f)
                            .map(Value::Number)
                            .ok_or_else(|| SinkError::InvalidPayload("non-finite f64".into()))?
                    }
                    ColumnType::BigInt | ColumnType::Timestamp => {
                        Value::from(i64::from_le_bytes(bytes))
                    }
                    other => {
                        return Err(ProtoError::SchemaValidation(
                            SchemaValidationCause::TypeIncompatible {
                                column: col_name.clone(),
                                expected: other.sql_name().to_string(),
                                actual: "PROTO_FIXED64".to_string(),
                            },
                        )
                        .into());
                    }
                }
            }
            2 => {
                let len = read_varint(payload, &mut cursor)? as usize;
                if cursor + len > payload.len() {
                    return Err(SinkError::InvalidPayload(
                        "truncated length-delimited protobuf field".into(),
                    ));
                }
                let slice = &payload[cursor..cursor + len];
                cursor += len;
                match col_type {
                    ColumnType::String | ColumnType::Json | ColumnType::Date => {
                        let s = std::str::from_utf8(slice).map_err(|e| {
                            SinkError::InvalidPayload(format!("invalid UTF-8 protobuf string: {e}"))
                        })?;
                        Value::String(s.to_string())
                    }
                    ColumnType::Binary => {
                        Value::String(base64::engine::general_purpose::STANDARD.encode(slice))
                    }
                    other => {
                        return Err(ProtoError::SchemaValidation(
                            SchemaValidationCause::TypeIncompatible {
                                column: col_name.clone(),
                                expected: other.sql_name().to_string(),
                                actual: "PROTO_BYTES".to_string(),
                            },
                        )
                        .into());
                    }
                }
            }
            5 => {
                if cursor + 4 > payload.len() {
                    return Err(SinkError::InvalidPayload(
                        "truncated 32-bit protobuf field".into(),
                    ));
                }
                let bytes: [u8; 4] = payload[cursor..cursor + 4]
                    .try_into()
                    .map_err(|_| SinkError::InvalidPayload("invalid 32-bit slice".into()))?;
                cursor += 4;
                match col_type {
                    ColumnType::Float => {
                        let f = f32::from_le_bytes(bytes) as f64;
                        serde_json::Number::from_f64(f)
                            .map(Value::Number)
                            .ok_or_else(|| SinkError::InvalidPayload("non-finite f32".into()))?
                    }
                    ColumnType::Int => Value::from(i32::from_le_bytes(bytes)),
                    other => {
                        return Err(ProtoError::SchemaValidation(
                            SchemaValidationCause::TypeIncompatible {
                                column: col_name.clone(),
                                expected: other.sql_name().to_string(),
                                actual: "PROTO_FIXED32".to_string(),
                            },
                        )
                        .into());
                    }
                }
            }
            other => {
                return Err(SinkError::InvalidPayload(format!(
                    "unsupported protobuf wire type {other}"
                )));
            }
        };

        obj.insert(col_name.clone(), val);
    }

    Ok(Value::Object(obj))
}

/// Parse and strictly validate an Avro writer schema JSON against `table_schema`.
pub fn validate_avro_schema(
    table_schema: &TableSchema,
    avro_schema_json: &str,
) -> Result<AvroSchema, SinkError> {
    let trimmed = avro_schema_json.trim();
    if trimmed.is_empty() {
        return Err(SinkError::InvalidPayload(
            "avro_schema_json is required for RecordType::AVRO".into(),
        ));
    }
    let schema = AvroSchema::parse_str(trimmed)
        .map_err(|e| SinkError::InvalidPayload(format!("invalid Avro writer schema: {e}")))?;
    let AvroSchema::Record(ref record_schema) = schema else {
        return Err(SinkError::InvalidPayload(
            "Avro writer schema must be a record type".into(),
        ));
    };

    let known_columns: HashSet<&str> = table_schema
        .columns
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    let mut avro_fields = HashSet::with_capacity(record_schema.fields.len());
    for field in &record_schema.fields {
        if !known_columns.contains(field.name.as_str()) {
            return Err(
                ProtoError::SchemaValidation(SchemaValidationCause::FieldNotInTable {
                    column: field.name.clone(),
                })
                .into(),
            );
        }
        avro_fields.insert(field.name.as_str());
    }
    for col in &table_schema.columns {
        if !col.nullable && !avro_fields.contains(col.name.as_str()) {
            return Err(ProtoError::SchemaValidation(
                SchemaValidationCause::MissingRequiredColumn {
                    column: col.name.clone(),
                },
            )
            .into());
        }
    }

    Ok(schema)
}

/// Decode a raw Avro binary datum using `avro_schema` into a JSON object matching `table_schema`.
pub fn decode_avro_record(
    table_schema: &TableSchema,
    avro_schema: &AvroSchema,
    payload: &[u8],
) -> Result<Value, SinkError> {
    if payload.is_empty() {
        return Err(SinkError::InvalidPayload("empty Avro datum payload".into()));
    }
    let reader = GenericDatumReader::builder(avro_schema)
        .build()
        .map_err(|e| SinkError::InvalidPayload(format!("invalid Avro reader schema: {e}")))?;
    let mut cursor = Cursor::new(payload);
    let value = reader
        .read_value(&mut cursor)
        .map_err(|e| SinkError::InvalidPayload(format!("invalid Avro datum: {e}")))?;
    if (cursor.position() as usize) != payload.len() {
        return Err(SinkError::InvalidPayload(
            "trailing unconsumed bytes after Avro datum".into(),
        ));
    }

    let AvroValue::Record(fields) = value else {
        return Err(SinkError::InvalidPayload(
            "decoded Avro datum must be a record".into(),
        ));
    };

    let col_types: HashMap<&str, ColumnType> = table_schema
        .columns
        .iter()
        .map(|c| (c.name.as_str(), c.col_type))
        .collect();
    let mut obj = Map::with_capacity(fields.len());
    for (name, field_val) in fields {
        let expected = col_types.get(name.as_str()).copied();
        let json_val = avro_value_to_json(field_val, &name, expected)?;
        obj.insert(name, json_val);
    }
    Ok(Value::Object(obj))
}

fn avro_value_to_json(
    val: AvroValue,
    col_name: &str,
    expected: Option<ColumnType>,
) -> Result<Value, SinkError> {
    match val {
        AvroValue::Union(_, inner) => avro_value_to_json(*inner, col_name, expected),
        AvroValue::Null => Ok(Value::Null),
        AvroValue::Boolean(b) => Ok(Value::Bool(b)),
        AvroValue::Int(i) | AvroValue::Date(i) | AvroValue::TimeMillis(i) => Ok(Value::from(i)),
        AvroValue::Long(l)
        | AvroValue::TimestampMicros(l)
        | AvroValue::LocalTimestampMicros(l)
        | AvroValue::TimeMicros(l) => Ok(Value::from(l)),
        AvroValue::TimestampMillis(ms) | AvroValue::LocalTimestampMillis(ms) => {
            Ok(Value::from(ms.saturating_mul(1000)))
        }
        AvroValue::TimestampNanos(ns) | AvroValue::LocalTimestampNanos(ns) => {
            Ok(Value::from(ns / 1000))
        }
        AvroValue::Float(f) => serde_json::Number::from_f64(f as f64)
            .map(Value::Number)
            .ok_or_else(|| {
                SinkError::InvalidPayload(format!("non-finite Avro float in '{col_name}'"))
            }),
        AvroValue::Double(d) => serde_json::Number::from_f64(d)
            .map(Value::Number)
            .ok_or_else(|| {
                SinkError::InvalidPayload(format!("non-finite Avro double in '{col_name}'"))
            }),
        AvroValue::String(s) | AvroValue::Enum(_, s) => Ok(Value::String(s)),
        AvroValue::Uuid(u) => Ok(Value::String(u.to_string())),
        AvroValue::Bytes(b) | AvroValue::Fixed(_, b) => match expected {
            Some(ColumnType::String | ColumnType::Json) => {
                let s = String::from_utf8(b).map_err(|e| {
                    SinkError::InvalidPayload(format!(
                        "invalid UTF-8 Avro bytes for string column '{col_name}': {e}"
                    ))
                })?;
                Ok(Value::String(s))
            }
            _ => Ok(Value::String(
                base64::engine::general_purpose::STANDARD.encode(&b),
            )),
        },
        AvroValue::Array(items) => {
            if expected == Some(ColumnType::Json) {
                let converted: Result<Vec<Value>, SinkError> = items
                    .into_iter()
                    .map(|item| avro_value_to_json(item, col_name, Some(ColumnType::Json)))
                    .collect();
                Ok(Value::Array(converted?))
            } else {
                Err(type_incompatible(
                    col_name,
                    expected.map(ColumnType::sql_name).unwrap_or("SCALAR"),
                    "AVRO_ARRAY",
                ))
            }
        }
        AvroValue::Map(map) => {
            if expected == Some(ColumnType::Json) {
                let mut out = Map::new();
                for (k, v) in map {
                    out.insert(k, avro_value_to_json(v, col_name, Some(ColumnType::Json))?);
                }
                Ok(Value::Object(out))
            } else {
                Err(type_incompatible(
                    col_name,
                    expected.map(ColumnType::sql_name).unwrap_or("SCALAR"),
                    "AVRO_MAP",
                ))
            }
        }
        AvroValue::Record(fields) => {
            if expected == Some(ColumnType::Json) {
                let mut out = Map::new();
                for (k, v) in fields {
                    out.insert(k, avro_value_to_json(v, col_name, Some(ColumnType::Json))?);
                }
                Ok(Value::Object(out))
            } else {
                Err(type_incompatible(
                    col_name,
                    expected.map(ColumnType::sql_name).unwrap_or("SCALAR"),
                    "AVRO_RECORD",
                ))
            }
        }
        AvroValue::Decimal(_) | AvroValue::BigDecimal(_) | AvroValue::Duration(_) => {
            Err(type_incompatible(
                col_name,
                expected.map(ColumnType::sql_name).unwrap_or("SCALAR"),
                "AVRO_LOGICAL_UNSUPPORTED",
            ))
        }
    }
}

fn build_field_number_map(
    schema: &TableSchema,
    descriptor_bytes: Option<&[u8]>,
) -> Result<HashMap<i32, String>, SinkError> {
    if let Some(bytes) = descriptor_bytes.filter(|b| !b.is_empty()) {
        if let Ok(fds) = FileDescriptorSet::decode(bytes) {
            if let Some(file) = fds.file.first() {
                if let Some(msg) = file.message_type.first() {
                    let mut map = HashMap::new();
                    for f in &msg.field {
                        if let (Some(num), Some(name)) = (f.number, f.name.as_ref()) {
                            map.insert(num, name.clone());
                        }
                    }
                    if !map.is_empty() {
                        return Ok(map);
                    }
                }
            }
        }
        if let Ok(desc) = prost_types::DescriptorProto::decode(bytes) {
            let mut map = HashMap::new();
            for f in &desc.field {
                if let (Some(num), Some(name)) = (f.number, f.name.as_ref()) {
                    map.insert(num, name.clone());
                }
            }
            if !map.is_empty() {
                return Ok(map);
            }
        }
    }

    Ok(schema
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| ((i + 1) as i32, c.name.clone()))
        .collect())
}

fn read_varint(buf: &[u8], cursor: &mut usize) -> Result<u64, SinkError> {
    let mut result = 0u64;
    let mut shift = 0u32;
    loop {
        if *cursor >= buf.len() {
            return Err(SinkError::InvalidPayload(
                "truncated protobuf varint".into(),
            ));
        }
        let byte = buf[*cursor];
        *cursor += 1;
        result |= ((byte & 0x7f) as u64) << shift;
        if (byte & 0x80) == 0 {
            return Ok(result);
        }
        shift += 7;
        if shift >= 64 {
            return Err(SinkError::InvalidPayload(
                "overflowed protobuf varint".into(),
            ));
        }
    }
}

fn arrow_types_compatible(expected: &DataType, actual: &DataType) -> bool {
    match (expected, actual) {
        (DataType::Utf8, DataType::Utf8 | DataType::LargeUtf8) => true,
        (DataType::Int32, DataType::Int32 | DataType::Int16 | DataType::Int8) => true,
        (DataType::Int64, DataType::Int64 | DataType::Int32 | DataType::UInt32) => true,
        (DataType::Float32, DataType::Float32) => true,
        (DataType::Float64, DataType::Float64 | DataType::Float32) => true,
        (DataType::Boolean, DataType::Boolean) => true,
        (DataType::Timestamp(TimeUnit::Microsecond, _), DataType::Timestamp(_, _)) => true,
        (DataType::Date32, DataType::Date32 | DataType::Date64) => true,
        (DataType::Binary, DataType::Binary | DataType::LargeBinary) => true,
        _ => expected == actual,
    }
}

fn normalize_arrow_column(array: &ArrayRef, target_dt: &DataType) -> Result<ArrayRef, SinkError> {
    if array.data_type() == target_dt {
        return Ok(Arc::clone(array));
    }
    arrow::compute::cast(array, target_dt).map_err(|e| SinkError::Arrow(e.to_string()))
}

fn build_arrow_column(
    col_name: &str,
    col_type: ColumnType,
    values: &[Option<&Value>],
) -> Result<ArrayRef, SinkError> {
    match col_type {
        ColumnType::String => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    None | Some(Value::Null) => out.push(None),
                    Some(Value::String(s)) => out.push(Some(s.clone())),
                    Some(other) => {
                        return Err(type_incompatible(col_name, "STRING", json_type_name(other)));
                    }
                }
            }
            Ok(Arc::new(StringArray::from(out)))
        }
        ColumnType::Json => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    None | Some(Value::Null) => out.push(None),
                    Some(Value::String(s)) => out.push(Some(s.clone())),
                    Some(other) => out.push(Some(other.to_string())),
                }
            }
            Ok(Arc::new(StringArray::from(out)))
        }
        ColumnType::Int => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    None | Some(Value::Null) => out.push(None),
                    Some(Value::Number(n)) => {
                        let i =
                            n.as_i64()
                                .and_then(|x| i32::try_from(x).ok())
                                .ok_or_else(|| {
                                    type_incompatible(
                                        col_name,
                                        "INT",
                                        json_type_name(v.unwrap_or(&Value::Null)),
                                    )
                                })?;
                        out.push(Some(i));
                    }
                    Some(other) => {
                        return Err(type_incompatible(col_name, "INT", json_type_name(other)));
                    }
                }
            }
            Ok(Arc::new(Int32Array::from(out)))
        }
        ColumnType::BigInt => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    None | Some(Value::Null) => out.push(None),
                    Some(Value::Number(n)) => {
                        let i = n
                            .as_i64()
                            .ok_or_else(|| type_incompatible(col_name, "BIGINT", "FLOAT"))?;
                        out.push(Some(i));
                    }
                    Some(other) => {
                        return Err(type_incompatible(col_name, "BIGINT", json_type_name(other)));
                    }
                }
            }
            Ok(Arc::new(Int64Array::from(out)))
        }
        ColumnType::Float => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    None | Some(Value::Null) => out.push(None),
                    Some(Value::Number(n)) => {
                        let f = n
                            .as_f64()
                            .ok_or_else(|| type_incompatible(col_name, "FLOAT", "NUMBER"))?;
                        out.push(Some(f as f32));
                    }
                    Some(other) => {
                        return Err(type_incompatible(col_name, "FLOAT", json_type_name(other)));
                    }
                }
            }
            Ok(Arc::new(Float32Array::from(out)))
        }
        ColumnType::Double => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    None | Some(Value::Null) => out.push(None),
                    Some(Value::Number(n)) => {
                        let f = n
                            .as_f64()
                            .ok_or_else(|| type_incompatible(col_name, "DOUBLE", "NUMBER"))?;
                        out.push(Some(f));
                    }
                    Some(other) => {
                        return Err(type_incompatible(col_name, "DOUBLE", json_type_name(other)));
                    }
                }
            }
            Ok(Arc::new(Float64Array::from(out)))
        }
        ColumnType::Boolean => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    None | Some(Value::Null) => out.push(None),
                    Some(Value::Bool(b)) => out.push(Some(*b)),
                    Some(other) => {
                        return Err(type_incompatible(
                            col_name,
                            "BOOLEAN",
                            json_type_name(other),
                        ));
                    }
                }
            }
            Ok(Arc::new(BooleanArray::from(out)))
        }
        ColumnType::Timestamp => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    None | Some(Value::Null) => out.push(None),
                    Some(Value::Number(n)) => {
                        let micros = n
                            .as_i64()
                            .ok_or_else(|| type_incompatible(col_name, "TIMESTAMP", "FLOAT"))?;
                        out.push(Some(micros));
                    }
                    Some(Value::String(s)) => {
                        let micros = parse_timestamp_micros(s).ok_or_else(|| {
                            type_incompatible(col_name, "TIMESTAMP", "INVALID_TIMESTAMP_STRING")
                        })?;
                        out.push(Some(micros));
                    }
                    Some(other) => {
                        return Err(type_incompatible(
                            col_name,
                            "TIMESTAMP",
                            json_type_name(other),
                        ));
                    }
                }
            }
            Ok(Arc::new(
                TimestampMicrosecondArray::from(out).with_timezone("UTC"),
            ))
        }
        ColumnType::Date => {
            let epoch = NaiveDate::from_ymd_opt(1970, 1, 1)
                .ok_or_else(|| SinkError::Arrow("invalid epoch".into()))?;
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    None | Some(Value::Null) => out.push(None),
                    Some(Value::Number(n)) => {
                        let days = n
                            .as_i64()
                            .and_then(|d| i32::try_from(d).ok())
                            .ok_or_else(|| type_incompatible(col_name, "DATE", "NUMBER"))?;
                        out.push(Some(days));
                    }
                    Some(Value::String(s)) => {
                        let date = NaiveDate::parse_from_str(s, "%Y-%m-%d").map_err(|_| {
                            type_incompatible(col_name, "DATE", "INVALID_DATE_STRING")
                        })?;
                        out.push(Some((date - epoch).num_days() as i32));
                    }
                    Some(other) => {
                        return Err(type_incompatible(col_name, "DATE", json_type_name(other)));
                    }
                }
            }
            Ok(Arc::new(Date32Array::from(out)))
        }
        ColumnType::Binary => {
            let mut out: Vec<Option<Vec<u8>>> = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    None | Some(Value::Null) => out.push(None),
                    Some(Value::String(s)) => {
                        let bytes = base64::engine::general_purpose::STANDARD
                            .decode(s)
                            .unwrap_or_else(|_| s.as_bytes().to_vec());
                        out.push(Some(bytes));
                    }
                    Some(other) => {
                        return Err(type_incompatible(col_name, "BINARY", json_type_name(other)));
                    }
                }
            }
            let refs: Vec<Option<&[u8]>> = out.iter().map(|o| o.as_deref()).collect();
            Ok(Arc::new(BinaryArray::from(refs)))
        }
    }
}

fn parse_timestamp_micros(raw: &str) -> Option<i64> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(raw) {
        return Some(dt.timestamp_micros());
    }
    if let Ok(ndt) = NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S%.f") {
        return Some(ndt.and_utc().timestamp_micros());
    }
    if let Ok(ndt) = NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S") {
        return Some(ndt.and_utc().timestamp_micros());
    }
    None
}

fn json_type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "NULL",
        Value::Bool(_) => "BOOLEAN",
        Value::Number(n) => {
            if n.is_i64() {
                "INTEGER"
            } else {
                "DOUBLE"
            }
        }
        Value::String(_) => "STRING",
        Value::Array(_) => "ARRAY",
        Value::Object(_) => "OBJECT",
    }
}

fn type_incompatible(column: &str, expected: &str, actual: &str) -> SinkError {
    ProtoError::SchemaValidation(SchemaValidationCause::TypeIncompatible {
        column: column.to_string(),
        expected: expected.to_string(),
        actual: actual.to_string(),
    })
    .into()
}

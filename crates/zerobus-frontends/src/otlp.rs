use std::sync::Arc;

use base64::Engine;
use serde_json::{json, Map, Value};
use tonic::{Request, Response, Status};
use zerobus_proto::pb::opentelemetry::proto::collector::trace::v1::trace_service_server::TraceService;
use zerobus_proto::pb::opentelemetry::proto::collector::trace::v1::{
    any_value, AnyValue, ExportTraceServiceRequest, ExportTraceServiceResponse, KeyValue,
};
use zerobus_proto::TableIdentifier;

use crate::pipeline::{IngestPipeline, PipelineError};

/// OTLP gRPC `TraceService` ingesting spans into the Databricks Unified Trace Table Delta schema.
#[derive(Clone)]
pub struct OtlpTraceGrpcService {
    pipeline: Arc<IngestPipeline>,
}

impl OtlpTraceGrpcService {
    pub fn new(pipeline: Arc<IngestPipeline>) -> Self {
        Self { pipeline }
    }
}

#[tonic::async_trait]
impl TraceService for OtlpTraceGrpcService {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        let bearer = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        let target_table = match request
            .metadata()
            .get("x-databricks-zerobus-table-name")
            .or_else(|| request.metadata().get("x-zerobus-table"))
            .and_then(|v| v.to_str().ok())
        {
            Some(name) => {
                TableIdentifier::parse(name).map_err(|e| PipelineError::from(e).to_grpc_status())?
            }
            None => self.pipeline.default_otlp_table.clone(),
        };

        let rows = otlp_proto_to_trace_rows(&request.into_inner());
        if !rows.is_empty() {
            self.pipeline
                .ingest_json(bearer.as_deref(), &target_table, &rows)
                .await
                .map_err(|e| e.to_grpc_status())?;
        }

        Ok(Response::new(ExportTraceServiceResponse {
            partial_success: None,
        }))
    }
}

/// Convert an OTLP Protobuf `ExportTraceServiceRequest` into Unified Trace Table JSON rows.
pub fn otlp_proto_to_trace_rows(req: &ExportTraceServiceRequest) -> Vec<Value> {
    let mut rows = Vec::new();
    for rs in &req.resource_spans {
        let resource_json = rs
            .resource
            .as_ref()
            .map(|r| kv_list_to_json(&r.attributes))
            .unwrap_or_else(|| json!({}));
        let resource_str = resource_json.to_string();

        for ss in &rs.scope_spans {
            for span in &ss.spans {
                let trace_id = hex::encode(&span.trace_id);
                let span_id = hex::encode(&span.span_id);
                let parent_span_id = if span.parent_span_id.is_empty() {
                    Value::Null
                } else {
                    Value::String(hex::encode(&span.parent_span_id))
                };
                let start_micros = (span.start_time_unix_nano / 1_000) as i64;
                let end_micros = (span.end_time_unix_nano / 1_000) as i64;
                let status = span
                    .status
                    .as_ref()
                    .map(|s| status_code_name(s.code).to_string())
                    .unwrap_or_else(|| "UNSET".to_string());
                let attributes = kv_list_to_json(&span.attributes).to_string();
                let events: Vec<Value> = span
                    .events
                    .iter()
                    .map(|ev| {
                        json!({
                            "name": ev.name,
                            "time_unix_nano": ev.time_unix_nano,
                            "attributes": kv_list_to_json(&ev.attributes),
                        })
                    })
                    .collect();

                rows.push(json!({
                    "trace_id": trace_id,
                    "span_id": span_id,
                    "parent_span_id": parent_span_id,
                    "name": span.name,
                    "start_time": start_micros,
                    "end_time": end_micros,
                    "status": status,
                    "attributes": attributes,
                    "events": Value::Array(events).to_string(),
                    "resource": resource_str,
                }));
            }
        }
    }
    rows
}

/// Convert an OTLP/HTTP JSON `ExportTraceServiceRequest` payload into Unified Trace Table JSON rows.
pub fn otlp_http_json_to_trace_rows(payload: &Value) -> Result<Vec<Value>, PipelineError> {
    let resource_spans = payload
        .get("resourceSpans")
        .or_else(|| payload.get("resource_spans"))
        .and_then(Value::as_array)
        .ok_or_else(|| PipelineError::BadRequest("OTLP JSON missing resourceSpans".into()))?;

    let mut rows = Vec::new();
    for rs in resource_spans {
        let resource_attrs = rs
            .get("resource")
            .and_then(|r| r.get("attributes"))
            .and_then(Value::as_array)
            .map(|arr| json_kv_array_to_map(arr))
            .unwrap_or_default();
        let resource_str = Value::Object(resource_attrs).to_string();

        let scope_spans = rs
            .get("scopeSpans")
            .or_else(|| rs.get("scope_spans"))
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();

        for ss in scope_spans {
            let spans = ss
                .get("spans")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            for span in spans {
                let trace_id = extract_id_str(span.get("traceId").or_else(|| span.get("trace_id")));
                let span_id = extract_id_str(span.get("spanId").or_else(|| span.get("span_id")));
                let parent_raw = span
                    .get("parentSpanId")
                    .or_else(|| span.get("parent_span_id"));
                let parent_span_id = match parent_raw.and_then(Value::as_str) {
                    Some(s) if !s.is_empty() => Value::String(normalize_id_str(s)),
                    _ => Value::Null,
                };
                let name = span
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
                    .to_string();
                let start_micros = parse_unix_nano_field(
                    span.get("startTimeUnixNano")
                        .or_else(|| span.get("start_time_unix_nano")),
                ) / 1_000;
                let end_micros = parse_unix_nano_field(
                    span.get("endTimeUnixNano")
                        .or_else(|| span.get("end_time_unix_nano")),
                ) / 1_000;

                let status = span
                    .get("status")
                    .and_then(|s| s.get("code"))
                    .map(|c| {
                        if let Some(n) = c.as_i64() {
                            status_code_name(n as i32).to_string()
                        } else if let Some(s) = c.as_str() {
                            s.to_string()
                        } else {
                            "UNSET".to_string()
                        }
                    })
                    .unwrap_or_else(|| "UNSET".to_string());

                let attrs_map = span
                    .get("attributes")
                    .and_then(Value::as_array)
                    .map(|a| json_kv_array_to_map(a))
                    .unwrap_or_default();
                let events = span
                    .get("events")
                    .cloned()
                    .unwrap_or_else(|| Value::Array(vec![]));

                rows.push(json!({
                    "trace_id": trace_id,
                    "span_id": span_id,
                    "parent_span_id": parent_span_id,
                    "name": name,
                    "start_time": start_micros as i64,
                    "end_time": end_micros as i64,
                    "status": status,
                    "attributes": Value::Object(attrs_map).to_string(),
                    "events": events.to_string(),
                    "resource": resource_str,
                }));
            }
        }
    }
    Ok(rows)
}

fn kv_list_to_json(kvs: &[KeyValue]) -> Value {
    let mut map = Map::new();
    for kv in kvs {
        let val = kv
            .value
            .as_ref()
            .map(any_value_to_json)
            .unwrap_or(Value::Null);
        map.insert(kv.key.clone(), val);
    }
    Value::Object(map)
}

fn any_value_to_json(av: &AnyValue) -> Value {
    match av.value.as_ref() {
        Some(any_value::Value::StringValue(s)) => Value::String(s.clone()),
        Some(any_value::Value::BoolValue(b)) => Value::Bool(*b),
        Some(any_value::Value::IntValue(i)) => Value::from(*i),
        Some(any_value::Value::DoubleValue(d)) => serde_json::Number::from_f64(*d)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        Some(any_value::Value::BytesValue(b)) => Value::String(hex::encode(b)),
        Some(any_value::Value::ArrayValue(arr)) => {
            Value::Array(arr.values.iter().map(any_value_to_json).collect())
        }
        Some(any_value::Value::KvlistValue(kvl)) => kv_list_to_json(&kvl.values),
        None => Value::Null,
    }
}

fn json_kv_array_to_map(arr: &[Value]) -> Map<String, Value> {
    let mut map = Map::new();
    for item in arr {
        let Some(k) = item.get("key").and_then(Value::as_str) else {
            continue;
        };
        let val = item
            .get("value")
            .map(otlp_json_any_value)
            .unwrap_or(Value::Null);
        map.insert(k.to_string(), val);
    }
    map
}

fn otlp_json_any_value(v: &Value) -> Value {
    if let Some(s) = v.get("stringValue").or_else(|| v.get("string_value")) {
        return s.clone();
    }
    if let Some(b) = v.get("boolValue").or_else(|| v.get("bool_value")) {
        return b.clone();
    }
    if let Some(i) = v.get("intValue").or_else(|| v.get("int_value")) {
        return i.clone();
    }
    if let Some(d) = v.get("doubleValue").or_else(|| v.get("double_value")) {
        return d.clone();
    }
    v.clone()
}

fn status_code_name(code: i32) -> &'static str {
    match code {
        1 => "OK",
        2 => "ERROR",
        _ => "UNSET",
    }
}

fn extract_id_str(val: Option<&Value>) -> String {
    match val.and_then(Value::as_str) {
        Some(s) => normalize_id_str(s),
        None => String::new(),
    }
}

fn normalize_id_str(s: &str) -> String {
    if s.chars().all(|c| c.is_ascii_hexdigit()) {
        s.to_ascii_lowercase()
    } else if let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(s) {
        hex::encode(bytes)
    } else {
        s.to_string()
    }
}

fn parse_unix_nano_field(val: Option<&Value>) -> u64 {
    match val {
        Some(Value::Number(n)) => n.as_u64().unwrap_or(0),
        Some(Value::String(s)) => s.parse::<u64>().unwrap_or(0),
        _ => 0,
    }
}

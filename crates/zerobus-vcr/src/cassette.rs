use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use base64::Engine;
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use zerobus_proto::pb::opentelemetry::proto::collector::trace::v1::any_value::Value as AnyVal;
use zerobus_proto::pb::opentelemetry::proto::collector::trace::v1::{
    AnyValue, ExportTraceServiceRequest, KeyValue, Resource, ResourceSpans, ScopeSpans, Span,
    Status as OtlpStatus,
};

use crate::scrub::{contains_unscrubbed_secrets, scrub_json, scrub_secrets};
use crate::VcrError;

/// Recorded HTTP/gRPC request inside a VCR cassette.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VcrRequest {
    pub method: String,
    pub path: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub body: Option<Value>,
}

/// Recorded HTTP/gRPC response inside a VCR cassette.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VcrResponse {
    pub status: u16,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub body: Option<Value>,
}

/// Single request/response exchange in a VCR cassette (HTTP, gRPC, Arrow Flight, or OTLP).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VcrInteraction {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<String>,
    pub request: VcrRequest,
    pub response: VcrResponse,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grpc_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grpc_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grpc_status_details_b64: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grpc_error_info: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_metadata: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extra: Option<Value>,
}

/// Complete scrubbed VCR cassette stored on disk.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VcrCassette {
    pub version: String,
    pub description: String,
    pub interactions: Vec<VcrInteraction>,
}

impl VcrCassette {
    /// Return a scrubbed copy with all tokens, secrets, emails, storage URIs, and Databricks hostnames redacted.
    pub fn scrubbed(&self) -> Self {
        let interactions = self
            .interactions
            .iter()
            .map(|item| VcrInteraction {
                name: item.name.clone(),
                protocol: item.protocol.clone(),
                request: VcrRequest {
                    method: item.request.method.clone(),
                    path: scrub_secrets(&item.request.path),
                    headers: scrub_headers(&item.request.headers),
                    body: item.request.body.as_ref().map(scrub_json),
                },
                response: VcrResponse {
                    status: item.response.status,
                    headers: scrub_headers(&item.response.headers),
                    body: item.response.body.as_ref().map(scrub_json),
                },
                grpc_code: item.grpc_code,
                grpc_message: item.grpc_message.as_deref().map(scrub_secrets),
                grpc_status_details_b64: item.grpc_status_details_b64.clone(),
                grpc_error_info: item.grpc_error_info.as_ref().map(scrub_json),
                response_metadata: item.response_metadata.as_ref().map(scrub_headers),
                extra: item.extra.as_ref().map(scrub_json),
            })
            .collect();

        Self {
            version: self.version.clone(),
            description: scrub_secrets(&self.description),
            interactions,
        }
    }
}

fn scrub_headers(headers: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    headers
        .iter()
        .map(|(k, v)| {
            let lower = k.to_ascii_lowercase();
            let val = if lower == "authorization" {
                if v.to_ascii_lowercase().starts_with("basic ") {
                    "Basic [REDACTED]".to_string()
                } else {
                    "Bearer [REDACTED]".to_string()
                }
            } else if lower == "set-cookie" || lower == "x-databricks-org-id" {
                "[REDACTED]".to_string()
            } else {
                scrub_secrets(v)
            };
            (k.clone(), val)
        })
        .collect()
}

/// Compare the structural shape (keys and JSON value types) of `expected` against `actual`.
pub fn diff_json_shape(expected: &Value, actual: &Value, path: &str) -> Vec<String> {
    let mut diffs = Vec::new();
    // Free-form table property maps vary per catalog/table feature set (e.g., Databricks internal
    // row-tracking / deletion-vector keys); validate map type rather than exact key names.
    if path == "properties" || path == "properties_pairs.properties" {
        if !actual.is_object() {
            diffs.push(format!(
                "type mismatch at '{path}': expected object, got {}",
                json_kind(actual)
            ));
        }
        return diffs;
    }
    match (expected, actual) {
        (Value::Object(exp_map), Value::Object(act_map)) => {
            for (k, exp_v) in exp_map {
                let child_path = if path.is_empty() {
                    k.clone()
                } else {
                    format!("{path}.{k}")
                };
                match act_map.get(k) {
                    None => diffs.push(format!("missing key '{child_path}'")),
                    Some(act_v) => diffs.extend(diff_json_shape(exp_v, act_v, &child_path)),
                }
            }
        }
        (Value::Array(exp_arr), Value::Array(act_arr)) => {
            if let (Some(exp_first), Some(act_first)) = (exp_arr.first(), act_arr.first()) {
                diffs.extend(diff_json_shape(exp_first, act_first, &format!("{path}[0]")));
            }
        }
        (Value::Null, Value::Null)
        | (Value::Bool(_), Value::Bool(_))
        | (Value::Number(_), Value::Number(_))
        | (Value::String(_), Value::String(_)) => {}
        (exp_other, act_other) => {
            diffs.push(format!(
                "type mismatch at '{path}': expected {}, got {}",
                json_kind(exp_other),
                json_kind(act_other)
            ));
        }
    }
    diffs
}

fn json_kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Cassette recorder that automatically scrubs secrets and hostnames before writing to disk.
pub struct VcrRecorder {
    cassette: VcrCassette,
}

impl VcrRecorder {
    pub fn new(description: impl Into<String>) -> Self {
        Self {
            cassette: VcrCassette {
                version: "1".to_string(),
                description: description.into(),
                interactions: Vec::new(),
            },
        }
    }

    pub fn record(&mut self, interaction: VcrInteraction) {
        self.cassette.interactions.push(interaction);
    }

    /// Scrub and persist the cassette JSON to `path`.
    pub fn save_to_file(&self, path: &Path) -> Result<(), VcrError> {
        let clean = self.cassette.scrubbed();
        let json = serde_json::to_string_pretty(&clean)
            .map_err(|e| VcrError::Serialization(e.to_string()))?;
        if contains_unscrubbed_secrets(&json) {
            return Err(VcrError::UnscrubbedSecret(path.display().to_string()));
        }
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| VcrError::Io(format!("mkdir {}: {e}", parent.display())))?;
        }
        std::fs::write(path, json)
            .map_err(|e| VcrError::Io(format!("write {}: {e}", path.display())))?;
        Ok(())
    }
}

/// Summary report emitted by [`VcrReplayer`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayReport {
    pub cassettes_loaded: usize,
    pub interactions_verified: usize,
    pub interactions_replayed: usize,
    #[serde(default)]
    pub conformance_diffs: Vec<String>,
}

/// Runtime options for replaying scrubbed VCR cassettes in fixture-credential mode.
#[derive(Debug, Clone, Default)]
pub struct ReplayOptions<'a> {
    pub endpoint_base: Option<&'a str>,
    pub bearer_token: Option<&'a str>,
    pub uc_bearer_token: Option<&'a str>,
    pub client_secret: Option<&'a str>,
    pub readonly_client_secret: Option<&'a str>,
    pub strict_diff: bool,
}

/// Offline VCR fixture loader, scrub auditor, and HTTP replayer.
pub struct VcrReplayer {
    fixtures_dir: PathBuf,
}

impl VcrReplayer {
    pub fn new(fixtures_dir: impl AsRef<Path>) -> Self {
        Self {
            fixtures_dir: fixtures_dir.as_ref().to_path_buf(),
        }
    }

    /// Load all `.json` cassettes from `fixtures_dir`, rejecting any file with unscrubbed secrets.
    pub fn load_and_audit(&self) -> Result<Vec<(PathBuf, VcrCassette)>, VcrError> {
        let mut files: Vec<PathBuf> = std::fs::read_dir(&self.fixtures_dir)
            .map_err(|e| VcrError::Io(format!("read_dir {}: {e}", self.fixtures_dir.display())))?
            .filter_map(|e| e.ok().map(|d| d.path()))
            .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("json"))
            .collect();
        files.sort();

        let mut cassettes = Vec::with_capacity(files.len());
        for path in files {
            let raw = std::fs::read_to_string(&path)
                .map_err(|e| VcrError::Io(format!("read {}: {e}", path.display())))?;
            if contains_unscrubbed_secrets(&raw) {
                return Err(VcrError::UnscrubbedSecret(path.display().to_string()));
            }
            let cassette: VcrCassette = serde_json::from_str(&raw)
                .map_err(|e| VcrError::Serialization(format!("{}: {e}", path.display())))?;
            cassettes.push((path, cassette));
        }
        Ok(cassettes)
    }

    /// Validate all cassettes offline, and if `endpoint_base` is provided, replay HTTP interactions.
    pub async fn replay_all(
        &self,
        endpoint_base: Option<&str>,
        bearer_token: Option<&str>,
    ) -> Result<ReplayReport, VcrError> {
        self.replay_with_diff(endpoint_base, bearer_token, None, false)
            .await
    }

    /// Validate all cassettes offline, optionally replaying HTTP interactions with a runtime
    /// `client_secret` substituted in memory when a scrubbed OAuth request carries `"[REDACTED]"`.
    pub async fn replay_with_credentials(
        &self,
        endpoint_base: Option<&str>,
        bearer_token: Option<&str>,
        client_secret: Option<&str>,
    ) -> Result<ReplayReport, VcrError> {
        self.replay_with_diff(endpoint_base, bearer_token, client_secret, false)
            .await
    }

    /// Replay HTTP interactions and optionally verify structural JSON shape conformance (`strict_diff`).
    pub async fn replay_with_diff(
        &self,
        endpoint_base: Option<&str>,
        bearer_token: Option<&str>,
        client_secret: Option<&str>,
        strict_diff: bool,
    ) -> Result<ReplayReport, VcrError> {
        self.replay_with_options(ReplayOptions {
            endpoint_base,
            bearer_token,
            uc_bearer_token: None,
            client_secret,
            readonly_client_secret: None,
            strict_diff,
        })
        .await
    }

    /// Replay HTTP interactions with full fixture-credential substitution options.
    pub async fn replay_with_options(
        &self,
        opts: ReplayOptions<'_>,
    ) -> Result<ReplayReport, VcrError> {
        let cassettes = self.load_and_audit()?;
        let mut interactions_verified = 0usize;
        let mut interactions_replayed = 0usize;
        let mut conformance_diffs = Vec::new();
        let mut captured_zerobus_token: Option<String> = None;
        let mut captured_workspace_token: Option<String> = None;

        let client = reqwest::Client::new();
        for (_path, cassette) in &cassettes {
            for interaction in &cassette.interactions {
                interactions_verified += 1;
                let is_http = interaction
                    .protocol
                    .as_deref()
                    .map(|p| p.eq_ignore_ascii_case("http"))
                    .unwrap_or(true);
                if !is_http {
                    continue;
                }
                if let Some(base) = opts.endpoint_base {
                    let url = format!("{}{}", base.trim_end_matches('/'), interaction.request.path);
                    let method = reqwest::Method::from_bytes(interaction.request.method.as_bytes())
                        .map_err(|e| VcrError::Replay(e.to_string()))?;
                    let mut req = client.request(method, &url);
                    let mut is_form = false;
                    let mut is_protobuf_req = false;

                    let is_bad_secret = interaction.name.contains("bad-secret");
                    let is_readonly_flow = interaction.name.contains("missing-modify");
                    let chosen_secret = if is_bad_secret {
                        Some("invalid-capture-secret")
                    } else if is_readonly_flow {
                        opts.readonly_client_secret.or(opts.client_secret)
                    } else {
                        opts.client_secret
                    };

                    let basic_user = interaction
                        .request
                        .body
                        .as_ref()
                        .and_then(|b| b.get("client_id"))
                        .and_then(Value::as_str);

                    let selected_bearer: Option<&str> = match interaction.name.as_str() {
                        "uc-get-table-metadata-sp-forbidden" => {
                            captured_workspace_token.as_deref().or(opts.bearer_token)
                        }
                        "uc-get-table-metadata" => opts.uc_bearer_token.or(opts.bearer_token),
                        _ => captured_zerobus_token.as_deref().or(opts.bearer_token),
                    };

                    for (k, v) in &interaction.request.headers {
                        if k.eq_ignore_ascii_case("authorization") {
                            if v.to_ascii_lowercase().starts_with("bearer ") {
                                if let Some(tok) = selected_bearer {
                                    req = req.header("authorization", format!("Bearer {tok}"));
                                }
                            } else if v.to_ascii_lowercase().starts_with("basic ") {
                                if let (Some(uid), Some(sec)) = (basic_user, chosen_secret) {
                                    req = req.basic_auth(uid, Some(sec));
                                } else {
                                    req = req.header("authorization", v);
                                }
                            } else {
                                req = req.header("authorization", v);
                            }
                        } else {
                            if k.eq_ignore_ascii_case("content-type") {
                                let lower_v = v.to_ascii_lowercase();
                                if lower_v.contains("application/x-www-form-urlencoded") {
                                    is_form = true;
                                } else if lower_v.contains("protobuf") {
                                    is_protobuf_req = true;
                                }
                            }
                            req = req.header(k, v);
                        }
                    }

                    if let Some(body) = &interaction.request.body {
                        if is_protobuf_req && interaction.request.path == "/v1/traces" {
                            let pb_bytes = build_otlp_trace_request_bytes(body);
                            req = req.body(pb_bytes);
                        } else {
                            let mut body_val = body.clone();
                            if let Some(secret) = chosen_secret {
                                if let Some(obj) = body_val.as_object_mut() {
                                    if obj.get("client_secret").and_then(Value::as_str)
                                        == Some("[REDACTED]")
                                    {
                                        obj.insert(
                                            "client_secret".to_string(),
                                            Value::String(secret.to_string()),
                                        );
                                    }
                                }
                            }
                            if is_form {
                                if let Some(obj) = body_val.as_object_mut() {
                                    obj.retain(|_, v| !v.is_null());
                                }
                                req = req.form(&body_val);
                            } else {
                                req = req.json(&body_val);
                            }
                        }
                    }

                    let resp = req
                        .send()
                        .await
                        .map_err(|e| VcrError::Replay(format!("{}: {e}", interaction.name)))?;
                    let actual_status = resp.status().as_u16();
                    let resp_ct = resp
                        .headers()
                        .get(reqwest::header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_ascii_lowercase();
                    let raw_bytes = resp.bytes().await.unwrap_or_default();
                    let actual_body: Option<Value> = if raw_bytes.is_empty() {
                        Some(Value::String(String::new()))
                    } else if resp_ct.contains("protobuf") {
                        Some(serde_json::json!({
                            "protobuf_bytes_len": raw_bytes.len(),
                            "protobuf_b64": base64::engine::general_purpose::STANDARD.encode(&raw_bytes),
                        }))
                    } else {
                        serde_json::from_slice::<Value>(&raw_bytes).ok()
                    };

                    if actual_status == 200 {
                        if let Some(tok) = actual_body
                            .as_ref()
                            .and_then(|b| b.get("access_token"))
                            .and_then(Value::as_str)
                        {
                            if interaction.name == "oauth-client-credentials-success" {
                                captured_zerobus_token = Some(tok.to_string());
                            } else if interaction.name == "oauth-workspace-scoped-success" {
                                captured_workspace_token = Some(tok.to_string());
                            }
                        }
                    }

                    if actual_status != interaction.response.status {
                        let msg = format!(
                            "{}: expected HTTP {}, got {} ({actual_body:?})",
                            interaction.name, interaction.response.status, actual_status
                        );
                        if opts.strict_diff {
                            conformance_diffs.push(msg);
                        } else {
                            return Err(VcrError::Replay(msg));
                        }
                    } else if opts.strict_diff {
                        if let (Some(exp_body), Some(act_body)) =
                            (&interaction.response.body, &actual_body)
                        {
                            for d in diff_json_shape(exp_body, act_body, "") {
                                conformance_diffs.push(format!("{}: {d}", interaction.name));
                            }
                        }
                    }
                    interactions_replayed += 1;
                }
            }
        }

        Ok(ReplayReport {
            cassettes_loaded: cassettes.len(),
            interactions_verified,
            interactions_replayed,
            conformance_diffs,
        })
    }
}

fn build_otlp_trace_request_bytes(body: &Value) -> Vec<u8> {
    let mut resource_spans = Vec::new();
    if let Some(rs_arr) = body.get("resourceSpans").and_then(Value::as_array) {
        for rs in rs_arr {
            let attrs = rs
                .pointer("/resource/attributes")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|kv| {
                            let k = kv.get("key")?.as_str()?.to_string();
                            let sv = kv.pointer("/value/stringValue")?.as_str()?.to_string();
                            Some(KeyValue {
                                key: k,
                                value: Some(AnyValue {
                                    value: Some(AnyVal::StringValue(sv)),
                                }),
                            })
                        })
                        .collect()
                })
                .unwrap_or_default();

            let spans = rs
                .get("scopeSpans")
                .and_then(Value::as_array)
                .map(|ss_arr| {
                    ss_arr
                        .iter()
                        .map(|ss| {
                            let inner_spans = ss
                                .get("spans")
                                .and_then(Value::as_array)
                                .map(|sp_arr| {
                                    sp_arr
                                        .iter()
                                        .map(|sp| Span {
                                            trace_id: vec![1; 16],
                                            span_id: vec![2; 8],
                                            trace_state: String::new(),
                                            parent_span_id: vec![],
                                            name: sp
                                                .get("name")
                                                .and_then(Value::as_str)
                                                .unwrap_or("span")
                                                .to_string(),
                                            kind: 1,
                                            start_time_unix_nano: 1_796_904_200_000_000_000,
                                            end_time_unix_nano: 1_796_904_200_005_000_000,
                                            attributes: vec![],
                                            dropped_attributes_count: 0,
                                            events: vec![],
                                            dropped_events_count: 0,
                                            status: Some(OtlpStatus {
                                                message: String::new(),
                                                code: 1,
                                            }),
                                        })
                                        .collect()
                                })
                                .unwrap_or_default();
                            ScopeSpans {
                                scope: None,
                                spans: inner_spans,
                                schema_url: String::new(),
                            }
                        })
                        .collect()
                })
                .unwrap_or_default();

            resource_spans.push(ResourceSpans {
                resource: Some(Resource {
                    attributes: attrs,
                    dropped_attributes_count: 0,
                }),
                scope_spans: spans,
                schema_url: String::new(),
            });
        }
    }
    ExportTraceServiceRequest { resource_spans }.encode_to_vec()
}

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Float32Array, Float64Array, Int32Array,
    Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::FlightDescriptor;
use base64::Engine;
use futures::StreamExt;
use prost::Message;
use serde_json::{json, Map, Value};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::MetadataValue;
use tonic::transport::{ClientTlsConfig, Endpoint};
use tonic::Request;
use tonic_types::StatusExt;
use zerobus_auth::{build_zerobus_authorization_details, ensure_crypto_provider};
use zerobus_proto::pb::databricks::zerobus::zerobus_client::ZerobusClient;
use zerobus_proto::pb::databricks::zerobus::{
    ephemeral_stream_request, ephemeral_stream_response, ingest_record_request,
    CreateIngestStreamRequest, EphemeralStreamRequest, IngestRecordRequest, RecordType,
};
use zerobus_proto::pb::opentelemetry::proto::collector::trace::v1::any_value::Value as AnyVal;
use zerobus_proto::pb::opentelemetry::proto::collector::trace::v1::{
    AnyValue, ExportTraceServiceRequest, KeyValue, Resource, ResourceSpans, ScopeSpans, Span,
    Status as OtlpStatus,
};
use zerobus_proto::{ColumnType, FlightIngestMetadata, ProtoSchema, TableIdentifier, TableSchema};
use zerobus_vcr::{
    inspect_jwt_claims_shape, VcrInteraction, VcrRecorder, VcrReplayer, VcrRequest, VcrResponse,
};

#[derive(Debug, Clone)]
pub struct CaptureArgs {
    pub workspace_url: String,
    pub zerobus_endpoint: Option<String>,
    pub otlp_endpoint: Option<String>,
    pub rest_endpoint: Option<String>,
    pub client_id: String,
    pub client_secret: String,
    pub readonly_client_id: Option<String>,
    pub readonly_client_secret: Option<String>,
    pub table: String,
    pub otlp_table: Option<String>,
    pub workspace_id: Option<String>,
    pub uc_token: Option<String>,
    pub out: PathBuf,
}

pub async fn run_vcr_capture(args: CaptureArgs) -> Result<(), String> {
    ensure_crypto_provider();
    let table_id = TableIdentifier::parse(&args.table).map_err(|e| e.to_string())?;
    let ws_base = args.workspace_url.trim_end_matches('/').to_string();
    let zb_base = args
        .zerobus_endpoint
        .as_deref()
        .unwrap_or(&ws_base)
        .trim_end_matches('/')
        .to_string();
    // Official Databricks OTLP ingest lives on the Zerobus endpoint (<ws-id>.zerobus.<region>.cloud.databricks.com).
    let otlp_base = args
        .otlp_endpoint
        .as_deref()
        .unwrap_or(&zb_base)
        .trim_end_matches('/')
        .to_string();
    let rest_base = args
        .rest_endpoint
        .as_deref()
        .unwrap_or(&zb_base)
        .trim_end_matches('/')
        .to_string();

    let http = reqwest::Client::new();
    std::fs::create_dir_all(&args.out)
        .map_err(|e| format!("failed creating {}: {e}", args.out.display()))?;

    // 1. OAuth /oidc/v1/token (Zerobus-scoped + workspace-scoped + bad secret 401 + optional readonly SP)
    let (zb_token_opt, ws_token_opt, oauth_cassette_path) =
        capture_oauth(&http, &ws_base, &table_id, &args).await?;

    let zb_token = zb_token_opt.ok_or_else(|| {
        "Zerobus-scoped OAuth token exchange failed; inspect 01_oauth_token.json".to_string()
    })?;
    let uc_token = ws_token_opt.as_deref().unwrap_or(&zb_token);

    // 2. Unity Catalog GET /api/2.1/unity-catalog/tables/{full_name}
    let (schema_opt, uc_cassette_path) = capture_uc_metadata(
        &http,
        &ws_base,
        uc_token,
        args.uc_token.as_deref(),
        &table_id,
        &args.out,
    )
    .await?;

    let schema = schema_opt.unwrap_or_else(|| TableSchema {
        table: table_id.clone(),
        columns: vec![],
    });

    // 3. Zerobus gRPC EphemeralStream (valid 1-row + SchemaValidationCause + UNAUTHENTICATED)
    let grpc_cassette_path =
        capture_grpc_ephemeral(&zb_base, &zb_token, &table_id, &schema, &args.out).await?;

    // 4. Arrow Flight (GetSchema 4052 UNIMPLEMENTED + real 1-row DoPut)
    let flight_cassette_path =
        capture_arrow_flight(&zb_base, &zb_token, &table_id, &schema, &args.out).await?;

    // 5. OTLP HTTP /v1/traces against Zerobus endpoint
    let otlp_target = args
        .otlp_table
        .as_deref()
        .unwrap_or(&args.table)
        .to_string();
    let otlp_cassette_path =
        capture_otlp_http(&http, &otlp_base, &zb_token, &otlp_target, &args.out).await?;

    // 6. Zerobus REST POST /zerobus/v1/tables/{full_name}/insert
    let rest_cassette_path =
        capture_rest_insert(&http, &rest_base, &zb_token, &table_id, &schema, &args.out).await?;

    let written_paths = vec![
        oauth_cassette_path,
        uc_cassette_path,
        grpc_cassette_path,
        flight_cassette_path,
        otlp_cassette_path,
        rest_cassette_path,
    ];

    // Audit every written cassette to guarantee zero unredacted secrets/hostnames on disk.
    let report = match VcrReplayer::new(&args.out).load_and_audit() {
        Ok(r) => r,
        Err(e) => {
            for p in &written_paths {
                let _ = std::fs::remove_file(p);
            }
            return Err(format!(
                "post-capture scrub audit failed (deleted unverified cassettes): {e}"
            ));
        }
    };

    let summary = json!({
        "cassettes_written": written_paths
            .iter()
            .map(|p| p.display().to_string())
            .collect::<Vec<_>>(),
        "cassettes_audited": report.len(),
        "audit_status": "clean",
    });
    println!(
        "{}",
        serde_json::to_string_pretty(&summary).map_err(|e| e.to_string())?
    );
    Ok(())
}

async fn capture_oauth(
    http: &reqwest::Client,
    ws_base: &str,
    table_id: &TableIdentifier,
    args: &CaptureArgs,
) -> Result<(Option<String>, Option<String>, PathBuf), String> {
    let mut rec = VcrRecorder::new(format!("OAuth 2.0 /oidc/v1/token capture from {ws_base}"));
    let auth_details = build_zerobus_authorization_details(table_id);
    let resource = args
        .workspace_id
        .as_deref()
        .map(|id| format!("api://databricks/workspaces/{id}/zerobusDirectWriteApi"));

    let mut form_pairs: Vec<(&str, String)> = vec![
        ("grant_type", "client_credentials".to_string()),
        ("scope", "all-apis".to_string()),
        ("authorization_details", auth_details.clone()),
    ];
    if let Some(ref res_uri) = resource {
        form_pairs.push(("resource", res_uri.clone()));
    }

    let resp = http
        .post(format!("{ws_base}/oidc/v1/token"))
        .basic_auth(&args.client_id, Some(&args.client_secret))
        .form(&form_pairs)
        .send()
        .await
        .map_err(|e| format!("OAuth request failed: {e}"))?;

    let status = resp.status().as_u16();
    let resp_headers = collect_reqwest_headers(resp.headers());
    let body_text = resp.text().await.unwrap_or_default();
    let body_json: Value =
        serde_json::from_str(&body_text).unwrap_or_else(|_| Value::String(body_text.clone()));

    let access_token = body_json
        .get("access_token")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let claims_shape = access_token.as_deref().and_then(inspect_jwt_claims_shape);

    let mut req_headers = BTreeMap::new();
    req_headers.insert(
        "content-type".to_string(),
        "application/x-www-form-urlencoded".to_string(),
    );
    req_headers.insert("authorization".to_string(), "Basic [REDACTED]".to_string());

    rec.record(VcrInteraction {
        name: "oauth-client-credentials-success".to_string(),
        protocol: Some("http".to_string()),
        request: VcrRequest {
            method: "POST".to_string(),
            path: "/oidc/v1/token".to_string(),
            headers: req_headers.clone(),
            body: Some(json!({
                "grant_type": "client_credentials",
                "client_id": args.client_id,
                "client_secret": "[REDACTED]",
                "scope": "all-apis",
                "resource": resource,
                "authorization_details": auth_details,
            })),
        },
        response: VcrResponse {
            status,
            headers: resp_headers,
            body: Some(body_json),
        },
        grpc_code: None,
        grpc_message: None,
        grpc_status_details_b64: None,
        grpc_error_info: None,
        response_metadata: None,
        extra: claims_shape.map(|c| json!({ "jwt_claims_shape": c })),
    });

    // Workspace-scoped token (for UC REST API /api/2.1/unity-catalog/tables/...)
    let ws_resp = http
        .post(format!("{ws_base}/oidc/v1/token"))
        .basic_auth(&args.client_id, Some(&args.client_secret))
        .form(&[("grant_type", "client_credentials"), ("scope", "all-apis")])
        .send()
        .await
        .map_err(|e| format!("Workspace OAuth request failed: {e}"))?;
    let ws_status = ws_resp.status().as_u16();
    let ws_headers = collect_reqwest_headers(ws_resp.headers());
    let ws_text = ws_resp.text().await.unwrap_or_default();
    let ws_json: Value =
        serde_json::from_str(&ws_text).unwrap_or_else(|_| Value::String(ws_text.clone()));
    let ws_token = ws_json
        .get("access_token")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    rec.record(VcrInteraction {
        name: "oauth-workspace-scoped-success".to_string(),
        protocol: Some("http".to_string()),
        request: VcrRequest {
            method: "POST".to_string(),
            path: "/oidc/v1/token".to_string(),
            headers: req_headers.clone(),
            body: Some(json!({
                "grant_type": "client_credentials",
                "client_id": args.client_id,
                "client_secret": "[REDACTED]",
                "scope": "all-apis",
            })),
        },
        response: VcrResponse {
            status: ws_status,
            headers: ws_headers,
            body: Some(ws_json),
        },
        grpc_code: None,
        grpc_message: None,
        grpc_status_details_b64: None,
        grpc_error_info: None,
        response_metadata: None,
        extra: None,
    });

    // Forced bad-secret 401
    let bad_resp = http
        .post(format!("{ws_base}/oidc/v1/token"))
        .basic_auth(&args.client_id, Some("invalid-capture-secret"))
        .form(&[("grant_type", "client_credentials"), ("scope", "all-apis")])
        .send()
        .await
        .map_err(|e| format!("OAuth bad-secret request failed: {e}"))?;
    let bad_status = bad_resp.status().as_u16();
    let bad_body: Value = bad_resp.json().await.unwrap_or(Value::Null);
    rec.record(VcrInteraction {
        name: "oauth-bad-secret-401".to_string(),
        protocol: Some("http".to_string()),
        request: VcrRequest {
            method: "POST".to_string(),
            path: "/oidc/v1/token".to_string(),
            headers: req_headers.clone(),
            body: Some(json!({
                "grant_type": "client_credentials",
                "client_id": args.client_id,
                "client_secret": "[REDACTED]",
            })),
        },
        response: VcrResponse {
            status: bad_status,
            headers: BTreeMap::new(),
            body: Some(bad_body),
        },
        grpc_code: None,
        grpc_message: None,
        grpc_status_details_b64: None,
        grpc_error_info: None,
        response_metadata: None,
        extra: None,
    });

    // Optional readonly SP missing MODIFY
    if let (Some(ro_id), Some(ro_secret)) = (
        args.readonly_client_id.as_deref(),
        args.readonly_client_secret.as_deref(),
    ) {
        let ro_resp = http
            .post(format!("{ws_base}/oidc/v1/token"))
            .basic_auth(ro_id, Some(ro_secret))
            .form(&form_pairs)
            .send()
            .await
            .map_err(|e| format!("OAuth readonly SP request failed: {e}"))?;
        let ro_status = ro_resp.status().as_u16();
        let ro_body: Value = ro_resp.json().await.unwrap_or(Value::Null);
        rec.record(VcrInteraction {
            name: "oauth-missing-modify-denied".to_string(),
            protocol: Some("http".to_string()),
            request: VcrRequest {
                method: "POST".to_string(),
                path: "/oidc/v1/token".to_string(),
                headers: req_headers,
                body: Some(json!({
                    "grant_type": "client_credentials",
                    "client_id": ro_id,
                    "client_secret": "[REDACTED]",
                    "scope": "all-apis",
                    "authorization_details": auth_details,
                })),
            },
            response: VcrResponse {
                status: ro_status,
                headers: BTreeMap::new(),
                body: Some(ro_body),
            },
            grpc_code: None,
            grpc_message: None,
            grpc_status_details_b64: None,
            grpc_error_info: None,
            response_metadata: None,
            extra: None,
        });
    }

    let path = args.out.join("01_oauth_token.json");
    rec.save_to_file(&path).map_err(|e| e.to_string())?;
    Ok((access_token, ws_token, path))
}

async fn capture_uc_metadata(
    http: &reqwest::Client,
    ws_base: &str,
    sp_workspace_token: &str,
    entitled_uc_token: Option<&str>,
    table_id: &TableIdentifier,
    out_dir: &std::path::Path,
) -> Result<(Option<TableSchema>, PathBuf), String> {
    let mut rec = VcrRecorder::new(format!(
        "Unity Catalog table metadata capture for {}",
        table_id.full_name()
    ));
    let req_path = format!("/api/2.1/unity-catalog/tables/{}", table_id.full_name());
    let mut req_headers = BTreeMap::new();
    req_headers.insert("authorization".to_string(), "Bearer [REDACTED]".to_string());

    // Record SP token response (Databricks returns 403 if SP lacks workspace-access entitlement).
    let sp_resp = http
        .get(format!("{ws_base}{req_path}"))
        .bearer_auth(sp_workspace_token)
        .send()
        .await
        .map_err(|e| format!("UC metadata request failed: {e}"))?;
    let sp_status = sp_resp.status().as_u16();
    let sp_headers = collect_reqwest_headers(sp_resp.headers());
    let sp_text = sp_resp.text().await.unwrap_or_default();
    let sp_body: Value =
        serde_json::from_str(&sp_text).unwrap_or_else(|_| Value::String(sp_text.clone()));
    let mut parsed_schema = ProtoSchema::from_uc_json(&sp_body).ok();

    let sp_interaction_name = if sp_status == 200 {
        "uc-get-table-metadata".to_string()
    } else {
        "uc-get-table-metadata-sp-forbidden".to_string()
    };
    rec.record(VcrInteraction {
        name: sp_interaction_name,
        protocol: Some("http".to_string()),
        request: VcrRequest {
            method: "GET".to_string(),
            path: req_path.clone(),
            headers: req_headers.clone(),
            body: None,
        },
        response: VcrResponse {
            status: sp_status,
            headers: sp_headers,
            body: Some(sp_body),
        },
        grpc_code: None,
        grpc_message: None,
        grpc_status_details_b64: None,
        grpc_error_info: None,
        response_metadata: None,
        extra: Some(json!({
            "proto_schema_parsed": parsed_schema.is_some(),
            "column_count": parsed_schema.as_ref().map(|s| s.columns.len()).unwrap_or(0),
        })),
    });

    // When SP lacks workspace-access entitlement, fetch with optional entitled UC token (200 OK).
    if parsed_schema.is_none() {
        if let Some(uc_tok) = entitled_uc_token {
            let uc_resp = http
                .get(format!("{ws_base}{req_path}"))
                .bearer_auth(uc_tok)
                .send()
                .await
                .map_err(|e| format!("Entitled UC metadata request failed: {e}"))?;
            let status = uc_resp.status().as_u16();
            let resp_headers = collect_reqwest_headers(uc_resp.headers());
            let raw_text = uc_resp.text().await.unwrap_or_default();
            let body: Value =
                serde_json::from_str(&raw_text).unwrap_or_else(|_| Value::String(raw_text.clone()));
            parsed_schema = ProtoSchema::from_uc_json(&body).ok();

            rec.record(VcrInteraction {
                name: "uc-get-table-metadata".to_string(),
                protocol: Some("http".to_string()),
                request: VcrRequest {
                    method: "GET".to_string(),
                    path: req_path,
                    headers: req_headers,
                    body: None,
                },
                response: VcrResponse {
                    status,
                    headers: resp_headers,
                    body: Some(body),
                },
                grpc_code: None,
                grpc_message: None,
                grpc_status_details_b64: None,
                grpc_error_info: None,
                response_metadata: None,
                extra: Some(json!({
                    "proto_schema_parsed": parsed_schema.is_some(),
                    "column_count": parsed_schema.as_ref().map(|s| s.columns.len()).unwrap_or(0),
                })),
            });
        }
    }

    let path = out_dir.join("02_uc_table_metadata.json");
    rec.save_to_file(&path).map_err(|e| e.to_string())?;
    Ok((parsed_schema, path))
}

async fn connect_grpc_endpoint(base_url: &str) -> Result<tonic::transport::Channel, String> {
    let mut ep = Endpoint::from_shared(base_url.to_string())
        .map_err(|e| format!("invalid gRPC endpoint {base_url}: {e}"))?;
    if base_url.starts_with("https://") {
        ep = ep
            .tls_config(ClientTlsConfig::new().with_webpki_roots())
            .map_err(|e| format!("gRPC TLS config failed: {e}"))?;
    }
    ep.connect()
        .await
        .map_err(|e| format!("gRPC connect to {base_url} failed: {e}"))
}

async fn capture_grpc_ephemeral(
    zb_base: &str,
    token: &str,
    table_id: &TableIdentifier,
    schema: &TableSchema,
    out_dir: &std::path::Path,
) -> Result<PathBuf, String> {
    let mut rec = VcrRecorder::new(format!(
        "Zerobus gRPC EphemeralStream capture for {}",
        table_id.full_name()
    ));
    let channel = connect_grpc_endpoint(zb_base).await?;

    let valid_row = build_sample_row(schema, "vcr-grpc");

    // 1. Valid 1-row JSON stream (official SDK sets record_type=JSON and descriptor_proto=None)
    rec.record(
        run_single_grpc_probe(
            channel.clone(),
            "grpc-ephemeral-valid-json",
            token,
            &table_id.full_name(),
            valid_row.clone(),
        )
        .await,
    );

    // 2. Forced FieldNotInTable
    let mut unknown_row = valid_row.clone();
    if let Some(obj) = unknown_row.as_object_mut() {
        obj.insert("bogus_capture_col".to_string(), json!("unexpected"));
    }
    rec.record(
        run_single_grpc_probe(
            channel.clone(),
            "grpc-ephemeral-field-not-in-table",
            token,
            &table_id.full_name(),
            unknown_row,
        )
        .await,
    );

    // 3. Forced MissingRequiredColumn
    if let Some(req_col) = schema.columns.iter().find(|c| !c.nullable) {
        let mut missing_row = valid_row.clone();
        if let Some(obj) = missing_row.as_object_mut() {
            obj.remove(&req_col.name);
        }
        rec.record(
            run_single_grpc_probe(
                channel.clone(),
                "grpc-ephemeral-missing-required-column",
                token,
                &table_id.full_name(),
                missing_row,
            )
            .await,
        );
    }

    // 4. Forced TypeIncompatible
    if let Some(type_row) = build_type_mismatch_row(schema, &valid_row) {
        rec.record(
            run_single_grpc_probe(
                channel.clone(),
                "grpc-ephemeral-type-incompatible",
                token,
                &table_id.full_name(),
                type_row,
            )
            .await,
        );
    }

    // 5. Forced UNAUTHENTICATED
    rec.record(
        run_single_grpc_probe(
            channel,
            "grpc-ephemeral-unauthenticated",
            "invalid-bearer-token-capture",
            &table_id.full_name(),
            valid_row,
        )
        .await,
    );

    let path = out_dir.join("03_grpc_ephemeral_stream.json");
    rec.save_to_file(&path).map_err(|e| e.to_string())?;
    Ok(path)
}

async fn run_single_grpc_probe(
    channel: tonic::transport::Channel,
    name: &str,
    token: &str,
    table_name: &str,
    row: Value,
) -> VcrInteraction {
    let mut client = ZerobusClient::new(channel);
    let (tx, rx) = mpsc::channel(8);
    let mut req = Request::new(ReceiverStream::new(rx));
    if let Ok(mv) = MetadataValue::try_from(format!("Bearer {token}").as_str()) {
        req.metadata_mut().insert("authorization", mv);
    }
    if let Ok(mv) = MetadataValue::try_from(table_name) {
        req.metadata_mut()
            .insert("x-databricks-zerobus-table-name", mv);
    }

    let mut req_headers = BTreeMap::new();
    req_headers.insert("authorization".to_string(), "Bearer [REDACTED]".to_string());
    req_headers.insert(
        "x-databricks-zerobus-table-name".to_string(),
        table_name.to_string(),
    );

    let mut grpc_code = Some(0i32);
    let mut grpc_message = None;
    let mut grpc_status_details_b64 = None;
    let mut grpc_error_info = None;
    let mut response_metadata = None;
    let mut resp_body = None;

    // Match official SDK handshake: open RPC stream first, wait for response headers, then send CreateIngestStreamRequest.
    match client.ephemeral_stream(req).await {
        Err(status) => {
            capture_tonic_status(
                &status,
                &mut grpc_code,
                &mut grpc_message,
                &mut grpc_status_details_b64,
                &mut grpc_error_info,
                &mut response_metadata,
            );
        }
        Ok(resp) => {
            let mut stream = resp.into_inner();
            let _ = tx
                .send(EphemeralStreamRequest {
                    payload: Some(ephemeral_stream_request::Payload::CreateStream(
                        CreateIngestStreamRequest {
                            table_name: Some(table_name.to_string()),
                            descriptor_proto: None,
                            record_type: Some(RecordType::Json as i32),
                            avro_schema_json: None,
                        },
                    )),
                })
                .await;

            match stream.next().await {
                Some(Ok(create_frame)) => {
                    let created_stream_id = match create_frame.payload {
                        Some(ephemeral_stream_response::Payload::CreateStreamResponse(r)) => {
                            r.stream_id
                        }
                        _ => None,
                    };
                    let _ = tx
                        .send(EphemeralStreamRequest {
                            payload: Some(ephemeral_stream_request::Payload::IngestRecord(
                                IngestRecordRequest {
                                    offset_id: Some(0),
                                    record: Some(ingest_record_request::Record::JsonRecord(
                                        row.to_string(),
                                    )),
                                },
                            )),
                        })
                        .await;
                    match tokio::time::timeout(std::time::Duration::from_secs(15), stream.next())
                        .await
                    {
                        Ok(Some(Ok(ack_frame))) => {
                            let ack_offset = match ack_frame.payload {
                                Some(ephemeral_stream_response::Payload::IngestRecordResponse(
                                    r,
                                )) => r.durability_ack_up_to_offset,
                                _ => None,
                            };
                            resp_body = Some(json!({
                                "stream_created": created_stream_id.is_some(),
                                "durability_ack_up_to_offset": ack_offset,
                            }));
                        }
                        Ok(Some(Err(status))) => {
                            capture_tonic_status(
                                &status,
                                &mut grpc_code,
                                &mut grpc_message,
                                &mut grpc_status_details_b64,
                                &mut grpc_error_info,
                                &mut response_metadata,
                            );
                        }
                        Ok(None) => {
                            grpc_code = Some(13);
                            grpc_message =
                                Some("stream closed before IngestRecordResponse".to_string());
                        }
                        Err(_) => {
                            grpc_code = Some(4);
                            grpc_message =
                                Some("timed out waiting for IngestRecordResponse".to_string());
                        }
                    }
                }
                Some(Err(status)) => {
                    capture_tonic_status(
                        &status,
                        &mut grpc_code,
                        &mut grpc_message,
                        &mut grpc_status_details_b64,
                        &mut grpc_error_info,
                        &mut response_metadata,
                    );
                }
                None => {
                    grpc_code = Some(13);
                    grpc_message =
                        Some("stream closed before CreateIngestStreamResponse".to_string());
                }
            }
            drop(tx);
        }
    }

    VcrInteraction {
        name: name.to_string(),
        protocol: Some("grpc".to_string()),
        request: VcrRequest {
            method: "POST".to_string(),
            path: "/databricks.zerobus.Zerobus/EphemeralStream".to_string(),
            headers: req_headers,
            body: Some(json!({ "table_name": table_name, "record": row })),
        },
        response: VcrResponse {
            status: 0,
            headers: BTreeMap::new(),
            body: resp_body,
        },
        grpc_code,
        grpc_message,
        grpc_status_details_b64,
        grpc_error_info,
        response_metadata,
        extra: None,
    }
}

async fn capture_arrow_flight(
    zb_base: &str,
    token: &str,
    table_id: &TableIdentifier,
    schema: &TableSchema,
    out_dir: &std::path::Path,
) -> Result<PathBuf, String> {
    let mut rec = VcrRecorder::new(format!("Arrow Flight capture for {}", table_id.full_name()));
    let channel = connect_grpc_endpoint(zb_base).await?;
    let mut flight = FlightServiceClient::new(channel);

    let mut req_headers = BTreeMap::new();
    req_headers.insert("authorization".to_string(), "Bearer [REDACTED]".to_string());
    req_headers.insert(
        "x-databricks-zerobus-table-name".to_string(),
        table_id.full_name(),
    );

    // 1. GetSchema
    let descriptor = FlightDescriptor::new_path(vec![
        table_id.catalog.clone(),
        table_id.schema.clone(),
        table_id.table.clone(),
    ]);
    let mut gs_req = Request::new(descriptor);
    if let Ok(mv) = MetadataValue::try_from(format!("Bearer {token}").as_str()) {
        gs_req.metadata_mut().insert("authorization", mv);
    }
    if let Ok(mv) = MetadataValue::try_from(table_id.full_name().as_str()) {
        gs_req
            .metadata_mut()
            .insert("x-databricks-zerobus-table-name", mv);
    }

    let mut gs_code = Some(0i32);
    let mut gs_msg = None;
    let mut gs_b64 = None;
    let mut gs_info = None;
    let mut gs_meta = None;
    let mut gs_body = None;
    match flight.get_schema(gs_req).await {
        Ok(resp) => {
            let inner = resp.into_inner();
            gs_body = Some(json!({ "schema_bytes_len": inner.schema.len() }));
        }
        Err(status) => {
            capture_tonic_status(
                &status,
                &mut gs_code,
                &mut gs_msg,
                &mut gs_b64,
                &mut gs_info,
                &mut gs_meta,
            );
        }
    }
    rec.record(VcrInteraction {
        name: "flight-get-schema".to_string(),
        protocol: Some("arrow-flight".to_string()),
        request: VcrRequest {
            method: "POST".to_string(),
            path: "/arrow.flight.protocol.FlightService/GetSchema".to_string(),
            headers: req_headers.clone(),
            body: Some(json!({ "path": [table_id.catalog, table_id.schema, table_id.table] })),
        },
        response: VcrResponse {
            status: 0,
            headers: BTreeMap::new(),
            body: gs_body,
        },
        grpc_code: gs_code,
        grpc_message: gs_msg,
        grpc_status_details_b64: gs_b64,
        grpc_error_info: gs_info,
        response_metadata: gs_meta,
        extra: None,
    });

    // 2. DoPut (fail loudly rather than faking grpc_code=0 if UC schema wasn't fetched)
    if schema.columns.is_empty() {
        return Err(format!(
            "Arrow Flight DoPut aborted: table schema for '{}' has 0 columns (check UC metadata capture)",
            table_id.full_name()
        ));
    }

    let mut put_code = Some(0i32);
    let mut put_msg = None;
    let mut put_b64 = None;
    let mut put_info = None;
    let mut put_meta = None;
    let mut put_body = None;

    let batch = build_sample_arrow_batch(schema)?;
    let meta = serde_json::to_vec(&FlightIngestMetadata {
        table_name: table_id.full_name(),
        stream_id: Some("vcr-capture-0".to_string()),
        lane_id: Some(0),
    })
    .map_err(|e| e.to_string())?;
    let put_desc = FlightDescriptor::new_cmd(meta);
    let stream = FlightDataEncoderBuilder::new()
        .with_flight_descriptor(Some(put_desc))
        .build(futures::stream::iter(vec![Ok(batch)]))
        .filter_map(|r| async move { r.ok() });
    let mut put_req = Request::new(stream);
    if let Ok(mv) = MetadataValue::try_from(format!("Bearer {token}").as_str()) {
        put_req.metadata_mut().insert("authorization", mv);
    }
    if let Ok(mv) = MetadataValue::try_from(table_id.full_name().as_str()) {
        put_req
            .metadata_mut()
            .insert("x-databricks-zerobus-table-name", mv);
    }

    match flight.do_put(put_req).await {
        Ok(resp) => {
            let mut out_stream = resp.into_inner();
            let mut acks: Vec<Value> = Vec::new();
            while let Some(item) = out_stream.next().await {
                match item {
                    Ok(put_res) => {
                        let parsed = serde_json::from_slice::<Value>(&put_res.app_metadata)
                            .unwrap_or_else(|_| {
                                json!({
                                    "app_metadata_b64": base64::engine::general_purpose::STANDARD.encode(&put_res.app_metadata)
                                })
                            });
                        acks.push(parsed);
                    }
                    Err(status) => {
                        capture_tonic_status(
                            &status,
                            &mut put_code,
                            &mut put_msg,
                            &mut put_b64,
                            &mut put_info,
                            &mut put_meta,
                        );
                        break;
                    }
                }
            }
            put_body = Some(json!({ "put_results": acks }));
        }
        Err(status) => {
            capture_tonic_status(
                &status,
                &mut put_code,
                &mut put_msg,
                &mut put_b64,
                &mut put_info,
                &mut put_meta,
            );
        }
    }

    rec.record(VcrInteraction {
        name: "flight-do-put-1-row".to_string(),
        protocol: Some("arrow-flight".to_string()),
        request: VcrRequest {
            method: "POST".to_string(),
            path: "/arrow.flight.protocol.FlightService/DoPut".to_string(),
            headers: req_headers,
            body: Some(json!({ "table_name": table_id.full_name(), "rows": 1 })),
        },
        response: VcrResponse {
            status: 0,
            headers: BTreeMap::new(),
            body: put_body,
        },
        grpc_code: put_code,
        grpc_message: put_msg,
        grpc_status_details_b64: put_b64,
        grpc_error_info: put_info,
        response_metadata: put_meta,
        extra: None,
    });

    let path = out_dir.join("04_arrow_flight.json");
    rec.save_to_file(&path).map_err(|e| e.to_string())?;
    Ok(path)
}

async fn capture_otlp_http(
    http: &reqwest::Client,
    otlp_base: &str,
    token: &str,
    otlp_table: &str,
    out_dir: &std::path::Path,
) -> Result<PathBuf, String> {
    let mut rec = VcrRecorder::new(format!("OTLP /v1/traces capture for {otlp_table}"));

    let proto_req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key: "service.name".to_string(),
                    value: Some(AnyValue {
                        value: Some(AnyVal::StringValue("zerobus-vcr-capture".to_string())),
                    }),
                }],
                dropped_attributes_count: 0,
            }),
            scope_spans: vec![ScopeSpans {
                scope: None,
                spans: vec![Span {
                    trace_id: vec![
                        0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67,
                        0x89, 0xab, 0xcd, 0xef,
                    ],
                    span_id: vec![0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef],
                    trace_state: String::new(),
                    parent_span_id: vec![],
                    name: "vcr.capture.span".to_string(),
                    kind: 1,
                    start_time_unix_nano: 1_796_904_200_000_000_000,
                    end_time_unix_nano: 1_796_904_200_005_000_000,
                    attributes: vec![],
                    dropped_attributes_count: 0,
                    events: vec![],
                    dropped_events_count: 0,
                    status: Some(OtlpStatus {
                        message: "ok".to_string(),
                        code: 1,
                    }),
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    let proto_bytes = proto_req.encode_to_vec();

    let resp = http
        .post(format!("{otlp_base}/v1/traces"))
        .bearer_auth(token)
        .header("content-type", "application/x-protobuf")
        .header("x-databricks-zerobus-table-name", otlp_table)
        .body(proto_bytes)
        .send()
        .await
        .map_err(|e| format!("OTLP /v1/traces (protobuf) failed: {e}"))?;

    let status = resp.status().as_u16();
    let resp_headers = collect_reqwest_headers(resp.headers());
    let raw_bytes = resp.bytes().await.unwrap_or_default();
    let resp_body = if raw_bytes.is_empty() {
        Value::String(String::new())
    } else if let Ok(v) = serde_json::from_slice::<Value>(&raw_bytes) {
        v
    } else {
        json!({
            "protobuf_bytes_len": raw_bytes.len(),
            "protobuf_b64": base64::engine::general_purpose::STANDARD.encode(&raw_bytes),
        })
    };

    let mut req_headers = BTreeMap::new();
    req_headers.insert("authorization".to_string(), "Bearer [REDACTED]".to_string());
    req_headers.insert(
        "content-type".to_string(),
        "application/x-protobuf".to_string(),
    );
    req_headers.insert(
        "x-databricks-zerobus-table-name".to_string(),
        otlp_table.to_string(),
    );

    rec.record(VcrInteraction {
        name: "otlp-http-v1-traces".to_string(),
        protocol: Some("http".to_string()),
        request: VcrRequest {
            method: "POST".to_string(),
            path: "/v1/traces".to_string(),
            headers: req_headers,
            body: Some(json!({
                "resourceSpans": [{
                    "resource": {
                        "attributes": [{
                            "key": "service.name",
                            "value": { "stringValue": "zerobus-vcr-capture" }
                        }]
                    },
                    "scopeSpans": [{
                        "spans": [{
                            "traceId": "0123456789abcdef0123456789abcdef",
                            "spanId": "0123456789abcdef",
                            "name": "vcr.capture.span",
                            "startTimeUnixNano": "1796904200000000000",
                            "endTimeUnixNano": "1796904200005000000",
                            "status": { "code": 1 },
                            "attributes": []
                        }]
                    }]
                }]
            })),
        },
        response: VcrResponse {
            status,
            headers: resp_headers,
            body: Some(resp_body),
        },
        grpc_code: None,
        grpc_message: None,
        grpc_status_details_b64: None,
        grpc_error_info: None,
        response_metadata: None,
        extra: None,
    });

    let path = out_dir.join("05_otlp_traces.json");
    rec.save_to_file(&path).map_err(|e| e.to_string())?;
    Ok(path)
}

async fn capture_rest_insert(
    http: &reqwest::Client,
    zb_base: &str,
    token: &str,
    table_id: &TableIdentifier,
    schema: &TableSchema,
    out_dir: &std::path::Path,
) -> Result<PathBuf, String> {
    let mut rec = VcrRecorder::new(format!(
        "Zerobus REST /zerobus/v1/tables/{}/insert capture",
        table_id.full_name()
    ));
    let req_path = format!("/zerobus/v1/tables/{}/insert", table_id.full_name());
    let valid_row = build_sample_row(schema, "vcr-rest");

    let mut req_headers = BTreeMap::new();
    req_headers.insert("authorization".to_string(), "Bearer [REDACTED]".to_string());
    req_headers.insert("content-type".to_string(), "application/json".to_string());

    // 1. Valid 1-row insert
    let valid_payload = json!([valid_row.clone()]);
    let resp = http
        .post(format!("{zb_base}{req_path}"))
        .bearer_auth(token)
        .json(&valid_payload)
        .send()
        .await
        .map_err(|e| format!("REST insert request failed: {e}"))?;
    let status = resp.status().as_u16();
    let resp_headers = collect_reqwest_headers(resp.headers());
    let raw_text = resp.text().await.unwrap_or_default();
    let resp_body = if raw_text.trim().is_empty() {
        json!({})
    } else {
        serde_json::from_str(&raw_text).unwrap_or(Value::String(raw_text))
    };
    rec.record(VcrInteraction {
        name: "rest-insert-valid-record".to_string(),
        protocol: Some("http".to_string()),
        request: VcrRequest {
            method: "POST".to_string(),
            path: req_path.clone(),
            headers: req_headers.clone(),
            body: Some(valid_payload),
        },
        response: VcrResponse {
            status,
            headers: resp_headers,
            body: Some(resp_body),
        },
        grpc_code: None,
        grpc_message: None,
        grpc_status_details_b64: None,
        grpc_error_info: None,
        response_metadata: None,
        extra: None,
    });

    // 2. Schema reject (unknown column)
    let mut bad_row = valid_row;
    if let Some(obj) = bad_row.as_object_mut() {
        obj.insert("unexpected_field".to_string(), json!(true));
    }
    let bad_payload = json!([bad_row]);
    let bad_resp = http
        .post(format!("{zb_base}{req_path}"))
        .bearer_auth(token)
        .json(&bad_payload)
        .send()
        .await
        .map_err(|e| format!("REST insert schema-reject request failed: {e}"))?;
    let bad_status = bad_resp.status().as_u16();
    let bad_headers = collect_reqwest_headers(bad_resp.headers());
    let bad_text = bad_resp.text().await.unwrap_or_default();
    let bad_body = if bad_text.trim().is_empty() {
        json!({})
    } else {
        serde_json::from_str(&bad_text).unwrap_or(Value::String(bad_text))
    };
    rec.record(VcrInteraction {
        name: "rest-insert-unknown-column-reject".to_string(),
        protocol: Some("http".to_string()),
        request: VcrRequest {
            method: "POST".to_string(),
            path: req_path,
            headers: req_headers,
            body: Some(bad_payload),
        },
        response: VcrResponse {
            status: bad_status,
            headers: bad_headers,
            body: Some(bad_body),
        },
        grpc_code: None,
        grpc_message: None,
        grpc_status_details_b64: None,
        grpc_error_info: None,
        response_metadata: None,
        extra: None,
    });

    let path = out_dir.join("06_rest_insert.json");
    rec.save_to_file(&path).map_err(|e| e.to_string())?;
    Ok(path)
}

fn capture_tonic_status(
    status: &tonic::Status,
    grpc_code: &mut Option<i32>,
    grpc_message: &mut Option<String>,
    grpc_status_details_b64: &mut Option<String>,
    grpc_error_info: &mut Option<Value>,
    response_metadata: &mut Option<BTreeMap<String, String>>,
) {
    *grpc_code = Some(status.code() as i32);
    *grpc_message = Some(status.message().to_string());
    if let Some(bin) = status.metadata().get_bin("grpc-status-details-bin") {
        if let Ok(bytes) = bin.to_bytes() {
            *grpc_status_details_b64 =
                Some(base64::engine::general_purpose::STANDARD.encode(bytes));
        }
    }
    let details = status.get_error_details();
    if let Some(info) = details.error_info() {
        *grpc_error_info = Some(json!({
            "reason": info.reason,
            "domain": info.domain,
            "metadata": info.metadata,
        }));
    }
    let mut meta = BTreeMap::new();
    for kv in status.metadata().iter() {
        if let tonic::metadata::KeyAndValueRef::Ascii(k, v) = kv {
            if let Ok(s) = v.to_str() {
                meta.insert(k.as_str().to_string(), s.to_string());
            }
        }
    }
    if !meta.is_empty() {
        *response_metadata = Some(meta);
    }
}

fn collect_reqwest_headers(headers: &reqwest::header::HeaderMap) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for (k, v) in headers {
        if let Ok(s) = v.to_str() {
            map.insert(k.as_str().to_ascii_lowercase(), s.to_string());
        }
    }
    map
}

fn build_sample_row(schema: &TableSchema, prefix: &str) -> Value {
    let mut obj = Map::new();
    for col in &schema.columns {
        let val = match col.col_type {
            ColumnType::String => Value::String(format!("{prefix}-{}", col.name)),
            ColumnType::Int | ColumnType::BigInt | ColumnType::Date => Value::from(12),
            ColumnType::Float | ColumnType::Double => Value::from(1.5),
            ColumnType::Boolean => Value::Bool(true),
            ColumnType::Timestamp => Value::from(1_796_904_000_000_000i64),
            ColumnType::Binary => {
                Value::String(base64::engine::general_purpose::STANDARD.encode(b"vcr"))
            }
            ColumnType::Json => Value::String("{}".to_string()),
        };
        obj.insert(col.name.clone(), val);
    }
    Value::Object(obj)
}

fn build_type_mismatch_row(schema: &TableSchema, valid_row: &Value) -> Option<Value> {
    let mut obj = valid_row.as_object()?.clone();
    if let Some(num_col) = schema.columns.iter().find(|c| {
        matches!(
            c.col_type,
            ColumnType::Int | ColumnType::BigInt | ColumnType::Float | ColumnType::Double
        )
    }) {
        obj.insert(
            num_col.name.clone(),
            Value::String("not-a-number".to_string()),
        );
        return Some(Value::Object(obj));
    }
    if let Some(str_col) = schema
        .columns
        .iter()
        .find(|c| c.col_type == ColumnType::String)
    {
        obj.insert(str_col.name.clone(), Value::from(99999));
        return Some(Value::Object(obj));
    }
    None
}

fn build_sample_arrow_batch(schema: &TableSchema) -> Result<RecordBatch, String> {
    let arrow_schema = Arc::new(schema.to_arrow_schema());
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(schema.columns.len());
    for col in &schema.columns {
        let arr: ArrayRef = match col.col_type {
            ColumnType::String => {
                Arc::new(StringArray::from(vec![format!("vcr-flight-{}", col.name)]))
            }
            ColumnType::Json => Arc::new(StringArray::from(vec!["{}"])),
            ColumnType::Int => Arc::new(Int32Array::from(vec![12])),
            ColumnType::BigInt => Arc::new(Int64Array::from(vec![12])),
            ColumnType::Float => Arc::new(Float32Array::from(vec![1.5])),
            ColumnType::Double => Arc::new(Float64Array::from(vec![1.5])),
            ColumnType::Boolean => Arc::new(BooleanArray::from(vec![true])),
            ColumnType::Timestamp => Arc::new(
                TimestampMicrosecondArray::from(vec![1_796_904_000_000_000i64])
                    .with_timezone("UTC"),
            ),
            ColumnType::Date => Arc::new(Date32Array::from(vec![20_797])),
            ColumnType::Binary => Arc::new(BinaryArray::from(vec![b"vcr".as_slice()])),
        };
        cols.push(arr);
    }
    RecordBatch::try_new(arrow_schema, cols).map_err(|e| e.to_string())
}

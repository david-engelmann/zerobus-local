use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use hyper::body::Incoming;
use hyper::Request as HyperRequest;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as HyperServerBuilder;
use prost::Message;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;
use tower::ServiceExt;
use tracing::{debug, warn};
use uuid::Uuid;
use zerobus_auth::{AuthError, OAuthTokenRequest, TlsMaterial};
use zerobus_proto::pb::opentelemetry::proto::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use zerobus_proto::{SchemaValidationCause, TableIdentifier, TableSchema};
use zerobus_vcr::{VcrInteraction, VcrRequest, VcrResponse};

use crate::fault::FaultMode;
use crate::grpc::parse_records_json_or_ndjson;
use crate::otlp::{otlp_http_json_to_trace_rows, otlp_proto_to_trace_rows};
use crate::pipeline::{IngestPipeline, PipelineError};

const CONSOLE_HTML: &str = include_str!("console.html");

#[derive(Debug, Deserialize)]
struct PreviewQuery {
    #[serde(default = "default_preview_limit")]
    limit: usize,
}

fn default_preview_limit() -> usize {
    20
}

/// Build the Axum HTTP router covering Console UI, `/healthz`, `/readyz`, `/metrics`, OAuth, UC metadata, REST ingest, and OTLP HTTP.
pub fn build_http_router(pipeline: Arc<IngestPipeline>) -> Router {
    Router::new()
        .route("/", get(console_ui))
        .route("/ui", get(console_ui))
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(prometheus_metrics))
        .route("/api/2.1/zerobus/status", get(daemon_status))
        .route("/api/2.1/zerobus/fault", get(get_fault).post(set_fault))
        .route("/oidc/v1/token", post(oidc_token))
        .route(
            "/api/2.1/unity-catalog/tables",
            get(list_uc_tables).post(create_uc_table),
        )
        .route(
            "/api/2.1/unity-catalog/tables/{full_name}",
            get(get_uc_table).delete(delete_uc_table),
        )
        .route(
            "/api/2.1/unity-catalog/tables/{full_name}/preview",
            get(preview_uc_table),
        )
        .route(
            "/zerobus/v1/tables/{full_name}/insert",
            post(rest_insert_records),
        )
        .route(
            "/api/2.0/zerobus/tables/{full_name}/records",
            post(rest_ingest_records),
        )
        .route(
            "/api/2.1/zerobus/ingest/{full_name}",
            post(rest_ingest_records),
        )
        .route("/v1/traces", post(otlp_http_traces))
        .with_state(pipeline)
}

/// Serve the Axum router on `listener` over plain HTTP or TLS/mTLS until `shutdown_rx` signals.
pub async fn serve_http(
    listener: TcpListener,
    app: Router,
    tls_material: Option<&TlsMaterial>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<(), std::io::Error> {
    let tls_acceptor = match tls_material {
        Some(mat) => {
            let server_cfg = mat
                .build_rustls_server_config()
                .map_err(|e| std::io::Error::other(e.to_string()))?;
            Some(TlsAcceptor::from(server_cfg))
        }
        None => None,
    };

    loop {
        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(pair) => pair,
                    Err(e) => {
                        warn!(error = %e, "HTTP accept error");
                        continue;
                    }
                };
                let app_clone = app.clone();
                let acceptor_clone = tls_acceptor.clone();
                tokio::spawn(async move {
                    let svc = hyper::service::service_fn(move |req: HyperRequest<Incoming>| {
                        app_clone.clone().oneshot(req)
                    });
                    let builder = HyperServerBuilder::new(TokioExecutor::new());
                    if let Some(acceptor) = acceptor_clone {
                        match acceptor.accept(stream).await {
                            Ok(tls_stream) => {
                                if let Err(e) = builder.serve_connection(TokioIo::new(tls_stream), svc).await {
                                    debug!(%peer, error = %e, "HTTPS connection ended");
                                }
                            }
                            Err(e) => {
                                debug!(%peer, error = %e, "TLS handshake failed");
                            }
                        }
                    } else if let Err(e) = builder.serve_connection(TokioIo::new(stream), svc).await {
                        debug!(%peer, error = %e, "HTTP connection ended");
                    }
                });
            }
        }
    }
    Ok(())
}

async fn console_ui() -> Html<&'static str> {
    Html(CONSOLE_HTML)
}

async fn healthz() -> Json<Value> {
    Json(json!({ "status": "ok" }))
}

async fn readyz(State(pipeline): State<Arc<IngestPipeline>>) -> Json<Value> {
    let tables: Vec<String> = pipeline
        .sink
        .list_tables()
        .await
        .into_iter()
        .map(|t| t.full_name())
        .collect();
    Json(json!({
        "status": "ready",
        "tables": tables,
    }))
}

async fn prometheus_metrics(State(pipeline): State<Arc<IngestPipeline>>) -> Response {
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        pipeline.metrics.render_prometheus(),
    )
        .into_response()
}

async fn daemon_status(State(pipeline): State<Arc<IngestPipeline>>) -> Json<Value> {
    let table_count = pipeline.sink.list_tables().await.len();
    let endpoints = pipeline.endpoints.get().map(|a| {
        json!({
            "grpc": a.grpc_addr.to_string(),
            "flight": a.grpc_addr.to_string(),
            "http": a.http_addr.to_string(),
            "otlp": a.otlp_addr.to_string(),
            "kafka": a.kafka_addr.to_string(),
            "mqtt": a.mqtt_addr.to_string(),
        })
    });
    Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "status": "ready",
        "require_auth": pipeline.auth.require_auth(),
        "fault_mode": pipeline.fault.get().as_str(),
        "table_count": table_count,
        "endpoints": endpoints,
        "metrics": pipeline.metrics.snapshot_json(),
    }))
}

#[derive(Debug, Deserialize)]
struct SetFaultRequest {
    fault: String,
}

async fn get_fault(State(pipeline): State<Arc<IngestPipeline>>) -> Response {
    Json(json!({
        "fault": pipeline.fault.get().as_str(),
    }))
    .into_response()
}

async fn set_fault(
    State(pipeline): State<Arc<IngestPipeline>>,
    headers: HeaderMap,
    Json(req): Json<SetFaultRequest>,
) -> Response {
    let bearer = extract_bearer(&headers);
    if pipeline.auth.require_auth() {
        if let Err(err) = pipeline.auth.authenticate_bearer(bearer) {
            return pipeline_error_response(PipelineError::Auth(err));
        }
    }
    match FaultMode::parse(&req.fault) {
        Ok(mode) => {
            pipeline.fault.set(mode);
            (StatusCode::OK, Json(json!({ "fault": mode.as_str() }))).into_response()
        }
        Err(err) => pipeline_error_response(PipelineError::BadRequest(err.to_string())),
    }
}

async fn oidc_token(
    State(pipeline): State<Arc<IngestPipeline>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let basic_auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());

    let parsed: Result<OAuthTokenRequest, String> = if content_type.contains("application/json") {
        serde_json::from_slice(&body).map_err(|e| e.to_string())
    } else {
        serde_urlencoded::from_bytes(&body).map_err(|e| e.to_string())
    };

    let req = match parsed {
        Ok(r) => r,
        Err(msg) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": "invalid_request",
                    "error_description": msg,
                })),
            )
                .into_response();
        }
    };

    let (status, resp_val) = match pipeline.auth.exchange_client_credentials(&req, basic_auth) {
        Ok(tok) => (
            StatusCode::OK,
            serde_json::to_value(&tok).unwrap_or(Value::Null),
        ),
        Err(AuthError::UnsupportedGrantType(gt)) => {
            pipeline.metrics.inc_auth_failure();
            (
                StatusCode::BAD_REQUEST,
                json!({
                    "error": "unsupported_grant_type",
                    "error_description": format!("unsupported grant_type '{gt}'"),
                }),
            )
        }
        Err(AuthError::InvalidAuthorizationDetails(msg)) => {
            pipeline.metrics.inc_auth_failure();
            (
                StatusCode::UNAUTHORIZED,
                json!({
                    "error": "invalid_authorization_details",
                    "error_description": msg,
                    "request_id": Uuid::new_v4().to_string(),
                }),
            )
        }
        Err(_) => {
            pipeline.metrics.inc_auth_failure();
            (
                StatusCode::UNAUTHORIZED,
                json!({
                    "error": "invalid_client",
                    "error_description": "Client authentication failed",
                    "error_id": Uuid::new_v4().to_string(),
                }),
            )
        }
    };

    maybe_record_http(
        &pipeline,
        "oauth-token",
        "POST",
        "/oidc/v1/token",
        &headers,
        serde_json::to_value(&req).ok(),
        status,
        Some(resp_val.clone()),
    );

    (status, Json(resp_val)).into_response()
}

async fn list_uc_tables(
    State(pipeline): State<Arc<IngestPipeline>>,
    headers: HeaderMap,
) -> Response {
    let bearer = extract_bearer(&headers);
    match pipeline.list_uc_tables(bearer).await {
        Ok(tables) => (StatusCode::OK, Json(tables)).into_response(),
        Err(err) => pipeline_error_response(err),
    }
}

#[derive(Debug, Deserialize)]
struct CreateUcTableRequest {
    #[serde(default)]
    sql: Option<String>,
    #[serde(default)]
    full_name: Option<String>,
    #[serde(default)]
    columns: Option<Vec<Value>>,
}

async fn create_uc_table(
    State(pipeline): State<Arc<IngestPipeline>>,
    headers: HeaderMap,
    Json(req): Json<CreateUcTableRequest>,
) -> Response {
    let bearer = extract_bearer(&headers);
    let schema_res = if let Some(ref sql) = req.sql {
        let id = req
            .full_name
            .as_deref()
            .map(TableIdentifier::parse)
            .transpose();
        match id {
            Ok(opt_id) => TableSchema::from_sql_ddl(sql, opt_id.as_ref()),
            Err(e) => Err(e),
        }
    } else if let (Some(full_name), Some(columns)) = (&req.full_name, &req.columns) {
        let id = TableIdentifier::parse(full_name);
        match id {
            Ok(parsed_id) => {
                TableSchema::from_json_schema(&json!({ "columns": columns }), Some(&parsed_id))
            }
            Err(e) => Err(e),
        }
    } else {
        return pipeline_error_response(PipelineError::BadRequest(
            "expected 'sql' DDL or ('full_name' + 'columns') in create table body".into(),
        ));
    };

    let schema = match schema_res {
        Ok(s) => s,
        Err(e) => return pipeline_error_response(PipelineError::from(e)),
    };

    match pipeline.create_uc_table(bearer, schema).await {
        Ok(info) => (StatusCode::OK, Json(info)).into_response(),
        Err(err) => pipeline_error_response(err),
    }
}

async fn delete_uc_table(
    State(pipeline): State<Arc<IngestPipeline>>,
    AxumPath(full_name): AxumPath<String>,
    headers: HeaderMap,
) -> Response {
    let bearer = extract_bearer(&headers);
    let table = match TableIdentifier::parse(&full_name) {
        Ok(t) => t,
        Err(e) => return pipeline_error_response(PipelineError::from(e)),
    };
    match pipeline.drop_uc_table(bearer, &table).await {
        Ok(()) => (StatusCode::OK, Json(json!({ "deleted": full_name }))).into_response(),
        Err(err) => pipeline_error_response(err),
    }
}

async fn get_uc_table(
    State(pipeline): State<Arc<IngestPipeline>>,
    AxumPath(full_name): AxumPath<String>,
    headers: HeaderMap,
) -> Response {
    let bearer = extract_bearer(&headers);
    let table = match TableIdentifier::parse(&full_name) {
        Ok(t) => t,
        Err(e) => return pipeline_error_response(PipelineError::from(e)),
    };
    let path = format!("/api/2.1/unity-catalog/tables/{full_name}");
    match pipeline.get_uc_table_info(bearer, &table).await {
        Ok(info) => {
            let val = serde_json::to_value(&info).unwrap_or(Value::Null);
            maybe_record_http(
                &pipeline,
                "uc-get-table",
                "GET",
                &path,
                &headers,
                None,
                StatusCode::OK,
                Some(val),
            );
            (StatusCode::OK, Json(info)).into_response()
        }
        Err(err) => {
            let (st, val) = err.http_status_and_body();
            maybe_record_http(
                &pipeline,
                "uc-get-table",
                "GET",
                &path,
                &headers,
                None,
                st,
                Some(val.clone()),
            );
            (st, Json(val)).into_response()
        }
    }
}

async fn preview_uc_table(
    State(pipeline): State<Arc<IngestPipeline>>,
    AxumPath(full_name): AxumPath<String>,
    Query(query): Query<PreviewQuery>,
    headers: HeaderMap,
) -> Response {
    let bearer = extract_bearer(&headers);
    let table = match TableIdentifier::parse(&full_name) {
        Ok(t) => t,
        Err(e) => return pipeline_error_response(PipelineError::from(e)),
    };
    match pipeline.inspect_uc_table(bearer, &table, query.limit).await {
        Ok(inspection) => (StatusCode::OK, Json(inspection)).into_response(),
        Err(err) => pipeline_error_response(err),
    }
}

async fn rest_insert_records(
    State(pipeline): State<Arc<IngestPipeline>>,
    AxumPath(full_name): AxumPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let bearer = extract_bearer(&headers);
    let table = match TableIdentifier::parse(&full_name) {
        Ok(t) => t,
        Err(e) => return pipeline_error_response(PipelineError::from(e)),
    };

    let rows = match parse_records_json_or_ndjson(&body) {
        Ok(r) => r,
        Err(msg) => return pipeline_error_response(PipelineError::BadRequest(msg)),
    };

    let path = format!("/zerobus/v1/tables/{full_name}/insert");
    let (status, resp_val) = match pipeline.ingest_json(bearer, &table, &rows).await {
        Ok(_) => (StatusCode::OK, json!({})),
        Err(PipelineError::SchemaValidation(cause)) => {
            let msg = match &cause {
                SchemaValidationCause::FieldNotInTable { column } => format!(
                    "Record decoder/encoder error: unrecognized field name '{column}'. Error Code: 4044, Error State: 3."
                ),
                SchemaValidationCause::MissingRequiredColumn { column } => format!(
                    "The record is missing a value for the required field \"{column}\", which must contain a value according to the schema. Error Code: 4045, Error State: 0."
                ),
                SchemaValidationCause::NullConstraintViolation { column } => format!(
                    "The record has null for non-nullable field \"{column}\". Error Code: 4045, Error State: 0."
                ),
                _ => format!("Record decoder/encoder error: {cause:?}. Error Code: 4044, Error State: 3."),
            };
            (
                StatusCode::BAD_REQUEST,
                json!({
                    "error_code": "INVALID_PARAMETER_VALUE",
                    "message": msg,
                }),
            )
        }
        Err(err) => err.http_status_and_body(),
    };

    maybe_record_http(
        &pipeline,
        "rest-insert",
        "POST",
        &path,
        &headers,
        serde_json::from_slice::<Value>(&body).ok(),
        status,
        Some(resp_val.clone()),
    );

    (
        status,
        [("x-request-id", Uuid::new_v4().to_string())],
        Json(resp_val),
    )
        .into_response()
}

async fn rest_ingest_records(
    State(pipeline): State<Arc<IngestPipeline>>,
    AxumPath(full_name): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let bearer = extract_bearer(&headers);
    let table = match TableIdentifier::parse(&full_name) {
        Ok(t) => t,
        Err(e) => return pipeline_error_response(PipelineError::from(e)),
    };

    let rows: Vec<Value> = if let Some(arr) = body.get("records").and_then(Value::as_array) {
        arr.clone()
    } else if let Some(arr) = body.as_array() {
        arr.clone()
    } else if body.is_object() {
        vec![body.clone()]
    } else {
        return pipeline_error_response(PipelineError::BadRequest(
            "expected JSON object, array, or {\"records\": [...]}".into(),
        ));
    };

    let path = format!("/api/2.0/zerobus/tables/{full_name}/records");
    let (status, resp_val) = match pipeline.ingest_json(bearer, &table, &rows).await {
        Ok(ack) => (
            StatusCode::OK,
            json!({
                "table": ack.table.full_name(),
                "rows_committed": ack.rows_committed,
                "durable_offset": ack.durable_offset,
                "delta_version": ack.delta_version,
            }),
        ),
        Err(err) => err.http_status_and_body(),
    };

    maybe_record_http(
        &pipeline,
        "rest-ingest",
        "POST",
        &path,
        &headers,
        Some(body),
        status,
        Some(resp_val.clone()),
    );

    (status, Json(resp_val)).into_response()
}

async fn otlp_http_traces(
    State(pipeline): State<Arc<IngestPipeline>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let bearer = extract_bearer(&headers);
    let target_table = match headers
        .get("x-databricks-zerobus-table-name")
        .or_else(|| headers.get("x-zerobus-table"))
        .and_then(|v| v.to_str().ok())
    {
        Some(name) => match TableIdentifier::parse(name) {
            Ok(t) => t,
            Err(e) => return pipeline_error_response(PipelineError::from(e)),
        },
        None => pipeline.default_otlp_table.clone(),
    };

    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json");

    let is_protobuf = content_type.contains("protobuf");
    let rows = if is_protobuf {
        match ExportTraceServiceRequest::decode(body.as_ref()) {
            Ok(req) => otlp_proto_to_trace_rows(&req),
            Err(e) => {
                let err = PipelineError::BadRequest(format!("invalid OTLP protobuf body: {e}"));
                return otlp_error_response(is_protobuf, err);
            }
        }
    } else {
        let val: Value = match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(e) => {
                let err = PipelineError::BadRequest(format!("invalid OTLP JSON body: {e}"));
                return otlp_error_response(is_protobuf, err);
            }
        };
        match otlp_http_json_to_trace_rows(&val) {
            Ok(r) => r,
            Err(err) => return otlp_error_response(is_protobuf, err),
        }
    };

    if !rows.is_empty() {
        if let Err(err) = pipeline.ingest_json(bearer, &target_table, &rows).await {
            return otlp_error_response(is_protobuf, err);
        }
    }

    if is_protobuf {
        let resp = ExportTraceServiceResponse {
            partial_success: None,
        };
        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/x-protobuf")],
            resp.encode_to_vec(),
        )
            .into_response()
    } else {
        (StatusCode::OK, Json(json!({ "partialSuccess": {} }))).into_response()
    }
}

#[allow(clippy::too_many_arguments)]
fn maybe_record_http(
    pipeline: &IngestPipeline,
    name: &str,
    method: &str,
    path: &str,
    headers: &HeaderMap,
    req_body: Option<Value>,
    status: StatusCode,
    resp_body: Option<Value>,
) {
    if pipeline.vcr_capture.is_none() {
        return;
    }
    let mut hdrs = BTreeMap::new();
    for (k, v) in headers {
        if let Ok(val) = v.to_str() {
            let key = k.as_str().to_ascii_lowercase();
            if key == "authorization" || key == "content-type" {
                hdrs.insert(key, val.to_string());
            }
        }
    }
    pipeline.record_vcr_interaction(VcrInteraction {
        name: name.to_string(),
        protocol: Some("http".to_string()),
        request: VcrRequest {
            method: method.to_string(),
            path: path.to_string(),
            headers: hdrs,
            body: req_body,
        },
        response: VcrResponse {
            status: status.as_u16(),
            headers: BTreeMap::new(),
            body: resp_body,
        },
        grpc_code: None,
        grpc_message: None,
        grpc_status_details_b64: None,
        grpc_error_info: None,
        response_metadata: None,
        extra: None,
    });
}

fn extract_bearer(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
}

fn pipeline_error_response(err: PipelineError) -> Response {
    let (status, body) = err.http_status_and_body();
    (status, Json(body)).into_response()
}

fn otlp_error_response(is_protobuf: bool, err: PipelineError) -> Response {
    if !is_protobuf {
        return pipeline_error_response(err);
    }
    let grpc_status = err.to_grpc_status();
    let (http_status, _) = err.http_status_and_body();
    let mut pb_bytes = Vec::new();
    // google.rpc.Status compatible wire layout: field 1 (varint code), field 2 (string message)
    prost::encoding::int32::encode(1, &(grpc_status.code() as i32), &mut pb_bytes);
    prost::encoding::string::encode(2, &grpc_status.message().to_string(), &mut pb_bytes);
    (
        http_status,
        [
            (header::CONTENT_TYPE, "application/x-protobuf".to_string()),
            (
                header::HeaderName::from_static("x-request-id"),
                Uuid::new_v4().to_string(),
            ),
        ],
        pb_bytes,
    )
        .into_response()
}

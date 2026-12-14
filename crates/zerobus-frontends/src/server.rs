use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_flight::flight_service_server::FlightServiceServer;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server as TonicServer;
use zerobus_auth::{AuthManager, TlsMaterial, ZerobusConfig};
use zerobus_proto::pb::databricks::zerobus::zerobus_server::ZerobusServer as TonicZerobusServer;
use zerobus_proto::pb::opentelemetry::proto::collector::trace::v1::trace_service_server::TraceServiceServer;
use zerobus_proto::{otlp_unified_trace_schema, TableIdentifier, TableSchema};
use zerobus_sink::{DeltaSinkConfig, DeltaTableSink, PersistentStreamStore, TableSink};

use crate::fault::FaultController;
use crate::flight::ZerobusFlightService;
use crate::grpc::ZerobusGrpcService;
use crate::http::{build_http_router, serve_http};
use crate::kafka::serve_kafka;
use crate::mqtt::serve_mqtt;
use crate::otlp::OtlpTraceGrpcService;
use crate::pipeline::IngestPipeline;

/// Concrete bound socket addresses for every protocol frontend.
#[derive(Debug, Clone)]
pub struct BoundAddresses {
    pub grpc_addr: SocketAddr,
    pub http_addr: SocketAddr,
    pub otlp_addr: SocketAddr,
    pub kafka_addr: SocketAddr,
    pub mqtt_addr: SocketAddr,
}

/// Running `zerobusd` multi-protocol server handle with graceful shutdown.
pub struct RunningZerobusServer {
    pub addrs: BoundAddresses,
    pub pipeline: Arc<IngestPipeline>,
    shutdown_tx: watch::Sender<bool>,
    handles: Vec<JoinHandle<()>>,
}

impl RunningZerobusServer {
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        for handle in self.handles {
            let _ = handle.await;
        }
        let _ = self.pipeline.sink.shutdown().await;
        let _ = self.pipeline.flush_vcr_to_disk();
    }
}

/// Load table schemas declared in `ZerobusConfig` relative to `config_base_dir`.
pub fn load_configured_tables(
    config: &ZerobusConfig,
    config_base_dir: Option<&std::path::Path>,
) -> Result<(Vec<TableSchema>, TableIdentifier), String> {
    let mut schemas = Vec::new();
    let mut default_otlp: Option<TableIdentifier> = None;

    for tbl in &config.tables {
        let id = TableIdentifier::parse(&tbl.full_name).map_err(|e| e.to_string())?;
        if tbl.otlp_traces {
            if default_otlp.is_none() {
                default_otlp = Some(id.clone());
            }
            schemas.push(otlp_unified_trace_schema(id));
            continue;
        }
        if let Some(sql_rel) = &tbl.schema_sql {
            let path = resolve_rel(config_base_dir, sql_rel);
            let ddl = std::fs::read_to_string(&path)
                .map_err(|e| format!("failed reading schema_sql {}: {e}", path.display()))?;
            schemas.push(TableSchema::from_sql_ddl(&ddl, Some(&id)).map_err(|e| e.to_string())?);
        } else if let Some(json_rel) = &tbl.schema_json {
            let path = resolve_rel(config_base_dir, json_rel);
            let raw = std::fs::read_to_string(&path)
                .map_err(|e| format!("failed reading schema_json {}: {e}", path.display()))?;
            let val: serde_json::Value = serde_json::from_str(&raw)
                .map_err(|e| format!("invalid JSON schema {}: {e}", path.display()))?;
            schemas
                .push(TableSchema::from_json_schema(&val, Some(&id)).map_err(|e| e.to_string())?);
        } else if tbl.full_name == "main.telemetry.events" {
            schemas.push(default_events_schema(&id)?);
        } else {
            return Err(format!(
                "table '{}' must set schema_sql, schema_json, or otlp_traces = true",
                tbl.full_name
            ));
        }
    }

    let otlp_id = default_otlp.unwrap_or_else(|| TableIdentifier {
        catalog: "main".into(),
        schema: "telemetry".into(),
        table: "otel_traces".into(),
    });
    if !schemas.iter().any(|s| s.table == otlp_id) {
        schemas.push(otlp_unified_trace_schema(otlp_id.clone()));
    }

    Ok((schemas, otlp_id))
}

fn default_events_schema(id: &TableIdentifier) -> Result<TableSchema, String> {
    TableSchema::from_sql_ddl(
        r#"
        CREATE TABLE main.telemetry.events (
            event_id STRING NOT NULL,
            agent_id STRING NOT NULL,
            tool_name STRING,
            latency_ms BIGINT NOT NULL,
            verdict STRING NOT NULL,
            event_time TIMESTAMP NOT NULL
        ) USING DELTA;
        "#,
        Some(id),
    )
    .map_err(|e| e.to_string())
}

fn resolve_rel(base_dir: Option<&std::path::Path>, raw: &str) -> PathBuf {
    let p = PathBuf::from(raw);
    if p.is_absolute() {
        return p;
    }
    if p.exists() {
        return p;
    }
    if let Some(base) = base_dir {
        let candidate = base.join(&p);
        if candidate.exists() {
            return candidate;
        }
    }
    p
}

/// Start all 5 `zerobusd` protocol listeners (gRPC + Arrow Flight, HTTP/REST/UC/OTLP, OTLP gRPC, Kafka, MQTT v5).
pub async fn start_zerobus_server(
    config: &ZerobusConfig,
    config_base_dir: Option<&std::path::Path>,
    fault: FaultController,
    tls_override: Option<TlsMaterial>,
) -> Result<RunningZerobusServer, String> {
    start_zerobus_server_with_vcr(config, config_base_dir, fault, tls_override, None).await
}

/// Start `zerobusd` with optional live VCR cassette recording output path.
pub async fn start_zerobus_server_with_vcr(
    config: &ZerobusConfig,
    config_base_dir: Option<&std::path::Path>,
    fault: FaultController,
    tls_override: Option<TlsMaterial>,
    vcr_record_path: Option<PathBuf>,
) -> Result<RunningZerobusServer, String> {
    zerobus_auth::ensure_crypto_provider();
    let (schemas, default_otlp_table) = load_configured_tables(config, config_base_dir)?;
    let sink_cfg = DeltaSinkConfig::from_storage_config(&config.storage);
    let sink: Arc<dyn TableSink> = Arc::new(DeltaTableSink::new(sink_cfg));
    for schema in schemas {
        sink.register_table(schema)
            .await
            .map_err(|e| format!("register_table failed: {e}"))?;
    }

    let auth = Arc::new(AuthManager::new(&config.auth, config.principals.clone()));
    let streams = Arc::new(
        PersistentStreamStore::open(&config.storage.root)
            .map_err(|e| format!("open stream state failed: {e}"))?,
    );
    let mut pipeline_inner = IngestPipeline::new(auth, sink, streams, fault, default_otlp_table);
    if let Some(vcr_path) = vcr_record_path {
        pipeline_inner = pipeline_inner.with_vcr_capture(vcr_path);
    }
    let pipeline = Arc::new(pipeline_inner);

    let tls_material = match tls_override {
        Some(t) => Some(t),
        None => match &config.server.tls {
            Some(cfg) => TlsMaterial::from_config(cfg).map_err(|e| e.to_string())?,
            None => None,
        },
    };

    let grpc_listener = TcpListener::bind(&config.server.bind_grpc)
        .await
        .map_err(|e| format!("bind grpc {}: {e}", config.server.bind_grpc))?;
    let http_listener = TcpListener::bind(&config.server.bind_http)
        .await
        .map_err(|e| format!("bind http {}: {e}", config.server.bind_http))?;
    let otlp_listener = TcpListener::bind(&config.server.bind_otlp)
        .await
        .map_err(|e| format!("bind otlp {}: {e}", config.server.bind_otlp))?;
    let kafka_listener = TcpListener::bind(&config.server.bind_kafka)
        .await
        .map_err(|e| format!("bind kafka {}: {e}", config.server.bind_kafka))?;
    let mqtt_listener = TcpListener::bind(&config.server.bind_mqtt)
        .await
        .map_err(|e| format!("bind mqtt {}: {e}", config.server.bind_mqtt))?;

    let addrs = BoundAddresses {
        grpc_addr: grpc_listener.local_addr().map_err(|e| e.to_string())?,
        http_addr: http_listener.local_addr().map_err(|e| e.to_string())?,
        otlp_addr: otlp_listener.local_addr().map_err(|e| e.to_string())?,
        kafka_addr: kafka_listener.local_addr().map_err(|e| e.to_string())?,
        mqtt_addr: mqtt_listener.local_addr().map_err(|e| e.to_string())?,
    };
    let _ = pipeline.endpoints.set(addrs.clone());

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let _ = pipeline.shutdown_rx.set(shutdown_rx.clone());
    let mut handles = Vec::new();

    // 1. Zerobus gRPC + Arrow Flight on bind_grpc
    {
        let zb_svc = TonicZerobusServer::new(ZerobusGrpcService::new(Arc::clone(&pipeline)));
        let fl_svc = FlightServiceServer::new(ZerobusFlightService::new(Arc::clone(&pipeline)));
        let mut rx = shutdown_rx.clone();
        let mut builder = match tls_material.as_ref() {
            Some(mat) => TonicServer::builder()
                .tls_config(mat.build_tonic_server_tls())
                .map_err(|e| format!("gRPC TLS config failed: {e}"))?,
            None => TonicServer::builder(),
        };
        handles.push(tokio::spawn(async move {
            let incoming = TcpListenerStream::new(grpc_listener);
            let _ = builder
                .add_service(zb_svc)
                .add_service(fl_svc)
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = rx.changed().await;
                })
                .await;
        }));
    }

    // 2. HTTP/REST/UC/OAuth/OTLP-HTTP on bind_http
    {
        let router = build_http_router(Arc::clone(&pipeline));
        let rx = shutdown_rx.clone();
        let tls_opt = tls_material.clone();
        handles.push(tokio::spawn(async move {
            let _ = serve_http(http_listener, router, tls_opt.as_ref(), rx).await;
        }));
    }

    // 3. OTLP gRPC TraceService on bind_otlp
    {
        let otlp_svc = TraceServiceServer::new(OtlpTraceGrpcService::new(Arc::clone(&pipeline)));
        let mut rx = shutdown_rx.clone();
        let mut builder = match tls_material.as_ref() {
            Some(mat) => TonicServer::builder()
                .tls_config(mat.build_tonic_server_tls())
                .map_err(|e| format!("OTLP TLS config failed: {e}"))?,
            None => TonicServer::builder(),
        };
        handles.push(tokio::spawn(async move {
            let incoming = TcpListenerStream::new(otlp_listener);
            let _ = builder
                .add_service(otlp_svc)
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = rx.changed().await;
                })
                .await;
        }));
    }

    // 4. Kafka write-only producer on bind_kafka
    {
        let pipe = Arc::clone(&pipeline);
        let rx = shutdown_rx.clone();
        let adv = addrs.kafka_addr;
        handles.push(tokio::spawn(async move {
            let _ = serve_kafka(kafka_listener, adv, pipe, rx).await;
        }));
    }

    // 5. MQTT v5 on bind_mqtt
    {
        let pipe = Arc::clone(&pipeline);
        let rx = shutdown_rx.clone();
        handles.push(tokio::spawn(async move {
            let _ = serve_mqtt(mqtt_listener, pipe, rx).await;
        }));
    }

    Ok(RunningZerobusServer {
        addrs,
        pipeline,
        shutdown_tx,
        handles,
    })
}

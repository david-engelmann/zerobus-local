//! Release throughput benchmark for `zerobusd` across gRPC, Arrow Flight, and REST.
//!
//! Run with:
//! ```bash
//! cargo run --release -p zerobus-frontends --example bench_ingest
//! ```

use std::sync::Arc;
use std::time::Instant;

use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::FlightDescriptor;
use futures::StreamExt;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::MetadataValue;
use tonic::transport::Endpoint;
use tonic::Request;
use url::Url;
use zerobus_auth::{TableConfig, ZerobusConfig};
use zerobus_frontends::{start_zerobus_server, FaultController};
use zerobus_proto::pb::databricks::zerobus::zerobus_client::ZerobusClient;
use zerobus_proto::pb::databricks::zerobus::{
    ephemeral_stream_request, ingest_record_batch_request, CreateIngestStreamRequest,
    EphemeralStreamRequest, IngestRecordBatchRequest, JsonRecordBatch, RecordType,
};
use zerobus_proto::{FlightIngestMetadata, TableSchema};
use zerobus_sink::read_delta_table_rows;

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

#[tokio::main]
async fn main() {
    let dir = TempDir::new().unwrap();
    let schema_path = dir.path().join("events.sql");
    let ddl = r#"
    CREATE TABLE main.telemetry.events (
        event_id STRING NOT NULL,
        agent_id STRING NOT NULL,
        tool_name STRING,
        latency_ms BIGINT NOT NULL,
        verdict STRING NOT NULL,
        event_time TIMESTAMP NOT NULL
    ) USING DELTA;
    "#;
    std::fs::write(&schema_path, ddl).unwrap();
    let schema = TableSchema::from_sql_ddl(ddl, None).unwrap();

    let mut cfg = ZerobusConfig::from_toml_str(&format!(
        r#"
        [server]
        bind_grpc = "127.0.0.1:0"
        bind_http = "127.0.0.1:0"
        bind_otlp = "127.0.0.1:0"
        bind_kafka = "127.0.0.1:0"
        bind_mqtt = "127.0.0.1:0"

        [storage]
        root = "{}"
        flush_interval_ms = 25
        max_batch_rows = 5000

        [auth]
        issuer = "http://127.0.0.1/oidc/v1/token"
        jwt_secret = "bench-signing-secret-32-bytes-long!"
        require_auth = true
        token_ttl_secs = 3600

        [[principals]]
        client_id = "sp-bench"
        client_secret = "bench-secret"
        grants = [
            "USE_CATALOG:main",
            "USE_SCHEMA:main.telemetry",
            "MODIFY:main.telemetry.events",
            "SELECT:main.telemetry.events",
        ]
        "#,
        dir.path().display()
    ))
    .unwrap();
    cfg.tables = vec![TableConfig {
        full_name: "main.telemetry.events".into(),
        format: "delta".into(),
        schema_sql: Some(schema_path.to_string_lossy().to_string()),
        schema_json: None,
        otlp_traces: false,
    }];

    let server = start_zerobus_server(&cfg, None, FaultController::default(), None)
        .await
        .unwrap();
    let token = server
        .pipeline
        .auth
        .mint_for_client("sp-bench")
        .unwrap()
        .access_token;
    let bearer = format!("Bearer {token}");
    let grpc_base = format!("http://127.0.0.1:{}", server.addrs.grpc_addr.port());
    let http_base = format!("http://127.0.0.1:{}", server.addrs.http_addr.port());

    let batch_size = 500usize;

    // 1. gRPC EphemeralStream batched JSON (100 batches x 500 = 50,000 rows)
    let grpc_batches = 100usize;
    let mut grpc_latencies = Vec::with_capacity(grpc_batches);
    let mut grpc_bytes = 0usize;
    let grpc_t0 = Instant::now();
    {
        let ch = Endpoint::from_shared(grpc_base.clone())
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = ZerobusClient::new(ch);
        let (tx, rx) = mpsc::channel(64);
        let mut req = Request::new(ReceiverStream::new(rx));
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(bearer.as_str()).unwrap(),
        );
        req.metadata_mut().insert(
            "x-databricks-zerobus-table-name",
            MetadataValue::try_from("main.telemetry.events").unwrap(),
        );
        let mut stream = client.ephemeral_stream(req).await.unwrap().into_inner();
        tx.send(EphemeralStreamRequest {
            payload: Some(ephemeral_stream_request::Payload::CreateStream(
                CreateIngestStreamRequest {
                    table_name: Some("main.telemetry.events".into()),
                    descriptor_proto: None,
                    record_type: Some(RecordType::Json as i32),
                    avro_schema_json: None,
                },
            )),
        })
        .await
        .unwrap();
        let _ = stream.next().await.unwrap().unwrap();

        for b in 0..grpc_batches {
            let records: Vec<String> = (0..batch_size)
                .map(|r| {
                    json!({
                        "event_id": format!("bench-grpc-{b:03}-{r:03}"),
                        "agent_id": "bench-agent",
                        "tool_name": "grpc_batch",
                        "latency_ms": r as i64,
                        "verdict": "PASS",
                        "event_time": 1_796_904_000_000_000i64
                    })
                    .to_string()
                })
                .collect();
            grpc_bytes += records.iter().map(String::len).sum::<usize>();
            let bt0 = Instant::now();
            tx.send(EphemeralStreamRequest {
                payload: Some(ephemeral_stream_request::Payload::IngestRecordBatch(
                    IngestRecordBatchRequest {
                        offset_id: Some(b as i64),
                        batch: Some(ingest_record_batch_request::Batch::JsonBatch(
                            JsonRecordBatch { records },
                        )),
                    },
                )),
            })
            .await
            .unwrap();
            let _ack = stream.next().await.unwrap().unwrap();
            grpc_latencies.push(bt0.elapsed().as_secs_f64() * 1000.0);
        }
    }
    let grpc_elapsed = grpc_t0.elapsed().as_secs_f64();
    grpc_latencies.sort_by(|a, b| a.total_cmp(b));
    let grpc_rows = grpc_batches * batch_size;

    // 2. Arrow Flight DoPut (100 batches x 500 = 50,000 rows)
    let flight_batches = 100usize;
    let mut flight_latencies = Vec::with_capacity(flight_batches);
    let arrow_schema = Arc::new(schema.to_arrow_schema());
    let flight_t0 = Instant::now();
    let ch = Endpoint::from_shared(grpc_base)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut flight = FlightServiceClient::new(ch);
    for b in 0..flight_batches {
        let ids: Vec<String> = (0..batch_size)
            .map(|r| format!("bench-flight-{b:03}-{r:03}"))
            .collect();
        let agents = vec!["bench-agent"; batch_size];
        let tools = vec![Some("flight_doput"); batch_size];
        let lats: Vec<i64> = (0..batch_size as i64).collect();
        let verdicts = vec!["PASS"; batch_size];
        let times = vec![1_796_904_000_000_000i64; batch_size];
        let cols: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(ids)),
            Arc::new(StringArray::from(agents)),
            Arc::new(StringArray::from(tools)),
            Arc::new(Int64Array::from(lats)),
            Arc::new(StringArray::from(verdicts)),
            Arc::new(TimestampMicrosecondArray::from(times).with_timezone("UTC")),
        ];
        let rb = RecordBatch::try_new(Arc::clone(&arrow_schema), cols).unwrap();
        let meta = serde_json::to_vec(&FlightIngestMetadata {
            table_name: "main.telemetry.events".into(),
            stream_id: Some("bench-flight".into()),
            lane_id: Some(0),
        })
        .unwrap();
        let bt0 = Instant::now();
        let fstream = FlightDataEncoderBuilder::new()
            .with_flight_descriptor(Some(FlightDescriptor::new_cmd(meta)))
            .build(futures::stream::iter(vec![Ok(rb)]))
            .map(|r| r.unwrap());
        let mut req = Request::new(fstream);
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(bearer.as_str()).unwrap(),
        );
        let mut out = flight.do_put(req).await.unwrap().into_inner();
        let _ack = out.next().await.unwrap().unwrap();
        flight_latencies.push(bt0.elapsed().as_secs_f64() * 1000.0);
    }
    let flight_elapsed = flight_t0.elapsed().as_secs_f64();
    flight_latencies.sort_by(|a, b| a.total_cmp(b));
    let flight_rows = flight_batches * batch_size;

    // 3. REST POST /zerobus/v1/tables/{full_name}/insert (40 batches x 500 = 20,000 rows)
    let rest_batches = 40usize;
    let mut rest_latencies = Vec::with_capacity(rest_batches);
    let mut rest_bytes = 0usize;
    let http = reqwest::Client::new();
    let rest_t0 = Instant::now();
    for b in 0..rest_batches {
        let payload: Vec<Value> = (0..batch_size)
            .map(|r| {
                json!({
                    "event_id": format!("bench-rest-{b:03}-{r:03}"),
                    "agent_id": "bench-agent",
                    "tool_name": "rest_insert",
                    "latency_ms": r as i64,
                    "verdict": "PASS",
                    "event_time": 1_796_904_000_000_000i64
                })
            })
            .collect();
        let body_bytes = serde_json::to_vec(&payload).unwrap();
        rest_bytes += body_bytes.len();
        let bt0 = Instant::now();
        let resp = http
            .post(format!(
                "{http_base}/zerobus/v1/tables/main.telemetry.events/insert"
            ))
            .bearer_auth(&token)
            .header("content-type", "application/json")
            .body(body_bytes)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        rest_latencies.push(bt0.elapsed().as_secs_f64() * 1000.0);
    }
    let rest_elapsed = rest_t0.elapsed().as_secs_f64();
    rest_latencies.sort_by(|a, b| a.total_cmp(b));
    let rest_rows = rest_batches * batch_size;

    server.shutdown().await;

    let uri = Url::from_directory_path(dir.path().join("main/telemetry/events")).unwrap();
    let committed = read_delta_table_rows(&uri, &Default::default(), 200_000)
        .await
        .unwrap();
    let expected_total = grpc_rows + flight_rows + rest_rows;
    assert_eq!(committed.len(), expected_total);

    println!("Benchmark (batch_size={batch_size}, total_committed={expected_total}):");
    println!(
        "  gRPC EphemeralStream: {grpc_rows} rows in {grpc_elapsed:.2}s => {:.0} rows/s, {:.2} MiB/s, p50={:.2} ms, p99={:.2} ms",
        grpc_rows as f64 / grpc_elapsed,
        (grpc_bytes as f64 / (1024.0 * 1024.0)) / grpc_elapsed,
        percentile(&grpc_latencies, 0.50),
        percentile(&grpc_latencies, 0.99),
    );
    println!(
        "  Arrow Flight DoPut:   {flight_rows} rows in {flight_elapsed:.2}s => {:.0} rows/s, p50={:.2} ms, p99={:.2} ms",
        flight_rows as f64 / flight_elapsed,
        percentile(&flight_latencies, 0.50),
        percentile(&flight_latencies, 0.99),
    );
    println!(
        "  REST InsertRecords:   {rest_rows} rows in {rest_elapsed:.2}s => {:.0} rows/s, {:.2} MiB/s, p50={:.2} ms, p99={:.2} ms",
        rest_rows as f64 / rest_elapsed,
        (rest_bytes as f64 / (1024.0 * 1024.0)) / rest_elapsed,
        percentile(&rest_latencies, 0.50),
        percentile(&rest_latencies, 0.99),
    );
}

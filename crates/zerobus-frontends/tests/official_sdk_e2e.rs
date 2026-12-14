use std::collections::HashMap;
use std::path::Path;

use databricks_zerobus_ingest_sdk::{JsonString, JsonValue, ProtoBytes, ZerobusSdk};
use prost::Message;
use serde::Serialize;
use tempfile::TempDir;
use url::Url;
use zerobus_auth::{TableConfig, ZerobusConfig};
use zerobus_frontends::{start_zerobus_server, FaultController};
use zerobus_proto::TableSchema;
use zerobus_sink::read_delta_table_rows;

#[derive(Serialize)]
struct EventRow {
    event_id: String,
    agent_id: String,
    tool_name: Option<String>,
    latency_ms: i64,
    verdict: String,
    event_time: String,
}

fn events_ddl() -> &'static str {
    r#"
    CREATE TABLE main.telemetry.events (
        event_id STRING NOT NULL,
        agent_id STRING NOT NULL,
        tool_name STRING,
        latency_ms BIGINT NOT NULL,
        verdict STRING NOT NULL,
        event_time TIMESTAMP NOT NULL
    ) USING DELTA;
    "#
}

fn sdk_test_config(dir: &Path) -> ZerobusConfig {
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
        max_batch_rows = 100

        [auth]
        issuer = "http://127.0.0.1/oidc/v1/token"
        jwt_secret = "launch-test-signing-secret-32bytes!"
        require_auth = true
        token_ttl_secs = 3600

        [[principals]]
        client_id = "sp-sdk-ingest"
        client_secret = "sdk-test-secret"
        grants = [
            "USE_CATALOG:main",
            "USE_SCHEMA:main.telemetry",
            "MODIFY:main.telemetry.events",
            "SELECT:main.telemetry.events",
        ]

        [[principals]]
        client_id = "sp-sdk-readonly"
        client_secret = "sdk-readonly-secret"
        grants = [
            "USE_CATALOG:main",
            "USE_SCHEMA:main.telemetry",
            "SELECT:main.telemetry.events",
        ]
        "#,
        dir.display()
    ))
    .unwrap();

    let schema_path = dir.join("events.sql");
    std::fs::write(&schema_path, events_ddl()).unwrap();
    cfg.tables = vec![TableConfig {
        full_name: "main.telemetry.events".into(),
        format: "delta".into(),
        schema_sql: Some(schema_path.to_string_lossy().to_string()),
        schema_json: None,
        otlp_traces: false,
    }];
    cfg
}

fn encode_varint(buf: &mut Vec<u8>, mut val: u64) {
    loop {
        let byte = (val & 0x7f) as u8;
        val >>= 7;
        if val == 0 {
            buf.push(byte);
            break;
        } else {
            buf.push(byte | 0x80);
        }
    }
}

fn encode_proto_string(buf: &mut Vec<u8>, field: u32, s: &str) {
    encode_varint(buf, ((field << 3) | 2) as u64);
    encode_varint(buf, s.len() as u64);
    buf.extend_from_slice(s.as_bytes());
}

fn encode_proto_int64(buf: &mut Vec<u8>, field: u32, v: i64) {
    encode_varint(buf, (field << 3) as u64);
    encode_varint(buf, v as u64);
}

#[tokio::test]
async fn official_sdk_streams_json_proto_and_unary_into_delta_table() {
    let dir = TempDir::new().unwrap();
    let cfg = sdk_test_config(dir.path());
    let schema = TableSchema::from_sql_ddl(events_ddl(), None).unwrap();

    let server = start_zerobus_server(&cfg, None, FaultController::default(), None)
        .await
        .unwrap();
    // Register schema directly since TableConfig has no file path.
    server
        .pipeline
        .sink
        .register_table(schema.clone())
        .await
        .unwrap();

    let grpc_endpoint = format!("http://127.0.0.1:{}", server.addrs.grpc_addr.port());
    let workspace_url = format!("http://127.0.0.1:{}", server.addrs.http_addr.port());

    let sdk = ZerobusSdk::builder()
        .endpoint(&grpc_endpoint)
        .unity_catalog_url(&workspace_url)
        .no_tls()
        .build()
        .unwrap();

    // 1. Official SDK JSON EphemeralStream
    let mut json_stream = sdk
        .stream_builder()
        .table("main.telemetry.events")
        .oauth("sp-sdk-ingest", "sdk-test-secret")
        .json()
        .max_inflight_requests(100)
        .build()
        .await
        .unwrap();

    let off1 = json_stream
        .ingest_record_offset(JsonValue(EventRow {
            event_id: "official-sdk-json-1".into(),
            agent_id: "sdk-agent".into(),
            tool_name: Some("zerobus-rs".into()),
            latency_ms: 14,
            verdict: "PASS".into(),
            event_time: "2026-12-13T12:00:00Z".into(),
        }))
        .await
        .unwrap();
    assert_eq!(off1, 0);

    let off2 = json_stream
        .ingest_record_offset(JsonString(
            serde_json::json!({
                "event_id": "official-sdk-json-2",
                "agent_id": "sdk-agent",
                "tool_name": null,
                "latency_ms": 21,
                "verdict": "PASS",
                "event_time": "2026-12-13T12:00:01Z"
            })
            .to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(off2, 1);

    json_stream.flush().await.unwrap();
    json_stream.close().await.unwrap();

    // 2. Official SDK Compiled-Proto EphemeralStream
    let fds = schema.to_proto_file_descriptor_set();
    let msg_descriptor = fds.file[0].message_type[0].clone();
    let _check_encode = msg_descriptor.encode_to_vec();

    let mut proto_stream = sdk
        .stream_builder()
        .table("main.telemetry.events")
        .oauth("sp-sdk-ingest", "sdk-test-secret")
        .compiled_proto(msg_descriptor)
        .build()
        .await
        .unwrap();

    let mut proto_rec = Vec::new();
    encode_proto_string(&mut proto_rec, 1, "official-sdk-proto-1");
    encode_proto_string(&mut proto_rec, 2, "sdk-proto-agent");
    encode_proto_string(&mut proto_rec, 3, "compiled_proto");
    encode_proto_int64(&mut proto_rec, 4, 37);
    encode_proto_string(&mut proto_rec, 5, "PASS");
    encode_proto_int64(&mut proto_rec, 6, 1_797_163_202_000_000);

    proto_stream
        .ingest_record_offset(ProtoBytes(proto_rec))
        .await
        .unwrap();
    proto_stream.flush().await.unwrap();
    proto_stream.close().await.unwrap();

    // 3. Official SDK Unary Client (Zerobus/InsertRecords)
    let unary = sdk
        .unary_client_builder()
        .table("main.telemetry.events")
        .oauth("sp-sdk-ingest", "sdk-test-secret")
        .json()
        .build()
        .await
        .unwrap();

    unary
        .ingest_records(vec![JsonValue(EventRow {
            event_id: "official-sdk-unary-1".into(),
            agent_id: "sdk-unary-agent".into(),
            tool_name: Some("insert_records".into()),
            latency_ms: 9,
            verdict: "PASS".into(),
            event_time: "2026-12-13T12:00:03Z".into(),
        })])
        .await
        .unwrap();

    // 4. Negative controls through the official SDK
    let bad_secret = sdk
        .stream_builder()
        .table("main.telemetry.events")
        .oauth("sp-sdk-ingest", "wrong-secret")
        .json()
        .build()
        .await;
    assert!(bad_secret.is_err(), "bad OAuth secret must fail");

    let readonly_denied = sdk
        .stream_builder()
        .table("main.telemetry.events")
        .oauth("sp-sdk-readonly", "sdk-readonly-secret")
        .json()
        .build()
        .await;
    assert!(
        readonly_denied.is_err(),
        "readonly principal missing MODIFY must be rejected"
    );

    // Schema reject via official SDK unary client
    let bad_schema = unary
        .ingest_records(vec![JsonString(
            serde_json::json!({
                "event_id": "bad-sdk-row",
                "agent_id": "sdk-agent",
                "latency_ms": 1,
                "verdict": "PASS",
                "event_time": "2026-12-13T12:00:04Z",
                "unknown_column": "nope"
            })
            .to_string(),
        )])
        .await;
    assert!(bad_schema.is_err(), "unknown column must be rejected");

    server.shutdown().await;

    // 5. Verify Delta table directly via delta-rs
    let table_dir = dir.path().join("main/telemetry/events");
    let uri = Url::from_directory_path(&table_dir).unwrap();
    let delta_table = deltalake::open_table(uri.clone()).await.unwrap();
    assert!(delta_table.version().unwrap() >= 3);

    let rows = read_delta_table_rows(&uri, &HashMap::new(), 100)
        .await
        .unwrap();
    let ids: Vec<&str> = rows
        .iter()
        .filter_map(|r| r.get("event_id").and_then(|v| v.as_str()))
        .collect();
    assert_eq!(rows.len(), 4);
    assert!(ids.contains(&"official-sdk-json-1"));
    assert!(ids.contains(&"official-sdk-json-2"));
    assert!(ids.contains(&"official-sdk-proto-1"));
    assert!(ids.contains(&"official-sdk-unary-1"));
}

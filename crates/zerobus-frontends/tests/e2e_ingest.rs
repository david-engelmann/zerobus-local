use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::{Criteria, FlightDescriptor};
use futures::StreamExt;
use prost::Message;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::MetadataValue;
use tonic::transport::Endpoint;
use tonic::{Code, Request};
use url::Url;
use zerobus_auth::{
    AuthConfig, PrincipalPolicy, ServerConfig, StorageConfig, TableConfig, TlsMaterial,
    ZerobusConfig,
};
use zerobus_frontends::kafka::client::KafkaTestProducer;
use zerobus_frontends::mqtt::client::MqttV5TestClient;
use zerobus_frontends::{
    start_zerobus_server, start_zerobus_server_with_vcr, FaultController, FaultMode,
};
use zerobus_proto::pb::databricks::zerobus::zerobus_client::ZerobusClient;
use zerobus_proto::pb::databricks::zerobus::{
    ephemeral_stream_request, ephemeral_stream_response, ingest_record_request,
    CreateIngestStreamRequest, EphemeralStreamRequest, IngestRecordRequest, RecordType,
};
use zerobus_proto::pb::opentelemetry::proto::collector::trace::v1::trace_service_client::TraceServiceClient;
use zerobus_proto::pb::opentelemetry::proto::collector::trace::v1::{
    any_value, AnyValue, ExportTraceServiceRequest, KeyValue, Resource, ResourceSpans, ScopeSpans,
    Span, Status as OtlpStatus,
};
use zerobus_proto::{FlightIngestAck, FlightIngestMetadata, ProtoSchema, SchemaValidationCause};
use zerobus_sink::read_delta_table_rows;
use zerobus_vcr::VcrReplayer;

fn test_config(root_dir: &std::path::Path) -> ZerobusConfig {
    let schema_sql_path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/schema.sql");
    ZerobusConfig {
        server: ServerConfig {
            bind_grpc: "127.0.0.1:0".into(),
            bind_http: "127.0.0.1:0".into(),
            bind_otlp: "127.0.0.1:0".into(),
            bind_kafka: "127.0.0.1:0".into(),
            bind_mqtt: "127.0.0.1:0".into(),
            tls: None,
        },
        storage: StorageConfig {
            root: root_dir.to_string_lossy().to_string(),
            flush_interval_ms: 25,
            max_batch_rows: 100,
            s3_endpoint: None,
            s3_region: None,
            s3_access_key_id: None,
            s3_secret_access_key: None,
            s3_allow_http: false,
        },
        auth: AuthConfig {
            issuer: "https://localhost:8080/oidc/v1/token".into(),
            jwt_secret: "e2e-offline-test-signing-secret-12345".into(),
            require_auth: true,
            token_ttl_secs: 3600,
        },
        principals: vec![
            PrincipalPolicy {
                client_id: "sp-agent-ingest".into(),
                client_secret: "local-dev-secret".into(),
                grants: vec![
                    "USE_CATALOG:main".into(),
                    "USE_SCHEMA:main.telemetry".into(),
                    "MODIFY:main.telemetry.events".into(),
                    "SELECT:main.telemetry.events".into(),
                    "MODIFY:main.telemetry.otel_traces".into(),
                    "SELECT:main.telemetry.otel_traces".into(),
                ],
                workspace_access: true,
            },
            PrincipalPolicy {
                client_id: "sp-readonly".into(),
                client_secret: "readonly-secret".into(),
                grants: vec![
                    "USE_CATALOG:main".into(),
                    "USE_SCHEMA:main.telemetry".into(),
                    "SELECT:main.telemetry.events".into(),
                ],
                workspace_access: true,
            },
        ],
        tables: vec![
            TableConfig {
                full_name: "main.telemetry.events".into(),
                format: "delta".into(),
                schema_sql: Some(schema_sql_path.to_string_lossy().to_string()),
                schema_json: None,
                otlp_traces: false,
            },
            TableConfig {
                full_name: "main.telemetry.otel_traces".into(),
                format: "delta".into(),
                schema_sql: None,
                schema_json: None,
                otlp_traces: true,
            },
        ],
    }
}

async fn fetch_oauth_token(
    client: &reqwest::Client,
    base_url: &str,
    client_id: &str,
    client_secret: &str,
) -> String {
    let resp = client
        .post(format!("{base_url}/oidc/v1/token"))
        .form(&[
            ("grant_type", "client_credentials"),
            ("client_id", client_id),
            ("client_secret", client_secret),
            ("scope", "all-apis"),
        ])
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    body["access_token"].as_str().unwrap().to_string()
}

fn encode_varint(out: &mut Vec<u8>, mut val: u64) {
    loop {
        if (val & !0x7f) == 0 {
            out.push(val as u8);
            return;
        }
        out.push(((val & 0x7f) as u8) | 0x80);
        val >>= 7;
    }
}

fn encode_proto_string(out: &mut Vec<u8>, field_num: u32, s: &str) {
    encode_varint(out, ((field_num << 3) | 2) as u64);
    encode_varint(out, s.len() as u64);
    out.extend_from_slice(s.as_bytes());
}

fn encode_proto_int64(out: &mut Vec<u8>, field_num: u32, v: i64) {
    encode_varint(out, (field_num << 3) as u64);
    encode_varint(out, v as u64);
}

#[tokio::test]
async fn e2e_all_six_frontends_land_real_acid_delta_tables() {
    let dir = TempDir::new().unwrap();
    let cfg = test_config(dir.path());
    let fault = FaultController::new(FaultMode::None);
    let server = start_zerobus_server(&cfg, None, fault, None).await.unwrap();

    let http_base = format!("http://{}", server.addrs.http_addr);
    let grpc_base = format!("http://{}", server.addrs.grpc_addr);
    let otlp_base = format!("http://{}", server.addrs.otlp_addr);

    let http = reqwest::Client::new();
    let token = fetch_oauth_token(&http, &http_base, "sp-agent-ingest", "local-dev-secret").await;
    let bearer = format!("Bearer {token}");

    // 1. Unity Catalog table metadata + list + preview + ProtoSchema::from_uc_json + Console UI
    let ui_html = http.get(format!("{http_base}/")).send().await.unwrap();
    assert_eq!(ui_html.status(), 200);
    assert!(ui_html
        .text()
        .await
        .unwrap()
        .contains("Zerobus Local Ingest Console"));

    let ready_resp = http
        .get(format!("{http_base}/readyz"))
        .send()
        .await
        .unwrap();
    assert_eq!(ready_resp.status(), 200);
    let ready_json: Value = ready_resp.json().await.unwrap();
    assert_eq!(ready_json["status"], "ready");

    let status_resp = http
        .get(format!("{http_base}/api/2.1/zerobus/status"))
        .send()
        .await
        .unwrap();
    assert_eq!(status_resp.status(), 200);
    let status_json: Value = status_resp.json().await.unwrap();
    for key in ["grpc", "flight", "http", "otlp", "kafka", "mqtt"] {
        assert!(status_json["endpoints"][key].as_str().is_some());
    }

    let list_resp = http
        .get(format!("{http_base}/api/2.1/unity-catalog/tables"))
        .header("authorization", &bearer)
        .send()
        .await
        .unwrap();
    assert_eq!(list_resp.status(), 200);
    let list_json: Vec<Value> = list_resp.json().await.unwrap();
    assert_eq!(list_json.len(), 2);

    let uc_resp = http
        .get(format!(
            "{http_base}/api/2.1/unity-catalog/tables/main.telemetry.events"
        ))
        .header("authorization", &bearer)
        .send()
        .await
        .unwrap();
    assert_eq!(uc_resp.status(), 200);
    let uc_json: Value = uc_resp.json().await.unwrap();
    let parsed_schema = ProtoSchema::from_uc_json(&uc_json).unwrap();
    assert_eq!(parsed_schema.columns.len(), 6);

    // 2. REST JSON batch ingest
    let rest_resp = http
        .post(format!(
            "{http_base}/api/2.0/zerobus/tables/main.telemetry.events/records"
        ))
        .header("authorization", &bearer)
        .json(&json!({
            "records": [{
                "event_id": "rest-1",
                "agent_id": "agent-rest",
                "tool_name": "rest_api",
                "latency_ms": 11,
                "verdict": "PASS",
                "event_time": "2026-12-10T12:00:00Z"
            }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(rest_resp.status(), 200);

    // 3. Zerobus gRPC EphemeralStream (JSON + Protobuf)
    {
        let channel = Endpoint::from_shared(grpc_base.clone())
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = ZerobusClient::new(channel);
        let (tx, rx) = mpsc::channel(16);
        let mut req = Request::new(ReceiverStream::new(rx));
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(bearer.as_str()).unwrap(),
        );

        let fds = parsed_schema.to_proto_file_descriptor_set().encode_to_vec();
        tx.send(EphemeralStreamRequest {
            payload: Some(ephemeral_stream_request::Payload::CreateStream(
                CreateIngestStreamRequest {
                    table_name: Some("main.telemetry.events".into()),
                    descriptor_proto: Some(fds.clone()),
                    record_type: Some(RecordType::Json as i32),
                    avro_schema_json: None,
                },
            )),
        })
        .await
        .unwrap();

        let mut resp_stream = client.ephemeral_stream(req).await.unwrap().into_inner();
        let first = resp_stream.next().await.unwrap().unwrap();
        assert!(matches!(
            first.payload,
            Some(ephemeral_stream_response::Payload::CreateStreamResponse(_))
        ));

        // JSON record frame
        tx.send(EphemeralStreamRequest {
            payload: Some(ephemeral_stream_request::Payload::IngestRecord(
                IngestRecordRequest {
                    offset_id: Some(10),
                    record: Some(ingest_record_request::Record::JsonRecord(
                        json!({
                            "event_id": "grpc-json-1",
                            "agent_id": "agent-grpc",
                            "tool_name": "ephemeral_json",
                            "latency_ms": 22,
                            "verdict": "PASS",
                            "event_time": "2026-12-10T12:01:00Z"
                        })
                        .to_string(),
                    )),
                },
            )),
        })
        .await
        .unwrap();
        let ack1 = resp_stream.next().await.unwrap().unwrap();
        assert!(matches!(
            ack1.payload,
            Some(ephemeral_stream_response::Payload::IngestRecordResponse(r)) if r.durability_ack_up_to_offset == Some(10)
        ));

        // Protobuf binary record frame (fields 1..=6 from schema)
        let mut proto_bytes = Vec::new();
        encode_proto_string(&mut proto_bytes, 1, "grpc-proto-1");
        encode_proto_string(&mut proto_bytes, 2, "agent-grpc-proto");
        encode_proto_string(&mut proto_bytes, 3, "ephemeral_proto");
        encode_proto_int64(&mut proto_bytes, 4, 33);
        encode_proto_string(&mut proto_bytes, 5, "PASS");
        encode_proto_int64(&mut proto_bytes, 6, 1_796_904_060_000_000);
        tx.send(EphemeralStreamRequest {
            payload: Some(ephemeral_stream_request::Payload::IngestRecord(
                IngestRecordRequest {
                    offset_id: Some(11),
                    record: Some(ingest_record_request::Record::ProtoEncodedRecord(
                        proto_bytes,
                    )),
                },
            )),
        })
        .await
        .unwrap();
        let ack2 = resp_stream.next().await.unwrap().unwrap();
        assert!(matches!(
            ack2.payload,
            Some(ephemeral_stream_response::Payload::IngestRecordResponse(r)) if r.durability_ack_up_to_offset == Some(11)
        ));
        drop(tx);
    }

    // 4. Arrow Flight MultiplexedArrowStream (2 concurrent DoPut lanes)
    {
        let arrow_schema = Arc::new(parsed_schema.to_arrow_schema());
        let mut lane_handles = Vec::new();
        for lane in 0..2u32 {
            let grpc_ep = grpc_base.clone();
            let auth_hdr = bearer.clone();
            let sc = Arc::clone(&arrow_schema);
            lane_handles.push(tokio::spawn(async move {
                let channel = Endpoint::from_shared(grpc_ep)
                    .unwrap()
                    .connect()
                    .await
                    .unwrap();
                let mut flight = FlightServiceClient::new(channel);
                let batch = RecordBatch::try_new(
                    sc,
                    vec![
                        Arc::new(StringArray::from(vec![format!("flight-lane-{lane}")])),
                        Arc::new(StringArray::from(vec!["agent-flight"])),
                        Arc::new(StringArray::from(vec![Some("arrow_flight")])),
                        Arc::new(Int64Array::from(vec![44 + lane as i64])),
                        Arc::new(StringArray::from(vec!["PASS"])),
                        Arc::new(
                            TimestampMicrosecondArray::from(vec![1_796_904_120_000_000i64])
                                .with_timezone("UTC"),
                        ),
                    ],
                )
                .unwrap();

                let meta = serde_json::to_vec(&FlightIngestMetadata {
                    table_name: "main.telemetry.events".into(),
                    stream_id: Some(format!("mux-{lane}")),
                    lane_id: Some(lane),
                })
                .unwrap();
                let descriptor = FlightDescriptor::new_cmd(meta);
                let flight_stream = FlightDataEncoderBuilder::new()
                    .with_flight_descriptor(Some(descriptor))
                    .build(futures::stream::iter(vec![Ok(batch)]))
                    .map(|res| res.unwrap());

                let mut req = Request::new(flight_stream);
                req.metadata_mut().insert(
                    "authorization",
                    MetadataValue::try_from(auth_hdr.as_str()).unwrap(),
                );
                let mut put_stream = flight.do_put(req).await.unwrap().into_inner();
                let put_res = put_stream.next().await.unwrap().unwrap();
                let ack: FlightIngestAck = serde_json::from_slice(&put_res.app_metadata).unwrap();
                assert_eq!(ack.rows_committed, 1);
                assert_eq!(ack.lane_id, Some(lane));
            }));
        }
        for h in lane_handles {
            h.await.unwrap();
        }

        // Verify list_flights discovery
        let channel = Endpoint::from_shared(grpc_base.clone())
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut flight = FlightServiceClient::new(channel);
        let mut list_req = Request::new(Criteria::default());
        list_req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(bearer.as_str()).unwrap(),
        );
        let mut list_stream = flight.list_flights(list_req).await.unwrap().into_inner();
        let mut discovered = Vec::new();
        while let Some(info) = list_stream.next().await {
            discovered.push(info.unwrap());
        }
        assert_eq!(discovered.len(), 2);

        // Verify GetSchema matches Databricks UNIMPLEMENTED error code 4052
        let mut gs_req = Request::new(FlightDescriptor::new_path(vec![
            "main".into(),
            "telemetry".into(),
            "events".into(),
        ]));
        gs_req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(bearer.as_str()).unwrap(),
        );
        let gs_err = flight.get_schema(gs_req).await.unwrap_err();
        assert_eq!(gs_err.code(), Code::Unimplemented);
        assert_eq!(
            gs_err.message(),
            "get_schema not implemented. Error Code: 4052, Error State: 0."
        );
    }

    // 5. Kafka binary wire producer (ApiVersions -> SASL/OAUTHBEARER -> InitProducerId -> Metadata -> Produce + gzip)
    {
        let mut producer = KafkaTestProducer::connect(server.addrs.kafka_addr)
            .await
            .unwrap();
        assert_eq!(producer.api_versions().await.unwrap(), 0);
        assert_eq!(producer.authenticate_oauthbearer(&token).await.unwrap(), 0);
        let (pid_err, pid) = producer.init_producer_id().await.unwrap();
        assert_eq!(pid_err, 0);
        assert!(pid >= 1);
        assert_eq!(
            producer
                .metadata_partitions("main.telemetry.events")
                .await
                .unwrap(),
            0
        );
        let rec = serde_json::to_vec(&json!({
            "event_id": "kafka-1",
            "agent_id": "agent-kafka",
            "tool_name": "kafka_produce",
            "latency_ms": 55,
            "verdict": "PASS",
            "event_time": "2026-12-10T12:02:00Z"
        }))
        .unwrap();
        let (err, _offset) = producer
            .produce_json("main.telemetry.events", &[rec])
            .await
            .unwrap();
        assert_eq!(err, 0);

        let rec_gz = serde_json::to_vec(&json!({
            "event_id": "kafka-gzip-1",
            "agent_id": "agent-kafka-gz",
            "tool_name": "kafka_produce_gzip",
            "latency_ms": 17,
            "verdict": "PASS",
            "event_time": "2026-12-10T12:02:30Z"
        }))
        .unwrap();
        let (gz_err, _gz_offset) = producer
            .produce_json_gzip("main.telemetry.events", &[rec_gz])
            .await
            .unwrap();
        assert_eq!(gz_err, 0);
    }

    // 6. MQTT v5 publish (CONNECT -> PUBLISH QoS 1 -> PUBACK)
    {
        let (mut mqtt, connack) =
            MqttV5TestClient::connect_with_jwt(server.addrs.mqtt_addr, "mqtt-test", Some(&token))
                .await
                .unwrap();
        assert_eq!(connack, 0x00);
        let payload = serde_json::to_vec(&json!({
            "event_id": "mqtt-1",
            "agent_id": "agent-mqtt",
            "tool_name": "mqtt_v5",
            "latency_ms": 66,
            "verdict": "PASS",
            "event_time": "2026-12-10T12:03:00Z"
        }))
        .unwrap();
        let puback = mqtt
            .publish_qos1("main/telemetry/events", &payload)
            .await
            .unwrap();
        assert_eq!(puback, 0x00);
        mqtt.disconnect().await.unwrap();
    }

    // 7. OTLP gRPC + OTLP HTTP -> Databricks Unified Trace Table
    {
        let channel = Endpoint::from_shared(otlp_base)
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut otlp_client = TraceServiceClient::new(channel);
        let mut req = Request::new(ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: Some(Resource {
                    attributes: vec![KeyValue {
                        key: "service.name".into(),
                        value: Some(AnyValue {
                            value: Some(any_value::Value::StringValue("zerobus-agent".into())),
                        }),
                    }],
                    dropped_attributes_count: 0,
                }),
                scope_spans: vec![ScopeSpans {
                    scope: None,
                    spans: vec![Span {
                        trace_id: vec![0xab; 16],
                        span_id: vec![0xcd; 8],
                        trace_state: String::new(),
                        parent_span_id: vec![],
                        name: "llm.tool_call".into(),
                        kind: 2,
                        start_time_unix_nano: 1_796_904_200_000_000_000,
                        end_time_unix_nano: 1_796_904_200_050_000_000,
                        attributes: vec![KeyValue {
                            key: "tool".into(),
                            value: Some(AnyValue {
                                value: Some(any_value::Value::StringValue("sql_query".into())),
                            }),
                        }],
                        dropped_attributes_count: 0,
                        events: vec![],
                        dropped_events_count: 0,
                        status: Some(OtlpStatus {
                            message: String::new(),
                            code: 1,
                        }),
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        });
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(bearer.as_str()).unwrap(),
        );
        otlp_client.export(req).await.unwrap();

        let otlp_http_resp = http
            .post(format!("{http_base}/v1/traces"))
            .header("authorization", &bearer)
            .json(&json!({
                "resourceSpans": [{
                    "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "http-tracer" } }] },
                    "scopeSpans": [{
                        "spans": [{
                            "traceId": "0123456789abcdef0123456789abcdef",
                            "spanId": "0123456789abcdef",
                            "name": "http.ingest",
                            "startTimeUnixNano": "1796904201000000000",
                            "endTimeUnixNano": "1796904201020000000",
                            "status": { "code": 1 },
                            "attributes": []
                        }]
                    }]
                }]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(otlp_http_resp.status(), 200);
    }

    // 8. Audit committed live Databricks VCR fixtures + verify /preview & /metrics
    let fixtures_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/live");
    let report = VcrReplayer::new(&fixtures_dir)
        .replay_all(None, None)
        .await
        .unwrap();
    assert_eq!(report.cassettes_loaded, 6);
    assert!(report.interactions_verified >= 16);

    let preview_resp = http
        .get(format!(
            "{http_base}/api/2.1/unity-catalog/tables/main.telemetry.events/preview?limit=25"
        ))
        .header("authorization", &bearer)
        .send()
        .await
        .unwrap();
    assert_eq!(preview_resp.status(), 200);
    let preview_json: Value = preview_resp.json().await.unwrap();
    assert!(preview_json["version"].as_i64().unwrap() >= 1);
    assert!(preview_json["rows"].as_array().unwrap().len() >= 8);

    let metrics_text = http
        .get(format!("{http_base}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics_text.contains("zerobus_ingest_rows_committed_total"));
    assert!(metrics_text.contains("zerobus_delta_commits_total"));

    // Flush & shut down gracefully, then read back directly via delta-rs!
    server.shutdown().await;

    let events_uri = Url::from_directory_path(dir.path().join("main/telemetry/events")).unwrap();
    let events_table = deltalake::open_table(events_uri.clone()).await.unwrap();
    assert!(events_table.version().unwrap() >= 1);
    let event_rows = read_delta_table_rows(&events_uri, &Default::default(), 100)
        .await
        .unwrap();
    let event_ids: Vec<&str> = event_rows
        .iter()
        .filter_map(|r| r["event_id"].as_str())
        .collect();
    for expected in [
        "rest-1",
        "grpc-json-1",
        "grpc-proto-1",
        "flight-lane-0",
        "flight-lane-1",
        "kafka-1",
        "kafka-gzip-1",
        "mqtt-1",
    ] {
        assert!(
            event_ids.contains(&expected),
            "missing '{expected}' in committed Delta rows: {event_ids:?}"
        );
    }

    let traces_uri =
        Url::from_directory_path(dir.path().join("main/telemetry/otel_traces")).unwrap();
    let trace_rows = read_delta_table_rows(&traces_uri, &Default::default(), 100)
        .await
        .unwrap();
    assert_eq!(trace_rows.len(), 2);
    let span_names: Vec<&str> = trace_rows
        .iter()
        .filter_map(|r| r["name"].as_str())
        .collect();
    assert!(span_names.contains(&"llm.tool_call"));
    assert!(span_names.contains(&"http.ingest"));
}

#[tokio::test]
async fn e2e_negative_auth_rbac_schema_and_fault_recovery() {
    let dir = TempDir::new().unwrap();
    let cfg = test_config(dir.path());
    let fault = FaultController::new(FaultMode::None);
    let server = start_zerobus_server(&cfg, None, fault.clone(), None)
        .await
        .unwrap();

    let http_base = format!("http://{}", server.addrs.http_addr);
    let grpc_base = format!("http://{}", server.addrs.grpc_addr);
    let http = reqwest::Client::new();

    let valid_token =
        fetch_oauth_token(&http, &http_base, "sp-agent-ingest", "local-dev-secret").await;
    let readonly_token =
        fetch_oauth_token(&http, &http_base, "sp-readonly", "readonly-secret").await;
    let expired_token = server
        .pipeline
        .auth
        .token_service()
        .mint_token_with_ttl("sp-agent-ingest", None, None, -30)
        .unwrap()
        .access_token;

    // 1. Unauthenticated / invalid / expired JWT -> 401
    let r_missing = http
        .post(format!(
            "{http_base}/api/2.0/zerobus/tables/main.telemetry.events/records"
        ))
        .json(&json!({"records": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_missing.status(), 401);

    let r_expired = http
        .post(format!(
            "{http_base}/api/2.0/zerobus/tables/main.telemetry.events/records"
        ))
        .header("authorization", format!("Bearer {expired_token}"))
        .json(&json!({"records": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_expired.status(), 401);

    // 2. Missing MODIFY grant -> HTTP 403, gRPC PERMISSION_DENIED, Kafka error 29, MQTT 0x87
    let r_forbidden = http
        .post(format!(
            "{http_base}/api/2.0/zerobus/tables/main.telemetry.events/records"
        ))
        .header("authorization", format!("Bearer {readonly_token}"))
        .json(&json!({
            "records": [{
                "event_id": "x", "agent_id": "a", "latency_ms": 1, "verdict": "ok", "event_time": "2026-12-10T12:00:00Z"
            }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_forbidden.status(), 403);

    {
        let channel = Endpoint::from_shared(grpc_base.clone())
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = ZerobusClient::new(channel);
        let (tx, rx) = mpsc::channel(4);
        let mut req = Request::new(ReceiverStream::new(rx));
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {readonly_token}").as_str()).unwrap(),
        );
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
        let err = match client.ephemeral_stream(req).await {
            Err(status) => status,
            Ok(resp) => resp.into_inner().next().await.unwrap().unwrap_err(),
        };
        assert_eq!(err.code(), Code::PermissionDenied);
    }

    {
        let mut kp = KafkaTestProducer::connect(server.addrs.kafka_addr)
            .await
            .unwrap();
        assert_eq!(
            kp.authenticate_oauthbearer(&readonly_token).await.unwrap(),
            0
        );
        let rec = serde_json::to_vec(&json!({"event_id": "k"})).unwrap();
        let (err, _) = kp
            .produce_json("main.telemetry.events", &[rec])
            .await
            .unwrap();
        assert_eq!(err, 29); // TOPIC_AUTHORIZATION_FAILED
    }

    {
        let (mut mc, connack) = MqttV5TestClient::connect_with_jwt(
            server.addrs.mqtt_addr,
            "ro-mqtt",
            Some(&readonly_token),
        )
        .await
        .unwrap();
        assert_eq!(connack, 0x00);
        let puback = mc
            .publish_qos1("main.telemetry.events", br#"{"event_id":"m"}"#)
            .await
            .unwrap();
        assert_eq!(puback, 0x87); // Not Authorized
    }

    // 3. SchemaValidationCause over REST (400) and gRPC ErrorInfo
    let bad_rest = http
        .post(format!(
            "{http_base}/api/2.0/zerobus/tables/main.telemetry.events/records"
        ))
        .header("authorization", format!("Bearer {valid_token}"))
        .json(&json!({
            "records": [{
                "event_id": "bad-1",
                "agent_id": "a1",
                "latency_ms": "not-an-int",
                "verdict": "PASS",
                "event_time": "2026-12-10T12:00:00Z"
            }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_rest.status(), 400);
    let bad_body: Value = bad_rest.json().await.unwrap();
    assert_eq!(bad_body["error_code"], "SCHEMA_VALIDATION_FAILED");
    assert_eq!(bad_body["cause"]["cause"], "TYPE_INCOMPATIBLE");

    {
        let channel = Endpoint::from_shared(grpc_base.clone())
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = ZerobusClient::new(channel);
        let (tx, rx) = mpsc::channel(4);
        let mut req = Request::new(ReceiverStream::new(rx));
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {valid_token}").as_str()).unwrap(),
        );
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
        let mut stream = client.ephemeral_stream(req).await.unwrap().into_inner();
        let _ = stream.next().await.unwrap().unwrap();
        tx.send(EphemeralStreamRequest {
            payload: Some(ephemeral_stream_request::Payload::IngestRecord(
                IngestRecordRequest {
                    offset_id: Some(1),
                    record: Some(ingest_record_request::Record::JsonRecord(
                        json!({
                            "event_id": "bad-grpc",
                            "agent_id": "a1",
                            "latency_ms": 5,
                            "verdict": "PASS",
                            "event_time": "2026-12-10T12:00:00Z",
                            "bogus_column": 99
                        })
                        .to_string(),
                    )),
                },
            )),
        })
        .await
        .unwrap();
        let status = stream.next().await.unwrap().unwrap_err();
        assert_eq!(status.code(), Code::InvalidArgument);
        let cause = SchemaValidationCause::from_grpc_status(&status).unwrap();
        assert_eq!(
            cause,
            SchemaValidationCause::FieldNotInTable {
                column: "bogus_column".into()
            }
        );
    }

    // 4. Deterministic fault injection: schema-reject, delay-ack, drop-stream + recovery
    fault.set(FaultMode::SchemaReject);
    let r_fault_schema = http
        .post(format!(
            "{http_base}/api/2.0/zerobus/tables/main.telemetry.events/records"
        ))
        .header("authorization", format!("Bearer {valid_token}"))
        .json(&json!({
            "records": [{
                "event_id": "ok-1",
                "agent_id": "a1",
                "latency_ms": 1,
                "verdict": "PASS",
                "event_time": "2026-12-10T12:00:00Z"
            }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_fault_schema.status(), 400);

    fault.set(FaultMode::DelayAckMs(150));
    let t0 = Instant::now();
    let r_delayed = http
        .post(format!(
            "{http_base}/api/2.0/zerobus/tables/main.telemetry.events/records"
        ))
        .header("authorization", format!("Bearer {valid_token}"))
        .json(&json!({
            "records": [{
                "event_id": "delayed-1",
                "agent_id": "a1",
                "latency_ms": 1,
                "verdict": "PASS",
                "event_time": "2026-12-10T12:00:00Z"
            }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_delayed.status(), 200);
    assert!(t0.elapsed() >= Duration::from_millis(120));

    // Mid-stream drop over gRPC, then clear fault and recover
    fault.set(FaultMode::None);
    {
        let channel = Endpoint::from_shared(grpc_base.clone())
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = ZerobusClient::new(channel);
        let (tx, rx) = mpsc::channel(4);
        let mut req = Request::new(ReceiverStream::new(rx));
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {valid_token}").as_str()).unwrap(),
        );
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
        let mut stream = client.ephemeral_stream(req).await.unwrap().into_inner();
        let _ = stream.next().await.unwrap().unwrap();

        fault.set(FaultMode::DropStream);
        tx.send(EphemeralStreamRequest {
            payload: Some(ephemeral_stream_request::Payload::IngestRecord(
                IngestRecordRequest {
                    offset_id: Some(1),
                    record: Some(ingest_record_request::Record::JsonRecord(
                        json!({
                            "event_id": "dropped-1",
                            "agent_id": "a1",
                            "latency_ms": 1,
                            "verdict": "PASS",
                            "event_time": "2026-12-10T12:00:00Z"
                        })
                        .to_string(),
                    )),
                },
            )),
        })
        .await
        .unwrap();
        let err = stream.next().await.unwrap().unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
    }

    // Recover after clearing fault
    fault.set(FaultMode::None);
    let recovered = http
        .post(format!(
            "{http_base}/api/2.0/zerobus/tables/main.telemetry.events/records"
        ))
        .header("authorization", format!("Bearer {valid_token}"))
        .json(&json!({
            "records": [{
                "event_id": "recovered-1",
                "agent_id": "a1",
                "latency_ms": 1,
                "verdict": "PASS",
                "event_time": "2026-12-10T12:00:00Z"
            }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(recovered.status(), 200);

    server.shutdown().await;
    let tbl_uri = Url::from_directory_path(dir.path().join("main/telemetry/events")).unwrap();
    let rows = read_delta_table_rows(&tbl_uri, &Default::default(), 100)
        .await
        .unwrap();
    let ids: Vec<&str> = rows.iter().filter_map(|r| r["event_id"].as_str()).collect();
    assert!(ids.contains(&"delayed-1"));
    assert!(ids.contains(&"recovered-1"));
    assert!(!ids.contains(&"dropped-1"));
}

#[tokio::test]
async fn e2e_mtls_enforces_client_certificates() {
    zerobus_auth::ensure_crypto_provider();
    let dir = TempDir::new().unwrap();
    let cfg = test_config(dir.path());
    let tls =
        TlsMaterial::generate_self_signed(&["localhost".into(), "127.0.0.1".into()], true, true)
            .unwrap();

    let server = start_zerobus_server(&cfg, None, FaultController::default(), Some(tls.clone()))
        .await
        .unwrap();

    let https_base = format!("https://localhost:{}", server.addrs.http_addr.port());
    let ca_cert = reqwest::Certificate::from_pem(tls.ca_cert_pem.as_bytes()).unwrap();

    // Client WITHOUT client certificate must fail mTLS handshake
    let no_cert_client = reqwest::Client::builder()
        .add_root_certificate(ca_cert.clone())
        .build()
        .unwrap();
    let unauthed_tls = no_cert_client
        .get(format!("{https_base}/healthz"))
        .send()
        .await;
    assert!(unauthed_tls.is_err());

    // Client WITH valid client certificate succeeds over HTTPS + mTLS
    let mut combined_identity = tls.client_cert_pem.as_ref().unwrap().clone();
    combined_identity.push_str(tls.client_key_pem.as_ref().unwrap());
    let identity = reqwest::Identity::from_pem(combined_identity.as_bytes()).unwrap();
    let mtls_client = reqwest::Client::builder()
        .add_root_certificate(ca_cert)
        .identity(identity)
        .build()
        .unwrap();
    let ok = mtls_client
        .get(format!("{https_base}/healthz"))
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), 200);

    // gRPC over TLS + mTLS also succeeds with client cert
    let grpc_tls = tls.build_tonic_client_tls("localhost", true);
    let channel = Endpoint::from_shared(format!(
        "https://localhost:{}",
        server.addrs.grpc_addr.port()
    ))
    .unwrap()
    .tls_config(grpc_tls)
    .unwrap()
    .connect()
    .await
    .unwrap();
    let token = fetch_oauth_token(
        &mtls_client,
        &https_base,
        "sp-agent-ingest",
        "local-dev-secret",
    )
    .await;
    let mut grpc_client = ZerobusClient::new(channel);
    let (tx, rx) = mpsc::channel(4);
    let mut req = Request::new(ReceiverStream::new(rx));
    req.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}").as_str()).unwrap(),
    );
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
    let mut stream = grpc_client
        .ephemeral_stream(req)
        .await
        .unwrap()
        .into_inner();
    let first = stream.next().await.unwrap().unwrap();
    assert!(matches!(
        first.payload,
        Some(ephemeral_stream_response::Payload::CreateStreamResponse(_))
    ));
    drop(tx);

    server.shutdown().await;
}

#[tokio::test]
async fn e2e_vcr_live_recording_scrubs_on_shutdown() {
    let dir = TempDir::new().unwrap();
    let cfg = test_config(dir.path());
    let vcr_dir = dir.path().join("recorded");
    let vcr_file = vcr_dir.join("live_capture.json");

    let server = start_zerobus_server_with_vcr(
        &cfg,
        None,
        FaultController::default(),
        None,
        Some(vcr_file.clone()),
    )
    .await
    .unwrap();

    let http_base = format!("http://{}", server.addrs.http_addr);
    let http = reqwest::Client::new();
    let token = fetch_oauth_token(&http, &http_base, "sp-agent-ingest", "local-dev-secret").await;
    let resp = http
        .post(format!(
            "{http_base}/api/2.0/zerobus/tables/main.telemetry.events/records"
        ))
        .header("authorization", format!("Bearer {token}"))
        .json(&json!({
            "records": [{
                "event_id": "vcr-rec-1",
                "agent_id": "vcr-agent",
                "tool_name": "recorder",
                "latency_ms": 5,
                "verdict": "PASS",
                "event_time": "2026-12-10T12:00:00Z"
            }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    server.shutdown().await;

    let raw = std::fs::read_to_string(&vcr_file).unwrap();
    assert!(!raw.contains("local-dev-secret"));
    assert!(!raw.contains(&token));
    let loaded = VcrReplayer::new(&vcr_dir).load_and_audit().unwrap();
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].1.interactions.len(), 2);
}

#[tokio::test]
async fn e2e_avro_persistent_stream_retire_close_signal_and_dynamic_tables() {
    use apache_avro::{
        types::Value as AvroValue, writer::datum::GenericDatumWriter, Schema as AvroSchema,
    };
    use zerobus_frontends::ZerobusTestServer;
    use zerobus_proto::pb::databricks::zerobus::{
        ingest_record_batch_request, persistent_stream_request, persistent_stream_response,
        retire_stream_request, AvroRecordBatch, CreatePersistentStreamRequest,
        IngestRecordBatchRequest, PersistentStreamRequest, ResumeIngestStreamRequest,
        RetireStreamRequest,
    };

    let srv = ZerobusTestServer::start().await.unwrap();
    let http = reqwest::Client::new();
    let http_base = srv.http_url();
    let grpc_base = srv.grpc_endpoint();
    let token = fetch_oauth_token(&http, &http_base, srv.client_id(), srv.client_secret()).await;
    let bearer = format!("Bearer {token}");

    let channel = Endpoint::from_shared(grpc_base.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = ZerobusClient::new(channel);

    // 1. Avro EphemeralStream (single + batch) + invalid Avro rejections
    let avro_schema_json = r#"{
        "type": "record",
        "name": "TelemetryEvent",
        "fields": [
            {"name": "event_id", "type": "string"},
            {"name": "agent_id", "type": "string"},
            {"name": "tool_name", "type": ["null", "string"]},
            {"name": "latency_ms", "type": "long"},
            {"name": "verdict", "type": "string"},
            {"name": "event_time", "type": {"type": "long", "logicalType": "timestamp-micros"}}
        ]
    }"#;
    let parsed_avro = AvroSchema::parse_str(avro_schema_json).unwrap();
    let encode_avro_row = |id: &str, latency: i64| -> Vec<u8> {
        let datum = AvroValue::Record(vec![
            ("event_id".into(), AvroValue::String(id.into())),
            ("agent_id".into(), AvroValue::String("avro-agent".into())),
            (
                "tool_name".into(),
                AvroValue::Union(1, Box::new(AvroValue::String("avro_tool".into()))),
            ),
            ("latency_ms".into(), AvroValue::Long(latency)),
            ("verdict".into(), AvroValue::String("PASS".into())),
            (
                "event_time".into(),
                AvroValue::TimestampMicros(1_796_904_000_000_000),
            ),
        ]);
        GenericDatumWriter::builder(&parsed_avro)
            .build()
            .unwrap()
            .write_value_to_vec(datum)
            .unwrap()
    };

    {
        let (tx, rx) = mpsc::channel(8);
        let mut req = Request::new(ReceiverStream::new(rx));
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(bearer.as_str()).unwrap(),
        );
        tx.send(EphemeralStreamRequest {
            payload: Some(ephemeral_stream_request::Payload::CreateStream(
                CreateIngestStreamRequest {
                    table_name: Some("main.telemetry.events".into()),
                    descriptor_proto: None,
                    record_type: Some(RecordType::Avro as i32),
                    avro_schema_json: Some(avro_schema_json.into()),
                },
            )),
        })
        .await
        .unwrap();

        let mut stream = client.ephemeral_stream(req).await.unwrap().into_inner();
        let created = stream.next().await.unwrap().unwrap();
        assert!(matches!(
            created.payload,
            Some(ephemeral_stream_response::Payload::CreateStreamResponse(_))
        ));

        tx.send(EphemeralStreamRequest {
            payload: Some(ephemeral_stream_request::Payload::IngestRecord(
                IngestRecordRequest {
                    offset_id: Some(0),
                    record: Some(ingest_record_request::Record::AvroEncodedRecord(
                        encode_avro_row("avro-e2e-0", 12),
                    )),
                },
            )),
        })
        .await
        .unwrap();
        let ack0 = stream.next().await.unwrap().unwrap();
        assert!(matches!(
            ack0.payload,
            Some(ephemeral_stream_response::Payload::IngestRecordResponse(r))
                if r.durability_ack_up_to_offset == Some(0)
        ));

        tx.send(EphemeralStreamRequest {
            payload: Some(ephemeral_stream_request::Payload::IngestRecordBatch(
                IngestRecordBatchRequest {
                    offset_id: Some(1),
                    batch: Some(ingest_record_batch_request::Batch::AvroBatch(
                        AvroRecordBatch {
                            records: vec![
                                encode_avro_row("avro-e2e-1", 15),
                                encode_avro_row("avro-e2e-2", 20),
                            ],
                        },
                    )),
                },
            )),
        })
        .await
        .unwrap();
        let ack1 = stream.next().await.unwrap().unwrap();
        assert!(matches!(
            ack1.payload,
            Some(ephemeral_stream_response::Payload::IngestRecordResponse(r))
                if r.durability_ack_up_to_offset == Some(1)
        ));
        drop(tx);
    }

    // 2. PersistentStream create -> ingest -> resume -> deduplicate -> ingest -> retire -> reject resume
    let stream_id: String;
    {
        let (tx, rx) = mpsc::channel(8);
        let mut req = Request::new(ReceiverStream::new(rx));
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(bearer.as_str()).unwrap(),
        );
        tx.send(PersistentStreamRequest {
            payload: Some(persistent_stream_request::Payload::CreateStream(
                CreatePersistentStreamRequest {
                    create_stream: Some(CreateIngestStreamRequest {
                        table_name: Some("main.telemetry.events".into()),
                        descriptor_proto: None,
                        record_type: Some(RecordType::Json as i32),
                        avro_schema_json: None,
                    }),
                },
            )),
        })
        .await
        .unwrap();

        let mut stream = client.persistent_stream(req).await.unwrap().into_inner();
        let created = stream.next().await.unwrap().unwrap();
        stream_id = match created.payload {
            Some(persistent_stream_response::Payload::CreateStreamResponse(c)) => {
                c.stream_id.unwrap()
            }
            other => panic!("unexpected create response: {other:?}"),
        };

        for idx in 0..=1i64 {
            tx.send(PersistentStreamRequest {
                payload: Some(persistent_stream_request::Payload::IngestRecord(
                    IngestRecordRequest {
                        offset_id: Some(idx),
                        record: Some(ingest_record_request::Record::JsonRecord(
                            json!({
                                "event_id": format!("persist-{idx}"),
                                "agent_id": "persist-agent",
                                "tool_name": "pstream",
                                "latency_ms": 10 + idx,
                                "verdict": "PASS",
                                "event_time": "2026-12-14T00:00:00Z"
                            })
                            .to_string(),
                        )),
                    },
                )),
            })
            .await
            .unwrap();
            let ack = stream.next().await.unwrap().unwrap();
            assert!(matches!(
                ack.payload,
                Some(persistent_stream_response::Payload::IngestRecordResponse(r))
                    if r.durability_ack_up_to_offset == Some(idx)
            ));
        }
        drop(tx);
    }

    // Resume and replay offset 1 (must deduplicate without adding duplicate row!) + send offset 2
    {
        let (tx, rx) = mpsc::channel(8);
        let mut req = Request::new(ReceiverStream::new(rx));
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(bearer.as_str()).unwrap(),
        );
        tx.send(PersistentStreamRequest {
            payload: Some(persistent_stream_request::Payload::ResumeStream(
                ResumeIngestStreamRequest {
                    identifier: Some(
                        zerobus_proto::pb::databricks::zerobus::resume_ingest_stream_request::Identifier::StreamId(
                            stream_id.clone(),
                        ),
                    ),
                    descriptor_proto: None,
                    record_type: Some(RecordType::Json as i32),
                },
            )),
        })
        .await
        .unwrap();

        let mut stream = client.persistent_stream(req).await.unwrap().into_inner();
        let resumed = stream.next().await.unwrap().unwrap();
        assert!(matches!(
            resumed.payload,
            Some(persistent_stream_response::Payload::ResumeStreamResponse(r))
                if r.last_committed_offset == Some(1)
        ));

        // Re-send already committed offset 1 -> acked as 1 without inserting duplicate
        tx.send(PersistentStreamRequest {
            payload: Some(persistent_stream_request::Payload::IngestRecord(
                IngestRecordRequest {
                    offset_id: Some(1),
                    record: Some(ingest_record_request::Record::JsonRecord(
                        json!({
                            "event_id": "persist-1-dup",
                            "agent_id": "persist-agent",
                            "tool_name": "pstream",
                            "latency_ms": 999,
                            "verdict": "PASS",
                            "event_time": "2026-12-14T00:00:00Z"
                        })
                        .to_string(),
                    )),
                },
            )),
        })
        .await
        .unwrap();
        let dup_ack = stream.next().await.unwrap().unwrap();
        assert!(matches!(
            dup_ack.payload,
            Some(persistent_stream_response::Payload::IngestRecordResponse(r))
                if r.durability_ack_up_to_offset == Some(1)
        ));

        // Send new offset 2
        tx.send(PersistentStreamRequest {
            payload: Some(persistent_stream_request::Payload::IngestRecord(
                IngestRecordRequest {
                    offset_id: Some(2),
                    record: Some(ingest_record_request::Record::JsonRecord(
                        json!({
                            "event_id": "persist-2",
                            "agent_id": "persist-agent",
                            "tool_name": "pstream",
                            "latency_ms": 12,
                            "verdict": "PASS",
                            "event_time": "2026-12-14T00:00:02Z"
                        })
                        .to_string(),
                    )),
                },
            )),
        })
        .await
        .unwrap();
        let ack2 = stream.next().await.unwrap().unwrap();
        assert!(matches!(
            ack2.payload,
            Some(persistent_stream_response::Payload::IngestRecordResponse(r))
                if r.durability_ack_up_to_offset == Some(2)
        ));
        drop(tx);
    }

    // RetireStream (twice, idempotent) then verify ResumeStream returns FAILED_PRECONDITION
    for _ in 0..2 {
        let mut rreq = Request::new(RetireStreamRequest {
            table_name: Some("main.telemetry.events".into()),
            identifier: Some(retire_stream_request::Identifier::StreamId(
                stream_id.clone(),
            )),
        });
        rreq.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(bearer.as_str()).unwrap(),
        );
        client.retire_stream(rreq).await.unwrap();
    }
    {
        let (tx, rx) = mpsc::channel(4);
        let mut req = Request::new(ReceiverStream::new(rx));
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(bearer.as_str()).unwrap(),
        );
        tx.send(PersistentStreamRequest {
            payload: Some(persistent_stream_request::Payload::ResumeStream(
                ResumeIngestStreamRequest {
                    identifier: Some(
                        zerobus_proto::pb::databricks::zerobus::resume_ingest_stream_request::Identifier::StreamId(
                            stream_id.clone(),
                        ),
                    ),
                    descriptor_proto: None,
                    record_type: None,
                },
            )),
        })
        .await
        .unwrap();
        let mut stream = client.persistent_stream(req).await.unwrap().into_inner();
        let err = stream.next().await.unwrap().unwrap_err();
        assert_eq!(err.code(), Code::FailedPrecondition);
    }

    // Verify Delta rows: 3 Avro + 3 persistent = 6 rows (no duplicate for offset 1)
    let inspected = srv.inspect("main.telemetry.events", 50).await.unwrap();
    assert_eq!(inspected.rows.len(), 6);
    assert!(!inspected
        .rows
        .iter()
        .any(|r| r["event_id"] == "persist-1-dup"));

    // 3. CloseStreamSignal + live /api/2.1/zerobus/fault API
    {
        let (tx, rx) = mpsc::channel(4);
        let mut req = Request::new(ReceiverStream::new(rx));
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(bearer.as_str()).unwrap(),
        );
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
        let mut stream = client.ephemeral_stream(req).await.unwrap().into_inner();
        let _ = stream.next().await.unwrap().unwrap();

        let fault_resp = http
            .post(format!("{http_base}/api/2.1/zerobus/fault"))
            .header("authorization", &bearer)
            .json(&json!({ "fault": "close-stream:2000ms" }))
            .send()
            .await
            .unwrap();
        assert_eq!(fault_resp.status(), 200);
        let sig = stream.next().await.unwrap().unwrap();
        assert!(matches!(
            sig.payload,
            Some(ephemeral_stream_response::Payload::CloseStreamSignal(s))
                if s.duration.as_ref().is_some_and(|d| d.seconds == 2)
        ));
        let reset = http
            .post(format!("{http_base}/api/2.1/zerobus/fault"))
            .header("authorization", &bearer)
            .json(&json!({ "fault": "none" }))
            .send()
            .await
            .unwrap();
        assert_eq!(reset.status(), 200);
        drop(tx);
    }

    // 4. Dynamic UC Create / Ingest / Drop Table
    let create_tbl = http
        .post(format!("{http_base}/api/2.1/unity-catalog/tables"))
        .header("authorization", &bearer)
        .json(&json!({
            "sql": "CREATE TABLE main.telemetry.dynamic_metrics (metric_id STRING NOT NULL, val BIGINT NOT NULL) USING DELTA;"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create_tbl.status(), 200);

    let ins = http
        .post(format!(
            "{http_base}/zerobus/v1/tables/main.telemetry.dynamic_metrics/insert"
        ))
        .header("authorization", &bearer)
        .json(&json!([{ "metric_id": "m1", "val": 42 }]))
        .send()
        .await
        .unwrap();
    assert_eq!(ins.status(), 200);
    let dyn_insp = srv
        .inspect("main.telemetry.dynamic_metrics", 10)
        .await
        .unwrap();
    assert_eq!(dyn_insp.rows.len(), 1);

    let del_tbl = http
        .delete(format!(
            "{http_base}/api/2.1/unity-catalog/tables/main.telemetry.dynamic_metrics"
        ))
        .header("authorization", &bearer)
        .send()
        .await
        .unwrap();
    assert_eq!(del_tbl.status(), 200);

    let get_after_del = http
        .get(format!(
            "{http_base}/api/2.1/unity-catalog/tables/main.telemetry.dynamic_metrics"
        ))
        .header("authorization", &bearer)
        .send()
        .await
        .unwrap();
    assert_eq!(get_after_del.status(), 404);

    srv.shutdown().await;
}

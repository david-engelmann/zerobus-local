use std::path::{Path, PathBuf};

use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::FlightDescriptor;
use futures::StreamExt;
use tempfile::TempDir;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::MetadataValue;
use tonic::transport::Endpoint;
use tonic::{Code, Request};
use zerobus_auth::{PrincipalPolicy, TableConfig, ZerobusConfig};
use zerobus_frontends::{start_zerobus_server, FaultController};
use zerobus_proto::pb::databricks::zerobus::zerobus_client::ZerobusClient;
use zerobus_proto::pb::databricks::zerobus::{
    ephemeral_stream_request, ephemeral_stream_response, ingest_record_request,
    CreateIngestStreamRequest, EphemeralStreamRequest, IngestRecordRequest, RecordType,
};
use zerobus_proto::{SchemaValidationCause, TableSchema};
use zerobus_vcr::{ReplayOptions, VcrReplayer};

fn captured_events_ddl() -> &'static str {
    r#"
    CREATE TABLE workspace.zerobus_vcr_capture.events (
        event_id STRING NOT NULL,
        agent_id STRING NOT NULL,
        tool_name STRING,
        latency_ms BIGINT NOT NULL,
        verdict STRING NOT NULL,
        event_time TIMESTAMP NOT NULL
    ) USING DELTA;
    "#
}

fn conformance_config(dir: &Path) -> ZerobusConfig {
    let schema_path = dir.join("events.sql");
    std::fs::write(&schema_path, captured_events_ddl()).unwrap();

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
        jwt_secret = "conformance-signing-secret-32-bytes"
        require_auth = true
        token_ttl_secs = 3600
        "#,
        dir.display()
    ))
    .unwrap();

    cfg.principals = vec![
        PrincipalPolicy {
            client_id: "b2603f99-0931-4ea8-98bb-4b45d3185d31".into(),
            client_secret: "fixture-capture-secret".into(),
            grants: vec![
                "USE_CATALOG:workspace".into(),
                "USE_SCHEMA:workspace.zerobus_vcr_capture".into(),
                "MODIFY:workspace.zerobus_vcr_capture.events".into(),
                "SELECT:workspace.zerobus_vcr_capture.events".into(),
                "MODIFY:workspace.zerobus_vcr_capture.otel_traces".into(),
                "SELECT:workspace.zerobus_vcr_capture.otel_traces".into(),
            ],
            // Mirrors Databricks SP lacking workspace-access entitlement (403 on UC metadata API).
            workspace_access: false,
        },
        PrincipalPolicy {
            client_id: "7aecbdf3-54e7-4751-ad91-7b87416073c3".into(),
            client_secret: "fixture-readonly-secret".into(),
            grants: vec![
                "USE_CATALOG:workspace".into(),
                "USE_SCHEMA:workspace.zerobus_vcr_capture".into(),
                "SELECT:workspace.zerobus_vcr_capture.events".into(),
            ],
            workspace_access: false,
        },
        PrincipalPolicy {
            client_id: "uc-entitled-user".into(),
            client_secret: "uc-entitled-secret".into(),
            grants: vec![
                "USE_CATALOG:workspace".into(),
                "USE_SCHEMA:workspace.zerobus_vcr_capture".into(),
                "SELECT:workspace.zerobus_vcr_capture.events".into(),
            ],
            workspace_access: true,
        },
    ];

    cfg.tables = vec![
        TableConfig {
            full_name: "workspace.zerobus_vcr_capture.events".into(),
            format: "delta".into(),
            schema_sql: Some(schema_path.to_string_lossy().to_string()),
            schema_json: None,
            otlp_traces: false,
        },
        TableConfig {
            full_name: "workspace.zerobus_vcr_capture.otel_traces".into(),
            format: "delta".into(),
            schema_sql: None,
            schema_json: None,
            otlp_traces: true,
        },
    ];
    cfg
}

#[tokio::test]
async fn strict_offline_conformance_matches_all_captured_live_fixtures_with_zero_diffs() {
    let dir = TempDir::new().unwrap();
    let cfg = conformance_config(dir.path());
    let server = start_zerobus_server(&cfg, None, FaultController::default(), None)
        .await
        .unwrap();

    let http_base = format!("http://127.0.0.1:{}", server.addrs.http_addr.port());
    let grpc_base = format!("http://127.0.0.1:{}", server.addrs.grpc_addr.port());

    let uc_token = server
        .pipeline
        .auth
        .mint_for_client("uc-entitled-user")
        .unwrap()
        .access_token;

    // 1. Replay all HTTP interactions in strict-diff mode using explicit fixture credentials.
    let fixtures_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/live");
    let replayer = VcrReplayer::new(&fixtures_dir);
    let report = replayer
        .replay_with_options(ReplayOptions {
            endpoint_base: Some(&http_base),
            bearer_token: Some(&uc_token),
            uc_bearer_token: Some(&uc_token),
            client_secret: Some("fixture-capture-secret"),
            readonly_client_secret: Some("fixture-readonly-secret"),
            strict_diff: true,
        })
        .await
        .unwrap();

    assert_eq!(report.cassettes_loaded, 6);
    assert!(
        report.conformance_diffs.is_empty(),
        "expected 0 strict conformance diffs, got: {:#?}",
        report.conformance_diffs
    );
    assert_eq!(report.interactions_replayed, 9);

    // 2. Verify all 5 gRPC EphemeralStream interactions from 03_grpc_ephemeral_stream.json
    let http = reqwest::Client::new();
    let tok_resp: serde_json::Value = http
        .post(format!("{http_base}/oidc/v1/token"))
        .basic_auth(
            "b2603f99-0931-4ea8-98bb-4b45d3185d31",
            Some("fixture-capture-secret"),
        )
        .form(&[("grant_type", "client_credentials"), ("scope", "all-apis")])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let zb_token = tok_resp["access_token"].as_str().unwrap().to_string();

    let cassettes = replayer.load_and_audit().unwrap();
    let grpc_cassette = cassettes
        .iter()
        .find(|(p, _)| {
            p.file_name().and_then(|s| s.to_str()) == Some("03_grpc_ephemeral_stream.json")
        })
        .map(|(_, c)| c)
        .unwrap();

    for item in &grpc_cassette.interactions {
        let ch = Endpoint::from_shared(grpc_base.clone())
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = ZerobusClient::new(ch);
        let (tx, rx) = mpsc::channel(4);
        let mut req = Request::new(ReceiverStream::new(rx));
        let tok = if item.name == "grpc-ephemeral-unauthenticated" {
            "invalid-bearer-token-capture"
        } else {
            &zb_token
        };
        req.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {tok}").as_str()).unwrap(),
        );
        req.metadata_mut().insert(
            "x-databricks-zerobus-table-name",
            MetadataValue::try_from("workspace.zerobus_vcr_capture.events").unwrap(),
        );

        let stream_res = client.ephemeral_stream(req).await;
        if item.grpc_code == Some(16) {
            let status = stream_res.unwrap_err();
            assert_eq!(status.code(), Code::Unauthenticated);
            continue;
        }
        let mut resp_stream = stream_res.unwrap().into_inner();
        tx.send(EphemeralStreamRequest {
            payload: Some(ephemeral_stream_request::Payload::CreateStream(
                CreateIngestStreamRequest {
                    table_name: Some("workspace.zerobus_vcr_capture.events".into()),
                    descriptor_proto: None,
                    record_type: Some(RecordType::Json as i32),
                    avro_schema_json: None,
                },
            )),
        })
        .await
        .unwrap();
        let first = resp_stream.next().await.unwrap().unwrap();
        assert!(matches!(
            first.payload,
            Some(ephemeral_stream_response::Payload::CreateStreamResponse(_))
        ));

        let record_val = &item.request.body.as_ref().unwrap()["record"];
        tx.send(EphemeralStreamRequest {
            payload: Some(ephemeral_stream_request::Payload::IngestRecord(
                IngestRecordRequest {
                    offset_id: Some(0),
                    record: Some(ingest_record_request::Record::JsonRecord(
                        record_val.to_string(),
                    )),
                },
            )),
        })
        .await
        .unwrap();

        let next = resp_stream.next().await.unwrap();
        match item.grpc_code {
            Some(0) => {
                let frame = next.unwrap();
                assert!(matches!(
                    frame.payload,
                    Some(ephemeral_stream_response::Payload::IngestRecordResponse(r))
                        if r.durability_ack_up_to_offset == Some(0)
                ));
            }
            Some(3) => {
                let err = next.unwrap_err();
                assert_eq!(err.code(), Code::InvalidArgument);
                let cause = SchemaValidationCause::from_grpc_status(&err).unwrap();
                match item.name.as_str() {
                    "grpc-ephemeral-field-not-in-table" => {
                        assert!(matches!(
                            cause,
                            SchemaValidationCause::FieldNotInTable { .. }
                        ))
                    }
                    "grpc-ephemeral-missing-required-column" => {
                        assert!(matches!(
                            cause,
                            SchemaValidationCause::MissingRequiredColumn { .. }
                        ))
                    }
                    "grpc-ephemeral-type-incompatible" => {
                        assert!(matches!(
                            cause,
                            SchemaValidationCause::TypeIncompatible { .. }
                        ))
                    }
                    other => panic!("unexpected interaction {other}"),
                }
            }
            other => panic!("unexpected grpc_code {other:?}"),
        }
    }

    // 3. Verify Arrow Flight GetSchema matches Databricks 4052 UNIMPLEMENTED
    let flight_ch = Endpoint::from_shared(grpc_base)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut flight = FlightServiceClient::new(flight_ch);
    let mut gs_req = Request::new(FlightDescriptor::new_path(vec![
        "workspace".into(),
        "zerobus_vcr_capture".into(),
        "events".into(),
    ]));
    gs_req.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {zb_token}").as_str()).unwrap(),
    );
    let gs_err = flight.get_schema(gs_req).await.unwrap_err();
    assert_eq!(gs_err.code(), Code::Unimplemented);
    assert_eq!(
        gs_err.message(),
        "get_schema not implemented. Error Code: 4052, Error State: 0."
    );

    // Sanity check our DDL helper builds cleanly
    assert_eq!(
        TableSchema::from_sql_ddl(captured_events_ddl(), None)
            .unwrap()
            .columns
            .len(),
        6
    );

    server.shutdown().await;
}

use std::path::Path;
use std::time::Duration;

use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rumqttc::v5::mqttbytes::QoS;
use rumqttc::v5::{AsyncClient as MqttV5Client, Event, Incoming, MqttOptions as MqttV5Options};
use serde_json::json;
use tempfile::TempDir;
use url::Url;
use zerobus_auth::{TableConfig, ZerobusConfig};
use zerobus_frontends::{start_zerobus_server, FaultController};
use zerobus_sink::read_delta_table_rows;

fn ext_test_config(dir: &Path) -> ZerobusConfig {
    let schema_path = dir.join("events.sql");
    std::fs::write(
        &schema_path,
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
    )
    .unwrap();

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
        jwt_secret = "ext-clients-signing-secret-32-bytes"
        require_auth = true
        token_ttl_secs = 3600

        [[principals]]
        client_id = "sp-ext-ingest"
        client_secret = "ext-secret"
        grants = [
            "USE_CATALOG:main",
            "USE_SCHEMA:main.telemetry",
            "MODIFY:main.telemetry.events",
            "SELECT:main.telemetry.events",
        ]
        "#,
        dir.display()
    ))
    .unwrap();

    cfg.tables = vec![TableConfig {
        full_name: "main.telemetry.events".into(),
        format: "delta".into(),
        schema_sql: Some(schema_path.to_string_lossy().to_string()),
        schema_json: None,
        otlp_traces: false,
    }];
    cfg
}

#[tokio::test]
async fn real_rumqttc_v5_and_rdkafka_clients_land_delta_rows() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("zerobus_frontends=warn")
        .with_writer(std::io::stderr)
        .try_init();
    let dir = TempDir::new().unwrap();
    let cfg = ext_test_config(dir.path());
    let server = start_zerobus_server(&cfg, None, FaultController::default(), None)
        .await
        .unwrap();

    let token = server
        .pipeline
        .auth
        .mint_for_client("sp-ext-ingest")
        .unwrap()
        .access_token;

    // 1. Real MQTT v5 client via `rumqttc::v5`
    {
        let mut opts = MqttV5Options::new(
            "rumqttc-ext-client",
            "127.0.0.1",
            server.addrs.mqtt_addr.port(),
        );
        opts.set_credentials("", &token);
        opts.set_keep_alive(Duration::from_secs(10));

        let (client, mut eventloop) = MqttV5Client::new(opts, 16);
        let payload = serde_json::to_vec(&json!({
            "event_id": "rumqttc-v5-1",
            "agent_id": "mqtt-edge",
            "tool_name": "rumqttc",
            "latency_ms": 8,
            "verdict": "PASS",
            "event_time": 1_796_904_000_000_000i64
        }))
        .unwrap();
        client
            .publish("main.telemetry.events", QoS::AtLeastOnce, false, payload)
            .await
            .unwrap();

        let mut got_puback = false;
        for _ in 0..10 {
            if let Event::Incoming(Incoming::PubAck(ack)) = eventloop.poll().await.unwrap() {
                assert_eq!(ack.pkid, 1);
                got_puback = true;
                break;
            }
        }
        assert!(got_puback, "rumqttc v5 client did not receive PUBACK");
        let _ = client.disconnect().await;
    }

    // 2. Real Kafka client via `rdkafka` (`librdkafka`) with SASL/PLAIN carrying JWT Bearer token
    {
        let producer: FutureProducer = ClientConfig::new()
            .set(
                "bootstrap.servers",
                format!("127.0.0.1:{}", server.addrs.kafka_addr.port()),
            )
            .set("security.protocol", "SASL_PLAINTEXT")
            .set("sasl.mechanism", "PLAIN")
            .set("sasl.username", "sp-ext-ingest")
            .set("sasl.password", &token)
            .set("enable.idempotence", "false")
            .set("message.timeout.ms", "5000")
            .create()
            .unwrap();

        let k_payload = serde_json::to_string(&json!({
            "event_id": "rdkafka-ext-1",
            "agent_id": "kafka-producer",
            "tool_name": "rdkafka",
            "latency_ms": 13,
            "verdict": "PASS",
            "event_time": 1_796_904_000_000_000i64
        }))
        .unwrap();

        let delivery = producer
            .send(
                FutureRecord::to("main.telemetry.events")
                    .key("k1")
                    .payload(&k_payload),
                Duration::from_secs(10),
            )
            .await;
        assert!(delivery.is_ok(), "rdkafka produce failed: {delivery:?}");
        let _ = producer.flush(Duration::from_secs(5));
    }

    server.shutdown().await;

    let uri = Url::from_directory_path(dir.path().join("main/telemetry/events")).unwrap();
    let rows = read_delta_table_rows(&uri, &Default::default(), 50)
        .await
        .unwrap();
    let ids: Vec<&str> = rows
        .iter()
        .filter_map(|r| r.get("event_id").and_then(|v| v.as_str()))
        .collect();
    assert!(
        ids.contains(&"rumqttc-v5-1"),
        "missing rumqttc row: {ids:?}"
    );
    assert!(
        ids.contains(&"rdkafka-ext-1"),
        "missing rdkafka row: {ids:?}"
    );
}

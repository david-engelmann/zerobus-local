//! Quickstart example demonstrating the official Databricks Zerobus Rust SDK
//! pointed at `zerobusd` (or live Databricks by changing only endpoint & credentials).
//!
//! Run against local `zerobusd` (started with `cargo run -p zerobusd -- serve --config examples/zerobus.toml`):
//! ```bash
//! cargo run -p zerobus-frontends --example official_sdk_quickstart
//! ```

use std::error::Error;
use std::time::{SystemTime, UNIX_EPOCH};

use databricks_zerobus_ingest_sdk::{JsonValue, ZerobusSdk};
use serde::Serialize;

#[derive(Serialize)]
struct TelemetryEvent {
    event_id: String,
    agent_id: String,
    tool_name: Option<String>,
    latency_ms: i64,
    verdict: String,
    // Delta TIMESTAMP uses microseconds since Unix epoch UTC in official Zerobus JSON ingest.
    event_time: i64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let endpoint = std::env::var("ZEROBUS_SERVER_ENDPOINT")
        .unwrap_or_else(|_| "http://127.0.0.1:50051".to_string());
    let workspace_url = std::env::var("DATABRICKS_WORKSPACE_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:8080".to_string());
    let table_name =
        std::env::var("ZEROBUS_TABLE_NAME").unwrap_or_else(|_| "main.telemetry.events".to_string());
    let client_id =
        std::env::var("ZEROBUS_CLIENT_ID").unwrap_or_else(|_| "sp-agent-ingest".to_string());
    let client_secret =
        std::env::var("ZEROBUS_CLIENT_SECRET").unwrap_or_else(|_| "local-dev-secret".to_string());

    let mut builder = ZerobusSdk::builder()
        .endpoint(&endpoint)
        .unity_catalog_url(&workspace_url);
    if endpoint.starts_with("http://") {
        builder = builder.no_tls();
    }
    let sdk = builder.build()?;

    let mut stream = sdk
        .stream_builder()
        .table(&table_name)
        .oauth(&client_id, &client_secret)
        .json()
        .build()
        .await?;

    let event_time_micros = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros() as i64;
    let event = TelemetryEvent {
        event_id: std::env::var("ZEROBUS_EVENT_ID")
            .unwrap_or_else(|_| "official-sdk-quickstart-1".to_string()),
        agent_id: "sdk-quickstart-agent".to_string(),
        tool_name: Some("official_zerobus_sdk".to_string()),
        latency_ms: 11,
        verdict: "PASS".to_string(),
        event_time: event_time_micros,
    };

    let offset = stream.ingest_record_offset(JsonValue(event)).await?;
    stream.flush().await?;
    stream.close().await?;

    println!(
        "Ingested and flushed 1 record via official databricks-zerobus-ingest-sdk (offset_id={offset}, table={table_name})"
    );
    Ok(())
}

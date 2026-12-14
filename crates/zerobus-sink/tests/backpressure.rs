use std::sync::Arc;
use std::time::Instant;

use serde_json::json;
use tempfile::TempDir;
use zerobus_proto::TableSchema;
use zerobus_sink::{DeltaSinkConfig, DeltaTableSink, TableSink};

#[cfg(unix)]
fn current_rss_kib() -> Option<u64> {
    let pid = std::process::id().to_string();
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .ok()?;
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse::<u64>()
        .ok()
}

#[cfg(not(unix))]
fn current_rss_kib() -> Option<u64> {
    None
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bounded_channel_backpressure_handles_high_concurrency_without_drops() {
    let dir = TempDir::new().unwrap();
    let schema = TableSchema::from_sql_ddl(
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
        None,
    )
    .unwrap();
    let table_id = schema.table.clone();

    let sink = Arc::new(DeltaTableSink::new(DeltaSinkConfig {
        root: dir.path().to_string_lossy().to_string(),
        flush_interval_ms: 10,
        max_batch_rows: 1000,
        storage_options: Default::default(),
    }));
    sink.register_table(schema).await.unwrap();

    let rss_before = current_rss_kib().unwrap_or(0);
    let t0 = Instant::now();

    // Spawn 1,000 independent producers (>3.9x WORKER_CHANNEL_CAPACITY=256) x 20 rows = 20,000 rows.
    let mut handles = Vec::with_capacity(1000);
    for batch_idx in 0..1000usize {
        let sink_ref = Arc::clone(&sink);
        let tbl = table_id.clone();
        handles.push(tokio::spawn(async move {
            let rows: Vec<_> = (0..20usize)
                .map(|row_idx| {
                    json!({
                        "event_id": format!("bp-{batch_idx:04}-{row_idx:02}"),
                        "agent_id": "backpressure-agent",
                        "tool_name": "stress",
                        "latency_ms": (batch_idx * 20 + row_idx) as i64,
                        "verdict": "PASS",
                        "event_time": 1_796_904_000_000_000i64
                    })
                })
                .collect();
            sink_ref.ingest_json(&tbl, &rows).await
        }));
    }

    for handle in handles {
        let ack = handle
            .await
            .expect("producer task panicked")
            .expect("backpressured ingest_json must not fail");
        assert_eq!(ack.rows_committed, 20);
    }

    let elapsed = t0.elapsed();
    let rss_after = current_rss_kib().unwrap_or(0);
    let rows = sink.read_rows(&table_id, 25_000).await.unwrap();
    assert_eq!(rows.len(), 20_000, "all 20,000 rows must be committed");

    // Memory growth during 20,000-row concurrent burst remains tightly bounded (<256 MiB delta).
    if rss_before > 0 && rss_after > 0 {
        let delta_mib = rss_after.saturating_sub(rss_before) as f64 / 1024.0;
        assert!(
            delta_mib < 256.0,
            "excessive RSS growth under backpressure: {delta_mib:.1} MiB"
        );
    }
    eprintln!(
        "backpressure stress: 20000 rows in {:.2}s (RSS before={} KiB, after={} KiB, delta={:.1} MiB)",
        elapsed.as_secs_f64(),
        rss_before,
        rss_after,
        rss_after.saturating_sub(rss_before) as f64 / 1024.0
    );

    sink.shutdown().await.unwrap();
}

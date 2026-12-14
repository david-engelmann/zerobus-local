use std::collections::HashSet;
use std::net::TcpListener;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use serde_json::{json, Value};
use tempfile::TempDir;
use url::Url;
use zerobus_sink::read_delta_table_rows;

fn alloc_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn write_config(dir: &Path, storage_root: &Path, ports: [u16; 5]) -> std::path::PathBuf {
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

    let toml_path = dir.join("zerobus-crash.toml");
    std::fs::write(
        &toml_path,
        format!(
            r#"
[server]
bind_grpc = "127.0.0.1:{0}"
bind_http = "127.0.0.1:{1}"
bind_otlp = "127.0.0.1:{2}"
bind_kafka = "127.0.0.1:{3}"
bind_mqtt = "127.0.0.1:{4}"

[storage]
root = "{storage}"
flush_interval_ms = 25
max_batch_rows = 100

[auth]
issuer = "http://127.0.0.1:{1}/oidc/v1/token"
jwt_secret = "crash-durability-test-secret-32b!"
require_auth = true
token_ttl_secs = 3600

[[principals]]
client_id = "sp-crash-ingest"
client_secret = "crash-secret"
grants = [
    "USE_CATALOG:main",
    "USE_SCHEMA:main.telemetry",
    "MODIFY:main.telemetry.events",
    "SELECT:main.telemetry.events",
]

[[tables]]
full_name = "main.telemetry.events"
format = "delta"
schema_sql = "{schema}"
"#,
            ports[0],
            ports[1],
            ports[2],
            ports[3],
            ports[4],
            storage = storage_root.display(),
            schema = schema_path.display()
        ),
    )
    .unwrap();
    toml_path
}

async fn wait_ready(http: &reqwest::Client, http_base: &str) {
    for _ in 0..80 {
        if let Ok(resp) = http.get(format!("{http_base}/readyz")).send().await {
            if resp.status() == 200 {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("zerobusd did not become ready at {http_base}");
}

async fn fetch_token(http: &reqwest::Client, http_base: &str) -> String {
    let body: Value = http
        .post(format!("{http_base}/oidc/v1/token"))
        .basic_auth("sp-crash-ingest", Some("crash-secret"))
        .form(&[("grant_type", "client_credentials"), ("scope", "all-apis")])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    body["access_token"].as_str().unwrap().to_string()
}

#[tokio::test]
async fn acked_rows_survive_sigkill_without_loss_or_duplicates_on_restart() {
    let tmp = TempDir::new().unwrap();
    let cfg_dir = tmp.path().join("cfg");
    let storage_dir = tmp.path().join("delta-store");
    std::fs::create_dir_all(&cfg_dir).unwrap();
    std::fs::create_dir_all(&storage_dir).unwrap();

    let bin = env!("CARGO_BIN_EXE_zerobusd");
    let http = reqwest::Client::new();

    // Phase 1: Start zerobusd, ingest 25 acked rows, then immediately SIGKILL (`kill -9`)
    let ports1 = [
        alloc_port(),
        alloc_port(),
        alloc_port(),
        alloc_port(),
        alloc_port(),
    ];
    let toml1 = write_config(&cfg_dir, &storage_dir, ports1);
    let http_base1 = format!("http://127.0.0.1:{}", ports1[1]);

    let mut child1 = Command::new(bin)
        .args(["serve", "--config", toml1.to_str().unwrap()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    wait_ready(&http, &http_base1).await;
    let tok1 = fetch_token(&http, &http_base1).await;
    let batch1: Vec<Value> = (0..25)
        .map(|i| {
            json!({
                "event_id": format!("crash-b1-{i:02}"),
                "agent_id": "crash-agent",
                "tool_name": "sigkill-test",
                "latency_ms": i + 1,
                "verdict": "PASS",
                "event_time": 1_796_904_000_000_000i64 + (i * 1000)
            })
        })
        .collect();
    let resp1 = http
        .post(format!(
            "{http_base1}/zerobus/v1/tables/main.telemetry.events/insert"
        ))
        .bearer_auth(&tok1)
        .json(&batch1)
        .send()
        .await
        .unwrap();
    assert_eq!(resp1.status(), 200);

    // Hard SIGKILL (kill -9) immediately after ack
    child1.kill().unwrap();
    let _ = child1.wait();

    // Phase 2: Restart fresh zerobusd against the exact same storage directory
    let ports2 = [
        alloc_port(),
        alloc_port(),
        alloc_port(),
        alloc_port(),
        alloc_port(),
    ];
    let toml2 = write_config(&cfg_dir, &storage_dir, ports2);
    let http_base2 = format!("http://127.0.0.1:{}", ports2[1]);

    let mut child2 = Command::new(bin)
        .args(["serve", "--config", toml2.to_str().unwrap()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    wait_ready(&http, &http_base2).await;
    let tok2 = fetch_token(&http, &http_base2).await;
    let batch2: Vec<Value> = (0..25)
        .map(|i| {
            json!({
                "event_id": format!("crash-b2-{i:02}"),
                "agent_id": "crash-agent",
                "tool_name": "restart-test",
                "latency_ms": i + 100,
                "verdict": "PASS",
                "event_time": 1_796_904_100_000_000i64 + (i * 1000)
            })
        })
        .collect();
    let resp2 = http
        .post(format!(
            "{http_base2}/zerobus/v1/tables/main.telemetry.events/insert"
        ))
        .bearer_auth(&tok2)
        .json(&batch2)
        .send()
        .await
        .unwrap();
    assert_eq!(resp2.status(), 200);

    #[cfg(unix)]
    {
        let _ = Command::new("kill")
            .args(["-TERM", &child2.id().to_string()])
            .status();
        let _ = child2.wait();
    }
    #[cfg(not(unix))]
    {
        child2.kill().unwrap();
        let _ = child2.wait();
    }

    // Phase 3: Verify via delta-rs that all 50 acked rows survived with zero duplicates
    let table_uri = Url::from_directory_path(storage_dir.join("main/telemetry/events")).unwrap();
    let rows = read_delta_table_rows(&table_uri, &Default::default(), 200)
        .await
        .unwrap();
    assert_eq!(
        rows.len(),
        50,
        "expected exactly 50 rows after SIGKILL + restart"
    );

    let unique_ids: HashSet<String> = rows
        .iter()
        .filter_map(|r| r["event_id"].as_str().map(ToOwned::to_owned))
        .collect();
    assert_eq!(unique_ids.len(), 50, "duplicate or missing event_id found");
    for i in 0..25 {
        assert!(unique_ids.contains(&format!("crash-b1-{i:02}")));
        assert!(unique_ids.contains(&format!("crash-b2-{i:02}")));
    }
}

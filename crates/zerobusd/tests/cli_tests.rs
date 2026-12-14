use std::path::PathBuf;
use std::process::Command;

use prost::Message;
use prost_types::FileDescriptorSet;
use tempfile::TempDir;

fn zerobusd_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_zerobusd"))
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

#[test]
fn cli_codegen_generates_proto_rust_and_descriptor_offline() {
    let dir = TempDir::new().unwrap();
    let out_dir = dir.path().join("generated");
    let ddl = repo_root().join("examples/schema.sql");

    let output = Command::new(zerobusd_bin())
        .args([
            "codegen",
            "--ddl",
            ddl.to_str().unwrap(),
            "--table",
            "main.telemetry.events",
            "--out",
            out_dir.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let proto_src = std::fs::read_to_string(out_dir.join("events.proto")).unwrap();
    assert!(proto_src.contains("syntax = \"proto2\";"));
    assert!(proto_src.contains("message Events"));
    assert!(proto_src.contains("required string event_id = 1;"));
    assert!(proto_src.contains("optional string tool_name = 3;"));

    let rust_src = std::fs::read_to_string(out_dir.join("events.rs")).unwrap();
    assert!(rust_src.contains("pub struct Events"));
    assert!(rust_src.contains("pub event_id: String"));
    assert!(rust_src.contains("pub tool_name: ::core::option::Option<String>"));

    let desc_bytes = std::fs::read(out_dir.join("events.descriptor.pb")).unwrap();
    let fds = FileDescriptorSet::decode(desc_bytes.as_slice()).unwrap();
    assert_eq!(fds.file.len(), 1);
    assert_eq!(fds.file[0].message_type[0].name.as_deref(), Some("Events"));
    assert_eq!(fds.file[0].message_type[0].field.len(), 6);
}

#[test]
fn cli_token_mint_vcr_replay_and_inspect() {
    let cfg = repo_root().join("examples/zerobus.toml");
    let tok_out = Command::new(zerobusd_bin())
        .args([
            "token",
            "mint",
            "--config",
            cfg.to_str().unwrap(),
            "--client-id",
            "sp-agent-ingest",
            "--raw",
        ])
        .output()
        .unwrap();
    assert!(
        tok_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&tok_out.stderr)
    );
    let jwt = String::from_utf8_lossy(&tok_out.stdout).trim().to_string();
    assert_eq!(jwt.split('.').count(), 3);

    let fixtures = repo_root().join("tests/fixtures/live");
    let vcr_out = Command::new(zerobusd_bin())
        .args(["vcr-replay", "--fixtures", fixtures.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        vcr_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&vcr_out.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&vcr_out.stdout).unwrap();
    assert_eq!(report["cassettes_loaded"], 6);
    assert_eq!(report["interactions_verified"], 16);

    // Write a real ACID Delta commit into a temp workspace, then verify `zerobusd inspect` reads it
    let tmp = TempDir::new().unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let ddl = std::fs::read_to_string(repo_root().join("examples/schema.sql")).unwrap();
    let schema = zerobus_proto::TableSchema::from_sql_ddl(&ddl, None).unwrap();
    let table_id = schema.table.clone();

    rt.block_on(async {
        let sink = zerobus_sink::DeltaTableSink::new(zerobus_sink::DeltaSinkConfig {
            root: tmp.path().to_string_lossy().to_string(),
            flush_interval_ms: 25,
            max_batch_rows: 100,
            storage_options: Default::default(),
        });
        zerobus_sink::TableSink::register_table(&sink, schema)
            .await
            .unwrap();
        zerobus_sink::TableSink::ingest_json(
            &sink,
            &table_id,
            &[serde_json::json!({
                "event_id": "cli-inspect-1",
                "agent_id": "cli-agent",
                "tool_name": "inspect",
                "latency_ms": 9,
                "verdict": "PASS",
                "event_time": "2026-12-10T12:00:00Z"
            })],
        )
        .await
        .unwrap();
        zerobus_sink::TableSink::shutdown(&sink).await.unwrap();
    });

    let tmp_cfg_path = tmp.path().join("zerobus.toml");
    let cfg_body = format!(
        "[server]\n[storage]\nroot = \"{}\"\n[auth]\nissuer = \"https://localhost:8080/oidc/v1/token\"\njwt_secret = \"s\"\n",
        tmp.path().display()
    );
    std::fs::write(&tmp_cfg_path, cfg_body).unwrap();

    let inspect_out = Command::new(zerobusd_bin())
        .args([
            "inspect",
            "--config",
            tmp_cfg_path.to_str().unwrap(),
            "--table",
            "main.telemetry.events",
            "--limit",
            "5",
        ])
        .output()
        .unwrap();
    assert!(
        inspect_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&inspect_out.stderr)
    );
    let rows: serde_json::Value = serde_json::from_slice(&inspect_out.stdout).unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 1);
    assert_eq!(rows[0]["event_id"], "cli-inspect-1");

    // Verify `zerobusd inspect --meta`
    let meta_out = Command::new(zerobusd_bin())
        .args([
            "inspect",
            "--config",
            tmp_cfg_path.to_str().unwrap(),
            "--table",
            "main.telemetry.events",
            "--limit",
            "5",
            "--meta",
        ])
        .output()
        .unwrap();
    assert!(meta_out.status.success());
    let meta: serde_json::Value = serde_json::from_slice(&meta_out.stdout).unwrap();
    assert_eq!(meta["table"], "main.telemetry.events");
    assert!(meta["version"].as_i64().unwrap() >= 1);
    assert!(meta["file_count"].as_u64().unwrap() >= 1);
    assert_eq!(meta["rows"].as_array().unwrap().len(), 1);
}

#[test]
fn cli_version_and_tls_init_generate_mtls_bundle() {
    let ver = Command::new(zerobusd_bin())
        .arg("--version")
        .output()
        .unwrap();
    assert!(ver.status.success());
    let ver_str = String::from_utf8_lossy(&ver.stdout);
    assert!(ver_str.contains("zerobusd"));

    let dir = TempDir::new().unwrap();
    let certs_dir = dir.path().join("certs");
    let tls_out = Command::new(zerobusd_bin())
        .args([
            "tls",
            "init",
            "--out",
            certs_dir.to_str().unwrap(),
            "--hosts",
            "localhost,127.0.0.1",
            "--mtls",
        ])
        .output()
        .unwrap();
    assert!(
        tls_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&tls_out.stderr)
    );
    for file in [
        "ca.pem",
        "server.pem",
        "server.key",
        "client.pem",
        "client.key",
    ] {
        assert!(certs_dir.join(file).exists(), "missing {file}");
    }
}

#[tokio::test]
async fn cli_vcr_capture_dry_run_and_strict_diff_replay() {
    let dir = TempDir::new().unwrap();
    let schema_sql_path = repo_root().join("examples/schema.sql");
    let cfg = zerobus_auth::ZerobusConfig {
        server: zerobus_auth::ServerConfig {
            bind_grpc: "127.0.0.1:0".into(),
            bind_http: "127.0.0.1:0".into(),
            bind_otlp: "127.0.0.1:0".into(),
            bind_kafka: "127.0.0.1:0".into(),
            bind_mqtt: "127.0.0.1:0".into(),
            tls: None,
        },
        storage: zerobus_auth::StorageConfig {
            root: dir.path().join("data").to_string_lossy().to_string(),
            flush_interval_ms: 25,
            max_batch_rows: 100,
            s3_endpoint: None,
            s3_region: None,
            s3_access_key_id: None,
            s3_secret_access_key: None,
            s3_allow_http: false,
        },
        auth: zerobus_auth::AuthConfig {
            issuer: "https://localhost:8080/oidc/v1/token".into(),
            jwt_secret: "dry-run-capture-signing-secret-12345".into(),
            require_auth: true,
            token_ttl_secs: 3600,
        },
        principals: vec![
            zerobus_auth::PrincipalPolicy {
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
            zerobus_auth::PrincipalPolicy {
                client_id: "sp-readonly".into(),
                client_secret: "ro-secret".into(),
                grants: vec![
                    "USE_CATALOG:main".into(),
                    "USE_SCHEMA:main.telemetry".into(),
                    "SELECT:main.telemetry.events".into(),
                ],
                workspace_access: true,
            },
        ],
        tables: vec![
            zerobus_auth::TableConfig {
                full_name: "main.telemetry.events".into(),
                format: "delta".into(),
                schema_sql: Some(schema_sql_path.to_string_lossy().to_string()),
                schema_json: None,
                otlp_traces: false,
            },
            zerobus_auth::TableConfig {
                full_name: "main.telemetry.otel_traces".into(),
                format: "delta".into(),
                schema_sql: None,
                schema_json: None,
                otlp_traces: true,
            },
        ],
    };

    let server = zerobus_frontends::start_zerobus_server(
        &cfg,
        None,
        zerobus_frontends::FaultController::default(),
        None,
    )
    .await
    .unwrap();

    let http_url = format!("http://{}", server.addrs.http_addr);
    let grpc_url = format!("http://{}", server.addrs.grpc_addr);
    let out_dir = dir.path().join("captured");
    let out_dir_str = out_dir.to_string_lossy().to_string();
    let http_url_c = http_url.clone();
    let grpc_url_c = grpc_url.clone();

    let cap_out = tokio::task::spawn_blocking(move || {
        Command::new(zerobusd_bin())
            .args([
                "vcr-capture",
                "--workspace-url",
                &http_url_c,
                "--zerobus-endpoint",
                &grpc_url_c,
                "--otlp-endpoint",
                &http_url_c,
                "--rest-endpoint",
                &http_url_c,
                "--client-id",
                "sp-agent-ingest",
                "--client-secret",
                "local-dev-secret",
                "--readonly-client-id",
                "sp-readonly",
                "--readonly-client-secret",
                "ro-secret",
                "--workspace-id",
                "999999",
                "--table",
                "main.telemetry.events",
                "--otlp-table",
                "main.telemetry.otel_traces",
                "--out",
                &out_dir_str,
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(
        cap_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&cap_out.stderr)
    );

    for file in [
        "01_oauth_token.json",
        "02_uc_table_metadata.json",
        "03_grpc_ephemeral_stream.json",
        "04_arrow_flight.json",
        "05_otlp_traces.json",
        "06_rest_insert.json",
    ] {
        let p = out_dir.join(file);
        assert!(p.exists(), "missing cassette {file}");
        let raw = std::fs::read_to_string(&p).unwrap();
        assert!(!raw.contains("local-dev-secret"));
        assert!(!raw.contains("ro-secret"));
    }

    let grpc_raw = std::fs::read_to_string(out_dir.join("03_grpc_ephemeral_stream.json")).unwrap();
    assert!(grpc_raw.contains("FIELD_NOT_IN_TABLE"));
    assert!(grpc_raw.contains("MISSING_REQUIRED_COLUMN"));
    assert!(grpc_raw.contains("TYPE_INCOMPATIBLE"));

    let oauth_raw = std::fs::read_to_string(out_dir.join("01_oauth_token.json")).unwrap();
    assert!(oauth_raw.contains("jwt_claims_shape"));
    assert!(oauth_raw.contains("invalid_authorization_details"));

    // Replay captured fixtures with --strict-diff against the live server
    let token = server
        .pipeline
        .auth
        .mint_for_client("sp-agent-ingest")
        .unwrap()
        .access_token;
    let out_dir_str2 = out_dir.to_string_lossy().to_string();
    let replay_out = tokio::task::spawn_blocking(move || {
        Command::new(zerobusd_bin())
            .args([
                "vcr-replay",
                "--fixtures",
                &out_dir_str2,
                "--endpoint",
                &http_url,
                "--bearer-token",
                &token,
                "--client-secret",
                "local-dev-secret",
                "--readonly-client-secret",
                "ro-secret",
                "--strict-diff",
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(
        replay_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&replay_out.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&replay_out.stdout).unwrap();
    assert_eq!(report["cassettes_loaded"], 6);
    assert_eq!(
        report["conformance_diffs"].as_array().unwrap().len(),
        0,
        "unexpected diffs: {report}"
    );

    server.shutdown().await;
}

#[test]
fn cli_help_documents_exit_codes_and_returns_expected_codes() {
    let help = Command::new(zerobusd_bin()).arg("--help").output().unwrap();
    assert_eq!(help.status.code(), Some(0));
    let help_stdout = String::from_utf8_lossy(&help.stdout);
    assert!(
        help_stdout.contains("EXIT CODES:"),
        "expected EXIT CODES section in --help:\n{help_stdout}"
    );
    assert!(help_stdout.contains("vcr-replay"));

    let bad_usage = Command::new(zerobusd_bin())
        .arg("--not-a-valid-flag")
        .output()
        .unwrap();
    assert_eq!(bad_usage.status.code(), Some(2));

    // Unscrubbed cassette triggers VCR audit failure -> exit code 3
    let tmp = TempDir::new().unwrap();
    std::fs::write(
        tmp.path().join("dirty.json"),
        r#"{"name":"dirty","target":"https://dbc-deadbeef.cloud.databricks.com","recorded_at_unix":0,"interactions":[]}"#,
    )
    .unwrap();
    let dirty_vcr = Command::new(zerobusd_bin())
        .args(["vcr-replay", "--fixtures", tmp.path().to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(
        dirty_vcr.status.code(),
        Some(3),
        "stderr: {}",
        String::from_utf8_lossy(&dirty_vcr.stderr)
    );
}

#[tokio::test]
async fn cli_init_zero_config_compact_vacuum_and_table_lifecycle() {
    let dir = TempDir::new().unwrap();
    let cfg_path = dir.path().join("zerobus.toml");

    // 1. `zerobusd init` creates zerobus.toml + schema.sql and respects --force
    let init_out = Command::new(zerobusd_bin())
        .args(["init", "--out", cfg_path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        init_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&init_out.stderr)
    );
    assert!(cfg_path.exists());
    assert!(dir.path().join("schema.sql").exists());

    let no_force = Command::new(zerobusd_bin())
        .args(["init", "--out", cfg_path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!no_force.status.success());

    let with_force = Command::new(zerobusd_bin())
        .args(["init", "--out", cfg_path.to_str().unwrap(), "--force"])
        .output()
        .unwrap();
    assert!(with_force.status.success());

    // 2. Zero-config `zerobusd token mint` (in empty dir with no examples/zerobus.toml)
    let tok_out = Command::new(zerobusd_bin())
        .current_dir(dir.path())
        .args(["token", "mint", "--client-id", "sp-agent-ingest", "--raw"])
        .output()
        .unwrap();
    assert!(
        tok_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&tok_out.stderr)
    );
    let jwt = String::from_utf8_lossy(&tok_out.stdout).trim().to_string();
    assert_eq!(jwt.split('.').count(), 3);

    // 3. `zerobusd compact` & `zerobusd vacuum`
    let delta_root = dir.path().join("delta-compact");
    let schema = zerobus_proto::TableSchema::from_sql_ddl(
        &std::fs::read_to_string(dir.path().join("schema.sql")).unwrap(),
        None,
    )
    .unwrap();
    let tbl_id = schema.table.clone();
    let sink = zerobus_sink::DeltaTableSink::new(zerobus_sink::DeltaSinkConfig {
        root: delta_root.to_string_lossy().to_string(),
        flush_interval_ms: 25,
        max_batch_rows: 100,
        storage_options: Default::default(),
    });
    zerobus_sink::TableSink::register_table(&sink, schema)
        .await
        .unwrap();
    for i in 0..2 {
        zerobus_sink::TableSink::ingest_json(
            &sink,
            &tbl_id,
            &[serde_json::json!({
                "event_id": format!("c-{i}"),
                "agent_id": "cli-compact",
                "tool_name": "compact",
                "latency_ms": i + 1,
                "verdict": "PASS",
                "event_time": "2026-12-14T00:00:00Z"
            })],
        )
        .await
        .unwrap();
    }
    zerobus_sink::TableSink::shutdown(&sink).await.unwrap();

    let compact_cfg = dir.path().join("compact.toml");
    std::fs::write(
        &compact_cfg,
        format!(
            "[server]\n[storage]\nroot = \"{}\"\n[auth]\nissuer = \"http://127.0.0.1:8080/oidc/v1/token\"\njwt_secret = \"compact-secret\"\n",
            delta_root.display()
        ),
    )
    .unwrap();

    let compact_out = Command::new(zerobusd_bin())
        .args([
            "compact",
            "--config",
            compact_cfg.to_str().unwrap(),
            "--table",
            "main.telemetry.events",
        ])
        .output()
        .unwrap();
    assert!(
        compact_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&compact_out.stderr)
    );
    let creport: serde_json::Value = serde_json::from_slice(&compact_out.stdout).unwrap();
    assert!(creport["files_before"].as_u64().unwrap() >= 2);
    assert_eq!(creport["files_after"], 1);
    assert_eq!(creport["rows_compacted"], 2);

    let vacuum_out = Command::new(zerobusd_bin())
        .args([
            "vacuum",
            "--config",
            compact_cfg.to_str().unwrap(),
            "--table",
            "main.telemetry.events",
            "--retention-hours",
            "0",
        ])
        .output()
        .unwrap();
    assert!(
        vacuum_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&vacuum_out.stderr)
    );

    // 4. `zerobusd table {create, list, drop}` against live ZerobusTestServer
    let srv = zerobus_frontends::ZerobusTestServer::start().await.unwrap();
    let http_url = srv.http_url();
    let bearer_tok = srv.mint_token("sp-agent-ingest").unwrap();

    let create_out = tokio::task::spawn_blocking({
        let url = http_url.clone();
        let tok = bearer_tok.clone();
        move || {
            Command::new(zerobusd_bin())
                .args([
                    "table",
                    "create",
                    "--endpoint",
                    &url,
                    "--bearer-token",
                    &tok,
                    "--sql",
                    "CREATE TABLE main.telemetry.cli_table (k STRING NOT NULL, v BIGINT) USING DELTA;",
                ])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(
        create_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&create_out.stderr)
    );

    let list_out = tokio::task::spawn_blocking({
        let url = http_url.clone();
        let tok = bearer_tok.clone();
        move || {
            Command::new(zerobusd_bin())
                .args(["table", "list", "--endpoint", &url, "--bearer-token", &tok])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(list_out.status.success());
    let listed: serde_json::Value = serde_json::from_slice(&list_out.stdout).unwrap();
    assert!(listed
        .as_array()
        .unwrap()
        .iter()
        .any(|t| t["full_name"] == "main.telemetry.cli_table"));

    let drop_out = tokio::task::spawn_blocking(move || {
        Command::new(zerobusd_bin())
            .args([
                "table",
                "drop",
                "--endpoint",
                &http_url,
                "--bearer-token",
                &bearer_tok,
                "--table",
                "main.telemetry.cli_table",
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(drop_out.status.success());

    srv.shutdown().await;
}

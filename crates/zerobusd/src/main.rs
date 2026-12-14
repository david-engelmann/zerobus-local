mod capture;
mod codegen;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand};
use tracing::info;
use tracing_subscriber::EnvFilter;
use zerobus_auth::{AuthManager, TlsMaterial, ZerobusConfig};
use zerobus_frontends::{start_zerobus_server_with_vcr, FaultController, FaultMode};
use zerobus_proto::TableIdentifier;
use zerobus_sink::{
    compact_delta_table, inspect_delta_table, read_delta_table_rows, resolve_table_url,
    vacuum_delta_table,
};
use zerobus_vcr::VcrReplayer;

#[derive(Parser)]
#[command(
    name = "zerobusd",
    version,
    about = "MinIO-style local ingest daemon for Databricks Zerobus",
    after_long_help = "\
EXIT CODES:
  0  Command completed successfully
  1  Runtime, configuration, server, or storage error
  2  Invalid CLI syntax or missing required arguments
  3  VCR fixture secret-audit or --strict-diff conformance failure"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Start the multi-protocol zerobusd daemon (gRPC, Arrow Flight, REST/UC, OTLP, Kafka, MQTT v5).
    Serve {
        /// Path to TOML config (defaults to examples/zerobus.toml if present, otherwise built-in local dev config).
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        fault: Option<String>,
        #[arg(long)]
        vcr_record: Option<PathBuf>,
    },
    /// Scaffold a starter zerobus.toml and schema.sql in the target directory.
    Init {
        #[arg(long, default_value = "zerobus.toml")]
        out: PathBuf,
        #[arg(long, default_value_t = false)]
        force: bool,
    },
    /// Generate .proto, .rs, and binary .descriptor.pb files offline from SQL DDL or JSON schema.
    Codegen {
        #[arg(long)]
        ddl: Option<PathBuf>,
        #[arg(long)]
        json: Option<PathBuf>,
        #[arg(long)]
        table: String,
        #[arg(long)]
        out: PathBuf,
    },
    /// Manage local OAuth 2.0 JWT tokens.
    Token(TokenArgs),
    /// Manage self-signed local TLS/mTLS certificates.
    Tls(TlsArgs),
    /// Manage Unity Catalog tables on a running zerobusd HTTP endpoint.
    Table(TableArgs),
    /// Inspect committed Delta Lake rows (or table metadata with --meta) directly via delta-rs.
    Inspect {
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        table: String,
        #[arg(long, default_value_t = 10)]
        limit: usize,
        #[arg(long, default_value_t = false)]
        meta: bool,
    },
    /// Atomically compact small Delta Parquet files into a coalesced Parquet file.
    Compact {
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        table: String,
    },
    /// Remove unreferenced stale Parquet files from a Delta table via VACUUM.
    Vacuum {
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        table: String,
        #[arg(long, default_value_t = 0)]
        retention_hours: u64,
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
    /// Audit and optionally replay scrubbed VCR conformance fixtures.
    VcrReplay {
        #[arg(long, default_value = "tests/fixtures/live")]
        fixtures: PathBuf,
        #[arg(long)]
        endpoint: Option<String>,
        #[arg(long)]
        bearer_token: Option<String>,
        #[arg(long)]
        uc_bearer_token: Option<String>,
        #[arg(long)]
        client_secret: Option<String>,
        #[arg(long)]
        readonly_client_secret: Option<String>,
        #[arg(long, default_value_t = false)]
        strict_diff: bool,
    },
    /// One-shot live VCR capture against a Databricks workspace or local zerobusd (<20 KB ingested).
    VcrCapture {
        #[arg(long)]
        workspace_url: String,
        #[arg(long)]
        zerobus_endpoint: Option<String>,
        #[arg(long)]
        otlp_endpoint: Option<String>,
        #[arg(long)]
        rest_endpoint: Option<String>,
        #[arg(long)]
        client_id: String,
        #[arg(long)]
        client_secret: String,
        #[arg(long)]
        readonly_client_id: Option<String>,
        #[arg(long)]
        readonly_client_secret: Option<String>,
        #[arg(long)]
        table: String,
        #[arg(long)]
        otlp_table: Option<String>,
        #[arg(long)]
        workspace_id: Option<String>,
        /// Optional workspace-entitled token for UC table metadata when the capture SP lacks workspace-access (or set ZEROBUS_UC_TOKEN).
        #[arg(long)]
        uc_token: Option<String>,
        #[arg(long, default_value = "tests/fixtures/live")]
        out: PathBuf,
    },
}

#[derive(Args)]
struct TokenArgs {
    #[command(subcommand)]
    command: TokenCommands,
}

#[derive(Subcommand)]
enum TokenCommands {
    /// Mint a signed OAuth 2.0 Bearer JWT for a configured principal.
    Mint {
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        client_id: String,
        #[arg(long, default_value_t = false)]
        raw: bool,
    },
}

#[derive(Args)]
struct TableArgs {
    #[command(subcommand)]
    command: TableCommands,
}

#[derive(Subcommand)]
enum TableCommands {
    /// List registered tables from a running zerobusd UC REST API.
    List {
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        endpoint: String,
        #[arg(long)]
        bearer_token: Option<String>,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long, default_value = "sp-agent-ingest")]
        client_id: String,
    },
    /// Dynamically create and register a new Delta table on a running zerobusd daemon.
    Create {
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        endpoint: String,
        #[arg(long)]
        ddl: Option<PathBuf>,
        #[arg(long)]
        sql: Option<String>,
        #[arg(long)]
        full_name: Option<String>,
        #[arg(long)]
        bearer_token: Option<String>,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long, default_value = "sp-agent-ingest")]
        client_id: String,
    },
    /// Drop an existing table from a running zerobusd daemon.
    Drop {
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        endpoint: String,
        #[arg(long)]
        table: String,
        #[arg(long)]
        bearer_token: Option<String>,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long, default_value = "sp-agent-ingest")]
        client_id: String,
    },
}

#[derive(Args)]
struct TlsArgs {
    #[command(subcommand)]
    command: TlsCommands,
}

#[derive(Subcommand)]
enum TlsCommands {
    /// Generate offline self-signed CA, server, and optional mTLS client certificates.
    Init {
        #[arg(long, default_value = "./certs")]
        out: PathBuf,
        #[arg(long, default_value = "localhost,127.0.0.1")]
        hosts: String,
        #[arg(long, default_value_t = false)]
        mtls: bool,
    },
}

enum CliExitError {
    Runtime(String),
    VcrFailure(String),
}

impl From<String> for CliExitError {
    fn from(value: String) -> Self {
        Self::Runtime(value)
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    let res: Result<(), CliExitError> = match cli.command {
        Commands::Serve {
            config,
            fault,
            vcr_record,
        } => run_serve(config, fault, vcr_record)
            .await
            .map_err(CliExitError::from),
        Commands::Init { out, force } => run_init(out, force).map_err(CliExitError::from),
        Commands::Codegen {
            ddl,
            json,
            table,
            out,
        } => run_codegen(ddl, json, table, out).map_err(CliExitError::from),
        Commands::Token(args) => match args.command {
            TokenCommands::Mint {
                config,
                client_id,
                raw,
            } => run_token_mint(config, client_id, raw).map_err(CliExitError::from),
        },
        Commands::Tls(args) => match args.command {
            TlsCommands::Init { out, hosts, mtls } => {
                run_tls_init(out, hosts, mtls).map_err(CliExitError::from)
            }
        },
        Commands::Table(args) => match args.command {
            TableCommands::List {
                endpoint,
                bearer_token,
                config,
                client_id,
            } => run_table_list(endpoint, bearer_token, config, client_id)
                .await
                .map_err(CliExitError::from),
            TableCommands::Create {
                endpoint,
                ddl,
                sql,
                full_name,
                bearer_token,
                config,
                client_id,
            } => run_table_create(
                endpoint,
                ddl,
                sql,
                full_name,
                bearer_token,
                config,
                client_id,
            )
            .await
            .map_err(CliExitError::from),
            TableCommands::Drop {
                endpoint,
                table,
                bearer_token,
                config,
                client_id,
            } => run_table_drop(endpoint, table, bearer_token, config, client_id)
                .await
                .map_err(CliExitError::from),
        },
        Commands::Inspect {
            config,
            table,
            limit,
            meta,
        } => run_inspect(config, table, limit, meta)
            .await
            .map_err(CliExitError::from),
        Commands::Compact { config, table } => {
            run_compact(config, table).await.map_err(CliExitError::from)
        }
        Commands::Vacuum {
            config,
            table,
            retention_hours,
            dry_run,
        } => run_vacuum(config, table, retention_hours, dry_run)
            .await
            .map_err(CliExitError::from),
        Commands::VcrReplay {
            fixtures,
            endpoint,
            bearer_token,
            uc_bearer_token,
            client_secret,
            readonly_client_secret,
            strict_diff,
        } => {
            run_vcr_replay(
                fixtures,
                endpoint,
                bearer_token,
                uc_bearer_token,
                client_secret,
                readonly_client_secret,
                strict_diff,
            )
            .await
        }
        Commands::VcrCapture {
            workspace_url,
            zerobus_endpoint,
            otlp_endpoint,
            rest_endpoint,
            client_id,
            client_secret,
            readonly_client_id,
            readonly_client_secret,
            table,
            otlp_table,
            workspace_id,
            uc_token,
            out,
        } => capture::run_vcr_capture(capture::CaptureArgs {
            workspace_url,
            zerobus_endpoint,
            otlp_endpoint,
            rest_endpoint,
            client_id,
            client_secret,
            readonly_client_id,
            readonly_client_secret,
            table,
            otlp_table,
            workspace_id,
            uc_token: uc_token.or_else(|| std::env::var("ZEROBUS_UC_TOKEN").ok()),
            out,
        })
        .await
        .map_err(CliExitError::from),
    };

    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(CliExitError::Runtime(err)) => {
            eprintln!("error: {err}");
            ExitCode::from(1)
        }
        Err(CliExitError::VcrFailure(err)) => {
            eprintln!("error: {err}");
            ExitCode::from(3)
        }
    }
}

fn resolve_config(
    config_path: Option<PathBuf>,
) -> Result<(ZerobusConfig, Option<PathBuf>, bool), String> {
    let (mut config, base_dir, zero_config) = if let Some(path) = config_path {
        let cfg = ZerobusConfig::from_file(&path).map_err(|e| e.to_string())?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map(ToOwned::to_owned);
        (cfg, parent, false)
    } else {
        let default_example = PathBuf::from("examples/zerobus.toml");
        if default_example.exists() {
            let cfg = ZerobusConfig::from_file(&default_example).map_err(|e| e.to_string())?;
            let parent = default_example
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .map(ToOwned::to_owned);
            (cfg, parent, false)
        } else {
            (ZerobusConfig::default_local_dev(), None, true)
        }
    };
    config.apply_env_overrides();
    Ok((config, base_dir, zero_config))
}

async fn run_serve(
    config_path: Option<PathBuf>,
    fault: Option<String>,
    vcr_record: Option<PathBuf>,
) -> Result<(), String> {
    let (config, base_dir, zero_config) = resolve_config(config_path)?;
    let fault_mode = match fault.as_deref() {
        Some(raw) => FaultMode::parse(raw).map_err(|e| e.to_string())?,
        None => FaultMode::None,
    };
    let fault_ctrl = FaultController::new(fault_mode);
    let server = start_zerobus_server_with_vcr(
        &config,
        base_dir.as_deref(),
        fault_ctrl,
        None,
        vcr_record.clone(),
    )
    .await?;

    if zero_config {
        info!(
            console = %format!("http://{}/", server.addrs.http_addr),
            grpc = %format!("http://{}", server.addrs.grpc_addr),
            "started with zero-config local dev defaults (sp-agent-ingest / sp-readonly)"
        );
    }
    info!(
        grpc = %server.addrs.grpc_addr,
        http = %server.addrs.http_addr,
        otlp = %server.addrs.otlp_addr,
        kafka = %server.addrs.kafka_addr,
        mqtt = %server.addrs.mqtt_addr,
        ?fault_mode,
        vcr_record = ?vcr_record,
        "zerobusd listening"
    );

    wait_for_shutdown_signal().await?;
    info!("shutting down zerobusd gracefully");
    server.shutdown().await;
    Ok(())
}

fn run_init(out_path: PathBuf, force: bool) -> Result<(), String> {
    if out_path.exists() && !force {
        return Err(format!(
            "config '{}' already exists (pass --force to overwrite)",
            out_path.display()
        ));
    }
    let parent = out_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| PathBuf::from("."));
    std::fs::create_dir_all(&parent)
        .map_err(|e| format!("failed creating {}: {e}", parent.display()))?;

    let schema_path = parent.join("schema.sql");
    if !schema_path.exists() || force {
        let ddl = "\
CREATE TABLE main.telemetry.events (\n\
    event_id STRING NOT NULL,\n\
    agent_id STRING NOT NULL,\n\
    tool_name STRING,\n\
    latency_ms BIGINT NOT NULL,\n\
    verdict STRING NOT NULL,\n\
    event_time TIMESTAMP NOT NULL\n\
) USING DELTA;\n";
        std::fs::write(&schema_path, ddl)
            .map_err(|e| format!("failed writing {}: {e}", schema_path.display()))?;
    }

    let starter_toml = "\
[server]\n\
bind_grpc = \"127.0.0.1:50051\"\n\
bind_http = \"127.0.0.1:8080\"\n\
bind_otlp = \"127.0.0.1:4317\"\n\
bind_kafka = \"127.0.0.1:9092\"\n\
bind_mqtt = \"127.0.0.1:1883\"\n\
\n\
[storage]\n\
root = \"./.zerobus-data\"\n\
flush_interval_ms = 250\n\
max_batch_rows = 10000\n\
\n\
[auth]\n\
issuer = \"http://127.0.0.1:8080/oidc/v1/token\"\n\
jwt_secret = \"dev-only-local-signing-secret-change-me\"\n\
require_auth = true\n\
\n\
[[principals]]\n\
client_id = \"sp-agent-ingest\"\n\
client_secret = \"local-dev-secret\"\n\
grants = [\n\
  \"USE_CATALOG:main\",\n\
  \"USE_SCHEMA:main.telemetry\",\n\
  \"MODIFY:main.telemetry.*\",\n\
  \"SELECT:main.telemetry.*\",\n\
]\n\
\n\
[[tables]]\n\
full_name = \"main.telemetry.events\"\n\
format = \"delta\"\n\
schema_sql = \"schema.sql\"\n\
\n\
[[tables]]\n\
full_name = \"main.telemetry.otel_traces\"\n\
format = \"delta\"\n\
otlp_traces = true\n";
    std::fs::write(&out_path, starter_toml)
        .map_err(|e| format!("failed writing {}: {e}", out_path.display()))?;
    println!(
        "initialized:\n  config: {}\n  schema: {}\n\nRun `zerobusd serve --config {}` to start.",
        out_path.display(),
        schema_path.display(),
        out_path.display()
    );
    Ok(())
}

async fn wait_for_shutdown_signal() -> Result<(), String> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm =
            signal(SignalKind::terminate()).map_err(|e| format!("SIGTERM handler error: {e}"))?;
        tokio::select! {
            res = tokio::signal::ctrl_c() => {
                res.map_err(|e| format!("SIGINT handler error: {e}"))?;
            }
            _ = sigterm.recv() => {}
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c()
            .await
            .map_err(|e| format!("signal handler error: {e}"))
    }
}

fn run_codegen(
    ddl: Option<PathBuf>,
    json: Option<PathBuf>,
    table: String,
    out: PathBuf,
) -> Result<(), String> {
    let artifacts = codegen::generate_artifacts(ddl.as_deref(), json.as_deref(), &table, &out)?;
    println!(
        "generated:\n  proto: {}\n  rust: {}\n  descriptor: {}",
        artifacts.proto_path.display(),
        artifacts.rust_path.display(),
        artifacts.descriptor_path.display()
    );
    Ok(())
}

fn run_token_mint(
    config_path: Option<PathBuf>,
    client_id: String,
    raw: bool,
) -> Result<(), String> {
    let (config, _, _) = resolve_config(config_path)?;
    let auth = AuthManager::new(&config.auth, config.principals);
    let tok = auth
        .mint_for_client(&client_id)
        .map_err(|e| e.to_string())?;
    if raw {
        println!("{}", tok.access_token);
    } else {
        let json = serde_json::to_string_pretty(&tok).map_err(|e| e.to_string())?;
        println!("{json}");
    }
    Ok(())
}

fn run_tls_init(out_dir: PathBuf, hosts: String, mtls: bool) -> Result<(), String> {
    let san_hosts: Vec<String> = hosts
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    let tls =
        TlsMaterial::generate_self_signed(&san_hosts, mtls, mtls).map_err(|e| e.to_string())?;

    std::fs::create_dir_all(&out_dir).map_err(|e| format!("mkdir {}: {e}", out_dir.display()))?;

    let ca_path = out_dir.join("ca.pem");
    let srv_cert_path = out_dir.join("server.pem");
    let srv_key_path = out_dir.join("server.key");
    std::fs::write(&ca_path, &tls.ca_cert_pem)
        .map_err(|e| format!("write {}: {e}", ca_path.display()))?;
    std::fs::write(&srv_cert_path, &tls.server_cert_pem)
        .map_err(|e| format!("write {}: {e}", srv_cert_path.display()))?;
    std::fs::write(&srv_key_path, &tls.server_key_pem)
        .map_err(|e| format!("write {}: {e}", srv_key_path.display()))?;

    println!(
        "generated TLS bundle:\n  ca: {}\n  server_cert: {}\n  server_key: {}",
        ca_path.display(),
        srv_cert_path.display(),
        srv_key_path.display()
    );
    if let (Some(cc), Some(ck)) = (&tls.client_cert_pem, &tls.client_key_pem) {
        let cli_cert_path = out_dir.join("client.pem");
        let cli_key_path = out_dir.join("client.key");
        std::fs::write(&cli_cert_path, cc)
            .map_err(|e| format!("write {}: {e}", cli_cert_path.display()))?;
        std::fs::write(&cli_key_path, ck)
            .map_err(|e| format!("write {}: {e}", cli_key_path.display()))?;
        println!(
            "  client_cert: {}\n  client_key: {}",
            cli_cert_path.display(),
            cli_key_path.display()
        );
    }
    Ok(())
}

async fn run_inspect(
    config_path: Option<PathBuf>,
    table_name: String,
    limit: usize,
    meta: bool,
) -> Result<(), String> {
    let (config, _, _) = resolve_config(config_path)?;
    let table = TableIdentifier::parse(&table_name).map_err(|e| e.to_string())?;
    let (uri, storage_opts) =
        resolve_table_url(&config.storage, &table).map_err(|e| e.to_string())?;
    let pretty = if meta {
        let info = inspect_delta_table(&table, &uri, &storage_opts, limit)
            .await
            .map_err(|e| e.to_string())?;
        serde_json::to_string_pretty(&info).map_err(|e| e.to_string())?
    } else {
        let rows = read_delta_table_rows(&uri, &storage_opts, limit)
            .await
            .map_err(|e| e.to_string())?;
        serde_json::to_string_pretty(&rows).map_err(|e| e.to_string())?
    };
    println!("{pretty}");
    Ok(())
}

async fn run_compact(config_path: Option<PathBuf>, table_name: String) -> Result<(), String> {
    let (config, _, _) = resolve_config(config_path)?;
    let table = TableIdentifier::parse(&table_name).map_err(|e| e.to_string())?;
    let (uri, storage_opts) =
        resolve_table_url(&config.storage, &table).map_err(|e| e.to_string())?;
    let report = compact_delta_table(&table, &uri, &storage_opts)
        .await
        .map_err(|e| e.to_string())?;
    let pretty = serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?;
    println!("{pretty}");
    Ok(())
}

async fn run_vacuum(
    config_path: Option<PathBuf>,
    table_name: String,
    retention_hours: u64,
    dry_run: bool,
) -> Result<(), String> {
    let (config, _, _) = resolve_config(config_path)?;
    let table = TableIdentifier::parse(&table_name).map_err(|e| e.to_string())?;
    let (uri, storage_opts) =
        resolve_table_url(&config.storage, &table).map_err(|e| e.to_string())?;
    let report = vacuum_delta_table(&table, &uri, &storage_opts, retention_hours, dry_run)
        .await
        .map_err(|e| e.to_string())?;
    let pretty = serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?;
    println!("{pretty}");
    Ok(())
}

fn resolve_bearer_token(
    bearer_token: Option<String>,
    config_path: Option<PathBuf>,
    client_id: &str,
) -> Result<String, String> {
    if let Some(tok) = bearer_token {
        return Ok(tok);
    }
    let (config, _, _) = resolve_config(config_path)?;
    let auth = AuthManager::new(&config.auth, config.principals);
    auth.mint_for_client(client_id)
        .map(|t| t.access_token)
        .map_err(|e| e.to_string())
}

async fn run_table_list(
    endpoint: String,
    bearer_token: Option<String>,
    config_path: Option<PathBuf>,
    client_id: String,
) -> Result<(), String> {
    let token = resolve_bearer_token(bearer_token, config_path, &client_id)?;
    let url = format!(
        "{}/api/2.1/unity-catalog/tables",
        endpoint.trim_end_matches('/')
    );
    let resp = reqwest::Client::new()
        .get(&url)
        .bearer_auth(token)
        .send()
        .await
        .map_err(|e| format!("request to {url} failed: {e}"))?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(format!("GET {url} returned HTTP {status}: {text}"));
    }
    println!("{text}");
    Ok(())
}

async fn run_table_create(
    endpoint: String,
    ddl: Option<PathBuf>,
    sql: Option<String>,
    full_name: Option<String>,
    bearer_token: Option<String>,
    config_path: Option<PathBuf>,
    client_id: String,
) -> Result<(), String> {
    let sql_text = match (ddl, sql) {
        (Some(path), _) => std::fs::read_to_string(&path)
            .map_err(|e| format!("failed reading {}: {e}", path.display()))?,
        (None, Some(inline)) => inline,
        (None, None) => {
            return Err("provide either --ddl <file.sql> or --sql \"CREATE TABLE ...\"".into())
        }
    };
    let token = resolve_bearer_token(bearer_token, config_path, &client_id)?;
    let url = format!(
        "{}/api/2.1/unity-catalog/tables",
        endpoint.trim_end_matches('/')
    );
    let mut payload = serde_json::json!({ "sql": sql_text });
    if let Some(name) = full_name {
        payload["full_name"] = serde_json::Value::String(name);
    }
    let resp = reqwest::Client::new()
        .post(&url)
        .bearer_auth(token)
        .json(&payload)
        .send()
        .await
        .map_err(|e| format!("request to {url} failed: {e}"))?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(format!("POST {url} returned HTTP {status}: {text}"));
    }
    println!("{text}");
    Ok(())
}

async fn run_table_drop(
    endpoint: String,
    table: String,
    bearer_token: Option<String>,
    config_path: Option<PathBuf>,
    client_id: String,
) -> Result<(), String> {
    let token = resolve_bearer_token(bearer_token, config_path, &client_id)?;
    let url = format!(
        "{}/api/2.1/unity-catalog/tables/{table}",
        endpoint.trim_end_matches('/')
    );
    let resp = reqwest::Client::new()
        .delete(&url)
        .bearer_auth(token)
        .send()
        .await
        .map_err(|e| format!("request to {url} failed: {e}"))?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(format!("DELETE {url} returned HTTP {status}: {text}"));
    }
    println!("{text}");
    Ok(())
}

async fn run_vcr_replay(
    fixtures: PathBuf,
    endpoint: Option<String>,
    bearer_token: Option<String>,
    uc_bearer_token: Option<String>,
    client_secret: Option<String>,
    readonly_client_secret: Option<String>,
    strict_diff: bool,
) -> Result<(), CliExitError> {
    let replayer = VcrReplayer::new(&fixtures);
    let report = replayer
        .replay_with_options(zerobus_vcr::ReplayOptions {
            endpoint_base: endpoint.as_deref(),
            bearer_token: bearer_token.as_deref(),
            uc_bearer_token: uc_bearer_token.as_deref(),
            client_secret: client_secret.as_deref(),
            readonly_client_secret: readonly_client_secret.as_deref(),
            strict_diff,
        })
        .await
        .map_err(|e| CliExitError::VcrFailure(e.to_string()))?;
    let pretty =
        serde_json::to_string_pretty(&report).map_err(|e| CliExitError::Runtime(e.to_string()))?;
    println!("{pretty}");
    if strict_diff && !report.conformance_diffs.is_empty() {
        return Err(CliExitError::VcrFailure(format!(
            "found {} conformance diff(s)",
            report.conformance_diffs.len()
        )));
    }
    Ok(())
}

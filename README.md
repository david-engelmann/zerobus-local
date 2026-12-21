# zerobus-local (`zerobusd`)

[![CI](https://github.com/david-engelmann/zerobus-local/actions/workflows/ci.yml/badge.svg)](https://github.com/david-engelmann/zerobus-local/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/zerobusd.svg)](https://crates.io/crates/zerobusd)
[![Docs.rs](https://docs.rs/zerobus-frontends/badge.svg)](https://docs.rs/zerobus-frontends)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

[Quickstart](#install--quickstart) · [Official SDKs](#official-databricks-sdk-configuration) · [Compatibility](https://github.com/david-engelmann/zerobus-local/blob/main/COMPATIBILITY.md) · [Roadmap](https://github.com/david-engelmann/zerobus-local/blob/main/ROADMAP.md) · [Security](https://github.com/david-engelmann/zerobus-local/blob/main/SECURITY.md) · [Changelog](https://github.com/david-engelmann/zerobus-local/blob/main/CHANGELOG.md)

`zerobus-local` (`zerobusd`) is a self-hostable local ingest daemon wire-compatible with **Databricks Zerobus Ingest** (`v3.3.0`) that lands real ACID Delta Lake tables via `delta-rs` on your laptop or in offline CI. It is built for data and platform engineers developing and testing official Databricks Zerobus producers locally—receiving the same acknowledgments, error codes, and OAuth/Unity Catalog RBAC rejections without cloud accounts or cloud spend.

> Not affiliated with or endorsed by Databricks.

## Architecture

```text
  ┌─────────────────────────┐      ┌────────────────────────────────────────┐
  │  Official Zerobus SDKs  │─────▶│  gRPC (v3.3.0 proto2)  :50051          │
  │  (Rust / Python / etc.) │      │   ├─ EphemeralStream / PersistentStream│
  │                         │      │   ├─ RetireStream / InsertRecords      │
  │  Arrow Flight / REST    │─────▶│   └─ Arrow Flight DoPut                │
  │  OAuth 2.0 / UC Clients │      │                                        │
  │  OTLP / Kafka / MQTT    │─────▶│  HTTP / UC / OAuth     :8080           │
  └─────────────────────────┘      │  OTLP (:4317) · Kafka (:9092) · MQTT   │
                                   └───────────────────┬────────────────────┘
                                                       │ Auth + UC RBAC +
                                                       │ Schema Validation
                                                       ▼
                                   ┌────────────────────────────────────────┐
                                   │  Bounded Channels + delta-rs ACID Sink │
                                   │   ├─ PersistentStream watermarks       │
                                   │   └─ Local FS or S3/SeaweedFS          │
                                   └───────────────────┬────────────────────┘
                                                       ▼
                                   ┌────────────────────────────────────────┐
                                   │  Real Delta Lake Tables (_delta_log +  │
                                   │  Parquet) readable by delta-rs/DuckDB  │
                                   └────────────────────────────────────────┘
```

## Embedded Web Console

Start `zerobusd serve` and open `http://127.0.0.1:8080/` for live metrics, OAuth 2.0 sign-in, Unity Catalog table browsing/creation, interactive ingest testing, Rust/Python/`curl` snippets, and live fault injection:

![zerobusd embedded Web Console v2 showing live metrics, OAuth 2.0 sign-in, Delta table preview, and interactive ingest tester](https://raw.githubusercontent.com/david-engelmann/zerobus-local/main/docs/images/console-v2.png)

## Install & Quickstart

### Prerequisites
- Rust `1.95.0+` (`rustfmt`, `clippy`)
- `protobuf-compiler` (`protoc`)
- `cmake` and a C/C++ compiler (for `rdkafka` integration tests)

### Install prebuilt binary or from source

```bash
# Prebuilt binary via cargo-binstall (Linux x86_64, macOS arm64/x86_64)
cargo binstall zerobusd

# Container image (Linux x86_64)
docker pull ghcr.io/david-engelmann/zerobus-local:latest

# Or build from crates.io / source
cargo install zerobusd
cargo build --bin zerobusd
```

### Quickstart (Zero-Config Local Daemon -> Rust or Python SDK -> Local Delta Lake)

In terminal 1, start `zerobusd` with zero configuration required (auto-binds to `127.0.0.1`, serves embedded Web Console v2 at `http://127.0.0.1:8080/`, or pass `--config examples/zerobus.toml`):

```bash
zerobusd serve
# Or scaffold an editable zerobus.toml + schema.sql first:
zerobusd init && zerobusd serve --config zerobus.toml
```

In terminal 2, run the included official SDK quickstart (`databricks-zerobus-ingest-sdk v3.3.0`) and inspect the committed Delta Lake table:

```bash
cargo run -p zerobus-frontends --example official_sdk_quickstart
cargo run -p zerobusd -- inspect --config examples/zerobus.toml --table main.telemetry.events --limit 5 --meta
```

Example output (captured from a clean copy):

```text
Ingested and flushed 1 record via official databricks-zerobus-ingest-sdk (offset_id=0, table=main.telemetry.events)
{
  "table": "main.telemetry.events",
  "version": 1,
  "file_count": 1,
  "columns": [
    "event_id",
    "agent_id",
    "tool_name",
    "latency_ms",
    "verdict",
    "event_time"
  ],
  "rows": [
    {
      "agent_id": "sdk-quickstart-agent",
      "event_id": "official-sdk-quickstart-1",
      "event_time": "2026-12-13T21:56:46.330177+00:00",
      "latency_ms": 11,
      "tool_name": "official_zerobus_sdk",
      "verdict": "PASS"
    }
  ]
}
```

Alternatively, run the included **official Python SDK** quickstart (`examples/python_sdk_quickstart.py` using `databricks-zerobus-ingest-sdk`):

```bash
uv run --with databricks-zerobus-ingest-sdk python3 examples/python_sdk_quickstart.py
```

Or test direct REST + OAuth 2.0 ingestion, dynamic table lifecycle, and Delta maintenance from the CLI:

```bash
TOKEN=$(cargo run -q -p zerobusd -- token mint --client-id sp-agent-ingest --raw)
curl -sf http://127.0.0.1:8080/zerobus/v1/tables/main.telemetry.events/insert \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"event_id":"curl-1","agent_id":"cli","tool_name":"curl","latency_ms":5,"verdict":"PASS","event_time":1796904000000000}'

# Dynamically create/list/drop UC Delta tables & compact/vacuum Parquet files
cargo run -p zerobusd -- table list
cargo run -p zerobusd -- table create --sql "CREATE TABLE main.telemetry.app_logs (id STRING NOT NULL, msg STRING) USING DELTA;"
cargo run -p zerobusd -- compact --table main.telemetry.events
cargo run -p zerobusd -- vacuum --table main.telemetry.events --retention-hours 0
```

## Embeddable In-Process Rust Test Harness

Use `zerobus_frontends::ZerobusTestServer` in Rust `#[tokio::test]` integration tests without managing ports, configs, or cleanup scripts:

```rust
use zerobus_frontends::ZerobusTestServer;

let srv = ZerobusTestServer::start().await?;
// Use srv.grpc_endpoint(), srv.http_url(), srv.client_id(), srv.client_secret()
let inspected = srv.inspect("main.telemetry.events", 10).await?;
srv.shutdown().await;
```

## Official Databricks SDK Configuration

Pointing an application using `databricks-zerobus-ingest-sdk` at `zerobusd` requires changing only `.endpoint(...)`, `.unity_catalog_url(...)` (plus `.no_tls()` when running plaintext locally), and your credentials:

```rust
use databricks_zerobus_ingest_sdk::{JsonValue, ZerobusSdk};

let sdk = ZerobusSdk::builder()
    .endpoint("http://127.0.0.1:50051")
    .unity_catalog_url("http://127.0.0.1:8080")
    .no_tls() // Omit when [server.tls] is enabled
    .build()?;

let mut stream = sdk
    .stream_builder()
    .table("main.telemetry.events")
    .oauth("sp-agent-ingest", "local-dev-secret")
    .json()
    .build()
    .await?;

let offset = stream.ingest_record_offset(JsonValue(event)).await?;
stream.flush().await?;
stream.close().await?;
```

Rows written by `zerobusd` are committed as standard Delta Lake Parquet + `_delta_log` transactions and can be read back directly with `delta-rs` or DuckDB (`SELECT * FROM delta_scan('./.zerobus-data/main/telemetry/events')`).

## Feature & Compatibility Matrix

See [COMPATIBILITY.md](COMPATIBILITY.md) for the full conformance breakdown against live Databricks fixtures (`0` strict diffs across all `6` captured cassettes / `16` interactions).

| Surface | Mode | Default Bind | Compatibility & Scope |
|---|---|---|---|
| **Zerobus gRPC** | Core | `127.0.0.1:50051` | Official `zerobus_service.proto` (`v3.3.0`, `proto2`): `EphemeralStream` & durable `PersistentStream` (JSON, Protobuf, & Avro), `RetireStream`, `CloseStreamSignal`, unary `InsertRecords`, typed `SchemaValidationCause`. |
| **OAuth 2.0 `/oidc/v1/token`** | Core | `127.0.0.1:8080` | `client_credentials` + `authorization_details` scoping; matches live Databricks `error_id`, `request_id`, and cross-table scope denials. |
| **REST & UC Metadata** | Core + Ext | `127.0.0.1:8080` | `GET/POST/DELETE /api/2.1/unity-catalog/tables`, `POST /zerobus/v1/tables/{full_name}/insert`, and live `GET/POST /api/2.1/zerobus/fault`. |
| **Arrow Flight** | Core | `127.0.0.1:50051` | `DoPut` batches with `offset_id` `PutResult` metadata; `GetSchema` returns exact Databricks `UNIMPLEMENTED` (`Error Code: 4052, Error State: 0.`). |
| **OTLP Traces** | Core + Extension | `127.0.0.1:4317` / `:8080` | Matches Databricks `/v1/traces` `application/x-protobuf` 403 denials on scoped tokens; additionally commits OTLP spans locally to Delta (`otlp_traces = true`). |
| **Kafka Producer** | **Local extension** | `127.0.0.1:9092` | *No Databricks counterpart.* Write-only Kafka wire protocol (`SASL/OAUTHBEARER` & `SASL/PLAIN`, `RecordBatch v2` + legacy `MessageSet v0/v1`, tested with `rdkafka`). |
| **MQTT v5.0** | **Local extension** | `127.0.0.1:1883` | *No Databricks counterpart.* `CONNECT`/`CONNACK` + QoS 0/1 `PUBLISH`/`PUBACK` routing `catalog/schema/table` to Delta (tested with `rumqttc` v5). |
| **Web Console & Observability** | **Local extension** | `127.0.0.1:8080` | Embedded UI at `/` and `/ui`, `/healthz`, `/readyz`, Prometheus `/metrics`. |
| **CLI Utilities (`init`, `table`, `compact`, `vacuum`, `codegen`, `tls`, `vcr-*`)** | **Local extension** | CLI | Zero-config `serve`, `init` scaffolding, live UC table DDL, atomic Delta compaction & vacuum, offline `.proto`/`.rs`/`.descriptor.pb` generation, TLS/mTLS, and VCR conformance testing. |

## Performance Benchmark

Measured with `cargo run --release -p zerobus-frontends --example bench_ingest` (`batch_size=500`, `120,000` rows committed end-to-end via ACID `delta-rs` commits) on **Apple M3 Max (16 logical CPUs, 128 GiB RAM, local APFS SSD)**:

| Frontend | Total Rows | Elapsed | Throughput | Latency (`p50` / `p99`) |
|---|---|---|---|---|
| **gRPC `EphemeralStream`** | `50,000` | `6.43 s` | `7,771 rows/s` (`1.09 MiB/s`) | `50.71 ms` / `285.68 ms` |
| **Arrow Flight `DoPut`** | `50,000` | `8.31 s` | `6,014 rows/s` | `66.49 ms` / `248.46 ms` |
| **REST `InsertRecords`** | `20,000` | `3.28 s` | `6,100 rows/s` (`0.87 MiB/s`) | `74.81 ms` / `213.37 ms` |

## Docker Compose (with Local S3 Object Store)

`docker-compose.yml` launches an Apache-2.0 S3-compatible object store (`chrislusf/seaweedfs`) alongside non-root `zerobusd` (UID `10001`, healthchecked via `/healthz`), binding all published ports to `127.0.0.1`:

```bash
docker compose up --build -d
```

12-factor environment overrides supported by `zerobusd`: `ZEROBUS_BIND_GRPC`, `ZEROBUS_BIND_HTTP`, `ZEROBUS_BIND_OTLP`, `ZEROBUS_BIND_KAFKA`, `ZEROBUS_BIND_MQTT`, `ZEROBUS_STORAGE_ROOT`, `ZEROBUS_S3_ENDPOINT`, `ZEROBUS_S3_REGION`, `ZEROBUS_S3_ACCESS_KEY_ID`, `ZEROBUS_S3_SECRET_ACCESS_KEY`, `ZEROBUS_S3_ALLOW_HTTP`, `ZEROBUS_JWT_SECRET`, `ZEROBUS_AUTH_ISSUER`, `ZEROBUS_REQUIRE_AUTH`.

## Known Limitations & Roadmap

See [ROADMAP.md](ROADMAP.md) for upcoming `v0.3.0` and `v1.0.0` milestones. Current `v0.2.1` boundaries:

- **Scalar Column Types Only:** Supports `STRING`, `INT`, `BIGINT`, `FLOAT`, `DOUBLE`, `BOOLEAN`, `TIMESTAMP`, `DATE`, `BINARY`, and `JSON`; complex nested types (`ARRAY`, `MAP`, `STRUCT`, `DECIMAL`) are scheduled for `v0.3.0`.
- **Arrow Flight `GetSchema`:** Intentionally returns `UNIMPLEMENTED` (`Error Code: 4052, Error State: 0.`) to match live Databricks behavior; use `/api/2.1/unity-catalog/tables/{full_name}` for schema discovery.
- **Sync vs. Async REST 200:** `POST /zerobus/v1/tables/{full_name}/insert` returns `200 {}` after committing via `delta-rs`, whereas live Databricks may queue asynchronously after returning `200`.
- **Single-node daemon:** Designed for local developer workflows and CI pipelines, not multi-node HA clustering or cloud Unity Catalog lineage/governance services.

## Recording New Databricks Fixtures Safely

See [DATABRICKS_CAPTURE.md](DATABRICKS_CAPTURE.md) for the short-lived service-principal capture runbook and [SECURITY.md](SECURITY.md) for everything `zerobus-vcr` strips (`Bearer`/`Basic` auth, JWTs, `dapi`/`dose` tokens, `AKIA`/`ASIA` AWS keys, pre-signed URL query parameters, cloud storage URIs, workspace hostnames, and emails). Never capture or commit unscrubbed cassettes; validate all fixtures offline before committing:

```bash
cargo run --bin zerobusd -- vcr-replay --fixtures tests/fixtures/live
```

## CLI Exit Codes

- `0`: Command completed successfully
- `1`: Runtime, configuration, server, or storage error
- `2`: Invalid CLI syntax or missing required arguments
- `3`: VCR fixture secret-audit or `--strict-diff` conformance failure

## License

Licensed under [MIT](LICENSE). Notice for vendored protocol definitions is in [NOTICE](NOTICE).

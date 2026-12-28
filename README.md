<p align="center">
  <img src="https://raw.githubusercontent.com/david-engelmann/zerobus-local/main/docs/images/hero-banner.png" alt="zerobus-local (zerobusd) — Self-Hostable Local Ingest Daemon for ACID Delta Lake" width="100%" />
</p>

<p align="center">
  <a href="https://github.com/david-engelmann/zerobus-local/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/david-engelmann/zerobus-local/ci.yml?branch=main&style=flat-square&label=CI" alt="CI" /></a>
  <a href="https://crates.io/crates/zerobusd"><img src="https://img.shields.io/crates/v/zerobusd?style=flat-square&color=ff5a36" alt="crates.io" /></a>
  <a href="https://docs.rs/zerobus-frontends"><img src="https://img.shields.io/docsrs/zerobus-frontends?style=flat-square&label=docs.rs" alt="docs.rs" /></a>
  <a href="https://github.com/david-engelmann/zerobus-local/pkgs/container/zerobus-local"><img src="https://img.shields.io/badge/GHCR-linux%2Famd64-2dd4bf?style=flat-square" alt="GHCR Container" /></a>
  <a href="https://zerobus.localhouse.dev/demo.html"><img src="https://img.shields.io/badge/Interactive%20Demo-Live-f97316?style=flat-square" alt="Interactive Browser Demo" /></a>
  <a href="https://github.com/david-engelmann/zerobus-local/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-MIT-3b82f6?style=flat-square" alt="License: MIT" /></a>
</p>

<p align="center">
  <a href="https://zerobus.localhouse.dev/"><strong>Product Site</strong></a> &middot;
  <a href="https://zerobus.localhouse.dev/demo.html"><strong>Interactive Demo</strong></a> &middot;
  <a href="#60-second-quickstart">Quickstart</a> &middot;
  <a href="#drop-in-for-official-databricks-sdks">Official SDKs</a> &middot;
  <a href="#architecture">Architecture</a> &middot;
  <a href="#benchmarks">Benchmarks</a> &middot;
  <a href="https://localhouse.dev"><strong>localhouse.dev</strong></a> &middot;
  <a href="https://github.com/david-engelmann/zerobus-local/blob/main/COMPATIBILITY.md">Compatibility</a> &middot;
  <a href="https://github.com/david-engelmann/zerobus-local/blob/main/ROADMAP.md">Roadmap</a>
</p>

**MinIO for Databricks Zerobus Ingest — run and test Zerobus pipelines locally in CI with zero cloud credentials.**

`zerobus-local` (`zerobusd`) is a self-hostable local ingest daemon wire-compatible with **Databricks Zerobus Ingest** (`v3.3.0`) that lands real ACID Delta Lake tables via `delta-rs` on your laptop or in offline CI. Point the official Rust or Python SDK at `127.0.0.1` and receive the same acknowledgments, error codes, and OAuth/Unity Catalog RBAC rejections without cloud accounts or cloud spend.

> Not affiliated with or endorsed by Databricks.

---

## See It in Action

<p align="center">
  <a href="https://zerobus.localhouse.dev/demo.html">
    <img src="https://raw.githubusercontent.com/david-engelmann/zerobus-local/main/docs/images/demo-walkthrough.gif" alt="Animated walkthrough: boot zerobusd, stream official Zerobus SDK records, query committed ACID Delta Lake with DuckDB" width="100%" />
  </a>
</p>

<p align="center">
  <a href="https://zerobus.localhouse.dev/demo.html"><strong>&#9654; Launch the Interactive Browser Demo</strong></a> &nbsp;|&nbsp;
  <a href="https://zerobus.localhouse.dev/"><strong>Explore Product Site &rarr;</strong></a>
</p>

---

## Why `zerobus-local`?

| | |
|---|---|
| **Official `v3.3.0` Wire Parity** | Exact `syntax = "proto2"` gRPC contracts (`EphemeralStream`, `PersistentStream`, `RetireStream`, `CloseStreamSignal`, `InsertRecords`) verified with `0` strict diffs against `6` scrubbed live Databricks cassettes (`16` interactions). |
| **Real ACID Delta Lake Tables** | Commits genuine Parquet + `_delta_log` transactions via `delta-rs` on local disk or S3/SeaweedFS—readable immediately by DuckDB (`delta_scan`), `delta-rs`, Polars, and Spark. |
| **Exact Error & Auth Fidelity** | Local OAuth 2.0 `/oidc/v1/token`, Unity Catalog RBAC, `authorization_details` scoping, HTTP `4044` schema rejections, `error_id`/`request_id`, and Arrow Flight `UNIMPLEMENTED` (`Error Code: 4052`). |
| **Zero-Config & Crash-Safe** | Starts in `<50ms` with `zerobusd serve`. Persisted stream watermarks survive `SIGKILL` with zero duplicate offsets. Embed directly in Rust tests via `ZerobusTestServer`. |

---

## Drop-In for Official Databricks SDKs

Switch only your endpoint, Unity Catalog URL, and credentials—your existing serialization, retry logic, and ACK handling stay identical:

```diff
  let sdk = ZerobusSdk::builder()
-     .endpoint("https://<workspace>.zerobus.us-west-2.cloud.databricks.com")
+     .endpoint("http://127.0.0.1:50051")
-     .unity_catalog_url("https://<workspace>.cloud.databricks.com")
+     .unity_catalog_url("http://127.0.0.1:8080")
+     .no_tls() // Omit when [server.tls] is enabled
      .build()?;
```

```rust
use databricks_zerobus_ingest_sdk::{JsonValue, ZerobusSdk};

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

<details>
<summary><strong>Python SDK (<code>databricks-zerobus-ingest-sdk v1.12.0</code>)</strong></summary>

```bash
uv run --with databricks-zerobus-ingest-sdk python3 examples/python_sdk_quickstart.py
```

```python
from zerobus.sdk.sync import ZerobusSdk
from zerobus.sdk.shared import TableProperties

sdk = ZerobusSdk(
    server_endpoint="http://127.0.0.1:50051",
    unity_catalog_url="http://127.0.0.1:8080",
)
stream = sdk.create_stream(
    client_id="sp-agent-ingest",
    client_secret="local-dev-secret",
    table_properties=TableProperties("main.telemetry.events"),
)
stream.ingest_record({"event_id": "py-1", "agent_id": "cli", "latency_ms": 9, ...})
stream.flush()
```

</details>

<details>
<summary><strong>Embeddable In-Process Rust Test Harness (<code>ZerobusTestServer</code>)</strong></summary>

```rust
use zerobus_frontends::ZerobusTestServer;

let srv = ZerobusTestServer::start().await?;
// Point any SDK at srv.grpc_endpoint() and srv.http_url()
let inspected = srv.inspect("main.telemetry.events", 10).await?;
srv.shutdown().await;
```

</details>

Rows written by `zerobusd` are committed as standard Delta Lake Parquet + `_delta_log` transactions and can be queried immediately with DuckDB:

```sql
SELECT * FROM delta_scan('./.zerobus-data/main/telemetry/events') LIMIT 10;
```

---

## Architecture

<p align="center">
  <img src="https://raw.githubusercontent.com/david-engelmann/zerobus-local/main/docs/images/architecture.png" alt="zerobusd single-binary multi-protocol architecture feeding ACID Delta Lake storage" width="100%" />
</p>

---

## Embedded Web Console

Start `zerobusd serve` and open `http://127.0.0.1:8080/` for live KPIs, OAuth 2.0 sign-in, Unity Catalog table browsing/creation, interactive ingest testing, Rust/Python/`curl` snippets, and live fault injection:

<p align="center">
  <a href="https://zerobus.localhouse.dev/demo.html">
    <img src="https://raw.githubusercontent.com/david-engelmann/zerobus-local/main/docs/images/console-hero.png" alt="zerobusd live Web Console showing 42 committed rows, signed-in OAuth session, Unity Catalog tables, and Delta row preview" width="100%" />
  </a>
</p>

---

## 60-Second Quickstart

### Install

```bash
# Fast SHA-256 verified prebuilt binary (Linux x86_64, macOS arm64/x86_64)
curl -fsSL https://get.localhouse.dev/zerobusd | sh

# Or prebuilt binary via cargo-binstall
cargo binstall zerobusd

# Container image (Linux x86_64, non-root, OCI-labeled)
docker pull ghcr.io/david-engelmann/zerobus-local:latest

# Or build from crates.io / source (requires Rust 1.95.0+, protoc, cmake)
cargo install zerobusd
```

### Run & Stream

```bash
# Terminal 1 — zero-config daemon (binds 127.0.0.1, Console UI at http://127.0.0.1:8080/)
zerobusd serve

# Terminal 2 — run official Rust SDK quickstart & inspect committed Delta table
cargo run -p zerobus-frontends --example official_sdk_quickstart
cargo run -p zerobusd -- inspect --config examples/zerobus.toml --table main.telemetry.events --limit 5 --meta
```

<details>
<summary><strong>Sample verified output from <code>zerobusd inspect</code></strong></summary>

```text
Ingested and flushed 1 record via official databricks-zerobus-ingest-sdk (offset_id=0, table=main.telemetry.events)
{
  "table": "main.telemetry.events",
  "version": 1,
  "file_count": 1,
  "columns": ["event_id", "agent_id", "tool_name", "latency_ms", "verdict", "event_time"],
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

</details>

<details>
<summary><strong>REST + OAuth 2.0, Dynamic DDL &amp; Delta Maintenance CLI</strong></summary>

```bash
# Scaffold an editable zerobus.toml + schema.sql
zerobusd init && zerobusd serve --config zerobus.toml

# Mint a local OAuth JWT and insert via REST
TOKEN=$(cargo run -q -p zerobusd -- token mint --client-id sp-agent-ingest --raw)
curl -sf http://127.0.0.1:8080/zerobus/v1/tables/main.telemetry.events/insert \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"event_id":"curl-1","agent_id":"cli","tool_name":"curl","latency_ms":5,"verdict":"PASS","event_time":1796904000000000}'

# Live table lifecycle + atomic Parquet bin-packing & vacuum
cargo run -p zerobusd -- table list
cargo run -p zerobusd -- table create --sql "CREATE TABLE main.telemetry.app_logs (id STRING NOT NULL, msg STRING) USING DELTA;"
cargo run -p zerobusd -- compact --table main.telemetry.events
cargo run -p zerobusd -- vacuum --table main.telemetry.events --retention-hours 0
```

</details>

<details>
<summary><strong>Docker Compose (with Local S3 Object Store) &amp; 12-Factor Env Vars</strong></summary>

`docker-compose.yml` launches an Apache-2.0 S3-compatible object store (`chrislusf/seaweedfs`) alongside non-root `zerobusd` (UID `10001`, healthchecked via `/healthz`), binding all published ports to `127.0.0.1`:

```bash
docker compose up --build -d
```

Supported overrides: `ZEROBUS_BIND_GRPC`, `ZEROBUS_BIND_HTTP`, `ZEROBUS_BIND_OTLP`, `ZEROBUS_BIND_KAFKA`, `ZEROBUS_BIND_MQTT`, `ZEROBUS_STORAGE_ROOT`, `ZEROBUS_S3_ENDPOINT`, `ZEROBUS_S3_REGION`, `ZEROBUS_S3_ACCESS_KEY_ID`, `ZEROBUS_S3_SECRET_ACCESS_KEY`, `ZEROBUS_S3_ALLOW_HTTP`, `ZEROBUS_JWT_SECRET`, `ZEROBUS_AUTH_ISSUER`, `ZEROBUS_REQUIRE_AUTH`.

</details>

---

## Drop-In GitHub Actions / CI Integration

Add `zerobusd` to any offline CI workflow in 15 lines with zero cloud secrets:

```yaml
jobs:
  integration-test:
    runs-on: ubuntu-latest
    services:
      zerobusd:
        image: ghcr.io/david-engelmann/zerobus-local:latest
        ports:
          - 127.0.0.1:50051:50051
          - 127.0.0.1:8080:8080
    steps:
      - uses: actions/checkout@v4
      - name: Wait for zerobusd
        run: |
          for i in $(seq 1 30); do
            curl -sf http://127.0.0.1:8080/readyz && exit 0
            sleep 1
          done
          exit 1
      - name: Run producer tests offline
        env:
          ZEROBUS_ENDPOINT: http://127.0.0.1:50051
          UNITY_CATALOG_URL: http://127.0.0.1:8080
        run: pytest # or cargo test / go test
```

---

## Benchmarks

<p align="center">
  <img src="https://raw.githubusercontent.com/david-engelmann/zerobus-local/main/docs/images/benchmarks.png" alt="zerobusd throughput and latency benchmark chart on Apple M3 Max across 120,000 committed ACID Delta rows" width="100%" />
</p>

Measured with `cargo run --release -p zerobus-frontends --example bench_ingest` (`batch_size=500`, `120,000` rows committed end-to-end via ACID `delta-rs` commits) on **Apple M3 Max (16 logical CPUs, 128 GiB RAM, local APFS SSD)**:

| Frontend | Total Rows | Elapsed | Throughput | Latency (`p50` / `p99`) |
|---|---:|---:|---:|---:|
| **gRPC `EphemeralStream`** | `50,000` | `6.43 s` | **`7,771 rows/s`** (`1.09 MiB/s`) | `50.71 ms` / `285.68 ms` |
| **REST `InsertRecords`** | `20,000` | `3.28 s` | **`6,100 rows/s`** (`0.87 MiB/s`) | `74.81 ms` / `213.37 ms` |
| **Arrow Flight `DoPut`** | `50,000` | `8.31 s` | **`6,014 rows/s`** | `66.49 ms` / `248.46 ms` |

---

## Feature & Compatibility Matrix

See [COMPATIBILITY.md](https://github.com/david-engelmann/zerobus-local/blob/main/COMPATIBILITY.md) for the full conformance breakdown against live Databricks fixtures (`0` strict diffs across all `6` captured cassettes / `16` interactions).

- **Wire-Verified:** Tested directly against scrubbed live Databricks cassettes (`vcr-replay --strict-diff`, `0` diffs) and official `databricks-zerobus-ingest-sdk` (`v3.3.0` Rust, `v1.12.0` Python).
- **Local / Simulated:** Sync REST 200 commit (vs. async cloud queue), local JWT issuer/RBAC evaluator, deterministic chaos fault modes (`GET/POST /api/2.1/zerobus/fault`), and the client-side browser sandbox (`demo.html`).
- **Local Extensions:** Kafka (`:9092`), MQTT v5 (`:1883`), local OTLP-to-Delta storage, Web Console UI, and CLI tooling (`init`, `table`, `compact`, `vacuum`, `codegen`, `tls`, `vcr-*`).
- **Out of Scope:** Complex nested types (`ARRAY`, `MAP`, `STRUCT`, `DECIMAL` — planned for `v0.3.0`), multi-node HA clustering, and cloud Unity Catalog governance/lineage.

| Surface | Mode | Default Bind | Compatibility & Scope |
|---|---|---|---|
| **Zerobus gRPC** | Core | `127.0.0.1:50051` | Official `zerobus_service.proto` (`v3.3.0`, `proto2`): `EphemeralStream` & durable `PersistentStream` (JSON, Protobuf, Avro), `RetireStream`, `CloseStreamSignal`, unary `InsertRecords`, typed `SchemaValidationCause`. |
| **OAuth 2.0 `/oidc/v1/token`** | Core | `127.0.0.1:8080` | `client_credentials` + `authorization_details` scoping; matches live Databricks `error_id`, `request_id`, and cross-table scope denials. |
| **REST & UC Metadata** | Core + Ext | `127.0.0.1:8080` | `GET/POST/DELETE /api/2.1/unity-catalog/tables`, `POST /zerobus/v1/tables/{full_name}/insert`, and live `GET/POST /api/2.1/zerobus/fault`. |
| **Arrow Flight** | Core | `127.0.0.1:50051` | `DoPut` batches with `offset_id` `PutResult` metadata; `GetSchema` returns exact Databricks `UNIMPLEMENTED` (`Error Code: 4052, Error State: 0.`). |
| **OTLP Traces** | Core + Extension | `127.0.0.1:4317` / `:8080` | Matches Databricks `/v1/traces` `application/x-protobuf` 403 denials on scoped tokens; additionally commits OTLP spans locally to Delta (`otlp_traces = true`). |
| **Kafka Producer** | **Local extension** | `127.0.0.1:9092` | *No Databricks counterpart.* Write-only Kafka wire protocol (`SASL/OAUTHBEARER` & `SASL/PLAIN`, `RecordBatch v2` + legacy `MessageSet v0/v1`, tested with `rdkafka`). |
| **MQTT v5.0** | **Local extension** | `127.0.0.1:1883` | *No Databricks counterpart.* `CONNECT`/`CONNACK` + QoS 0/1 `PUBLISH`/`PUBACK` routing `catalog/schema/table` to Delta (tested with `rumqttc` v5). |
| **Web Console & Observability** | **Local extension** | `127.0.0.1:8080` | Embedded UI at `/` and `/ui`, `/healthz`, `/readyz`, Prometheus `/metrics`. |
| **CLI (`init`, `table`, `compact`, `vacuum`, `codegen`, `tls`, `vcr-*`)** | **Local extension** | CLI | Zero-config `serve`, `init` scaffolding, live UC table DDL, atomic Delta compaction & vacuum, offline `.proto`/`.rs`/`.descriptor.pb` generation, TLS/mTLS, and VCR conformance testing. |

---

## Known Limitations & Roadmap

See [ROADMAP.md](https://github.com/david-engelmann/zerobus-local/blob/main/ROADMAP.md) for upcoming `v0.3.0` and `v1.0.0` milestones. Current `v0.2.1` boundaries:

- **Scalar Column Types Only:** Supports `STRING`, `INT`, `BIGINT`, `FLOAT`, `DOUBLE`, `BOOLEAN`, `TIMESTAMP`, `DATE`, `BINARY`, and `JSON`; complex nested types (`ARRAY`, `MAP`, `STRUCT`, `DECIMAL`) are scheduled for `v0.3.0`.
- **Arrow Flight `GetSchema`:** Intentionally returns `UNIMPLEMENTED` (`Error Code: 4052, Error State: 0.`) to match live Databricks behavior; use `/api/2.1/unity-catalog/tables/{full_name}` for schema discovery.
- **Sync vs. Async REST 200:** `POST /zerobus/v1/tables/{full_name}/insert` returns `200 {}` after committing via `delta-rs`, whereas live Databricks may queue asynchronously after returning `200`.
- **Single-node daemon:** Designed for local developer workflows and CI pipelines, not multi-node HA clustering or cloud Unity Catalog lineage/governance services.

---

## Recording New Databricks Fixtures Safely

See [DATABRICKS_CAPTURE.md](https://github.com/david-engelmann/zerobus-local/blob/main/DATABRICKS_CAPTURE.md) for the short-lived service-principal capture runbook and [SECURITY.md](https://github.com/david-engelmann/zerobus-local/blob/main/SECURITY.md) for everything `zerobus-vcr` strips (`Bearer`/`Basic` auth, JWTs, `dapi`/`dose` tokens, `AKIA`/`ASIA` AWS keys, pre-signed URL query parameters, cloud storage URIs, workspace hostnames, and emails). Validate all fixtures offline before committing:

```bash
cargo run --bin zerobusd -- vcr-replay --fixtures tests/fixtures/live
```

## Part of [localhouse.dev](https://localhouse.dev)

*LocalStack for the Modern Lakehouse* — offline-first Rust tools for testing Databricks, Delta Lake, and Iceberg workloads locally in CI with zero cloud credentials:

- [`pipesql-rs`](https://pipesql.localhouse.dev) ([GitHub](https://github.com/david-engelmann/pipesql-rs)) — Native Rust compiler, dialect validator, formatter, DataFusion runner &amp; live WASM playground for Databricks SQL Pipe Syntax (`|>`).
- [`opensharing-rs`](https://opensharing.localhouse.dev) ([GitHub](https://github.com/david-engelmann/opensharing-rs)) — Native Rust server, async client, and CLI for the Linux Foundation OpenSharing v2 &amp; Delta Sharing protocols.
- [`icegauge`](https://icegauge.localhouse.dev) ([GitHub](https://github.com/david-engelmann/icegauge)) — Multi-engine Apache Iceberg REST conformance suite and token-scrubbing VCR replay proxy.
- [`lakewatch-local`](https://lakewatch.localhouse.dev) ([GitHub](https://github.com/david-engelmann/lakewatch-local)) — Offline Detection-as-Code runtime, parser validator, Sigma compiler, and MITRE ATT&amp;CK/ATLAS analyzer for Databricks Lakewatch.

## CLI Exit Codes

| Code | Meaning |
|---:|---|
| `0` | Command completed successfully |
| `1` | Runtime, configuration, server, or storage error |
| `2` | Invalid CLI syntax or missing required arguments |
| `3` | VCR fixture secret-audit or `--strict-diff` conformance failure |

## License

Licensed under [MIT](https://github.com/david-engelmann/zerobus-local/blob/main/LICENSE). Notice for vendored protocol definitions is in [NOTICE](https://github.com/david-engelmann/zerobus-local/blob/main/NOTICE).

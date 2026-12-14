# zerobus-local (`zerobusd`)

`zerobus-local` (`zerobusd`) is a self-hostable local ingest daemon wire-compatible with **Databricks Zerobus Ingest** (`v3.3.0`) that lands real ACID Delta Lake tables via `delta-rs` on your laptop or in offline CI. It is built for data and platform engineers developing and testing official Databricks Zerobus producers locally—receiving the same acknowledgments, error codes, and OAuth/Unity Catalog RBAC rejections without cloud accounts or cloud spend.

> Not affiliated with or endorsed by Databricks.

## Install & Quickstart

### Prerequisites
- Rust `1.95.0+` (`rustfmt`, `clippy`)
- `protobuf-compiler` (`protoc`)
- `cmake` and a C/C++ compiler (for `rdkafka` integration tests)

### Build from source

```bash
cargo build --bin zerobusd
```

### Quickstart (Official Databricks Zerobus SDK -> Local Delta Lake)

In terminal 1, start `zerobusd` (binds to `127.0.0.1` by default, serves embedded Web Console UI at `http://127.0.0.1:8080/`):

```bash
cargo run -p zerobusd -- serve --config examples/zerobus.toml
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

Alternatively, test direct REST + OAuth 2.0 ingestion with `curl`:

```bash
TOKEN=$(cargo run -q -p zerobusd -- token mint --config examples/zerobus.toml --client-id sp-agent-ingest --raw)
curl -sf http://127.0.0.1:8080/zerobus/v1/tables/main.telemetry.events/insert \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"event_id":"curl-1","agent_id":"cli","tool_name":"curl","latency_ms":5,"verdict":"PASS","event_time":1796904000000000}'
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
| **Zerobus gRPC** | Core | `127.0.0.1:50051` | Official `zerobus_service.proto` (`v3.3.0`, `proto2`): `EphemeralStream` (JSON & Protobuf) and unary `InsertRecords`, durable offset acks, typed `SchemaValidationCause`. |
| **OAuth 2.0 `/oidc/v1/token`** | Core | `127.0.0.1:8080` | `client_credentials` + `authorization_details` scoping; matches live Databricks `error_id`, `request_id`, and cross-table scope denials. |
| **REST & UC Metadata** | Core | `127.0.0.1:8080` | `GET /api/2.1/unity-catalog/tables/{full_name}` (with `workspace_access` entitlement simulation) and `POST /zerobus/v1/tables/{full_name}/insert`. |
| **Arrow Flight** | Core | `127.0.0.1:50051` | `DoPut` batches with `offset_id` `PutResult` metadata; `GetSchema` returns exact Databricks `UNIMPLEMENTED` (`Error Code: 4052, Error State: 0.`). |
| **OTLP Traces** | Core + Extension | `127.0.0.1:4317` / `:8080` | Matches Databricks `/v1/traces` `application/x-protobuf` 403 denials on scoped tokens; additionally commits OTLP spans locally to Delta (`otlp_traces = true`). |
| **Kafka Producer** | **Local extension** | `127.0.0.1:9092` | *No Databricks counterpart.* Write-only Kafka wire protocol (`SASL/OAUTHBEARER` & `SASL/PLAIN`, `RecordBatch v2` + legacy `MessageSet v0/v1`, tested with `rdkafka`). |
| **MQTT v5.0** | **Local extension** | `127.0.0.1:1883` | *No Databricks counterpart.* `CONNECT`/`CONNACK` + QoS 0/1 `PUBLISH`/`PUBACK` routing `catalog/schema/table` to Delta (tested with `rumqttc` v5). |
| **Web Console & Observability** | **Local extension** | `127.0.0.1:8080` | Embedded UI at `/` and `/ui`, `/healthz`, `/readyz`, Prometheus `/metrics`. |
| **CLI Utilities (`codegen`, `tls`, `fault`, `vcr-*`)** | **Local extension** | CLI | Offline `.proto`/`.rs`/`.descriptor.pb` generation, self-signed TLS/mTLS bundles, chaos fault injection, and VCR conformance testing. |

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

## Known Limitations

- **`PersistentStream` / `RetireStream`:** Not implemented in `0.1.0` (returns `UNIMPLEMENTED`); use `EphemeralStream` or unary `InsertRecords`.
- **`AVRO` RecordType:** Rejected as `INVALID_ARGUMENT`; Protobuf and JSON are supported.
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

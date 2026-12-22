# Databricks Zerobus Compatibility Matrix

This document measures `zerobus-local` (`zerobusd`) `0.2.1` against live Databricks Zerobus Ingest behavior captured in [`tests/fixtures/live/`](tests/fixtures/live) and tested with both the official Rust [`databricks-zerobus-ingest-sdk`](https://crates.io/crates/databricks-zerobus-ingest-sdk) (`v3.3.0`) and Python `databricks-zerobus-ingest-sdk` (`v1.12.0`).

## Measured Conformance Summary

- **Live Databricks workspace tested:** Serverless trial workspace (`aws us-west-2`) + official Zerobus endpoint (`databricks-zerobus-ingest-sdk v3.3.0`) on `2026-12-13`.
- **Audited cassettes:** `6` files (`01_oauth_token.json` – `06_rest_insert.json`), `16` interactions, **0 strict diffs** under `zerobusd vcr-replay --strict-diff`.
- **Official SDK E2E verification:** Switching only `.endpoint(...)`, `.unity_catalog_url(...)`, and credentials runs JSON/Proto/Avro `EphemeralStream`, resumable `PersistentStream` + `RetireStream`, and unary `InsertRecords` against `zerobusd`, landing ACID Delta rows readable via `delta-rs` and DuckDB (`delta_scan`).

### Scope & Fidelity Legend

- **Wire-Verified:** Confirmed against scrubbed live Databricks cassettes (`vcr-replay --strict-diff`) or official SDK descriptors.
- **Local / Simulated:** Faithful local behavior where cloud internals differ or require cloud control planes (e.g., synchronous REST `200` ACID commit vs. async cloud queuing, local JWT signing, deterministic chaos fault injection, and the browser demo sandbox).
- **Local Extension:** Capabilities added strictly for local/CI DX with no Databricks Zerobus counterpart (Kafka `:9092`, MQTT v5 `:1883`, local OTLP-to-Delta writes, Web Console, CLI utilities).
- **Out of Scope:** Complex nested types (`v0.3.0`), multi-node HA clustering, cloud Unity Catalog governance/lineage.

## Feature & Protocol Matrix

| Surface / Feature | Status | Cause / Notes |
|---|---|---|
| **OAuth 2.0 `/oidc/v1/token`** | **Exact match** | `client_credentials`, `authorization_details` scoping, JWT claims shape, 401 `error_id` (`invalid_client`), and 401/403 `request_id` (`invalid_authorization_details`) match live Databricks. |
| **gRPC `Zerobus.EphemeralStream`** | **Match** | Uses official `zerobus_service.proto` (`v3.3.0`, `syntax = "proto2"`). Supports Proto, JSON, & Avro records, batching, acks, durable offsets, `CloseStreamSignal`, and graceful close without bidi handshake deadlock. |
| **gRPC `Zerobus.InsertRecords`** | **Match** | Unary record/batch ingestion (`Proto`, `Json`) with immediate Delta ACID commit & typed errors. |
| **gRPC `Zerobus.PersistentStream` / `RetireStream`** | **Supported** | Create & resume durable streams (`CreatePersistentStreamRequest`, `ResumeIngestStreamRequest`), exact offset deduplication (`offset_id <= last_committed_offset`) surviving `SIGKILL`, `CloseStreamSignal`, and idempotent `RetireStream`. |
| **Avro record payload (`RecordType.AVRO`)** | **Supported** | Validates `avro_schema_json` against target Delta table schema and decodes raw Avro binary datums via `apache-avro` on both `EphemeralStream` and `PersistentStream`. |
| **Schema Validation (`SchemaValidationCause`)** | **Match** | Enforces unknown fields (`FIELD_NOT_IN_TABLE`), missing required columns (`MISSING_REQUIRED_COLUMN`), null constraint violations, and type incompatibilities (`TYPE_INCOMPATIBLE`). |
| **UC RBAC & Token Table Scoping** | **Match** | Enforces `USE_CATALOG`, `USE_SCHEMA`, `MODIFY`, `SELECT` (exact and wildcard grants) plus `authorization_details` cross-table rejection (`Error Code: 4, Error State: 0`). |
| **REST Unity Catalog Tables API** | **Match + Dynamic Extension** | `GET /api/2.1/unity-catalog/tables/{full_name}` (including `workspace_access` entitlement simulation), plus dynamic `POST /api/2.1/unity-catalog/tables` and `DELETE /api/2.1/unity-catalog/tables/{full_name}`. |
| **REST `POST /zerobus/v1/tables/{full_name}/insert`** | **Match** | Returns `{}` (HTTP 200) after ACID Delta commit and `INVALID_PARAMETER_VALUE` (`Error Code: 4044`) (HTTP 400) on schema mismatch. *(Note: live Databricks REST 200 can reflect asynchronous server-side ingestion queuing, whereas `zerobusd` commits synchronously via `delta-rs` before returning 200.)* |
| **Arrow Flight `DoPut`** | **Match** | Ingests Arrow IPC batches and emits `PutResult` `app_metadata` JSON with `offset_id` (requires `offset_id` in `PutResult`, matching live Error Code `8004` observation). |
| **Arrow Flight `GetSchema`** | **Match (`UNIMPLEMENTED`)** | **Databricks limitation:** Live Databricks returns `UNIMPLEMENTED "get_schema not implemented. Error Code: 4052, Error State: 0."`. `zerobusd` reproduces this exact status and message. Use UC REST metadata instead. |
| **OTLP `/v1/traces` (`application/x-protobuf`)** | **Match + Local Extension** | Matches live Databricks HTTP 403 protobuf error format (`Error Code: 4`) when table-scoped JWT lacks the OTLP table; additionally supports local OTLP HTTP/gRPC ingestion directly into a Delta trace table (`otlp_traces = true`). |
| **Delta Lake ACID Output** | **Local implementation (`delta-rs`)** | Commits real Parquet + `_delta_log` transactions readable by `delta-rs` and DuckDB `delta_scan`, on local filesystem or S3/MinIO object store. Cloud Unity Catalog governance/lineage/vacuum jobs are **out of scope**. |
| **Kafka Write-Only Producer (`:9092`)** | **Local extension** | **No Databricks counterpart.** Accepts `rdkafka`/Kafka `Produce` (`RecordBatch v2` + legacy `MessageSet v0/v1`) with `SASL/OAUTHBEARER` or `SASL/PLAIN` JWTs. Topic names map to `catalog.schema.table`. |
| **MQTT v5.0 Publisher (`:1883`)** | **Local extension** | **No Databricks counterpart.** Accepts MQTT v5 `CONNECT` (JWT password/username) + QoS 0/1 `PUBLISH` (`catalog/schema/table` -> `catalog.schema.table`). |
| **CLI Tooling (`codegen`, `tls`, `fault`, `vcr-*`)** | **Local extension** | Offline schema codegen (`.proto`, `.rs`, `.descriptor.pb`), self-signed TLS/mTLS generator, fault injection, and secret-scrubbing VCR recorder/replayer. |

## Remaining Known Differences

All 5 earlier offline replay diffs observed prior to `0.1.0` alignment have been resolved (`0` diffs remaining under `vcr-replay --strict-diff`):
1. OAuth replay fixture-credential support (`--client-secret`, `--readonly-client-secret`) without relaxing real runtime authentication.
2. OAuth `401` JSON body includes Databricks `error_id`.
3. OAuth `401`/`403` `invalid_authorization_details` body includes Databricks `request_id`.
4. UC metadata REST endpoint models missing `workspace-access` entitlement (`workspace_access = false` -> `403`), while entitled principals get full `200` UC table JSON.
5. OTLP `/v1/traces` honors `application/x-protobuf` error encoding and token `authorization_details` table scoping (`403`).

**Planned for Future Releases (see [ROADMAP.md](ROADMAP.md)):**
- **Complex Nested Column Types:** Scalar types (`STRING`, `INT`, `BIGINT`, `FLOAT`, `DOUBLE`, `BOOLEAN`, `TIMESTAMP`, `DATE`, `BINARY`, `JSON`) are supported; nested `ARRAY`/`MAP`/`STRUCT`/`DECIMAL` are targeted for `v0.3.0`.
- **Edge Relay & Iceberg CLI Integration:** `FileEdgeRelay` and `IcebergTableSink` traits are implemented in `zerobus-sink`; CLI `--relay-upstream` and Iceberg catalog wiring are targeted for `v0.3.0`.
- **Cloud UC Governance:** No remote Delta Sharing server, UC lineage service, or multi-node coordinator HA (`zerobusd` targets single-node local/CI development).

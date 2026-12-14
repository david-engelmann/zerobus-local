# zerobus-local (`zerobusd`) Product Roadmap

This roadmap tracks how `zerobus-local` (`zerobusd`) evolves from core wire compatibility (`v0.1.0`) into full multi-protocol, multi-language local infrastructure for Databricks Zerobus Ingest and Delta Lake development.

> Not affiliated with or endorsed by Databricks.

---

## `v0.1.0` — Core Wire Compatibility & Live Conformance (Shipped)

- [x] Official `databricks/zerobus-sdk` `v3.3.0` (`syntax = "proto2"`) gRPC wire contracts (`EphemeralStream` JSON & Protobuf, unary `InsertRecords`, durable offset acks, typed `SchemaValidationCause`)
- [x] Local OAuth 2.0 (`/oidc/v1/token`) with `authorization_details` scoping and Unity Catalog RBAC (`USE_CATALOG`, `USE_SCHEMA`, `MODIFY`, `SELECT`)
- [x] REST `/zerobus/v1/tables/{full_name}/insert` & Unity Catalog metadata (`GET /api/2.1/unity-catalog/tables/{full_name}`)
- [x] Arrow Flight `DoPut` with `offset_id` `PutResult` metadata & exact `GetSchema` `UNIMPLEMENTED` (`Error Code: 4052, Error State: 0.`)
- [x] OTLP `/v1/traces` (HTTP & gRPC) into Unified Delta Trace tables + protocol-accurate scoped token error responses
- [x] Real ACID Delta Lake commits (`delta-rs` + `object_store`) on local disk or S3/SeaweedFS, verified with DuckDB `delta_scan`
- [x] Local protocol extensions: Kafka write-only producer (`:9092`, `SASL/OAUTHBEARER` + `SASL/PLAIN`, tested with `rdkafka`) and MQTT v5 (`:1883`, tested with `rumqttc`)
- [x] Token-scrubbing VCR recorder, leak auditor, and `0`-diff strict conformance suite against live Databricks cassettes
- [x] Embedded Web Console UI (`/`), Prometheus `/metrics`, `/healthz`, `/readyz`, Docker Compose, crates.io (`0.1.0`) + GitHub Releases + OIDC Trusted Publishing

---

## `v0.2.0` — Complete Protocol Parity, Dynamic Operations & Zero-Friction DX (Complete)

- [x] **Complete Zerobus v3.3.0 RPC & Payload Parity**
  - [x] Durable `PersistentStream` (create & resume with persisted watermarks and exact offset idempotency across restarts/`SIGKILL`)
  - [x] Idempotent `RetireStream` RPC + resume rejection on retired streams (`FAILED_PRECONDITION`)
  - [x] Real Apache Avro (`RecordType::AVRO`) binary datum streaming & schema validation on `EphemeralStream` and `PersistentStream`
  - [x] Server-initiated `CloseStreamSignal` on graceful shutdown and fault injection (`close-stream:<N>ms`)
- [x] **Dynamic Control Plane & Live Chaos API**
  - [x] Live Unity Catalog table lifecycle (`POST /api/2.1/unity-catalog/tables`, `DELETE /api/2.1/unity-catalog/tables/{full_name}`, `zerobusd table`)
  - [x] Live runtime fault injection (`GET/POST /api/2.1/zerobus/fault`)
- [x] **Zero-Friction Local & CI DX**
  - [x] Zero-config `zerobusd serve` (sensible localhost dev defaults when no `--config` is passed) + `zerobusd init` scaffolding
  - [x] Delta table maintenance CLI: `zerobusd compact` (ACID Parquet bin-packing) and `zerobusd vacuum`
  - [x] In-process Rust test harness: `zerobus_frontends::ZerobusTestServer`
  - [x] Official Python SDK quickstart (`examples/python_sdk_quickstart.py`) verified live against `zerobusd` + DuckDB
  - [x] Web Console v2: dynamic version badge, Python/Rust/curl snippets, Live Fault Injector, and Create Table panel
- [x] **Distribution & Release Automation**
  - [x] `cargo-binstall` metadata (`[package.metadata.binstall]`)
  - [x] Idempotent crates.io publishing step & `linux/amd64` container image publishing to `ghcr.io` in `release.yml`

---

## `v0.3.0` — Complex Nested Types, Full OTLP & Edge Relay

- [ ] Complex Delta / Unity Catalog types (`DECIMAL(p, s)`, `ARRAY<T>`, `MAP<K, V>`, `STRUCT<...>`) across SQL DDL, Protobuf, Avro, Arrow, and `delta-rs`
- [ ] OTLP `/v1/logs` and `/v1/metrics` ingestion (HTTP + gRPC) into Unified Delta tables
- [ ] CLI & config wiring for `FileEdgeRelay` store-and-forward mode (`--relay-upstream`) and Apache Iceberg REST catalog sink
- [ ] Multi-SDK CI integration matrix (official Rust, Python, Go, and Java Zerobus SDKs)

---

## `v1.0.0` — Stable Local Data Infrastructure

- [ ] SemVer 1.0 API & wire contract stability guarantees across workspace crates
- [ ] Homebrew formula (`brew install zerobusd`) and official Testcontainers modules (Rust, Python, Go)
- [ ] Automated upstream `databricks/zerobus-sdk` `.proto` drift detection workflow
- [ ] Continuous cross-platform throughput & memory benchmark regression suite

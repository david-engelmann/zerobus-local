# Changelog

All notable changes to `zerobus-local` (`zerobusd`) will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.1] - 2026-12-21

### Fixed
- **crates.io Metadata & Documentation Links:** Set `homepage = "https://david-engelmann.github.io/zerobus-local/"` across all 6 workspace crates and updated binary-only `zerobusd`'s `documentation` URL to `https://docs.rs/zerobus-frontends` so crates.io links to working library docs and the live product site with zero Cargo manifest warnings.

### Added
- **Product Landing Page & Interactive Browser Demo (`site/`):** Published a self-contained GitHub Pages site (`https://david-engelmann.github.io/zerobus-local/`) and interactive client-side Console Sandbox (`demo.html`) via `.github/workflows/pages.yml`, allowing visitors to stream simulated JSON/Avro rows, trigger `4044` / `403` errors, inject chaos faults, compact tables, and run simulated DuckDB `delta_scan()` queries with zero setup.
- **High-Resolution Launch Visual Assets (`docs/images/`):** Added custom retina-rendered `hero-banner.png`, animated split-screen `demo-walkthrough.gif`, live framed `console-hero.png` (capturing a seeded 4-table `zerobusd v0.2.1` instance), `architecture.png`, and `benchmarks.png`.
- **Redesigned `README.md`:** Replaced text-heavy layout with a centered hero showcase, cohesive badge strip, animated money-shot GIF, 2-line SDK diff, visual architecture/benchmarks/console previews, and collapsible detail sections (all absolute URLs for seamless rendering on both GitHub and `crates.io`).
- **GHCR OCI Labels & Community Hygiene:** Added `org.opencontainers.image.*` labels (`title`, `description`, `url`, `source`, `licenses`) to `Dockerfile`, `.github/dependabot.yml` (weekly `cargo` and `github-actions`), `.github/ISSUE_TEMPLATE/config.yml`, and enabled GitHub Discussions.
- **CI & Release Reliability:** Decoupled advisory `macos-latest` builds (`continue-on-error: true`, `timeout-minutes: 25`) from blocking Linux gates and `crates.io` / GHCR / GitHub Release publishes, attaching macOS binaries asynchronously via `attach-macos-release` when available.
- **Positioning, CI Integration & Honesty Docs:** Led `README.md` with the "MinIO for Databricks Zerobus Ingest" pitch, added a copy-paste GitHub Actions service-container snippet, explicit Wire-Verified / Simulated / Extension / Out-of-Scope legends in `README.md` and `COMPATIBILITY.md`, and cross-links to sibling Databricks local-testing repos.

## [0.2.0] - 2026-12-14

### Added
- **Durable `PersistentStream` & `RetireStream` RPCs:** Crash-safe persisted stream watermarks (`PersistentStreamStore` in `zerobus-sink`) with exact offset deduplication across disconnects and `SIGKILL` restarts, idempotent `RetireStream`, and `FAILED_PRECONDITION` rejection on retired streams.
- **Apache Avro Streaming (`RecordType::AVRO`):** Real binary datum decoding and writer-schema validation (`apache-avro v0.23`) across both `EphemeralStream` and `PersistentStream`, covered by E2E and `proptest` suites.
- **Graceful Shutdown & Live Chaos API (`CloseStreamSignal` & `/api/2.1/zerobus/fault`):** Emits `CloseStreamSignal` on active gRPC streams during graceful shutdown or `close-stream:<N>ms` fault mode, controllable live via `GET/POST /api/2.1/zerobus/fault`.
- **Dynamic Unity Catalog Table Lifecycle:** Live `POST /api/2.1/unity-catalog/tables` and `DELETE /api/2.1/unity-catalog/tables/{full_name}` endpoints plus `zerobusd table {list, create, drop}` CLI subcommands.
- **Zero-Config & Delta Maintenance CLI:** Zero-config `zerobusd serve` (`ZerobusConfig::default_local_dev()`), `zerobusd init` scaffolding, `zerobusd compact` (atomic Parquet bin-packing), and `zerobusd vacuum`.
- **Embeddable Rust Test Harness:** `zerobus_frontends::ZerobusTestServer` and `ZerobusTestServerBuilder` for isolated in-process integration tests on ephemeral `127.0.0.1:0` ports.
- **Official Python SDK Quickstart:** Added `examples/python_sdk_quickstart.py`, verified end-to-end against `zerobusd` with `databricks-zerobus-ingest-sdk v1.12.0` (`EphemeralStream` + `PersistentStream`) and DuckDB `delta_scan`.
- **Web Console v2:** Dynamic version badge from `/api/2.1/zerobus/status`, Python SDK quickstart tab, Live Fault Injection controls, and inline Create Delta Table form.
- **Distribution & Release Automation:** Added `ROADMAP.md`, `[package.metadata.binstall]`, idempotent per-crate publishing in `release.yml`, and `linux/amd64` container image publishing to `ghcr.io`.

## [0.1.0] - 2026-12-13

### Added
- Official Databricks Zerobus v3.3.0 `syntax = "proto2"` gRPC protocol alignment (`zerobus_service.proto`), unary `InsertRecords`, bidirectional `EphemeralStream`, and `prost-reflect` descriptor-pool round-trip tests.
- End-to-end launch tests and quickstart example using the official `databricks-zerobus-ingest-sdk` (`v3.3`) crate and DuckDB `delta_scan` verification.
- Real ACID Delta Lake storage sink (`delta-rs` + `object_store`) with bounded per-table channels, graceful flush/shutdown, SQL/UC JSON schema validation, typed `SchemaValidationCause` diagnostics, crash durability (`SIGKILL` recovery), and optional S3/MinIO object store support.
- Local OAuth 2.0 client-credentials JWT issuer (`/oidc/v1/token`), Unity Catalog RBAC evaluator (`USE_CATALOG`, `USE_SCHEMA`, `MODIFY`, `SELECT`, plus table-scoped `authorization_details` enforcement), and self-signed TLS/mTLS provisioning (`zerobusd tls init`).
- Multi-protocol frontends:
  - Zerobus gRPC (`EphemeralStream` & `InsertRecords`)
  - Arrow Flight (`DoPut` with `offset_id` `app_metadata`, and Databricks-matching `UNIMPLEMENTED` `GetSchema` Error Code `4052`)
  - REST / Unity Catalog (`GET /api/2.1/unity-catalog/tables/{full_name}`, `POST /zerobus/v1/tables/{full_name}/insert`)
  - OTLP HTTP/gRPC trace ingestion (`/v1/traces` with `application/x-protobuf` error fidelity)
  - Local-only extensions: Kafka write-only producer (`SASL/OAUTHBEARER` & `SASL/PLAIN`, `RecordBatch v2` + legacy `MessageSet v0/v1`) and MQTT v5.0 publisher
- Token-scrubbing HTTP/gRPC VCR recorder (`zerobusd serve --vcr-record`), live capture CLI (`zerobusd vcr-capture`), and offline conformance replayer (`zerobusd vcr-replay --strict-diff`) verified against live Databricks cassettes with 0 diffs.
- `zerobusd codegen` offline `.proto` / `.rs` / `.descriptor.pb` generator, `zerobusd inspect`, `zerobusd token mint`, `Dockerfile` (non-root user + healthcheck), `docker-compose.yml` (localhost-bound with MinIO), and GitHub Actions CI + release workflows.

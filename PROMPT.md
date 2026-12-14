Read `AGENTS.md`, `SPEC.md`, `examples/zerobus.toml`, and all files under `.agent/rules/` before modifying code.

Execute **Milestone 1** for `zerobus-local` (`zerobusd`) completely offline ($0 cloud spend): a MinIO-style, secure, self-hostable Rust ingest daemon wire-compatible with Databricks Zerobus Ingest that commits real ACID Delta tables via `delta-rs`.

### Execution Steps
1. **Inspect upstream wire contracts first:** If internet access is available, inspect `databricks/zerobus-sdk` (Rust SDK v3.3+) to align `crates/zerobus-proto` with its `.proto` definitions, Arrow Flight `MultiplexedArrowStream` framing, OAuth `/oidc/v1/token` flow, and `SchemaValidationCause` error payloads. Log any fields needing live verification in `DATABRICKS_CAPTURE.md`.
2. **Plan & wire dependencies:** Produce an Implementation Plan artifact, add compatible `tonic`, `prost`, `arrow`, `arrow-flight`, `deltalake`, `object_store`, `jsonwebtoken`, and `rustls` versions across the workspace, and confirm `cargo check --workspace` passes cleanly.
3. **Implement `zerobus-auth` & `zerobus-sink`:**
   - TLS/mTLS configuration, real local `/oidc/v1/token` OAuth 2.0 `client_credentials` JWT issuer, and strict per-principal Unity Catalog RBAC (`USE_CATALOG`, `USE_SCHEMA`, `MODIFY`, `SELECT`) loaded from `zerobus.toml`.
   - Batched ACID `delta-rs` sink (local filesystem + `object_store` S3/MinIO/R2 support), strict schema validator returning typed `SchemaValidationCause` errors, and a clean sink trait supporting optional Apache Iceberg and store-and-forward edge relay backends.
4. **Implement `zerobus-frontends` & `zerobusd`:**
   - Wire all protocol frontends into the unified validated ingest pipeline: (1) Zerobus gRPC (JSON + Protobuf), (2) Arrow Flight, (3) REST ingest + Unity Catalog table-metadata lookup (`/api/2.1/unity-catalog/tables/{full_name}`), (4) OTLP gRPC/HTTP landing directly into the Databricks Unified Trace Table Delta schema, (5) Kafka write-only producer wire subset (`ApiVersions`, `Metadata`, `Produce`, `SASL/OAUTHBEARER` mapping `catalog.schema.table` to partition 0), and (6) MQTT v5 publish frontend.
   - Wire CLI commands: `zerobusd serve` (with deterministic `--fault schema-reject`, `--fault drop-stream`, `--fault delay-ack`), `zerobusd codegen` (offline `.proto`, `.rs`, and descriptor generator from SQL DDL/JSON), `zerobusd token mint`, and `zerobusd inspect`.
5. **Implement `zerobus-vcr`:** Token- and hostname-scrubbing HTTP/gRPC cassette recorder and offline conformance harness wired to `tests/fixtures/live/`.
6. **Test & Verify:**
   - End-to-end offline integration tests proving real ACID Delta commits (verified by reading back with `delta-rs`), RBAC denials, `SchemaValidationCause` rejections, fault-injection recovery, and `zerobusd codegen`.
   - Update `README.md` with quickstart commands and protocol matrix.
   - Run `/verify` and `/milestone-1-check`, fix every warning, and deliver a Walkthrough artifact with real test logs.

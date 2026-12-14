# Changelog

All notable changes to `zerobus-local` (`zerobusd`) will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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

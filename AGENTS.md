# AGENTS.md — zerobus-local

`zerobus-local` (`zerobusd`) is a MinIO-style, secure, self-hostable Rust ingest daemon wire-compatible with Databricks Zerobus Ingest landing real ACID Delta tables via `delta-rs`.

## Workspace Layout
- `crates/zerobus-proto`: Wire contracts, gRPC/Protobuf definitions, typed `SchemaValidationCause`, and Arrow Flight framing.
- `crates/zerobus-auth`: TLS/mTLS, local `/oidc/v1/token` OAuth 2.0 JWT issuer, and UC RBAC evaluator.
- `crates/zerobus-sink`: Batched ACID `delta-rs` + `object_store` sink, strict schema validator, and optional Iceberg/relay traits.
- `crates/zerobus-frontends`: gRPC, Arrow Flight, REST/UC metadata, OTLP, Kafka producer, and MQTT v5 frontends.
- `crates/zerobus-vcr`: Token-scrubbing HTTP/gRPC VCR recorder and conformance replayer.
- `crates/zerobusd`: Main daemon CLI, `codegen`, `token`, `inspect`, and fault-injection controller.

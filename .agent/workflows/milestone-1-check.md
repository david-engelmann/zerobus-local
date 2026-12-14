---
description: Audit Milestone 1 readiness before wrapping up zerobus-local
---
Verify every Milestone 1 gate before producing the final Walkthrough artifact:

- [ ] MinIO-style security works end-to-end: TLS/mTLS, local /oidc/v1/token OAuth 2.0 JWT issuer, and per-principal UC RBAC (USE_CATALOG, USE_SCHEMA, MODIFY, SELECT)
- [ ] gRPC (Protobuf + JSON), Arrow Flight, REST + UC table metadata, OTLP (Unified Trace Table schema), Kafka write-only producer, and MQTT v5 frontends land valid ACID Delta tables via delta-rs
- [ ] `zerobusd codegen` generates .proto, .rs, and descriptor files offline from SQL DDL / JSON schemas
- [ ] Fault-injection flags deterministically trigger schema rejections, stream drops, and delayed acks
- [ ] VCR capture/replay harness scrubs bearer tokens, client secrets, and workspace hostnames automatically

Run `/verify` and confirm zero warnings, zero skipped core tests, and zero network calls required for `cargo test --workspace`.

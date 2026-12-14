---
trigger: model_decision
description: Apply when implementing integration tests, fault injection, or live Databricks VCR conformance
---
# Testing, Fault Injection & VCR Rules

- Every frontend (gRPC, Arrow Flight, REST, OTLP, Kafka producer, MQTT v5) must have an integration test writing records into `zerobusd` and reading committed rows back directly via `delta-rs`.
- Test negative paths explicitly: invalid/expired JWT, missing `MODIFY` grant, schema mismatch (`SchemaValidationCause`), and mid-stream fault recovery.
- VCR recording mode must automatically strip `Authorization: Bearer ...`, `client_secret`, and `*.cloud.databricks.com` / `*.azuredatabricks.net` hostnames before writing cassettes.

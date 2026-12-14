---
trigger: model_decision
description: Apply when implementing Zerobus wire protocols, OAuth/RBAC, or Delta/OTLP schemas
---
# Zerobus Ingest Protocol Reference

- **OAuth 2.0 flow:** `POST {workspace_url}/oidc/v1/token` (`grant_type=client_credentials`). Returned JWT carries principal `sub` verified against table ACLs.
- **Required UC permissions per `catalog.schema.table`:** `USE_CATALOG`, `USE_SCHEMA`, `MODIFY`, `SELECT`.
- **Frontends:**
  1. **gRPC (Protobuf proto2, JSON, Avro):** Streaming ingest with durable offsets/acks and typed `SchemaValidationCause` rejections.
  2. **Arrow Flight (`MultiplexedArrowStream`):** Direct Arrow IPC batch ingestion into UC tables.
  3. **REST + UC metadata:** `GET /api/2.1/unity-catalog/tables/{full_name}` supporting `ProtoSchema::from_uc_json()` plus REST batch ingest.
  4. **OTLP (gRPC + HTTP):** Lands spans directly into Databricks Unified Trace Table Delta schema (`trace_id`, `span_id`, `parent_span_id`, `name`, `start_time`, `end_time`, `status`, `attributes`, `events`, `resource`).
  5. **Kafka write-only producer + MQTT v5:** Minimal Kafka binary subset (`ApiVersions`, `Metadata`, `Produce`, `SASL/OAUTHBEARER`, topic `catalog.schema.table` -> partition 0) plus MQTT v5 publish routing.

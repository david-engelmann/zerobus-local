# Live Databricks Capture Plan — zerobus-local

Target spend: **<$0.50** (and strictly <$5 even with generous SQL warehouse exploration; Zerobus Ingest is billed at `0.143 DBU/GB` with **zero idle meter**).

---

## Credit-Saving Guardrails (Read Before Touching the Workspace)
1. **Never start a Classic All-Purpose Cluster.** You do not need any Spark cluster for Zerobus Ingest.
2. **Use a 2X-Small Serverless SQL Warehouse with `Auto Stop = 1 minute`** ONLY for the two 2-second SQL steps (setup & verify/teardown). Let auto-stop turn it off after running [`scripts/databricks-setup.sql`](scripts/databricks-setup.sql) and [`scripts/databricks-verify-and-teardown.sql`](scripts/databricks-verify-and-teardown.sql).
3. **Never write raw captures into tracked folders.** `.gitignore` already excludes `fixtures/live_raw/` and `cassettes/raw/`. `zerobusd vcr-capture` automatically scrubs secrets, PATs, JWTs, AWS keys, pre-signed URLs, storage URIs, emails, and workspace hostnames in memory before writing to disk and audits every file immediately afterward.
4. **One-shot ~10 KB burst:** `zerobusd vcr-capture` sends 1 valid gRPC row, 1 Arrow Flight row probe, 1 REST insert row, 1 OTLP span probe, plus tiny forced-failure probes — total ingested volume is <20 KB (effectively **$0.00** in Zerobus DBUs).

---

## Step-by-Step Live Capture Runbook

### 1. Create Service Principals (Free, $0)
In **Databricks Account / Workspace Admin -> Identity & Access -> Service Principals**:
- Create **`sp-zerobus-capture`** and create a short-lived OAuth secret passed inline via environment variable (`DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET`).
- *(Optional)* Create **`sp-zerobus-readonly`** with a short-lived OAuth secret (`DATABRICKS_RO_CLIENT_ID`, `DATABRICKS_RO_CLIENT_SECRET`) to capture real `invalid_authorization_details` / `PERMISSION_DENIED` responses.
- Delete ephemeral secrets immediately after capture.

### 2. Provision Temporary UC Tables & Grants (~2 seconds SQL)
1. Use a **2X-Small Serverless SQL Warehouse** (`Auto Stop = 1 min`).
2. Run [`scripts/databricks-setup.sql`](scripts/databricks-setup.sql) (replacing `<CATALOG>` with e.g. `workspace`, plus `<INGEST_SP_ID>` and `<READONLY_SP_ID>`).
3. Note your Workspace URL (`https://dbc-xxxx.cloud.databricks.com`), Workspace ID (`?o=<WORKSPACE_ID>`), and Zerobus ingest endpoint (`https://<WORKSPACE_ID>.zerobus.<REGION>.cloud.databricks.com`).

### 3. Run One-Shot `zerobusd vcr-capture` (~5 seconds, <20 KB)
Because service principals created exclusively for Zerobus Ingest often lack `workspace-access` entitlements on `/api/2.1/unity-catalog/tables/*`, pass a workspace-entitled OAuth token via `--uc-token` (or `ZEROBUS_UC_TOKEN`) so `zerobusd vcr-capture` captures BOTH the SP `403` and the entitled `200` UC table metadata response:

```bash
ZEROBUS_UC_TOKEN="<ENTITLED_WORKSPACE_TOKEN>" \
cargo run --bin zerobusd -- vcr-capture \
  --workspace-url "https://<YOUR_WORKSPACE_HOST>" \
  --zerobus-endpoint "https://<WORKSPACE_ID>.zerobus.<REGION>.cloud.databricks.com" \
  --rest-endpoint "https://<YOUR_WORKSPACE_HOST>" \
  --client-id "$DATABRICKS_CLIENT_ID" \
  --client-secret "$DATABRICKS_CLIENT_SECRET" \
  --readonly-client-id "$DATABRICKS_RO_CLIENT_ID" \
  --readonly-client-secret "$DATABRICKS_RO_CLIENT_SECRET" \
  --workspace-id "<WORKSPACE_ID>" \
  --table "<CATALOG>.zerobus_vcr_capture.events" \
  --otlp-table "<CATALOG>.zerobus_vcr_capture.otel_traces" \
  --out tests/fixtures/live
```

This writes 6 scrubbed, audited cassettes under `tests/fixtures/live/`:
1. `01_oauth_token.json` — `POST /oidc/v1/token` (Zerobus-scoped & workspace-scoped `200`, scrubbed `jwt_claims_shape`, bad-secret `401` with `error_id`, readonly `401`/`403` `invalid_authorization_details` with `request_id`).
2. `02_uc_table_metadata.json` — `GET /api/2.1/unity-catalog/tables/{table}` (SP `403` without `workspace-access` + entitled `200` with `columns[].type_json` & `ProtoSchema::from_uc_json`).
3. `03_grpc_ephemeral_stream.json` — `Zerobus/EphemeralStream` valid 1-row ack (`durability_ack_up_to_offset`), `FieldNotInTable` (`Error Code: 4044`), `MissingRequiredColumn` (`Error Code: 4045`), `TypeIncompatible` (`Error Code: 4044`), and `UNAUTHENTICATED` (`Malformed token`).
4. `04_arrow_flight.json` — `GetSchema` (`UNIMPLEMENTED`, `Error Code: 4052, Error State: 0.`) + `DoPut` (`Empty app_metadata in FlightData - client must provide offset_id. Error Code: 8004, Error State: 0.`).
5. `05_otlp_traces.json` — `POST /v1/traces` (`application/x-protobuf` on the Zerobus endpoint, returning HTTP `403` protobuf `Status` `Error Code: 4` when the JWT lacks table scope for `otel_traces`).
6. `06_rest_insert.json` — `POST /zerobus/v1/tables/{table}/insert` (`200 {}` on valid record array, `400 INVALID_PARAMETER_VALUE` `Error Code: 4044` on unknown column).

### 4. Verify & Teardown (~2 seconds SQL)
Run [`scripts/databricks-verify-and-teardown.sql`](scripts/databricks-verify-and-teardown.sql) in the SQL Warehouse to confirm committed rows landed and immediately drop the temporary tables and schema, then delete any service principal secrets created for capture.

### 5. Offline Conformance Diff Against `zerobusd` ($0)
Once captured, run offline conformance tests with zero cloud calls:

```bash
# Audit-only check on committed cassettes
cargo run --bin zerobusd -- vcr-replay --fixtures tests/fixtures/live

# Full strict-diff replay against local zerobusd (exit code 3 on any diff or leak)
cargo test -p zerobus-frontends --test vcr_conformance
```

---

## Verified Live Protocol Findings (2026-12-13 Capture)
1. **`databricks.zerobus.Zerobus/EphemeralStream` `.proto` (`v3.3.0`, `syntax = "proto2"`):** Official schema (`CreateIngestStreamRequest`, `IngestRecordRequest`, `IngestRecordBatchRequest`, `IngestRecordResponse`, `CloseStreamSignal`, unary `InsertRecords`) is vendored in `crates/zerobus-proto/proto/zerobus_service.proto` (see `COMPATIBILITY.md`).
2. **`SchemaValidationCause` error mapping:** Confirmed `Error Code: 4044` (`FieldNotInTable`, `TypeIncompatible`, REST `INVALID_PARAMETER_VALUE`) and `Error Code: 4045` (`MissingRequiredColumn`).
3. **Arrow Flight behavior:** Live `GetSchema` returns `UNIMPLEMENTED "get_schema not implemented. Error Code: 4052, Error State: 0."`; `DoPut` requires `offset_id` in `app_metadata` (`Error Code: 8004, Error State: 0.`).
4. **OAuth `/oidc/v1/token`:** Confirmed `authorization_details` scoping array, `error_id` on `401 invalid_client`, and `request_id` on `invalid_authorization_details`.
5. **OTLP endpoint routing:** Databricks serves `/v1/traces` (`application/x-protobuf`) on the Zerobus ingest host rather than the workspace host, returning protobuf-encoded `403` (`Error Code: 4`) if the token lacks table scope.

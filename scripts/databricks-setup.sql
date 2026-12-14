-- Minimal-cost Databricks Unity Catalog setup for Milestone 2 VCR capture.
-- Run ONCE in a 2X-Small Serverless SQL Warehouse (Auto Stop = 1 min), then STOP the warehouse
-- before running `zerobusd vcr-capture`.
--
-- Replace:
--   <CATALOG>        e.g. main (or your workspace default catalog)
--   <INGEST_SP_ID>   Service Principal application UUID for ingest
--   <READONLY_SP_ID> Optional second Service Principal UUID (no MODIFY grant)

CREATE SCHEMA IF NOT EXISTS <CATALOG>.zerobus_vcr_capture;

CREATE TABLE IF NOT EXISTS <CATALOG>.zerobus_vcr_capture.events (
    event_id STRING NOT NULL,
    agent_id STRING NOT NULL,
    tool_name STRING,
    latency_ms BIGINT NOT NULL,
    verdict STRING NOT NULL,
    event_time TIMESTAMP NOT NULL
) USING DELTA;

-- Databricks Unified Trace Table schema for OTLP /v1/traces capture
CREATE TABLE IF NOT EXISTS <CATALOG>.zerobus_vcr_capture.otel_traces (
    trace_id STRING NOT NULL,
    span_id STRING NOT NULL,
    parent_span_id STRING,
    name STRING NOT NULL,
    start_time TIMESTAMP NOT NULL,
    end_time TIMESTAMP NOT NULL,
    status STRING NOT NULL,
    attributes STRING NOT NULL,
    events STRING NOT NULL,
    resource STRING NOT NULL
) USING DELTA;

-- Minimum privileges for ingest SP
GRANT USE CATALOG ON CATALOG <CATALOG> TO `<INGEST_SP_ID>`;
GRANT USE SCHEMA ON SCHEMA <CATALOG>.zerobus_vcr_capture TO `<INGEST_SP_ID>`;
GRANT SELECT, MODIFY ON TABLE <CATALOG>.zerobus_vcr_capture.events TO `<INGEST_SP_ID>`;
GRANT SELECT, MODIFY ON TABLE <CATALOG>.zerobus_vcr_capture.otel_traces TO `<INGEST_SP_ID>`;

-- Optional read-only SP (intentionally lacks MODIFY for forced PERMISSION_DENIED capture)
GRANT USE CATALOG ON CATALOG <CATALOG> TO `<READONLY_SP_ID>`;
GRANT USE SCHEMA ON SCHEMA <CATALOG>.zerobus_vcr_capture TO `<READONLY_SP_ID>`;
GRANT SELECT ON TABLE <CATALOG>.zerobus_vcr_capture.events TO `<READONLY_SP_ID>`;

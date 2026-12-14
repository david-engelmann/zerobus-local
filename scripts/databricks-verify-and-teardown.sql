-- Run AFTER `zerobusd vcr-capture` completes (takes ~2s on a 2X-Small Serverless SQL Warehouse).
-- Verifies rows actually landed in Delta, then drops the temporary tables/schema so storage cost = $0.

SELECT COUNT(*) AS event_rows FROM <CATALOG>.zerobus_vcr_capture.events;
SELECT COUNT(*) AS trace_rows FROM <CATALOG>.zerobus_vcr_capture.otel_traces;

-- Optional: inspect the committed rows before teardown
SELECT * FROM <CATALOG>.zerobus_vcr_capture.events LIMIT 10;
SELECT * FROM <CATALOG>.zerobus_vcr_capture.otel_traces LIMIT 10;

-- Teardown temporary capture tables & schema (zero ongoing storage/metadata clutter)
DROP TABLE IF EXISTS <CATALOG>.zerobus_vcr_capture.events;
DROP TABLE IF EXISTS <CATALOG>.zerobus_vcr_capture.otel_traces;
DROP SCHEMA IF EXISTS <CATALOG>.zerobus_vcr_capture CASCADE;

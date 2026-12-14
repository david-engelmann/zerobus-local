CREATE TABLE main.telemetry.events (
    event_id STRING NOT NULL,
    agent_id STRING NOT NULL,
    tool_name STRING,
    latency_ms BIGINT NOT NULL,
    verdict STRING NOT NULL,
    event_time TIMESTAMP NOT NULL
) USING DELTA;

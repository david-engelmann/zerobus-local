#!/usr/bin/env python3
"""Official Databricks Zerobus Python SDK quickstart targeting local zerobusd."""

import json
import os
import time
from zerobus.sdk.shared import RecordType, StreamConfigurationOptions, TableProperties
from zerobus.sdk.sync import ZerobusSdk

ENDPOINT = os.environ.get("ZEROBUS_ENDPOINT", "http://127.0.0.1:50051")
UC_URL = os.environ.get("ZEROBUS_UC_URL", "http://127.0.0.1:8080")
CLIENT_ID = os.environ.get("ZEROBUS_CLIENT_ID", "sp-agent-ingest")
CLIENT_SECRET = os.environ.get("ZEROBUS_CLIENT_SECRET", "local-dev-secret")
TABLE = os.environ.get("ZEROBUS_TABLE", "main.telemetry.events")


def main() -> None:
    sdk = ZerobusSdk(host=ENDPOINT, unity_catalog_url=UC_URL)

    # 1. EphemeralStream (JSON)
    props = TableProperties(TABLE)
    opts = StreamConfigurationOptions(record_type=RecordType.JSON)
    stream = sdk.create_stream(
        client_id=CLIENT_ID,
        client_secret=CLIENT_SECRET,
        table_properties=props,
        options=opts,
    )
    event = {
        "event_id": "python-sdk-quickstart-1",
        "agent_id": "python-quickstart-agent",
        "tool_name": "official_python_sdk",
        "latency_ms": 14,
        "verdict": "PASS",
        "event_time": int(time.time() * 1_000_000),
    }
    offset = stream.ingest_record_offset(json.dumps(event))
    stream.flush()
    stream.close()
    print(f"Python SDK EphemeralStream ingested offset={offset} -> {TABLE}")

    # 2. PersistentStream (JSON) + RetireStream
    pstream = (
        sdk.persistent_stream_builder()
        .table(TABLE)
        .oauth(CLIENT_ID, CLIENT_SECRET)
        .json()
        .build()
    )
    poff = pstream.ingest_record_offset(
        json.dumps({
            "event_id": "python-persistent-1",
            "agent_id": "python-quickstart-agent",
            "tool_name": "persistent_stream",
            "latency_ms": 9,
            "verdict": "PASS",
            "event_time": int(time.time() * 1_000_000),
        })
    )
    pstream.flush()
    sid = pstream.stream_id
    pstream.close()

    resumed = (
        sdk.persistent_stream_builder()
        .table(TABLE)
        .oauth(CLIENT_ID, CLIENT_SECRET)
        .json()
        .resume(sid)
    )
    print(
        f"Python SDK PersistentStream ingested offset={poff} stream_id={sid} "
        f"(resumed watermark={resumed.resume_watermark})"
    )
    resumed.close()


if __name__ == "__main__":
    main()

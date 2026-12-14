# Technical Specification — zerobus-local (zerobusd)

## CLI Contract (`zerobusd`)

- `zerobusd serve --config examples/zerobus.toml [--fault schema-reject|drop-stream|delay-ack:250ms] [--vcr-record ./recorded.json]`
- `zerobusd codegen --ddl examples/schema.sql --table main.telemetry.events --out ./generated/`
- `zerobusd token mint --config examples/zerobus.toml --client-id sp-agent-ingest [--raw]`
- `zerobusd tls init --out ./certs [--hosts localhost,127.0.0.1] [--mtls]`
- `zerobusd inspect --config examples/zerobus.toml --table main.telemetry.events --limit 10 [--meta]`
- `zerobusd vcr-replay --fixtures tests/fixtures/live/ [--endpoint http://127.0.0.1:8080] [--bearer-token <jwt>] [--uc-bearer-token <jwt>] [--client-secret <sec>] [--readonly-client-secret <sec>] [--strict-diff]`
- `zerobusd vcr-capture --workspace-url <url> [--zerobus-endpoint <url>] [--otlp-endpoint <url>] [--rest-endpoint <url>] --client-id <id> --client-secret <sec> [--readonly-client-id <id>] [--readonly-client-secret <sec>] [--workspace-id <id>] [--uc-token <jwt>] --table <cat.sch.tbl> [--otlp-table <cat.sch.tbl>] --out tests/fixtures/live`

## Exit Codes

- `0` — Command completed successfully
- `1` — Runtime, configuration, server, or storage error
- `2` — Invalid CLI syntax or missing required arguments (`clap`)
- `3` — VCR fixture secret-audit or `--strict-diff` conformance failure

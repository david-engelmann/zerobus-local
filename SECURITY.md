# Security Policy

## Reporting a Vulnerability

If you discover a security issue in `zerobus-local` (`zerobusd`), especially in authentication, Unity Catalog RBAC enforcement, TLS/mTLS verification, or VCR secret scrubbing, **do not open a public GitHub issue with exploit details or secret material**.

Instead, open a GitHub Security Advisory (Private Vulnerability Reporting) in the repository or contact the maintainers directly with:
- A minimal reproduction case or input payload
- Affected crate(s) and version (`0.1.0` or commit SHA)
- Observed vs. expected behavior

We aim to acknowledge reports within 72 hours and coordinate a fix before public disclosure.

## Security-by-Default Posture

- `zerobusd` binds all network listeners to `127.0.0.1` by default in `examples/zerobus.toml` and `examples/zerobus-tls.toml` (`docker-compose.yml` likewise publishes host ports only on `127.0.0.1`).
- Authentication and Unity Catalog RBAC (`require_auth = true`) are enforced **before** records enter the `zerobus-sink` write pipeline across gRPC, Arrow Flight, REST/UC, OTLP, Kafka (`SASL/OAUTHBEARER` & `SASL/PLAIN`), and MQTT v5.
- Table-scoped JWT `authorization_details` are validated when present, returning HTTP 403 / gRPC `PERMISSION_DENIED` on cross-table reuse.
- `Dockerfile` builds and runs `zerobusd` as a non-root user (`zerobus`, UID `10001`).
- Never use example dev signing keys or secrets (`dev-only-local-signing-secret-change-me`, `local-dev-secret`) in shared or non-localhost deployments.

## VCR Secret Scrubber & Leak Guardrails

`zerobus-vcr` automatically scrubs sensitive material when recording fixtures or running `zerobusd vcr-capture`, and `VcrReplayer::load_and_audit()` refuses to pass any cassette containing unredacted secrets.

### Removed / Redacted Patterns (`scrub_secrets` & `scrub_json`)
- **Authorization schemes:** `Bearer ...` and `Basic ...` headers/tokens -> `[REDACTED]`
- **JSON keys (`SENSITIVE_JSON_KEYS`):** `client_secret`, `access_token`, `refresh_token`, `authorization`, `storage_location`, `owner`, `created_by`, `updated_by`, `metastore_id`, `workspace_id`, `securable_id`, `x-databricks-org-id`, `set-cookie`, `pctx`, `private_metadata`, `idm`, `aws_access_key_id`, `aws_secret_access_key`, `aws_session_token`, `x-amz-signature`, `x-amz-credential`, `x-amz-security-token`, `signature`, `sig`, `password`, `token`, `secret` (preserving only JWT claim key-shape metadata on `access_token` where safe)
- **URL query parameters (`QUERY_SECRET_KEYS`):** `client_secret`, `access_token`, `X-Amz-Signature`, `X-Amz-Credential`, `X-Amz-Security-Token`, `AWSAccessKeyId`, `Signature`, `sig`, `se`, `sp`, `sv`
- **JWTs:** Bare three-segment JWT strings (`header.payload.sig`) -> `[REDACTED_JWT]`
- **Databricks tokens:** `dapi...` and `dose...` prefixed tokens -> `[REDACTED_DATABRICKS_TOKEN]`
- **AWS access keys:** `AKIA...` and `ASIA...` identifiers -> `[REDACTED_AWS_KEY]`
- **Workspace hosts:** `*.cloud.databricks.com`, `*.azuredatabricks.net`, `*.gcp.databricks.com` -> `[REDACTED_WORKSPACE]`
- **Cloud storage URIs:** `s3://`, `abfss://`, `gs://` -> `[REDACTED_STORAGE_URI]`
- **Email addresses:** user@domain identifiers -> `[REDACTED_EMAIL]`

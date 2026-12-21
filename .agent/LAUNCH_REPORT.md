# `zerobus-local` (`zerobusd`) 0.1.0 Launch-Readiness Report

- **Repository:** `zerobus-local` (`zerobusd`)
- **Date:** 2026-12-13
- **Workspace / Environment:** macOS (Apple M3 Max, 16 logical CPU cores, 128 GiB RAM = `137438953472` bytes), `rustc 1.100.0` via rustup (`$HOME/.cargo/bin`), `cargo-deny 0.19.9`, `cargo-audit 0.22.2`, `actionlint 1.7.12`, Docker + `chrislusf/seaweedfs`, `uv` + `duckdb 2.0.1` (`delta` extension), `databricks` CLI v1.31.0.

---

## 1. Baseline vs. Final State

| Check | Command | Baseline Result | Final Result |
| :--- | :--- | :--- | :--- |
| Format | `cargo fmt --all -- --check` | PASS | **PASS** (exit 0) |
| Clippy | `cargo clippy --workspace --all-targets -- -D warnings` | PASS | **PASS** (exit 0) |
| Docs | `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps` | PASS | **PASS** (exit 0, zero warnings) |
| Workspace Tests | `cargo test --workspace` | 23 passed / 1 failed (`e2e_ingest`) | **PASS** (all unit, E2E, official SDK, extensions, proptest, crash durability, backpressure, CLI, and strict VCR conformance tests passing) |
| Live VCR Conformance | `zerobusd vcr-replay --strict-diff` | 5 diffs + 4 capture bugs | **PASS (0 diffs)** across 6 audited live cassettes / 16 interactions |
| Supply Chain | `cargo deny check` / `cargo audit` | Not configured | **PASS** (`deny.toml` configured; 0 unignored advisories) |
| Crate Packaging | `cargo package --workspace --allow-dirty` | Incomplete metadata | **PASS** (all 6 crates packaged & verified cleanly) |
| Docker Compose | `docker compose up --build` | Stale `minio/minio` + missing `libprotobuf-dev` | **PASS** (non-root `zerobusd` + `chrislusf/seaweedfs`, healthy + S3 HTTP 200 ingest) |
| Fresh-Clone Check | Clean `/tmp/zerobus-fresh-clone` README quickstart + `/verify` | Not run | **PASS** (`FRESH_CLONE_ALL_PASSED`) |

---

## 2. Ordered Launch Task Checklist

1. **[done]** Harden VCR secret scrubber (`pctx`, `private_metadata`, `idm`, AWS/R2 keys, pre-signed URLs, UTF-8 char boundaries) + planted-secret & property tests.
2. **[done]** Align `crates/zerobus-proto` byte-for-byte with official `databricks/zerobus-sdk` (`databricks-zerobus-ingest-sdk v3.3.0`, Apache-2.0) + `NOTICE` + `prost-reflect` descriptor-pool round-trip test + server gRPC (`InsertRecords`, bidi handshake fix), Flight (`Error Code: 4052`), OAuth (`error_id`/`request_id`), REST (`/zerobus/v1/tables/{full_name}/insert`), and OTLP protobuf errors.
3. **[done]** Add official SDK (`databricks-zerobus-ingest-sdk v3.3.0`) E2E launch test + runnable `official_sdk_quickstart` example + `delta-rs` and DuckDB `2.0.1` (`delta_scan`) readback verification.
4. **[done]** Fix `zerobusd vcr-capture` (workspace-scoped OAuth + optional `ZEROBUS_UC_TOKEN`, aligned gRPC probe, fail-loud Flight `DoPut`, OTLP Protobuf on Zerobus endpoint, live REST `/zerobus/v1/tables/{table}/insert`).
5. **[done]** Live Databricks capture + live official SDK ingest + poll verification (`3` rows committed) + full schema/table teardown + proof both SPs back to `0` secrets.
6. **[done]** Fix all 5 offline VCR replay diffs + add explicit fixture-credential replay mode + `vcr_conformance` strict-diff test (`0` diffs).
7. **[done]** Real MQTT v5 (`rumqttc v0.25.1`) & Kafka (`rdkafka v0.37.0` with legacy `MessageSet v0/v1` + `SASL/PLAIN` JWT) extension tests, `SIGKILL` crash durability / zero-duplicate restart test (`crash_durability`), 20,000-row bounded-channel concurrency stress test (`backpressure`), and release throughput benchmark (`bench_ingest`).
8. **[done]** Security-by-default audit, production `unwrap()`/`todo!()` audit (0 hits), `proptest` fuzzing on all parsers/decoders (caught & fixed UTF-8 panic in `scrub.rs`), CLI `--help`/exit codes (`0`/`1`/`2`/`3`), MSRV (`1.95.0`) + complete crate metadata + `cargo package --workspace --allow-dirty`, `deny.toml` + `cargo deny check` + `cargo audit`, Docker Compose live verification, CI/release workflows + `actionlint`, `COMPATIBILITY.md`, `CHANGELOG.md`, `CONTRIBUTING.md`, `SECURITY.md`, `README.md`.
9. **[done]** Clean fresh-clone quickstart + `/verify` in `/tmp/zerobus-fresh-clone`, final workspace verification gate, and launch report.

---

## 3. Changes by File

- **`crates/zerobus-proto/`**: Replaced custom `zerobus_service.proto` with official Databricks Zerobus v3.3.0 `syntax = "proto2"` schema; emitted `zerobus_descriptor.bin`; added `prost-reflect` round-trip test; extended `uc.rs` with real UC table metadata fields; added `tests/proptest_parsers.rs`; completed crate metadata.
- **`crates/zerobus-auth/`**: Added `authorization_details` on `OAuthTokenResponse`, `workspace_access` entitlement on `PrincipalPolicy`, `authorize_uc_metadata`, and table-scoped `validate_token_claims_for_table`; migrated PEM parsing from unmaintained `rustls-pemfile` to `rustls::pki_types::pem::PemObject`; added `tests/proptest_auth.rs`; completed crate metadata.
- **`crates/zerobus-sink/`**: Added `tests/backpressure.rs` (`#[tokio::test(flavor = "multi_thread", worker_threads = 4)]`, 1,000 concurrent producers / 20,000 rows); added `tests/proptest_decode.rs`; completed crate metadata.
- **`crates/zerobus-vcr/`**: Hardened `scrub.rs` (`pctx`, `private_metadata`, `idm`, AWS `AKIA`/`ASIA` keys, pre-signed URL query params, JWT claim-shape inspection, UTF-8 char-boundary safety in `scrub_emails` & `scrub_workspace_hosts`); added `ReplayOptions` (fixture-credential replay, open-map `properties` diffing, OTLP JSON->protobuf replay); added planted-secret test and `tests/proptest_scrub.rs`; completed crate metadata.
- **`crates/zerobus-frontends/`**: Fixed bidi gRPC `EphemeralStream` handshake deadlock and aligned `InsertRecords`; matched live Arrow Flight `GetSchema` `UNIMPLEMENTED` (`Error Code: 4052, Error State: 0.`); added `/zerobus/v1/tables/{full_name}/insert`, `error_id`/`request_id`, `"version"` in `/api/2.1/zerobus/status`, and `application/x-protobuf` OTLP errors; polished `console.html` (eliminated DOM `innerHTML` XSS with `createElement`/`textContent`, defaulted Ingest Tester to REST v1, added copyable SDK/`curl` snippet card, `Kafka (ext)`/`MQTT v5 (ext)` labels, `v0.1.0` badge, clean Sign Out reset, non-affiliation footer, CSS grid `min-width: 0` fix); updated `kafka.rs` with `SASL/PLAIN`, `ApiVersions v3 -> 35` fallback, legacy `MessageSet v0/v1` decoding + bounds hardening, and `Metadata v4` `throttle_time_ms` test fix; extracted & overflow-hardened `mqtt.rs` packet parsers (`parse_mqtt_packet`, `parse_mqtt_connect_credentials`, `parse_publish_v5`); upgraded dev-dep `rumqttc` to `0.25.1` (`default-features = false`); added `official_sdk_e2e.rs`, `vcr_conformance.rs`, `extensions_e2e.rs`, `proptest_frontends.rs`, `examples/official_sdk_quickstart.rs`, and `examples/bench_ingest.rs`; completed crate metadata.
- **`crates/zerobusd/`**: Fixed `capture.rs` for dual OAuth tokens, entitled `--uc-token`/`ZEROBUS_UC_TOKEN`, aligned gRPC probe, fail-loud Flight `DoPut`, OTLP Protobuf on Zerobus endpoint, live REST insert; added exit code documentation (`0`/`1`/`2`/`3`) & `ExitCode::from(3)` for VCR failures in `main.rs`; added `tests/crash_durability.rs` and exit-code checks in `tests/cli_tests.rs`; completed crate metadata.
- **Fixtures & Docs & Infra**: Captured & audited 6 live Databricks cassettes in `tests/fixtures/live/0{1..6}_*.json`; added `NOTICE`, `deny.toml`, `COMPATIBILITY.md`, `CHANGELOG.md`, `CONTRIBUTING.md` (with crates.io Trusted Publishing guide), `SECURITY.md`, rewritten `README.md`, updated `DATABRICKS_CAPTURE.md` and `SPEC.md`, updated `Cargo.toml` (`rust-version = "1.95.0"`, `proptest = "1"`, removed `rustls-pemfile`), updated `Dockerfile` (`libprotobuf-dev`, doc copies) and `docker-compose.yml` (`chrislusf/seaweedfs` + `s3-init` + `127.0.0.1` ports), updated `.github/workflows/ci.yml`, updated `.github/workflows/release.yml` (OIDC `publish-crates` job via `rust-lang/crates-io-auth-action@v1` + `crates-io` environment, verified GitHub `crates-io` environment creation via browser automation).

---

## 4. Verification Evidence

- **Official SDK E2E + DuckDB readback:**
  - `cargo test -p zerobus-frontends --test official_sdk_e2e` -> PASSED (JSON stream, compiled Protobuf stream, unary `InsertRecords`, bad-secret/readonly/schema rejections, `delta-rs` 4-row readback).
  - `uv run --with duckdb python3 -c "..."` (`duckdb 2.0.1` `delta_scan`) against `official_sdk_quickstart` Delta output -> `[(1, 'official-sdk-quickstart-1', 11, 'PASS')]`.
- **Extensions (`rumqttc v0.25.1` + `rdkafka v0.37.0`):**
  - `cargo test -p zerobus-frontends --test extensions_e2e` -> `1 passed; 0 failed` (`0.16s`).
- **Crash durability (`SIGKILL`):**
  - `cargo test -p zerobusd --test crash_durability` -> `1 passed; 0 failed` (`0.30s`): acked rows survive `SIGKILL` and server restart without loss or duplication.
- **Backpressure & Bounded Concurrency:**
  - `cargo test -p zerobus-sink --test backpressure` -> `1 passed; 0 failed` (`1.62s` on latest full workspace run; `20,000` rows committed across `1,000` concurrent producer tasks over `WORKER_CHANNEL_CAPACITY = 256`).
- **Release Throughput Benchmark:**
  - Hardware (`sysctl -n machdep.cpu.brand_string hw.ncpu hw.memsize`): `Apple M3 Max`, `16` logical CPUs, `128 GiB` (`137438953472` bytes) RAM.
  - `cargo run --release -p zerobus-frontends --example bench_ingest` (`batch_size=500`, `120,000` rows committed via ACID Delta commits):
    - `gRPC EphemeralStream`: `50000 rows in 6.43s => 7771 rows/s, 1.09 MiB/s, p50=50.71 ms, p99=285.68 ms`
    - `Arrow Flight DoPut`: `50000 rows in 8.31s => 6014 rows/s, p50=66.49 ms, p99=248.46 ms`
    - `REST InsertRecords`: `20000 rows in 3.28s => 6100 rows/s, 0.87 MiB/s, p50=74.81 ms, p99=213.37 ms`
- **Production `unwrap()` / `todo!()` Audit & `proptest` Fuzzing:**
  - `rg -n 'todo!\(|unimplemented!\(|\.unwrap\(|\.expect\(' crates/*/src/`: 0 matches in non-test library code (all matches reside inside `#[cfg(test)] mod tests`).
  - All 5 property suites passed (`proptest_parsers`, `proptest_auth`, `proptest_decode`, `proptest_frontends`, `proptest_scrub`), including regression test for UTF-8 multi-byte boundary panic fixed in `scrub.rs`.
- **Docker Compose Live Verification:**
  - `docker compose config` ok; `docker compose up -d` (with `chrislusf/seaweedfs` + `s3-init` + `zerobusd` UID `10001`): both containers reached `(healthy)` on `127.0.0.1` bindings, `GET /healthz` returned `{"status":"ok"}`, `POST /zerobus/v1/tables/main.telemetry.events/insert` returned `HTTP 200` `{}`, torn down cleanly via `docker compose down -v`.
- **Supply Chain, Packaging & CI Lint:**
  - `cargo deny check` -> PASS (`advisories ok, bans ok, licenses ok, sources ok`).
  - `cargo audit --ignore RUSTSEC-2026-0194 --ignore RUSTSEC-2026-0195` -> PASS (`0` unignored vulnerabilities; documented rationale in `deny.toml` for upstream `quick-xml 0.39.4` inside `object_store 0.13.2`).
  - `cargo package --workspace --allow-dirty` -> PASS across all 6 crates (`zerobus-proto`, `zerobus-auth`, `zerobus-sink`, `zerobus-vcr`, `zerobus-frontends`, `zerobusd`).
  - `actionlint .github/workflows/ci.yml .github/workflows/release.yml` -> PASS (exit 0).
- **Fresh-Clone Check:**
  - Copied clean source tree to `/tmp/zerobus-fresh-clone` (excluding `target/`, `.venv/`, `.zerobus-data/`, `.git/`), executed README quickstart (`zerobusd serve`, `official_sdk_quickstart`, `zerobusd inspect --meta`), ran `cargo fmt --all -- --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace && RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`, observed `FRESH_CLONE_ALL_PASSED` (exit 0), and deleted `/tmp/zerobus-fresh-clone`.
- **Browser Automation Verification (Web Console UI at `http://127.0.0.1:8080/`):**
  - Verified desktop (`1280x800`) layout (zero card overlap, clickable `Copy` button on both `Rust SDK (v3.3)` and `curl REST v1` tabs), `v0.1.0` badge, `Kafka (ext)`/`MQTT v5 (ext)` labels, non-affiliation footer, OAuth sign-in (`sp-agent-ingest`), Unity Catalog table & schema inspector, REST v1 valid insert (`HTTP 200 {}`), schema rejection (`HTTP 400`, `Error Code: 4044`), DOM XSS literal-text escaping (`0` `<img>` nodes), and clean `Sign Out` reset with `0` console errors (host-verified screenshot: `browser_evidence/36e9be74-5efa-447c-be95-f42c4ac6174b/final_step_14.png`).
- **CI/CD Trusted Publishing Automation Check:**
  - Verified `0` Python/PyPI packaging files (`pyproject.toml`/`setup.py`/`setup.cfg`) in this repository (Rust-only workspace; PyPI Trusted Publishing does not apply).
  - Wired `publish-crates` job (`environment: crates-io`, `id-token: write`, `rust-lang/crates-io-auth-action@v1`) into `.github/workflows/release.yml` (`actionlint` exit 0).
  - Created GitHub Actions environment `crates-io` in `david-engelmann/zerobus-local` (`https://github.com/david-engelmann/zerobus-local/settings/environments`) via browser automation.
  - Confirmed on `crates.io` (`crates.io/docs/trusted-publishing`) that crates.io requires each crate to already exist before per-crate Trusted Publishing rules can be configured (no pre-publish "pending publisher" exists; all 6 crates return not found on crates.io until David publishes `0.1.0` with an API token).
- **Final Workspace Gate:** Re-run after edits.

---

## 5. Live Databricks Sessions & Teardown Proof

*(No real Databricks workspace URLs, workspace IDs, or credentials are recorded below.)*

### Live Session 1 (`2026-12-13T20:22:39Z` – `20:23:01Z`, ~23s)
- Setup DDL & grants created `workspace.zerobus_vcr_capture.{events, otel_traces}` via warehouse `explorer-wh` (`569bedf228f62f15`). Capture aborted loudly in `capture_arrow_flight` when the SP token received HTTP 403 (`databricks-sql-access`/`workspace-access`/`workspace-consume` entitlement error) on UC metadata. Proved aligned `zerobus_service.proto` decoded cleanly on live Databricks and returned real validation error codes (`Error Code: 4044`, `Error Code: 4045`). Ephemeral SP secret deleted immediately (`0` remaining on both SPs).

### Live Session 2 (`2026-12-13T20:25:29Z` – `20:26:10Z`, ~41s + SQL queries)
- **Ran:** Ephemeral SP secrets created inline into environment variables -> `zerobusd vcr-capture` (with `ZEROBUS_UC_TOKEN` for entitled UC metadata) -> `official_sdk_quickstart` against live Zerobus endpoint `[REDACTED_ZEROBUS_ENDPOINT]` -> SQL row verification -> immediate SP secret deletion + SQL teardown.
- **Result:** All 6 cassettes in `tests/fixtures/live/` (`01_oauth_token.json` – `06_rest_insert.json`) passed `VcrReplayer::load_and_audit()` (`cassettes_audited: 6`), offline strict replay yields `0` diffs, and Poll #1 (~11s post-ingest) verified `3` committed rows in `workspace.zerobus_vcr_capture.events` (`live-official-sdk-1`, `vcr-grpc-event_id`, `vcr-rest-event_id`).
- **Root cause of earlier 2026-12-13 0-row capture:** Custom `.proto` failed gRPC wire decoding (`CreateIngestStreamRequest`), UC metadata used a Zerobus-scoped token (400) causing Arrow Flight `DoPut` to be skipped silently, OTLP hit the workspace host (404) instead of the Zerobus endpoint, and `/zerobus/v1/tables/{full_name}/insert` had never been captured live.
- **SP Secret Cleanup Proof:**
  - `databricks service-principal-secrets-proxy list 78406279713222` (`sp-zerobus-capture`) -> `0` secrets
  - `databricks service-principal-secrets-proxy list 73129726601382` (`sp-zerobus-readonly`) -> `0` secrets
- **Teardown Proof:**
  - `DROP TABLE IF EXISTS workspace.zerobus_vcr_capture.events` -> `SUCCEEDED`
  - `DROP TABLE IF EXISTS workspace.zerobus_vcr_capture.otel_traces` -> `SUCCEEDED`
  - `DROP SCHEMA IF EXISTS workspace.zerobus_vcr_capture CASCADE` -> `SUCCEEDED`
  - `SHOW SCHEMAS IN workspace LIKE 'zerobus_vcr_capture*'` -> `[]` (empty)

---

## 6. Remaining Gaps (Ranked by Launch Impact)

1. **Moderate — `PersistentStream` & `RetireStream` RPCs unimplemented:** Currently return `UNIMPLEMENTED`. All tested `databricks-zerobus-ingest-sdk v3.3.0` flows use `EphemeralStream` or `InsertRecords`, so impact is limited to callers explicitly opening persistent/resumable server-side streams.
2. **Low — `AVRO` `RecordType` out of scope:** Rejected cleanly as `INVALID_ARGUMENT`; Protobuf and JSON ingest are fully implemented.
3. **Low — Upstream transitive `quick-xml 0.39.4` advisories (`RUSTSEC-2026-0194`, `RUSTSEC-2026-0195`):** Pinned by `object_store 0.13.2` (required by `deltalake 1.1.2` and `parquet 59.3.3`). Documented in `deny.toml`; upgrades automatically once `deltalake` moves to `object_store 0.14+`.
4. **Informational — Upstream unmaintained transitive warnings (`chrono`, `chrono-tz`, `humantime`, `proc-macro-error2`):** Transitive dependencies from `deltalake`/`jsonwebtoken`/`tonic`/`aws-sdk`; documented in `deny.toml`.
5. **Informational — Sync vs. async REST 200 semantics:** `zerobusd` commits synchronously via `delta-rs` before returning `200 {}` on `/zerobus/v1/tables/{full_name}/insert`, whereas live Databricks may accept asynchronously before warehouse query visibility catches up.

---

## 7. Things Only David Can Do

1. Review the working-tree changes (`git status` / `git diff`).
2. Decide on **DECISION 1** (project/crate naming vs. Databricks trademark) before public release.
3. Commit and push to `david-engelmann/zerobus-local`.
4. Perform the initial `0.1.0` `cargo publish --workspace` using a `crates.io` API token (or temporary `CRATES_IO_BOOTSTRAP=true` + `CRATES_IO_BOOTSTRAP_TOKEN` in the `crates-io` GitHub environment), then add Trusted Publishing (`david-engelmann/zerobus-local`, `release.yml`, environment `crates-io`) on each of the 6 crates on `crates.io` so all future `v*` tag releases are 100% tokenless OIDC.

---

## 8. Product Decisions (**DECISION**)

### DECISION 1: Project Naming & Databricks Trademark ("Zerobus")
- **Context:** The repository, binary, and crates use "Zerobus" (`zerobus-local`, `zerobusd`, `zerobus-proto`, `zerobus-auth`, `zerobus-sink`, `zerobus-frontends`, `zerobus-vcr`), which incorporates Databricks' product name.
- **Risk:** Publishing crates or repositories using a vendor's product name can invite trademark disputes or crates.io naming friction if perceived as official.
- **Options:**
  1. Keep `zerobus-local` / `zerobusd` for `0.1.0` with prominent `"Not affiliated with or endorsed by Databricks."` disclaimers across `README.md`, `COMPATIBILITY.md`, and crate descriptions (per current repo setup).
  2. Rename crates/binary to a neutral compatibility name (e.g., `delta-ingest-local` / `zbus-local`) while keeping "Databricks Zerobus Ingest-compatible" in descriptions.
- **Recommendation:** Keep the existing names untouched for `0.1.0` review (already disclaimed prominently in `README.md` with no Databricks logos), and confirm comfort with the trademark posture (or execute a rename) prior to crates.io publication.

---

## 9. Final Verdict

**Ready with known limitations**

`zerobus-local` (`zerobusd`) `0.1.0` is ready for local development and offline CI launch against the official `databricks-zerobus-ingest-sdk v3.3.0`: all build, lint, strict rustdoc, property fuzzing, crash-durability, backpressure, extension client (`rdkafka`, `rumqttc`), live Databricks VCR conformance (`0` diffs), Docker Compose S3 stack, supply-chain (`cargo deny` + documented `cargo audit` exception), packaging, CI lint, and clean fresh-clone checks pass.

- **Unimplemented / Out-of-Scope in `0.1.0`:**
  *(Note: `PersistentStream`, `RetireStream`, `RecordType::AVRO`, `CloseStreamSignal`, and dynamic table DDL were subsequently implemented and verified in `v0.2.0`.)*

---

## 10. `v0.2.0` Release Verification Update (`2026-12-14`)

- **New Capabilities Verified:**
  - `apache-avro v0.23.0` (`RecordType::AVRO`) on `EphemeralStream` & `PersistentStream`, `cargo deny check` passing (`advisories ok, bans ok, licenses ok, sources ok`).
  - Durable `PersistentStream` & idempotent `RetireStream` + `CloseStreamSignal` + `/api/2.1/zerobus/fault` + dynamic `POST/DELETE /api/2.1/unity-catalog/tables` + `ZerobusTestServer` (`e2e_avro_persistent_stream_retire_close_signal_and_dynamic_tables` PASSED).
  - `PersistentStream` `SIGKILL` recovery & offset deduplication (`persistent_stream_survives_sigkill_and_deduplicates_replayed_offsets` PASSED).
  - Delta table compaction (`compact_delta_table`), `vacuum_delta_table`, zero-config `serve`, `init`, and `table {list, create, drop}` (`cli_init_zero_config_compact_vacuum_and_table_lifecycle` PASSED).
  - Official Python SDK (`databricks-zerobus-ingest-sdk v1.12.0`) `examples/python_sdk_quickstart.py` verified live against zero-config `zerobusd serve` with DuckDB `delta_scan` readback (`python-persistent-1`, `python-sdk-quickstart-1`).
  - Web Console v2 verified via browser automation at `127.0.0.1:8080` (`1280x800`): dynamic `v0.2.0` pill, Python/Rust/curl snippets, Create Table + ingest, Live Fault toggle, `0` console errors, `0` layout overlap (`browser_evidence/6b5c6bac-8a7a-46e8-8f39-8b0e9214344e/final_step_14.png`).

---

## 11. `v0.2.1` Launch Polish & Showcase Update (`2026-12-21`)

- **Metadata & Docs Fixes:**
  - Updated `crates/zerobusd/Cargo.toml` `documentation` from `https://docs.rs/zerobusd` (which failed docs.rs because `zerobusd` is binary-only) to `https://docs.rs/zerobus-frontends`.
  - Set `homepage = "https://david-engelmann.github.io/zerobus-local/"` on GitHub and across all 6 workspace crates (`0.2.1`) with zero manifest warnings.
- **Visual Assets & Interactive Demo Site:**
  - Created high-resolution assets in `docs/images/` (`hero-banner.png`, `demo-walkthrough.gif`, live framed `console-hero.png`, `architecture.png`, `benchmarks.png`) and verified each visually with zero Databricks logos.
  - Built and enabled GitHub Pages product landing page (`site/index.html`) + interactive browser Console sandbox (`site/demo.html`) via `.github/workflows/pages.yml` (`https://david-engelmann.github.io/zerobus-local/`).
  - Completely redesigned `README.md` with hero banner, cohesive badges, animated walkthrough GIF, 2-line SDK diff, visual architecture/console/benchmarks, and collapsible details (absolute URLs for GitHub + `crates.io`).
- **GHCR OCI Labels & Community Polish:**
  - Added `org.opencontainers.image.*` labels (`title`, `description`, `url`, `source`, `licenses`) to `Dockerfile`.
  - Added `.github/dependabot.yml` (weekly `cargo` + `github-actions`), `.github/ISSUE_TEMPLATE/config.yml` (security & Discussions links), and enabled GitHub Discussions.
  - Uploaded `1280x640` GitHub Social Preview banner (no Databricks logos).

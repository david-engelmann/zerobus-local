# Contributing to zerobus-local

Contributions, bug reports, compatibility captures, and documentation improvements are welcome.

## Development Setup

### Prerequisites
- Rust toolchain matching `rust-toolchain.toml` (`rustfmt`, `clippy`) and MSRV (`1.95.0`)
- `protobuf-compiler` (`protoc`)
- `cmake` and a C/C++ compiler (for `rdkafka` integration tests)
- Optional: `cargo-deny`, `cargo-audit`, `actionlint`, `uv` + Python/DuckDB, Docker

### Running Checks Locally

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo deny check
cargo audit
```

### Offline Test Guarantee

All default workspace tests run 100% offline with zero cloud accounts or network calls required. Live Databricks tests and VCR captures live strictly behind explicit CLI commands (`zerobusd vcr-capture`).

## Code & Safety Rules

- Do not use `.unwrap()`, `.expect()`, `todo!()`, or `unimplemented!()` on non-test / input-driven library paths; return typed `thiserror` errors instead.
- Never commit secrets, bearer tokens, service principal credentials, pre-signed URLs, or unredacted HTTP/gRPC captures.
- Every newly captured fixture under `tests/fixtures/` must pass the `zerobusd vcr-replay` scrubber and leak audit before being committed (`zerobusd vcr-replay --fixtures tests/fixtures/live`).

## Submitting Changes

1. Keep changes focused and include unit, property (`proptest`), or integration tests covering new behavior.
2. Run the full verification suite above before opening a pull request.
3. Update `COMPATIBILITY.md` and `CHANGELOG.md` when protocol compatibility or user-visible behavior changes.

## Releasing & crates.io Trusted Publishing

`.github/workflows/release.yml` builds cross-platform `zerobusd` binaries on `v*` tags and publishes the workspace crates to `crates.io` via OIDC Trusted Publishing (`rust-lang/crates-io-auth-action@v1`, GitHub environment `crates-io`, `id-token: write`).

*(Note: `zerobus-local` is Rust-only and has no Python/PyPI package, so PyPI Trusted Publishing does not apply.)*

Because `crates.io` requires each crate to exist in the registry before `Settings -> Trusted Publishing` can be added (no "pending publisher" feature exists for unreleased crates):
1. Perform the initial `0.1.0` publish once using an API token (`cargo publish --workspace` from local CLI, or temporarily set `vars.CRATES_IO_BOOTSTRAP=true` + `secrets.CRATES_IO_BOOTSTRAP_TOKEN` on the `crates-io` environment).
2. Add Trusted Publishing (`owner: david-engelmann`, `repository: zerobus-local`, `workflow: release.yml`, `environment: crates-io`) under each crate's `Settings -> Trusted Publishing` on `crates.io`: `zerobus-proto`, `zerobus-auth`, `zerobus-sink`, `zerobus-vcr`, `zerobus-frontends`, and `zerobusd`.
3. Remove any temporary bootstrap secret/variable; all subsequent `v*` releases publish cleanly via short-lived OIDC tokens.

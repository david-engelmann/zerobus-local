## Summary

- What does this PR change, and why?

## Checklist

- [ ] `cargo fmt --all -- --check` passes
- [ ] `cargo clippy --workspace --all-targets -- -D warnings` passes
- [ ] `cargo test --workspace` passes offline without cloud accounts
- [ ] `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps` passes
- [ ] No raw secrets, tokens, workspace hostnames, or `.env` values added (`zerobusd vcr-replay --fixtures tests/fixtures/live` passes)
- [ ] Updated `COMPATIBILITY.md`, `CHANGELOG.md`, or `README.md` if public behavior changed

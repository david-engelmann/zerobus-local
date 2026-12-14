---
description: Format, lint, and test the entire Rust workspace
---
1. Check formatting
// turbo
`cargo fmt --all -- --check`

2. Run Clippy with warnings denied
// turbo
`cargo clippy --workspace --all-targets -- -D warnings`

3. Run all workspace unit and integration tests offline
// turbo
`cargo test --workspace`

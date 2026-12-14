---
trigger: always_on
---
# Architecture Rules for zerobus-local

- Treat `zerobusd` as production-grade, MinIO-style self-hosted infrastructure (bounded memory channels, graceful shutdown, real ACID commits via `delta-rs`, structured tracing), never a flimsy mock.
- Enforce local authentication and Unity Catalog RBAC before records touch the sink pipeline. Unauthorized principals must get realistic 401/403 or gRPC `UNAUTHENTICATED`/`PERMISSION_DENIED` responses.
- Avoid `unwrap()`/`expect()` in library crates outside tests. Return typed errors via `thiserror`.
- Keep all tests 100% offline with zero cloud accounts required.

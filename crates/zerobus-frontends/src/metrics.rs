use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::{json, Value};

/// Thread-safe Prometheus/JSON metrics registry across all `zerobusd` protocol frontends.
#[derive(Debug, Default)]
pub struct MetricsRegistry {
    pub ingest_requests_total: AtomicU64,
    pub ingest_rows_committed_total: AtomicU64,
    pub delta_commits_total: AtomicU64,
    pub auth_failures_total: AtomicU64,
    pub rbac_denials_total: AtomicU64,
    pub schema_rejections_total: AtomicU64,
    pub fault_injections_total: AtomicU64,
    pub active_grpc_streams: AtomicU64,
}

impl MetricsRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn inc_ingest_success(&self, rows: usize) {
        self.ingest_requests_total.fetch_add(1, Ordering::Relaxed);
        self.ingest_rows_committed_total
            .fetch_add(rows as u64, Ordering::Relaxed);
        if rows > 0 {
            self.delta_commits_total.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn inc_auth_failure(&self) {
        self.auth_failures_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_rbac_denial(&self) {
        self.rbac_denials_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_schema_rejection(&self) {
        self.schema_rejections_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_fault_injection(&self) {
        self.fault_injections_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn render_prometheus(&self) -> String {
        let reqs = self.ingest_requests_total.load(Ordering::Relaxed);
        let rows = self.ingest_rows_committed_total.load(Ordering::Relaxed);
        let commits = self.delta_commits_total.load(Ordering::Relaxed);
        let auth_fail = self.auth_failures_total.load(Ordering::Relaxed);
        let rbac_deny = self.rbac_denials_total.load(Ordering::Relaxed);
        let schema_rej = self.schema_rejections_total.load(Ordering::Relaxed);
        let faults = self.fault_injections_total.load(Ordering::Relaxed);
        let streams = self.active_grpc_streams.load(Ordering::Relaxed);

        format!(
            "# HELP zerobus_ingest_requests_total Total ingest requests accepted\n\
             # TYPE zerobus_ingest_requests_total counter\n\
             zerobus_ingest_requests_total {reqs}\n\
             # HELP zerobus_ingest_rows_committed_total Total rows committed to ACID Delta tables\n\
             # TYPE zerobus_ingest_rows_committed_total counter\n\
             zerobus_ingest_rows_committed_total {rows}\n\
             # HELP zerobus_delta_commits_total Total Delta Lake ACID commits completed\n\
             # TYPE zerobus_delta_commits_total counter\n\
             zerobus_delta_commits_total {commits}\n\
             # HELP zerobus_auth_failures_total Total OAuth/JWT authentication failures\n\
             # TYPE zerobus_auth_failures_total counter\n\
             zerobus_auth_failures_total {auth_fail}\n\
             # HELP zerobus_rbac_denials_total Total Unity Catalog RBAC permission denials\n\
             # TYPE zerobus_rbac_denials_total counter\n\
             zerobus_rbac_denials_total {rbac_deny}\n\
             # HELP zerobus_schema_rejections_total Total SchemaValidationCause rejections\n\
             # TYPE zerobus_schema_rejections_total counter\n\
             zerobus_schema_rejections_total {schema_rej}\n\
             # HELP zerobus_fault_injections_total Total deterministic faults triggered\n\
             # TYPE zerobus_fault_injections_total counter\n\
             zerobus_fault_injections_total {faults}\n\
             # HELP zerobus_active_grpc_streams Currently active Zerobus gRPC streams\n\
             # TYPE zerobus_active_grpc_streams gauge\n\
             zerobus_active_grpc_streams {streams}\n"
        )
    }

    pub fn snapshot_json(&self) -> Value {
        json!({
            "ingest_requests_total": self.ingest_requests_total.load(Ordering::Relaxed),
            "ingest_rows_committed_total": self.ingest_rows_committed_total.load(Ordering::Relaxed),
            "delta_commits_total": self.delta_commits_total.load(Ordering::Relaxed),
            "auth_failures_total": self.auth_failures_total.load(Ordering::Relaxed),
            "rbac_denials_total": self.rbac_denials_total.load(Ordering::Relaxed),
            "schema_rejections_total": self.schema_rejections_total.load(Ordering::Relaxed),
            "fault_injections_total": self.fault_injections_total.load(Ordering::Relaxed),
            "active_grpc_streams": self.active_grpc_streams.load(Ordering::Relaxed),
        })
    }
}

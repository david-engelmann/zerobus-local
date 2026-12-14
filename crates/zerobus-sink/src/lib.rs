//! Batched ACID Delta Lake sink via delta-rs, schema validator, and Iceberg/relay traits.

pub mod delta;
pub mod iceberg;
pub mod relay;
pub mod traits;
pub mod validator;

use thiserror::Error;
use zerobus_proto::ProtoError;

pub use delta::{
    inspect_delta_table, local_delta_exists, read_delta_table_rows, record_batch_to_json_rows,
    resolve_table_url, DeltaSinkConfig, DeltaTableSink,
};
pub use iceberg::{IcebergCatalogConfig, IcebergRestSinkStub, IcebergTableSink};
pub use relay::{EdgeRelaySink, FileEdgeRelay};
pub use traits::{CommitAck, TableInspection, TableSink};
pub use validator::{decode_proto_record, validate_and_convert_json_batch, validate_arrow_batch};

#[derive(Debug, Error)]
pub enum SinkError {
    #[error(transparent)]
    Proto(#[from] ProtoError),
    #[error("table '{0}' is not registered")]
    TableNotFound(String),
    #[error("invalid ingest payload: {0}")]
    InvalidPayload(String),
    #[error("arrow conversion error: {0}")]
    Arrow(String),
    #[error("storage error: {0}")]
    Storage(String),
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::TempDir;
    use zerobus_proto::{SchemaValidationCause, TableSchema};

    fn events_schema() -> TableSchema {
        TableSchema::from_sql_ddl(
            r#"
            CREATE TABLE main.telemetry.events (
                event_id STRING NOT NULL,
                agent_id STRING NOT NULL,
                tool_name STRING,
                latency_ms BIGINT NOT NULL,
                verdict STRING NOT NULL,
                event_time TIMESTAMP NOT NULL
            ) USING DELTA;
            "#,
            None,
        )
        .unwrap()
    }

    #[test]
    fn validator_emits_typed_schema_validation_causes() {
        let schema = events_schema();

        let unknown = validate_and_convert_json_batch(
            &schema,
            &[json!({
                "event_id": "e1",
                "agent_id": "a1",
                "latency_ms": 12,
                "verdict": "ok",
                "event_time": "2026-12-10T12:00:00Z",
                "extra_col": 123
            })],
        );
        assert!(matches!(
            unknown,
            Err(SinkError::Proto(ProtoError::SchemaValidation(
                SchemaValidationCause::FieldNotInTable { ref column }
            ))) if column == "extra_col"
        ));

        let missing = validate_and_convert_json_batch(
            &schema,
            &[json!({
                "event_id": "e1",
                "latency_ms": 12,
                "verdict": "ok",
                "event_time": "2026-12-10T12:00:00Z"
            })],
        );
        assert!(matches!(
            missing,
            Err(SinkError::Proto(ProtoError::SchemaValidation(
                SchemaValidationCause::MissingRequiredColumn { ref column }
            ))) if column == "agent_id"
        ));

        let null_viol = validate_and_convert_json_batch(
            &schema,
            &[json!({
                "event_id": "e1",
                "agent_id": null,
                "latency_ms": 12,
                "verdict": "ok",
                "event_time": "2026-12-10T12:00:00Z"
            })],
        );
        assert!(matches!(
            null_viol,
            Err(SinkError::Proto(ProtoError::SchemaValidation(
                SchemaValidationCause::NullConstraintViolation { ref column }
            ))) if column == "agent_id"
        ));

        let type_err = validate_and_convert_json_batch(
            &schema,
            &[json!({
                "event_id": "e1",
                "agent_id": "a1",
                "latency_ms": "not-a-number",
                "verdict": "ok",
                "event_time": "2026-12-10T12:00:00Z"
            })],
        );
        assert!(matches!(
            type_err,
            Err(SinkError::Proto(ProtoError::SchemaValidation(
                SchemaValidationCause::TypeIncompatible { ref column, .. }
            ))) if column == "latency_ms"
        ));
    }

    #[tokio::test]
    async fn delta_sink_commits_acid_rows_and_reads_back_and_relays() {
        let dir = TempDir::new().unwrap();
        let cfg = DeltaSinkConfig {
            root: dir.path().to_string_lossy().to_string(),
            flush_interval_ms: 50,
            max_batch_rows: 100,
            storage_options: Default::default(),
        };
        let sink = DeltaTableSink::new(cfg);
        let schema = events_schema();
        let tbl = schema.table.clone();
        sink.register_table(schema).await.unwrap();

        let ack = sink
            .ingest_json(
                &tbl,
                &[json!({
                    "event_id": "evt-1",
                    "agent_id": "agent-1",
                    "tool_name": "search",
                    "latency_ms": 42,
                    "verdict": "PASS",
                    "event_time": "2026-12-10T12:00:00Z"
                })],
            )
            .await
            .unwrap();
        assert_eq!(ack.rows_committed, 1);
        assert_eq!(ack.durable_offset, 1);
        assert!(ack.delta_version >= 1);

        // Store-and-forward relay test
        let spool_dir = dir.path().join("spool");
        let relay = FileEdgeRelay::new(&spool_dir).unwrap();
        relay
            .spool_json(
                &tbl,
                &[json!({
                    "event_id": "evt-2",
                    "agent_id": "agent-2",
                    "tool_name": null,
                    "latency_ms": 7,
                    "verdict": "PASS",
                    "event_time": "2026-12-10T12:01:00Z"
                })],
            )
            .await
            .unwrap();
        let drained = relay.drain_to(&sink).await.unwrap();
        assert_eq!(drained, 1);

        let rows = sink.read_rows(&tbl, 10).await.unwrap();
        assert_eq!(rows.len(), 2);

        // Verify direct open_table via delta-rs
        let uri =
            url::Url::from_directory_path(dir.path().join("main").join("telemetry").join("events"))
                .unwrap();
        let opened = deltalake::open_table(uri).await.unwrap();
        assert!(opened.version().unwrap() >= 2);

        let inspected = sink.inspect_table(&tbl, 10).await.unwrap();
        assert!(inspected.version >= 2);
        assert!(inspected.file_count >= 1);
        assert_eq!(inspected.rows.len(), 2);

        sink.shutdown().await.unwrap();
    }

    #[test]
    fn builds_s3_minio_storage_options_and_table_uri() {
        let storage = zerobus_auth::StorageConfig {
            root: "s3://zerobus-warehouse/prefix".into(),
            flush_interval_ms: 250,
            max_batch_rows: 500,
            s3_endpoint: Some("http://minio:9000".into()),
            s3_region: Some("us-east-1".into()),
            s3_access_key_id: Some("minioadmin".into()),
            s3_secret_access_key: Some("minioadmin".into()),
            s3_allow_http: true,
        };
        let cfg = DeltaSinkConfig::from_storage_config(&storage);
        assert_eq!(
            cfg.storage_options
                .get("AWS_ENDPOINT_URL")
                .map(String::as_str),
            Some("http://minio:9000")
        );
        assert_eq!(
            cfg.storage_options
                .get("AWS_ALLOW_HTTP")
                .map(String::as_str),
            Some("true")
        );
        let tbl = zerobus_proto::TableIdentifier::parse("main.telemetry.events").unwrap();
        let uri = cfg.table_uri(&tbl).unwrap();
        assert_eq!(
            uri.as_str(),
            "s3://zerobus-warehouse/prefix/main/telemetry/events"
        );
    }
}

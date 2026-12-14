//! Zerobus wire contracts, typed schema errors, and table metadata definitions.

pub mod error;
pub mod flight;
pub mod otlp;
pub mod schema;
pub mod uc;

pub mod pb {
    pub mod databricks {
        pub mod zerobus {
            tonic::include_proto!("databricks.zerobus");
        }
    }

    pub mod opentelemetry {
        pub mod proto {
            pub mod collector {
                pub mod trace {
                    pub mod v1 {
                        tonic::include_proto!("opentelemetry.proto.collector.trace.v1");
                    }
                }
            }
        }
    }
}

/// Compiled protobuf `FileDescriptorSet` bytes including the official `databricks.zerobus` service schema.
pub const ZEROBUS_FILE_DESCRIPTOR_SET_BYTES: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/zerobus_descriptor.bin"));

pub use error::{
    ProtoError, SchemaValidationCause, TableIdentifier, SCHEMA_VALIDATION_REASON,
    ZEROBUS_ERROR_DOMAIN,
};
pub use flight::{FlightIngestAck, FlightIngestMetadata};
pub use otlp::otlp_unified_trace_schema;
pub use schema::{to_pascal_case, ColumnSchema, ColumnType, TableSchema};
pub use uc::{ProtoSchema, UcColumnInfo, UcTableInfo};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_three_level_table_name() {
        let id = TableIdentifier::parse("main.telemetry.events").unwrap();
        assert_eq!(id.catalog, "main");
        assert_eq!(id.schema, "telemetry");
        assert_eq!(id.table, "events");
    }

    #[test]
    fn parses_sql_ddl_and_roundtrips_uc_json() {
        let ddl = r#"
            CREATE TABLE main.telemetry.events (
                event_id STRING NOT NULL,
                agent_id STRING NOT NULL,
                tool_name STRING,
                latency_ms BIGINT NOT NULL,
                verdict STRING NOT NULL,
                event_time TIMESTAMP NOT NULL
            ) USING DELTA;
        "#;
        let schema = TableSchema::from_sql_ddl(ddl, None).unwrap();
        assert_eq!(schema.table.full_name(), "main.telemetry.events");
        assert_eq!(schema.columns.len(), 6);
        assert!(!schema.columns[0].nullable);
        assert!(schema.columns[2].nullable);

        let uc = schema.to_uc_table_info("file:///tmp/events");
        let uc_val = serde_json::to_value(&uc).unwrap();
        let parsed = ProtoSchema::from_uc_json(&uc_val).unwrap();
        assert_eq!(parsed, schema);
    }

    #[test]
    fn roundtrips_schema_validation_cause_over_grpc_status() {
        let cause = SchemaValidationCause::TypeIncompatible {
            column: "latency_ms".into(),
            expected: "BIGINT".into(),
            actual: "STRING".into(),
        };
        let status = cause.to_grpc_status();
        let decoded = SchemaValidationCause::from_grpc_status(&status).unwrap();
        assert_eq!(decoded, cause);
    }

    #[test]
    fn unified_trace_table_has_ten_required_columns() {
        let tbl = TableIdentifier::parse("main.telemetry.otel_traces").unwrap();
        let schema = otlp_unified_trace_schema(tbl);
        let names: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "trace_id",
                "span_id",
                "parent_span_id",
                "name",
                "start_time",
                "end_time",
                "status",
                "attributes",
                "events",
                "resource",
            ]
        );
    }

    #[test]
    fn roundtrips_official_zerobus_proto_via_descriptor_pool() {
        use prost::Message;
        use prost_reflect::{DescriptorPool, DynamicMessage};

        let pool = DescriptorPool::decode(ZEROBUS_FILE_DESCRIPTOR_SET_BYTES)
            .expect("decode embedded FileDescriptorSet");

        // Verify exact official field tags and enum values from databricks/zerobus-sdk.
        let create_desc = pool
            .get_message_by_name("databricks.zerobus.CreateIngestStreamRequest")
            .unwrap();
        assert_eq!(
            create_desc
                .get_field_by_name("table_name")
                .unwrap()
                .number(),
            1
        );
        assert_eq!(
            create_desc
                .get_field_by_name("descriptor_proto")
                .unwrap()
                .number(),
            3
        );
        assert_eq!(
            create_desc
                .get_field_by_name("record_type")
                .unwrap()
                .number(),
            4
        );
        assert_eq!(
            create_desc
                .get_field_by_name("avro_schema_json")
                .unwrap()
                .number(),
            5
        );
        let rec_enum = pool
            .get_enum_by_name("databricks.zerobus.RecordType")
            .unwrap();
        assert_eq!(rec_enum.get_value_by_name("PROTO").unwrap().number(), 1);
        assert_eq!(rec_enum.get_value_by_name("JSON").unwrap().number(), 2);
        assert_eq!(rec_enum.get_value_by_name("AVRO").unwrap().number(), 4);

        // Encode EphemeralStreamRequest::CreateStream using generated struct, decode with official descriptor.
        let req = pb::databricks::zerobus::EphemeralStreamRequest {
            payload: Some(
                pb::databricks::zerobus::ephemeral_stream_request::Payload::CreateStream(
                    pb::databricks::zerobus::CreateIngestStreamRequest {
                        table_name: Some("workspace.zerobus_vcr_capture.events".into()),
                        descriptor_proto: Some(vec![1, 2, 3]),
                        record_type: Some(pb::databricks::zerobus::RecordType::Json as i32),
                        avro_schema_json: None,
                    },
                ),
            ),
        };
        let encoded = req.encode_to_vec();
        let req_desc = pool
            .get_message_by_name("databricks.zerobus.EphemeralStreamRequest")
            .unwrap();
        let dyn_req = DynamicMessage::decode(req_desc.clone(), encoded.as_slice()).unwrap();
        let create_val = dyn_req.get_field_by_name("create_stream").unwrap();
        let inner = create_val.as_message().unwrap();
        assert_eq!(
            inner.get_field_by_name("table_name").unwrap().as_str(),
            Some("workspace.zerobus_vcr_capture.events")
        );
        assert_eq!(
            inner
                .get_field_by_name("record_type")
                .unwrap()
                .as_enum_number(),
            Some(2)
        );

        // Encode batched JSON ingest and round-trip back through generated struct.
        let batch_req = pb::databricks::zerobus::EphemeralStreamRequest {
            payload: Some(
                pb::databricks::zerobus::ephemeral_stream_request::Payload::IngestRecordBatch(
                    pb::databricks::zerobus::IngestRecordBatchRequest {
                        offset_id: Some(42),
                        batch: Some(
                            pb::databricks::zerobus::ingest_record_batch_request::Batch::JsonBatch(
                                pb::databricks::zerobus::JsonRecordBatch {
                                    records: vec![r#"{"event_id":"e1"}"#.into()],
                                },
                            ),
                        ),
                    },
                ),
            ),
        };
        let batch_bytes = batch_req.encode_to_vec();
        let dyn_batch = DynamicMessage::decode(req_desc, batch_bytes.as_slice()).unwrap();
        let re_encoded = dyn_batch.encode_to_vec();
        let decoded =
            pb::databricks::zerobus::EphemeralStreamRequest::decode(re_encoded.as_slice()).unwrap();
        match decoded.payload.unwrap() {
            pb::databricks::zerobus::ephemeral_stream_request::Payload::IngestRecordBatch(b) => {
                assert_eq!(b.offset_id, Some(42));
                match b.batch.unwrap() {
                    pb::databricks::zerobus::ingest_record_batch_request::Batch::JsonBatch(jb) => {
                        assert_eq!(jb.records, vec![r#"{"event_id":"e1"}"#]);
                    }
                    other => panic!("unexpected batch variant: {other:?}"),
                }
            }
            other => panic!("unexpected payload variant: {other:?}"),
        }

        // Round-trip InsertRecordsRequest and CloseStreamSignal
        let insert_req = pb::databricks::zerobus::InsertRecordsRequest {
            table_name: Some("workspace.zerobus_vcr_capture.events".into()),
            records_json: Some(br#"[{"event_id":"e1"}]"#.to_vec()),
        };
        let insert_desc = pool
            .get_message_by_name("databricks.zerobus.InsertRecordsRequest")
            .unwrap();
        let dyn_insert =
            DynamicMessage::decode(insert_desc, insert_req.encode_to_vec().as_slice()).unwrap();
        assert_eq!(
            dyn_insert.get_field_by_name("table_name").unwrap().as_str(),
            Some("workspace.zerobus_vcr_capture.events")
        );

        let close_sig = pb::databricks::zerobus::CloseStreamSignal {
            duration: Some(prost_types::Duration {
                seconds: 5,
                nanos: 0,
            }),
        };
        let close_desc = pool
            .get_message_by_name("databricks.zerobus.CloseStreamSignal")
            .unwrap();
        let dyn_close =
            DynamicMessage::decode(close_desc, close_sig.encode_to_vec().as_slice()).unwrap();
        assert!(dyn_close.has_field_by_name("duration"));
    }
}

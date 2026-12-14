use proptest::prelude::*;
use prost::Message;
use prost_types::FileDescriptorSet;
use serde_json::Value;
use zerobus_proto::pb::databricks::zerobus::{EphemeralStreamRequest, InsertRecordsRequest};
use zerobus_proto::{ProtoSchema, TableIdentifier, TableSchema};

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn table_identifier_parse_never_panics(raw in ".*") {
        let _ = TableIdentifier::parse(&raw);
    }

    #[test]
    fn sql_ddl_parser_never_panics(ddl in ".*") {
        let _ = TableSchema::from_sql_ddl(&ddl, None);
    }

    #[test]
    fn uc_json_parser_never_panics(raw in ".*") {
        let val = match serde_json::from_str::<Value>(&raw) {
            Ok(v) => v,
            Err(_) => Value::String(raw),
        };
        let _ = ProtoSchema::from_uc_json(&val);
    }

    #[test]
    fn protobuf_wire_decoders_never_panic(bytes in prop::collection::vec(any::<u8>(), 0..512)) {
        let _ = EphemeralStreamRequest::decode(bytes.as_slice());
        let _ = InsertRecordsRequest::decode(bytes.as_slice());
        let _ = FileDescriptorSet::decode(bytes.as_slice());
    }
}

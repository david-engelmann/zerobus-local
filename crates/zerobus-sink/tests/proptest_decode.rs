use proptest::prelude::*;
use serde_json::Value;
use zerobus_proto::TableSchema;
use zerobus_sink::{decode_proto_record, validate_and_convert_json_batch};

fn sample_schema() -> TableSchema {
    TableSchema::from_sql_ddl(
        "CREATE TABLE main.telemetry.events (event_id STRING NOT NULL, count BIGINT, ok BOOLEAN) USING DELTA;",
        None,
    )
    .expect("valid DDL")
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn proto_and_json_validators_never_panic(
        desc in prop::collection::vec(any::<u8>(), 0..256),
        payload in prop::collection::vec(any::<u8>(), 0..256),
        raw_json in ".*",
    ) {
        let schema = sample_schema();
        let _ = decode_proto_record(&schema, Some(&desc), &payload);
        let _ = decode_proto_record(&schema, None, &payload);
        if let Ok(val) = serde_json::from_str::<Value>(&raw_json) {
            let _ = validate_and_convert_json_batch(&schema, &[val]);
        }
    }
}

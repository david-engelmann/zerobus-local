use proptest::prelude::*;
use serde_json::Value;
use zerobus_proto::TableSchema;
use zerobus_sink::{
    decode_avro_record, decode_proto_record, validate_and_convert_json_batch, validate_avro_schema,
};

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

    #[test]
    fn avro_schema_and_datum_decoders_never_panic(
        raw_schema in ".*",
        payload in prop::collection::vec(any::<u8>(), 0..256),
    ) {
        let schema = sample_schema();
        let _ = validate_avro_schema(&schema, &raw_schema);
        let valid_avro = r#"{"type":"record","name":"Event","fields":[{"name":"event_id","type":"string"},{"name":"count","type":["null","long"]},{"name":"ok","type":["null","boolean"]}]}"#;
        if let Ok(parsed) = validate_avro_schema(&schema, valid_avro) {
            let _ = decode_avro_record(&schema, &parsed, &payload);
        }
    }
}

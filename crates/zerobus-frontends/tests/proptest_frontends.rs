use proptest::prelude::*;
use zerobus_frontends::grpc::parse_records_json_or_ndjson;
use zerobus_frontends::kafka::decode_kafka_record_set;
use zerobus_frontends::mqtt::{
    parse_mqtt_connect_credentials, parse_mqtt_packet, parse_publish_v5,
};

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn kafka_mqtt_and_json_decoders_never_panic(
        bytes in prop::collection::vec(any::<u8>(), 0..512),
        qos in 0u8..=3u8,
    ) {
        let _ = parse_records_json_or_ndjson(&bytes);
        let _ = decode_kafka_record_set(&bytes);
        let _ = parse_mqtt_connect_credentials(&bytes);
        let _ = parse_publish_v5(&bytes, qos);
        if let Ok((hdr, payload)) = parse_mqtt_packet(&bytes) {
            let pkt_qos = (hdr >> 1) & 0x03;
            let _ = parse_publish_v5(payload, pkt_qos);
            let _ = parse_mqtt_connect_credentials(payload);
        }
    }
}

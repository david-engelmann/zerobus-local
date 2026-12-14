use proptest::prelude::*;
use zerobus_vcr::{contains_unscrubbed_secrets, scrub_secrets};

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn scrubber_and_leak_detector_never_panic(raw in ".*") {
        let scrubbed = scrub_secrets(&raw);
        let _ = contains_unscrubbed_secrets(&raw);
        let _ = contains_unscrubbed_secrets(&scrubbed);
    }

    #[test]
    fn planted_synthetic_tokens_and_hosts_are_scrubbed(
        prefix in "[a-z ]{0,16}",
        host_sub in "[a-z0-9-]{3,12}",
        dapi_hex in "[a-f0-9]{16,32}",
        suffix in "[a-z0-9 ]{0,16}",
    ) {
        let tok = format!("dapi{dapi_hex}");
        let host = format!("{host_sub}.cloud.databricks.com");
        let sample = format!("{prefix} Authorization: Bearer {tok} https://{host}/api {suffix}");
        let scrubbed = scrub_secrets(&sample);
        prop_assert!(!scrubbed.contains(&tok));
        prop_assert!(!scrubbed.contains(&host));
        prop_assert!(!contains_unscrubbed_secrets(&scrubbed));
    }
}

#[test]
fn unicode_boundary_before_email_or_workspace_host_does_not_panic() {
    assert_eq!(scrub_secrets("¡@"), "¡@");
    assert_eq!(scrub_secrets("¡a@example.com"), "¡[REDACTED_EMAIL]");
    assert_eq!(
        scrub_secrets("¡ws.cloud.databricks.com"),
        "¡[REDACTED_WORKSPACE]"
    );
}

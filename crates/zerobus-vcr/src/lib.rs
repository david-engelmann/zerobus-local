//! Token-scrubbing HTTP/gRPC VCR recorder and offline conformance harness.

pub mod cassette;
pub mod scrub;

use thiserror::Error;

pub use cassette::{
    diff_json_shape, ReplayOptions, ReplayReport, VcrCassette, VcrInteraction, VcrRecorder,
    VcrReplayer, VcrRequest, VcrResponse,
};
pub use scrub::{contains_unscrubbed_secrets, inspect_jwt_claims_shape, scrub_json, scrub_secrets};

#[derive(Debug, Error)]
pub enum VcrError {
    #[error("VCR I/O error: {0}")]
    Io(String),
    #[error("VCR serialization error: {0}")]
    Serialization(String),
    #[error("cassette '{0}' contains unscrubbed secret or Databricks workspace hostname")]
    UnscrubbedSecret(String),
    #[error("VCR replay mismatch: {0}")]
    Replay(String),
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;
    use serde_json::json;
    use std::collections::BTreeMap;
    use tempfile::TempDir;

    #[test]
    fn scrubs_tokens_secrets_and_databricks_hostnames() {
        let raw = "POST https://adb-123456.azuredatabricks.net/oidc/v1/token Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJzcCJ9.sig client_secret=super-secret-value host=dbc-abc.cloud.databricks.com pat=dapi0123456789abcdef0123456789ab uri=s3://my-uc-bucket/path user=admin@databricks.com";
        let scrubbed = scrub_secrets(raw);
        assert!(!scrubbed.contains("super-secret-value"));
        assert!(!scrubbed.contains("azuredatabricks.net"));
        assert!(!scrubbed.contains("cloud.databricks.com"));
        assert!(!scrubbed.contains("eyJhbGciOiJIUzI1NiJ9"));
        assert!(!scrubbed.contains("dapi0123456789"));
        assert!(!scrubbed.contains("s3://my-uc-bucket"));
        assert!(!scrubbed.contains("admin@databricks.com"));
        assert!(!contains_unscrubbed_secrets(&scrubbed));
    }

    #[test]
    fn inspects_jwt_claims_shape_with_sensitive_fields_redacted() {
        let payload = json!({
            "sub": "sp-12345",
            "iss": "https://dbc-123.cloud.databricks.com/oidc",
            "aud": "zerobus-ingest",
            "exp": 1_800_000_000u64,
            "scope": "all-apis"
        });
        let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(serde_json::to_vec(&payload).unwrap());
        let jwt = format!("eyJhbGciOiJIUzI1NiJ9.{b64}.signature");
        let shape = inspect_jwt_claims_shape(&jwt).unwrap();
        assert_eq!(shape["sub"], "[REDACTED]");
        assert_eq!(shape["iss"], "[REDACTED]");
        assert_eq!(shape["aud"], "zerobus-ingest");
        assert_eq!(shape["scope"], "all-apis");
    }

    #[test]
    fn recorder_scrubs_before_disk_write_and_replayer_audits() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("oauth.json");

        let mut recorder =
            VcrRecorder::new("Captured against https://dbc-999.cloud.databricks.com");
        let mut req_headers = BTreeMap::new();
        req_headers.insert(
            "Authorization".into(),
            "Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJzcCJ9.sig".into(),
        );
        recorder.record(VcrInteraction {
            name: "oauth-token".into(),
            protocol: Some("http".into()),
            request: VcrRequest {
                method: "POST".into(),
                path: "/oidc/v1/token".into(),
                headers: req_headers,
                body: Some(json!({
                    "grant_type": "client_credentials",
                    "client_id": "sp-agent-ingest",
                    "client_secret": "real-prod-secret"
                })),
            },
            response: VcrResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: Some(json!({
                    "access_token": "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJzcCJ9.sig",
                    "token_type": "Bearer",
                    "expires_in": 3600,
                    "storage_location": "s3://secret-bucket/warehouse"
                })),
            },
            grpc_code: None,
            grpc_message: None,
            grpc_status_details_b64: None,
            grpc_error_info: None,
            response_metadata: None,
            extra: None,
        });
        recorder.save_to_file(&file).unwrap();

        let disk_text = std::fs::read_to_string(&file).unwrap();
        assert!(!disk_text.contains("real-prod-secret"));
        assert!(!disk_text.contains("cloud.databricks.com"));
        assert!(!disk_text.contains("s3://secret-bucket"));

        let replayer = VcrReplayer::new(dir.path());
        let loaded = replayer.load_and_audit().unwrap();
        assert_eq!(loaded.len(), 1);

        // Dirty cassette with leaked hostname must be rejected by load_and_audit
        std::fs::write(
            dir.path().join("dirty.json"),
            r#"{"version":"1","description":"https://adb-1.azuredatabricks.net","interactions":[]}"#,
        )
        .unwrap();
        assert!(matches!(
            replayer.load_and_audit(),
            Err(VcrError::UnscrubbedSecret(_))
        ));
    }

    #[test]
    fn planted_secrets_are_scrubbed_and_detected_across_all_categories() {
        let raw_samples = [
            ("bearer", "Authorization: Bearer fake-bearer-token-987654321"),
            ("basic", "Authorization: Basic ZmFrZTpzZWNyZXQ="),
            ("dapi", "pat=dapi0123456789abcdef0123456789ab"),
            ("dose", "oauth=dose0123456789abcdef0123456789ab"),
            ("aws_key", "aws_key=AKIAIOSFODNN7EXAMPLE"),
            (
                "jwt",
                "token=eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJzcCJ9.sigvalue1234",
            ),
            (
                "presigned_s3",
                "https://bucket.r2.cloudflarestorage.com/obj?X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2Fus&X-Amz-Signature=deadbeefcafebabe1234&X-Amz-Security-Token=FwoGZXIv",
            ),
            (
                "presigned_sas",
                "https://acct.blob.core.windows.net/c/b?sv=2023-01-01&se=2026-12-31&sp=rw&sig=abc123def456",
            ),
            ("email", "contact=engineer@example.com"),
            (
                "workspace_host",
                "https://dbc-deadbeef-1234.cloud.databricks.com/oidc/v1/token",
            ),
            (
                "zerobus_host",
                "https://7474650857898981.zerobus.us-west-2.cloud.databricks.com",
            ),
            ("s3_uri", "s3://databricks-explorer/warehouse/events"),
        ];

        for (label, sample) in raw_samples {
            assert!(
                contains_unscrubbed_secrets(sample),
                "detector missed unredacted {label}: {sample}"
            );
            let cleaned = scrub_secrets(sample);
            assert!(
                !contains_unscrubbed_secrets(&cleaned),
                "scrubber left secret behind for {label}: {cleaned}"
            );
        }

        // Verify inspect_jwt_claims_shape redacts pctx, private_metadata, idm, sub, iss, jti
        let payload = json!({
            "sub": "sp-secret",
            "iss": "https://dbc-999.cloud.databricks.com/oidc",
            "jti": "jti-123",
            "idm": "CAEQARj",
            "pctx": "sensitive-proto-context-blob",
            "private_metadata": "sensitive-private-metadata-blob",
            "aud": ["workspaces/123/zerobusDirectWriteApi"],
            "scope": "all-apis"
        });
        let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(serde_json::to_vec(&payload).unwrap());
        let jwt = format!("eyJhbGciOiJIUzI1NiJ9.{b64}.signature");
        let shape = inspect_jwt_claims_shape(&jwt).unwrap();
        for key in ["sub", "iss", "jti", "idm", "pctx", "private_metadata"] {
            assert_eq!(shape[key], "[REDACTED]", "expected {key} redacted");
        }
    }

    #[test]
    fn diff_json_shape_flags_missing_keys_and_type_mismatches() {
        let exp = json!({
            "access_token": "[REDACTED]",
            "expires_in": 3600,
            "nested": { "ok": true }
        });
        let act = json!({
            "access_token": "tok",
            "expires_in": "3600",
            "nested": {}
        });
        let diffs = diff_json_shape(&exp, &act, "");
        assert_eq!(diffs.len(), 2);
        assert!(diffs.iter().any(|d| d.contains("expires_in")));
        assert!(diffs.iter().any(|d| d.contains("nested.ok")));
    }
}

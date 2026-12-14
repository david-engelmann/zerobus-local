use proptest::prelude::*;
use zerobus_auth::{AuthConfig, AuthManager, OAuthTokenRequest, PrincipalPolicy};
use zerobus_proto::TableIdentifier;

fn test_auth_manager() -> AuthManager {
    AuthManager::new(
        &AuthConfig {
            issuer: "http://127.0.0.1:8080/oidc/v1/token".into(),
            jwt_secret: "proptest-dev-signing-secret-32-bytes!".into(),
            token_ttl_secs: 3600,
            require_auth: true,
        },
        vec![PrincipalPolicy {
            client_id: "sp-fuzz".into(),
            client_secret: "fuzz-secret".into(),
            workspace_access: true,
            grants: vec![
                "USE_CATALOG:main".into(),
                "USE_SCHEMA:main.telemetry".into(),
                "MODIFY:main.telemetry.events".into(),
                "SELECT:main.telemetry.events".into(),
            ],
        }],
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn bearer_and_authorization_details_parsers_never_panic(
        token in ".*",
        auth_header in proptest::option::of(".*"),
        auth_details in ".*",
    ) {
        let auth = test_auth_manager();
        let tbl = TableIdentifier::parse("main.telemetry.events").expect("valid table");

        let _ = auth.authenticate_bearer(Some(&token));
        let _ = auth.authorize_ingest(Some(&token), &tbl);

        let _ = auth.exchange_client_credentials(
            &OAuthTokenRequest {
                grant_type: "client_credentials".into(),
                client_id: Some("sp-fuzz".into()),
                client_secret: Some("fuzz-secret".into()),
                scope: None,
                resource: None,
                authorization_details: Some(auth_details),
            },
            auth_header.as_deref(),
        );
    }
}

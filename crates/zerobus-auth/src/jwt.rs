use chrono::Utc;
use jsonwebtoken::{decode, encode, Algorithm, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};

use crate::AuthError;

/// JWT claims minted by `/oidc/v1/token` and verified on every ingest/metadata request.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Claims {
    pub sub: String,
    pub iss: String,
    pub aud: String,
    pub exp: usize,
    pub iat: usize,
    #[serde(default)]
    pub scope: String,
    #[serde(default)]
    pub authorization_details: Option<String>,
}

/// OAuth 2.0 `client_credentials` token request payload.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OAuthTokenRequest {
    pub grant_type: String,
    #[serde(default)]
    pub client_id: Option<String>,
    #[serde(default)]
    pub client_secret: Option<String>,
    #[serde(default)]
    pub scope: Option<String>,
    #[serde(default)]
    pub resource: Option<String>,
    #[serde(default)]
    pub authorization_details: Option<String>,
}

/// Standard OAuth 2.0 token response returned by `POST /oidc/v1/token`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OAuthTokenResponse {
    pub access_token: String,
    pub token_type: String,
    pub expires_in: u64,
    pub scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization_details: Option<serde_json::Value>,
}

/// HS256 JWT issuer and validator.
#[derive(Clone)]
pub struct TokenService {
    issuer: String,
    encoding_key: EncodingKey,
    decoding_key: DecodingKey,
    default_ttl_secs: u64,
}

impl TokenService {
    pub fn new(issuer: impl Into<String>, secret: &str, default_ttl_secs: u64) -> Self {
        Self {
            issuer: issuer.into(),
            encoding_key: EncodingKey::from_secret(secret.as_bytes()),
            decoding_key: DecodingKey::from_secret(secret.as_bytes()),
            default_ttl_secs,
        }
    }

    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    /// Mint a signed JWT for `subject` with default configured TTL.
    pub fn mint_token(
        &self,
        subject: &str,
        scope: Option<&str>,
        authorization_details: Option<String>,
    ) -> Result<OAuthTokenResponse, AuthError> {
        self.mint_token_with_ttl(
            subject,
            scope,
            authorization_details,
            self.default_ttl_secs as i64,
        )
    }

    /// Mint a signed JWT with an explicit signed TTL in seconds (negative TTL yields expired JWTs for tests).
    pub fn mint_token_with_ttl(
        &self,
        subject: &str,
        scope: Option<&str>,
        authorization_details: Option<String>,
        ttl_secs: i64,
    ) -> Result<OAuthTokenResponse, AuthError> {
        let now = Utc::now().timestamp();
        let exp = (now + ttl_secs).max(0) as usize;
        let iat = now.max(0) as usize;
        let scope_str = scope.unwrap_or("all-apis").to_string();

        let authorization_details_json = authorization_details
            .as_deref()
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok());

        let claims = Claims {
            sub: subject.to_string(),
            iss: self.issuer.clone(),
            aud: "zerobus-ingest".to_string(),
            exp,
            iat,
            scope: scope_str.clone(),
            authorization_details,
        };

        let access_token = encode(&Header::new(Algorithm::HS256), &claims, &self.encoding_key)
            .map_err(|e| AuthError::TokenIssue(e.to_string()))?;

        Ok(OAuthTokenResponse {
            access_token,
            token_type: "Bearer".to_string(),
            expires_in: ttl_secs.max(0) as u64,
            scope: scope_str,
            authorization_details: authorization_details_json,
        })
    }

    /// Verify signature, issuer, audience, and expiration with zero leeway.
    pub fn verify_token(&self, token: &str) -> Result<Claims, AuthError> {
        let mut validation = Validation::new(Algorithm::HS256);
        validation.leeway = 0;
        validation.validate_exp = true;
        validation.set_audience(&["zerobus-ingest"]);
        validation.set_issuer(&[self.issuer.as_str()]);

        let data = decode::<Claims>(token, &self.decoding_key, &validation)
            .map_err(|e| AuthError::InvalidToken(e.to_string()))?;
        Ok(data.claims)
    }
}

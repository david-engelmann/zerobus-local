use std::collections::HashMap;

use base64::Engine;
use serde::{Deserialize, Serialize};
use zerobus_proto::TableIdentifier;

use crate::config::{AuthConfig, PrincipalPolicy};
use crate::jwt::{Claims, OAuthTokenRequest, OAuthTokenResponse, TokenService};
use crate::AuthError;

/// Unity Catalog privileges required for table operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Privilege {
    UseCatalog,
    UseSchema,
    Modify,
    Select,
}

/// Build the exact Databricks Zerobus `authorization_details` JSON array for `POST /oidc/v1/token`.
pub fn build_zerobus_authorization_details(table: &TableIdentifier) -> String {
    serde_json::json!([
        {
            "type": "unity_catalog_privileges",
            "privileges": ["USE CATALOG"],
            "object_type": "CATALOG",
            "object_full_path": table.catalog,
        },
        {
            "type": "unity_catalog_privileges",
            "privileges": ["USE SCHEMA"],
            "object_type": "SCHEMA",
            "object_full_path": format!("{}.{}", table.catalog, table.schema),
        },
        {
            "type": "unity_catalog_privileges",
            "privileges": ["SELECT", "MODIFY"],
            "object_type": "TABLE",
            "object_full_path": table.full_name(),
            "operations": ["zerobuswrite"],
        }
    ])
    .to_string()
}

/// Evaluate whether `policy` holds all four UC ingest privileges (`USE_CATALOG`, `USE_SCHEMA`, `MODIFY`, `SELECT`).
pub fn has_ingest_access(
    policy: &PrincipalPolicy,
    table: &TableIdentifier,
) -> Result<(), AuthError> {
    let required = [
        (
            Privilege::UseCatalog,
            format!("USE_CATALOG:{}", table.catalog),
        ),
        (
            Privilege::UseSchema,
            format!("USE_SCHEMA:{}.{}", table.catalog, table.schema),
        ),
        (Privilege::Modify, format!("MODIFY:{}", table.full_name())),
        (Privilege::Select, format!("SELECT:{}", table.full_name())),
    ];
    for (privilege, grant) in required {
        if !policy.grants.iter().any(|g| grant_matches(g, &grant)) {
            return Err(AuthError::PermissionDenied {
                privilege,
                resource: grant,
            });
        }
    }
    Ok(())
}

/// Evaluate whether `policy` holds read privileges (`USE_CATALOG`, `USE_SCHEMA`, `SELECT`).
pub fn has_read_access(policy: &PrincipalPolicy, table: &TableIdentifier) -> Result<(), AuthError> {
    let required = [
        (
            Privilege::UseCatalog,
            format!("USE_CATALOG:{}", table.catalog),
        ),
        (
            Privilege::UseSchema,
            format!("USE_SCHEMA:{}.{}", table.catalog, table.schema),
        ),
        (Privilege::Select, format!("SELECT:{}", table.full_name())),
    ];
    for (privilege, grant) in required {
        if !policy.grants.iter().any(|g| grant_matches(g, &grant)) {
            return Err(AuthError::PermissionDenied {
                privilege,
                resource: grant,
            });
        }
    }
    Ok(())
}

/// Central authentication and UC RBAC evaluator shared across all frontends.
#[derive(Clone)]
pub struct AuthManager {
    token_service: TokenService,
    principals: HashMap<String, PrincipalPolicy>,
    require_auth: bool,
}

impl AuthManager {
    pub fn new(auth: &AuthConfig, principals: Vec<PrincipalPolicy>) -> Self {
        let map = principals
            .into_iter()
            .map(|p| (p.client_id.clone(), p))
            .collect();
        Self {
            token_service: TokenService::new(&auth.issuer, &auth.jwt_secret, auth.token_ttl_secs),
            principals: map,
            require_auth: auth.require_auth,
        }
    }

    pub fn require_auth(&self) -> bool {
        self.require_auth
    }

    pub fn token_service(&self) -> &TokenService {
        &self.token_service
    }

    /// Exchange OAuth 2.0 `client_credentials` (body or HTTP Basic header) for a signed JWT.
    pub fn exchange_client_credentials(
        &self,
        req: &OAuthTokenRequest,
        basic_header: Option<&str>,
    ) -> Result<OAuthTokenResponse, AuthError> {
        if req.grant_type != "client_credentials" {
            return Err(AuthError::UnsupportedGrantType(req.grant_type.clone()));
        }

        let (client_id, client_secret) = match (&req.client_id, &req.client_secret) {
            (Some(id), Some(secret)) => (id.clone(), secret.clone()),
            _ => parse_basic_credentials(basic_header).ok_or(AuthError::Unauthenticated)?,
        };

        let policy = self
            .principals
            .get(&client_id)
            .ok_or(AuthError::Unauthenticated)?;

        if !constant_time_eq(policy.client_secret.as_bytes(), client_secret.as_bytes()) {
            return Err(AuthError::Unauthenticated);
        }

        if let Some(raw_details) = req.authorization_details.as_deref() {
            validate_authorization_details(policy, raw_details)?;
        }

        self.token_service.mint_token(
            &policy.client_id,
            req.scope.as_deref(),
            req.authorization_details.clone(),
        )
    }

    /// Mint a token directly for a configured `client_id` (used by `zerobusd token mint`).
    pub fn mint_for_client(&self, client_id: &str) -> Result<OAuthTokenResponse, AuthError> {
        let policy = self
            .principals
            .get(client_id)
            .ok_or(AuthError::Unauthenticated)?;
        self.token_service.mint_token(&policy.client_id, None, None)
    }

    /// Verify a Bearer JWT string (stripping optional `Bearer ` prefix) and return its claims.
    pub fn authenticate_bearer(&self, header_or_token: Option<&str>) -> Result<Claims, AuthError> {
        let raw = header_or_token.ok_or(AuthError::Unauthenticated)?;
        let token = raw
            .strip_prefix("Bearer ")
            .or_else(|| raw.strip_prefix("bearer "))
            .unwrap_or(raw)
            .trim();
        if token.is_empty() {
            return Err(AuthError::Unauthenticated);
        }
        self.token_service.verify_token(token)
    }

    /// Authenticate and verify ingest privileges (`USE_CATALOG`, `USE_SCHEMA`, `MODIFY`, `SELECT`).
    pub fn authorize_ingest(
        &self,
        bearer: Option<&str>,
        table: &TableIdentifier,
    ) -> Result<Option<String>, AuthError> {
        if !self.require_auth {
            return Ok(None);
        }
        let claims = self.authenticate_bearer(bearer)?;
        if let Some(raw_details) = claims.authorization_details.as_deref() {
            validate_token_claims_for_table(raw_details, table)?;
        }
        let policy = self
            .principals
            .get(&claims.sub)
            .ok_or(AuthError::Unauthenticated)?;
        has_ingest_access(policy, table)?;
        Ok(Some(claims.sub))
    }

    /// Authenticate and verify read privileges (`USE_CATALOG`, `USE_SCHEMA`, `SELECT`).
    pub fn authorize_read(
        &self,
        bearer: Option<&str>,
        table: &TableIdentifier,
    ) -> Result<Option<String>, AuthError> {
        if !self.require_auth {
            return Ok(None);
        }
        let claims = self.authenticate_bearer(bearer)?;
        if let Some(raw_details) = claims.authorization_details.as_deref() {
            validate_token_claims_for_table(raw_details, table)?;
        }
        let policy = self
            .principals
            .get(&claims.sub)
            .ok_or(AuthError::Unauthenticated)?;
        has_read_access(policy, table)?;
        Ok(Some(claims.sub))
    }

    /// Authenticate and verify workspace entitlement + read privilege for Unity Catalog REST table APIs.
    pub fn authorize_uc_metadata(
        &self,
        bearer: Option<&str>,
        table: &TableIdentifier,
    ) -> Result<Option<String>, AuthError> {
        if !self.require_auth {
            return Ok(None);
        }
        let claims = self.authenticate_bearer(bearer)?;
        let policy = self
            .principals
            .get(&claims.sub)
            .ok_or(AuthError::Unauthenticated)?;
        if !policy.workspace_access {
            return Err(AuthError::ForbiddenWorkspaceApi);
        }
        has_read_access(policy, table)?;
        Ok(Some(claims.sub))
    }
}

fn parse_basic_credentials(header: Option<&str>) -> Option<(String, String)> {
    let raw = header?;
    let encoded = raw
        .strip_prefix("Basic ")
        .or_else(|| raw.strip_prefix("basic "))?
        .trim();
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .ok()?;
    let pair = String::from_utf8(decoded).ok()?;
    let (id, secret) = pair.split_once(':')?;
    Some((id.to_string(), secret.to_string()))
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[derive(Deserialize)]
struct AuthDetailEntry {
    #[serde(rename = "type")]
    detail_type: String,
    privileges: Vec<String>,
    object_full_path: String,
}

fn validate_authorization_details(policy: &PrincipalPolicy, raw: &str) -> Result<(), AuthError> {
    let entries: Vec<AuthDetailEntry> = serde_json::from_str(raw)
        .map_err(|e| AuthError::InvalidAuthorizationDetails(format!("invalid JSON: {e}")))?;
    if entries.is_empty() {
        return Err(AuthError::InvalidAuthorizationDetails(
            "authorization_details array must not be empty".into(),
        ));
    }
    for entry in entries {
        if entry.detail_type != "unity_catalog_privileges" {
            return Err(AuthError::InvalidAuthorizationDetails(format!(
                "unsupported authorization_details type '{}'",
                entry.detail_type
            )));
        }
        for priv_name in &entry.privileges {
            let norm = priv_name.trim().to_ascii_uppercase().replace(' ', "_");
            let grant = format!("{norm}:{}", entry.object_full_path);
            if !policy.grants.iter().any(|g| grant_matches(g, &grant)) {
                return Err(AuthError::InvalidAuthorizationDetails(format!(
                    "principal '{}' lacks requested grant '{grant}'",
                    policy.client_id
                )));
            }
        }
    }
    Ok(())
}

fn validate_token_claims_for_table(
    raw_details: &str,
    table: &TableIdentifier,
) -> Result<(), AuthError> {
    let entries: Vec<AuthDetailEntry> = serde_json::from_str(raw_details)
        .map_err(|e| AuthError::InvalidAuthorizationDetails(format!("invalid JSON: {e}")))?;
    let target_full = table.full_name();
    let table_covered = entries.iter().any(|e| {
        e.object_full_path == target_full
            && e.privileges
                .iter()
                .any(|p| p.eq_ignore_ascii_case("SELECT"))
    });
    if !table_covered {
        return Err(AuthError::TokenScopeMissingPrivilege { table: target_full });
    }
    Ok(())
}

fn grant_matches(held: &str, required: &str) -> bool {
    if held == required {
        return true;
    }
    let Some((held_priv, held_res)) = held.split_once(':') else {
        return false;
    };
    let Some((req_priv, req_res)) = required.split_once(':') else {
        return false;
    };
    if held_priv != req_priv {
        return false;
    }
    if held_res == "*" {
        return true;
    }
    if let Some(prefix) = held_res.strip_suffix(".*") {
        return req_res == prefix
            || req_res
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with('.'));
    }
    false
}

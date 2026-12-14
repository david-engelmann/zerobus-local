use base64::Engine;
use serde_json::{Map, Value};

const REDACTED: &str = "[REDACTED]";
const REDACTED_HOST: &str = "[REDACTED_WORKSPACE]";
const REDACTED_JWT: &str = "[REDACTED_JWT]";
const REDACTED_DB_TOKEN: &str = "[REDACTED_DATABRICKS_TOKEN]";
const REDACTED_AWS_KEY: &str = "[REDACTED_AWS_KEY]";
const REDACTED_URI: &str = "[REDACTED_STORAGE_URI]";
const REDACTED_EMAIL: &str = "[REDACTED_EMAIL]";

const SENSITIVE_JSON_KEYS: &[&str] = &[
    "client_secret",
    "access_token",
    "refresh_token",
    "authorization",
    "storage_location",
    "owner",
    "created_by",
    "updated_by",
    "metastore_id",
    "workspace_id",
    "securable_id",
    "x-databricks-org-id",
    "set-cookie",
    "pctx",
    "private_metadata",
    "idm",
    "aws_access_key_id",
    "aws_secret_access_key",
    "aws_session_token",
    "x-amz-signature",
    "x-amz-credential",
    "x-amz-security-token",
    "signature",
    "sig",
    "password",
    "token",
    "secret",
];

const QUERY_SECRET_KEYS: &[&str] = &[
    "client_secret",
    "access_token",
    "X-Amz-Signature",
    "X-Amz-Credential",
    "X-Amz-Security-Token",
    "AWSAccessKeyId",
    "Signature",
    "sig",
    "se",
    "sp",
    "sv",
];

/// Automatically strip bearer tokens, Basic credentials, JWTs, `client_secret`, `access_token`,
/// Databricks PAT/OAuth prefixes (`dapi...`, `dose...`), AWS access keys (`AKIA...`/`ASIA...`),
/// pre-signed URL query parameters (`X-Amz-*`, `Signature=`, Azure SAS `sig=`/`se=`/`sp=`/`sv=`),
/// cloud storage URIs (`s3://`, `abfss://`, `gs://`), email addresses,
/// and Databricks workspace hostnames (`*.cloud.databricks.com`, `*.azuredatabricks.net`, `*.gcp.databricks.com`).
pub fn scrub_secrets(raw: &str) -> String {
    let mut s = scrub_auth_scheme(raw, "Bearer ", REDACTED);
    s = scrub_auth_scheme(&s, "bearer ", REDACTED);
    s = scrub_auth_scheme(&s, "Basic ", REDACTED);
    s = scrub_auth_scheme(&s, "basic ", REDACTED);
    for key in QUERY_SECRET_KEYS {
        s = scrub_query_param(&s, key);
    }
    s = scrub_workspace_hosts(&s);
    s = scrub_bare_jwts(&s);
    s = scrub_prefixed_tokens(&s);
    s = scrub_aws_access_keys(&s);
    s = scrub_storage_uris(&s);
    s = scrub_emails(&s);
    s
}

/// Recursively scrub JSON values (sensitive keys and string contents).
pub fn scrub_json(val: &Value) -> Value {
    match val {
        Value::String(s) => Value::String(scrub_secrets(s)),
        Value::Array(arr) => Value::Array(arr.iter().map(scrub_json).collect()),
        Value::Object(map) => {
            let mut out = Map::with_capacity(map.len());
            for (k, v) in map {
                let lower = k.to_ascii_lowercase();
                if SENSITIVE_JSON_KEYS.contains(&lower.as_str()) {
                    if let Some(s) = v.as_str() {
                        if lower == "authorization" && s.to_ascii_lowercase().starts_with("bearer ")
                        {
                            out.insert(k.clone(), Value::String(format!("Bearer {REDACTED}")));
                        } else if lower == "authorization"
                            && s.to_ascii_lowercase().starts_with("basic ")
                        {
                            out.insert(k.clone(), Value::String(format!("Basic {REDACTED}")));
                        } else {
                            out.insert(k.clone(), Value::String(REDACTED.to_string()));
                        }
                    } else {
                        out.insert(k.clone(), Value::String(REDACTED.to_string()));
                    }
                } else {
                    out.insert(k.clone(), scrub_json(v));
                }
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

/// Decode a JWT payload (claims only, discarding header/signature) and scrub sensitive string claims
/// (`sub`, `iss`, `jti`, emails, hostnames) so claim schema can be captured safely to disk.
pub fn inspect_jwt_claims_shape(jwt: &str) -> Option<Value> {
    let mut parts = jwt.trim().split('.');
    let _header = parts.next()?;
    let payload_b64 = parts.next()?;
    let _sig = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload_b64)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(payload_b64))
        .ok()?;
    let mut val: Value = serde_json::from_slice(&decoded).ok()?;
    if let Some(obj) = val.as_object_mut() {
        for key in [
            "sub",
            "iss",
            "jti",
            "azp",
            "tid",
            "pctx",
            "private_metadata",
            "idm",
            "oid",
            "email",
        ] {
            if obj.contains_key(key) {
                obj.insert(key.to_string(), Value::String(REDACTED.to_string()));
            }
        }
    }
    Some(scrub_json(&val))
}

/// Returns true if a serialized cassette still contains unscrubbed tokens, secrets, AWS keys,
/// pre-signed URL parameters, storage URIs, emails, or Databricks hostnames.
pub fn contains_unscrubbed_secrets(raw: &str) -> bool {
    let lower = raw.to_ascii_lowercase();
    if lower.contains(".cloud.databricks.com")
        || lower.contains(".azuredatabricks.net")
        || lower.contains(".gcp.databricks.com")
        || lower.contains("s3://")
        || lower.contains("abfss://")
        || lower.contains("gs://")
    {
        return true;
    }

    for marker in [
        "bearer ",
        "basic ",
        "client_secret=",
        "access_token=",
        "x-amz-signature=",
        "x-amz-credential=",
        "x-amz-security-token=",
        "awsaccesskeyid=",
        "signature=",
        "&sig=",
        "?sig=",
        "\"pctx\":",
        "\"private_metadata\":",
        "\"idm\":",
    ] {
        let mut search_from = 0usize;
        while let Some(rel_idx) = lower[search_from..].find(marker) {
            let mut val_start = search_from + rel_idx + marker.len();
            if marker.ends_with(':') {
                let trimmed = raw[val_start..].trim_start();
                val_start = raw.len() - trimmed.len();
                if let Some(after_quote) = raw[val_start..].strip_prefix('"') {
                    if !after_quote.starts_with(REDACTED) {
                        return true;
                    }
                    search_from = val_start + 1;
                    continue;
                }
            }
            let rest = raw[val_start..].trim_start();
            if !rest.starts_with(REDACTED)
                && !rest.starts_with(REDACTED_JWT)
                && !rest.starts_with(REDACTED_DB_TOKEN)
                && !rest.starts_with(REDACTED_AWS_KEY)
                && !rest.is_empty()
            {
                return true;
            }
            search_from = val_start;
        }
    }

    for token in
        raw.split(|c: char| !(c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.'))
    {
        if token.starts_with("eyJ") && token.split('.').count() == 3 && token.len() > 20 {
            return true;
        }
        if (token.starts_with("dapi") || token.starts_with("dose"))
            && token.len() >= 16
            && token[4..]
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        {
            return true;
        }
        if is_aws_access_key(token) {
            return true;
        }
    }

    // Check email addresses
    for word in raw.split(|c: char| {
        c.is_whitespace() || c == '"' || c == '\'' || c == ',' || c == '<' || c == '>'
    }) {
        if let Some((local, domain)) = word.split_once('@') {
            if !local.is_empty() && domain.contains('.') && !domain.contains('[') {
                return true;
            }
        }
    }

    false
}

fn scrub_auth_scheme(input: &str, prefix: &str, replacement: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(idx) = rest.find(prefix) {
        out.push_str(&rest[..idx + prefix.len()]);
        let after = &rest[idx + prefix.len()..];
        let tok_end = after
            .find(|c: char| c.is_whitespace() || c == '"' || c == '\'' || c == ',' || c == '\x01')
            .unwrap_or(after.len());
        out.push_str(replacement);
        rest = &after[tok_end..];
    }
    out.push_str(rest);
    out
}

fn scrub_query_param(input: &str, key: &str) -> String {
    let needle = format!("{key}=").to_ascii_lowercase();
    let mut current = input.to_string();
    let mut search_from = 0usize;
    while let Some(rel_idx) = current[search_from..].to_ascii_lowercase().find(&needle) {
        let idx = search_from + rel_idx;
        let boundary_ok = idx == 0 || {
            let prev = current.as_bytes()[idx - 1];
            !(prev.is_ascii_alphanumeric() || prev == b'_' || prev == b'-')
        };
        if !boundary_ok {
            search_from = idx + needle.len();
            continue;
        }
        let val_start = idx + needle.len();
        let after = &current[val_start..];
        let val_end_rel = after
            .find(|c: char| c == '&' || c.is_whitespace() || c == '"' || c == '\'' || c == ',')
            .unwrap_or(after.len());
        let mut next = String::with_capacity(current.len());
        next.push_str(&current[..val_start]);
        next.push_str(REDACTED);
        next.push_str(&current[val_start + val_end_rel..]);
        search_from = val_start + REDACTED.len();
        current = next;
    }
    current
}

fn is_aws_access_key(token: &str) -> bool {
    token.len() == 20
        && (token.starts_with("AKIA") || token.starts_with("ASIA"))
        && token[4..]
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
}

fn scrub_aws_access_keys(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut i = 0usize;
    let bytes = input.as_bytes();
    while i < bytes.len() {
        let prev_ok = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
        if prev_ok
            && i + 20 <= bytes.len()
            && (input[i..].starts_with("AKIA") || input[i..].starts_with("ASIA"))
        {
            let cand = &input[i..i + 20];
            let next_ok = i + 20 == bytes.len()
                || !(bytes[i + 20].is_ascii_alphanumeric() || bytes[i + 20] == b'_');
            if next_ok && is_aws_access_key(cand) {
                out.push_str(REDACTED_AWS_KEY);
                i += 20;
                continue;
            }
        }
        let ch = input[i..].chars().next().unwrap_or('\0');
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn scrub_workspace_hosts(input: &str) -> String {
    let mut current = input.to_string();
    for suffix in [
        ".cloud.databricks.com",
        ".azuredatabricks.net",
        ".gcp.databricks.com",
    ] {
        while let Some(sfx_idx) = current.to_ascii_lowercase().find(suffix) {
            let before = &current[..sfx_idx];
            let host_start = before
                .char_indices()
                .rfind(|&(_, c)| !(c.is_ascii_alphanumeric() || c == '-' || c == '.'))
                .map(|(i, c)| i + c.len_utf8())
                .unwrap_or(0);
            let host_end = sfx_idx + suffix.len();
            let mut next = String::with_capacity(current.len());
            next.push_str(&current[..host_start]);
            next.push_str(REDACTED_HOST);
            next.push_str(&current[host_end..]);
            current = next;
        }
    }
    current
}

fn scrub_bare_jwts(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut i = 0usize;
    let bytes = input.as_bytes();
    while i < bytes.len() {
        if input[i..].starts_with("eyJ") {
            let mut end = i;
            while end < bytes.len()
                && (bytes[end].is_ascii_alphanumeric()
                    || bytes[end] == b'-'
                    || bytes[end] == b'_'
                    || bytes[end] == b'.')
            {
                end += 1;
            }
            let cand = &input[i..end];
            if cand.split('.').count() == 3 && cand.len() > 20 {
                out.push_str(REDACTED_JWT);
                i = end;
                continue;
            }
        }
        let ch = input[i..].chars().next().unwrap_or('\0');
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn scrub_prefixed_tokens(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut i = 0usize;
    let bytes = input.as_bytes();
    while i < bytes.len() {
        let prev_ok = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
        if prev_ok && (input[i..].starts_with("dapi") || input[i..].starts_with("dose")) {
            let mut end = i + 4;
            while end < bytes.len()
                && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'-' || bytes[end] == b'_')
            {
                end += 1;
            }
            if end - i >= 16 {
                out.push_str(REDACTED_DB_TOKEN);
                i = end;
                continue;
            }
        }
        let ch = input[i..].chars().next().unwrap_or('\0');
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn scrub_storage_uris(input: &str) -> String {
    let mut current = input.to_string();
    for scheme in ["s3://", "abfss://", "gs://"] {
        while let Some(idx) = current.to_ascii_lowercase().find(scheme) {
            let after = &current[idx..];
            let end_rel = after
                .find(|c: char| c.is_whitespace() || c == '"' || c == '\'' || c == ',')
                .unwrap_or(after.len());
            let mut next = String::with_capacity(current.len());
            next.push_str(&current[..idx]);
            next.push_str(REDACTED_URI);
            next.push_str(&current[idx + end_rel..]);
            current = next;
        }
    }
    current
}

fn scrub_emails(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(at_idx) = rest.find('@') {
        let before = &rest[..at_idx];
        let local_start = before
            .char_indices()
            .rfind(|&(_, c)| {
                !(c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-' || c == '+')
            })
            .map(|(i, c)| i + c.len_utf8())
            .unwrap_or(0);
        let after = &rest[at_idx + 1..];
        let domain_end = after
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '.' || c == '-'))
            .unwrap_or(after.len());
        let local = &rest[local_start..at_idx];
        let domain = &after[..domain_end];
        if !local.is_empty() && domain.contains('.') && domain.len() >= 3 {
            out.push_str(&rest[..local_start]);
            out.push_str(REDACTED_EMAIL);
            rest = &after[domain_end..];
        } else {
            out.push_str(&rest[..at_idx + 1]);
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

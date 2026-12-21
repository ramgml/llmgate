//! Client token authentication and authorization.
//! OWNER: control worker (initial implementation by lead in scaffold).

use crate::config::{Config, sha256_bytes};
use axum::http::HeaderMap;
use subtle::ConstantTimeEq;

#[derive(Clone, Debug)]
pub struct TokenCtx {
    pub id: String,
    pub allowed_routes: Vec<String>,
    pub rpm: Option<u32>,
    pub max_concurrent: Option<u32>,
    pub monthly_token_budget: Option<u64>,
    pub monthly_usd_budget: Option<f64>,
}

impl TokenCtx {
    pub fn allows_route(&self, route_id: &str) -> bool {
        crate::config::route_id_allowed(&self.allowed_routes, route_id)
    }
}

#[derive(Debug)]
pub enum AuthError {
    Missing,
    Invalid,
    Disabled,
    Expired,
}

impl AuthError {
    pub fn status(&self) -> axum::http::StatusCode {
        axum::http::StatusCode::UNAUTHORIZED
    }
    pub fn message(&self) -> &'static str {
        "invalid or missing API token"
    }
}

/// Extract token from `Authorization: Bearer <token>` or `x-api-key: <token>`.
///
/// The Authorization header must contain exactly an ASCII-whitespace separated
/// `Bearer` scheme (case-insensitive) and one token; empty or multiple values
/// are rejected.
pub fn extract_token(headers: &HeaderMap) -> Option<String> {
    if let Some(v) = headers.get(axum::http::header::AUTHORIZATION) {
        let Ok(s) = v.to_str() else {
            return None;
        };
        let mut parts = s.split_ascii_whitespace();
        let scheme = parts.next()?;
        let token = parts.next()?;
        if parts.next().is_some() || !scheme.eq_ignore_ascii_case("bearer") {
            return None;
        }
        return Some(token.to_string());
    }
    if let Some(v) = headers.get("x-api-key")
        && let Ok(s) = v.to_str()
        && !s.trim().is_empty()
    {
        return Some(s.trim().to_string());
    }
    None
}

/// Match the client token against configured tokens in constant time.
pub fn authenticate(cfg: &Config, headers: &HeaderMap) -> Result<TokenCtx, AuthError> {
    let raw = extract_token(headers).ok_or(AuthError::Missing)?;
    let digest = sha256_bytes(raw.as_bytes());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);

    let mut found = None;
    for t in &cfg.tokens {
        if let Some(hash) = t.token_hash
            && bool::from(hash.ct_eq(&digest))
        {
            found = Some(t);
        }
    }
    let t = found.ok_or(AuthError::Invalid)?;
    if !t.enabled {
        return Err(AuthError::Disabled);
    }
    if let Some(exp) = t.expires_at
        && now >= exp
    {
        return Err(AuthError::Expired);
    }
    Ok(TokenCtx {
        id: t.id.clone(),
        allowed_routes: t.allowed_routes.clone(),
        rpm: t.rpm,
        max_concurrent: t.max_concurrent,
        monthly_token_budget: t.monthly_token_budget,
        monthly_usd_budget: t.monthly_usd_budget,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::sha256_hex;

    fn cfg_with(token_hash_yaml: &str) -> Config {
        let yaml = format!(
            r#"
version: 1
providers:
  - id: p
    base_url: http://127.0.0.1:1
    auth: none
routes:
  - id: r
    match: "m"
    provider: p
    upstream_model: "m"
tokens:
  - id: u
    {token_hash_yaml}
    allowed_routes: ["r"]
"#
        );
        Config::parse_with_env(&yaml, |_| None).unwrap()
    }

    #[test]
    fn accepts_bearer_and_x_api_key() {
        let cfg = cfg_with(&format!("token_sha256: \"{}\"", sha256_hex(b"tok")));
        let mut h = HeaderMap::new();
        h.insert("authorization", "Bearer tok".parse().unwrap());
        let ctx = authenticate(&cfg, &h).unwrap();
        assert_eq!(ctx.id, "u");
        assert!(ctx.allows_route("r"));
        assert!(!ctx.allows_route("other"));

        let mut h = HeaderMap::new();
        h.insert("x-api-key", "tok".parse().unwrap());
        assert_eq!(authenticate(&cfg, &h).unwrap().id, "u");

        let mut h = HeaderMap::new();
        h.insert("authorization", "BEARER tok".parse().unwrap());
        assert_eq!(authenticate(&cfg, &h).unwrap().id, "u");

        let mut h = HeaderMap::new();
        h.insert("authorization", "  bearer\t  tok  ".parse().unwrap());
        assert_eq!(authenticate(&cfg, &h).unwrap().id, "u");
    }

    #[test]
    fn rejects_malformed_authorization_values() {
        let cfg = cfg_with(&format!("token_sha256: \"{}\"", sha256_hex(b"tok")));
        for value in [
            "Bearer",
            "Bearer   ",
            "Bearer tok extra",
            "Bearer\ttok\textra",
            "Basic tok",
        ] {
            let mut h = HeaderMap::new();
            h.insert("authorization", value.parse().unwrap());
            assert!(
                authenticate(&cfg, &h).is_err(),
                "should reject authorization {value:?}"
            );
        }

        // A malformed Authorization header does not fall back to x-api-key.
        let mut h = HeaderMap::new();
        h.insert("authorization", "Bearer tok extra".parse().unwrap());
        h.insert("x-api-key", "tok".parse().unwrap());
        assert!(authenticate(&cfg, &h).is_err());

        let mut h = HeaderMap::new();
        h.insert("x-api-key", "   ".parse().unwrap());
        assert!(matches!(authenticate(&cfg, &h), Err(AuthError::Missing)));
    }

    #[test]
    fn auth_errors_use_generic_message() {
        for err in [
            AuthError::Missing,
            AuthError::Invalid,
            AuthError::Disabled,
            AuthError::Expired,
        ] {
            assert_eq!(err.status(), axum::http::StatusCode::UNAUTHORIZED);
            assert_eq!(err.message(), "invalid or missing API token");
        }
    }

    #[test]
    fn rejects_missing_and_invalid() {
        let cfg = cfg_with(&format!("token_sha256: \"{}\"", sha256_hex(b"tok")));
        let h = HeaderMap::new();
        assert!(matches!(authenticate(&cfg, &h), Err(AuthError::Missing)));
        let mut h = HeaderMap::new();
        h.insert("authorization", "Bearer nope".parse().unwrap());
        assert!(matches!(authenticate(&cfg, &h), Err(AuthError::Invalid)));
    }

    #[test]
    fn rejects_disabled_and_expired() {
        let cfg = cfg_with(&format!(
            "token_sha256: \"{}\"\n    enabled: false",
            sha256_hex(b"tok")
        ));
        let mut h = HeaderMap::new();
        h.insert("authorization", "Bearer tok".parse().unwrap());
        assert!(matches!(authenticate(&cfg, &h), Err(AuthError::Disabled)));

        let cfg = cfg_with(&format!(
            "token_sha256: \"{}\"\n    expires_at: 1",
            sha256_hex(b"tok")
        ));
        assert!(matches!(authenticate(&cfg, &h), Err(AuthError::Expired)));
    }
}

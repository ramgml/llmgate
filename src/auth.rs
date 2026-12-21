//! Client token authentication and authorization.
//! OWNER: control worker.

use crate::config::Config;
use axum::http::HeaderMap;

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
        match self {
            AuthError::Missing => "missing API token",
            AuthError::Invalid => "invalid API token",
            AuthError::Disabled => "API token is disabled",
            AuthError::Expired => "API token has expired",
        }
    }
}

/// Extract the client token from `Authorization: Bearer ...` or `x-api-key`
/// and match it against configured tokens in constant time.
pub fn authenticate(cfg: &Config, headers: &HeaderMap) -> Result<TokenCtx, AuthError> {
    let _ = (cfg, headers);
    todo!("implement authenticate")
}

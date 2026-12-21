//! Configuration model, validation and route resolution.
//!
//! Secrets in YAML use `env:VAR_NAME` references; they are resolved on load and
//! never written to logs. Client tokens are stored either as `env:...` / literal
//! `token` (hashed immediately on load) or as `token_sha256` (lowercase hex).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail};
use serde::Deserialize;
use sha2::{Digest, Sha256};

pub const MAX_BODY_DEFAULT: usize = 32 * 1024 * 1024;
pub const MAX_RESPONSE_DEFAULT: usize = 64 * 1024 * 1024;
pub const MAX_TIMEOUT_SECS: u64 = 86_400;

fn default_version() -> u32 {
    1
}
fn default_true() -> bool {
    true
}
fn default_max_body() -> usize {
    MAX_BODY_DEFAULT
}
fn default_max_response() -> usize {
    MAX_RESPONSE_DEFAULT
}
fn default_global_concurrency() -> u32 {
    64
}
fn default_strip_litellm() -> bool {
    true
}

#[derive(Clone, Deserialize)]
pub struct Config {
    #[serde(default = "default_version")]
    pub version: u32,
    #[serde(default = "default_listen")]
    pub listen: String,
    #[serde(default = "default_database")]
    pub database: String,
    #[serde(default)]
    pub limits: LimitsConfig,
    #[serde(default)]
    pub compat: CompatConfig,
    #[serde(default)]
    pub providers: Vec<ProviderConfig>,
    #[serde(default)]
    pub routes: Vec<RouteConfig>,
    #[serde(default)]
    pub tokens: Vec<TokenConfig>,
}

fn default_listen() -> String {
    "127.0.0.1:4010".to_string()
}
fn default_database() -> String {
    "/var/lib/llmgate/usage.sqlite".to_string()
}

#[derive(Clone, Deserialize)]
pub struct LimitsConfig {
    #[serde(default = "default_max_body")]
    pub max_request_bytes: usize,
    #[serde(default = "default_max_response")]
    pub max_response_bytes: usize,
    #[serde(default = "default_max_response_secs")]
    pub max_response_secs: u64,
    #[serde(default = "default_connect_timeout_secs")]
    pub connect_timeout_secs: u64,
    #[serde(default = "default_idle_timeout_secs")]
    pub upstream_idle_timeout_secs: u64,
    #[serde(default = "default_provider_timeout_secs")]
    pub provider_timeout_secs: u64,
    #[serde(default = "default_global_concurrency")]
    pub global_max_concurrent: u32,
}

fn default_max_response_secs() -> u64 {
    600
}
fn default_connect_timeout_secs() -> u64 {
    10
}
fn default_idle_timeout_secs() -> u64 {
    120
}
fn default_provider_timeout_secs() -> u64 {
    300
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            max_request_bytes: default_max_body(),
            max_response_bytes: default_max_response(),
            max_response_secs: default_max_response_secs(),
            connect_timeout_secs: default_connect_timeout_secs(),
            upstream_idle_timeout_secs: default_idle_timeout_secs(),
            provider_timeout_secs: default_provider_timeout_secs(),
            global_max_concurrent: default_global_concurrency(),
        }
    }
}

#[derive(Clone, Deserialize)]
pub struct CompatConfig {
    #[serde(default = "default_strip_litellm")]
    pub strip_litellm_prefix: bool,
}

impl Default for CompatConfig {
    fn default() -> Self {
        Self {
            strip_litellm_prefix: true,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AuthScheme {
    #[default]
    Bearer,
    XApiKey,
    None,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProviderApi {
    #[default]
    OpenAi,
    Anthropic,
}

#[derive(Clone, Deserialize)]
pub struct ProviderConfig {
    pub id: String,
    pub base_url: String,
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub auth: AuthScheme,
    #[serde(default)]
    pub api: ProviderApi,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    #[serde(default)]
    pub idle_timeout_secs: Option<u64>,
    /// If true, the `x-opencode-session` header is mandatory and must be
    /// exactly the `{session_id}` template (stable `ses_...` per token).
    #[serde(default)]
    pub requires_session: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RouteMatch {
    Exact(String),
    Prefix(String),
}

impl Default for RouteMatch {
    fn default() -> Self {
        RouteMatch::Exact(String::new())
    }
}

#[derive(Clone, Deserialize)]
pub struct Costs {
    /// USD per 1M input tokens.
    pub input: f64,
    /// USD per 1M output tokens.
    pub output: f64,
    #[serde(default)]
    pub cache_read: f64,
}

#[derive(Clone, Deserialize)]
pub struct RouteConfig {
    pub id: String,
    #[serde(rename = "match")]
    pub match_pattern: String,
    pub provider: String,
    #[serde(default)]
    pub upstream_model: Option<String>,
    #[serde(default)]
    pub fallbacks: Vec<String>,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub context_window: Option<u64>,
    #[serde(default)]
    pub max_output_tokens: Option<u64>,
    #[serde(default)]
    pub input_modalities: Option<Vec<String>>,
    #[serde(default)]
    pub costs: Option<Costs>,
    #[serde(skip)]
    pub parsed_match: RouteMatch,
}

impl RouteConfig {
    pub fn is_exact(&self) -> bool {
        matches!(self.parsed_match, RouteMatch::Exact(_))
    }
}

#[derive(Clone, Deserialize)]
pub struct TokenConfig {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub token: Option<String>,
    #[serde(default)]
    pub token_sha256: Option<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Unix timestamp (seconds) after which the token is rejected.
    #[serde(default)]
    pub expires_at: Option<i64>,
    #[serde(default)]
    pub allowed_routes: Vec<String>,
    #[serde(default)]
    pub rpm: Option<u32>,
    #[serde(default)]
    pub max_concurrent: Option<u32>,
    #[serde(default)]
    pub monthly_token_budget: Option<u64>,
    #[serde(default)]
    pub monthly_usd_budget: Option<f64>,
    #[serde(skip)]
    pub token_hash: Option<[u8; 32]>,
}

impl TokenConfig {
    pub fn allows_route(&self, route_id: &str) -> bool {
        route_id_allowed(&self.allowed_routes, route_id)
    }
}

/// Match a route id against exact ids or trailing-`*` prefix patterns.
pub fn route_id_allowed(patterns: &[String], route_id: &str) -> bool {
    patterns.iter().any(|p| {
        if let Some(prefix) = p.strip_suffix('*') {
            route_id.starts_with(prefix)
        } else {
            p == route_id
        }
    })
}

pub struct RouteResolution<'a> {
    pub route: &'a RouteConfig,
    pub provider: &'a ProviderConfig,
    pub normalized_model: String,
    pub upstream_model: String,
    pub was_litellm_prefixed: bool,
}

impl Config {
    pub fn load(path: &Path) -> Result<Config> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config {}", path.display()))?;
        Config::parse_with_env(&text, |key| std::env::var(key).ok())
    }

    pub fn parse_with_env<F>(text: &str, getenv: F) -> Result<Config>
    where
        F: Fn(&str) -> Option<String>,
    {
        let mut cfg: Config = serde_yaml::from_str(text).context("parsing YAML config")?;

        for p in &mut cfg.providers {
            if let Some(key) = p.api_key.take() {
                p.api_key = Some(resolve_secret(&key, &getenv)?);
            }
            for v in p.headers.values_mut() {
                *v = resolve_secret(v, &getenv)?;
            }
        }
        for t in &mut cfg.tokens {
            let hash = match (t.token.take(), t.token_sha256.take()) {
                (Some(raw), None) => {
                    let resolved = resolve_secret(&raw, &getenv)?;
                    if resolved.is_empty() {
                        bail!("token '{}' resolved to empty string", t.id);
                    }
                    sha256_bytes(resolved.as_bytes())
                }
                (None, Some(hex)) => parse_sha256_hex(&hex)
                    .with_context(|| format!("token '{}' has invalid token_sha256", t.id))?,
                (Some(_), Some(_)) => {
                    bail!("token '{}' sets both token and token_sha256", t.id)
                }
                (None, None) => bail!("token '{}' needs token or token_sha256", t.id),
            };
            t.token_hash = Some(hash);
        }

        cfg.finalize()?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn finalize(&mut self) -> Result<()> {
        for r in &mut self.routes {
            r.parsed_match = parse_route_match(&r.match_pattern)
                .with_context(|| format!("route '{}' has invalid match pattern", r.id))?;
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        if self.version != 1 {
            bail!("unsupported config version {} (expected 1)", self.version);
        }
        if self.providers.is_empty() {
            bail!("config needs at least one provider");
        }
        if self.routes.is_empty() {
            bail!("config needs at least one route");
        }
        if self.limits.max_request_bytes == 0 {
            bail!("limits.max_request_bytes must be > 0");
        }
        if self.limits.max_response_bytes == 0 {
            bail!("limits.max_response_bytes must be > 0");
        }
        if self.limits.global_max_concurrent == 0 {
            bail!("limits.global_max_concurrent must be > 0");
        }
        for (name, value) in [
            ("max_response_secs", self.limits.max_response_secs),
            ("connect_timeout_secs", self.limits.connect_timeout_secs),
            (
                "upstream_idle_timeout_secs",
                self.limits.upstream_idle_timeout_secs,
            ),
            ("provider_timeout_secs", self.limits.provider_timeout_secs),
        ] {
            if value == 0 || value > MAX_TIMEOUT_SECS {
                bail!("limits.{name} must be in 1..={MAX_TIMEOUT_SECS}");
            }
        }

        let mut provider_ids = HashSet::new();
        for p in &self.providers {
            if p.id.is_empty() {
                bail!("provider id must not be empty");
            }
            if !provider_ids.insert(p.id.as_str()) {
                bail!("duplicate provider id '{}'", p.id);
            }
            if p.base_url.contains("..") {
                bail!("provider '{}' base_url must not contain '..'", p.id);
            }
            let url = reqwest::Url::parse(&p.base_url)
                .with_context(|| format!("provider '{}' has invalid base_url", p.id))?;
            if url.scheme() != "http" && url.scheme() != "https" {
                bail!("provider '{}' base_url must be http(s)", p.id);
            }
            if !url.username().is_empty() || url.password().is_some() {
                bail!("provider '{}' base_url must not contain userinfo", p.id);
            }
            if url.query().is_some() || url.fragment().is_some() {
                bail!(
                    "provider '{}' base_url must not contain query or fragment",
                    p.id
                );
            }
            if p.base_url.contains("..") || url.path().contains("..") {
                bail!("provider '{}' base_url path must not contain '..'", p.id);
            }
            if p.auth != AuthScheme::None && p.api_key.as_deref().unwrap_or("").is_empty() {
                bail!(
                    "provider '{}' uses auth {:?} but api_key is empty",
                    p.id,
                    p.auth
                );
            }
            for (name, value) in [
                ("timeout_secs", p.timeout_secs),
                ("idle_timeout_secs", p.idle_timeout_secs),
            ] {
                if let Some(v) = value
                    && (v == 0 || v > MAX_TIMEOUT_SECS)
                {
                    bail!(
                        "provider '{}' {name} must be in 1..={MAX_TIMEOUT_SECS}",
                        p.id
                    );
                }
            }
            validate_provider_headers(p)?;
        }

        let mut exact_matches = HashSet::new();
        let mut prefix_matches = HashSet::new();
        let mut route_ids = HashSet::new();
        for r in &self.routes {
            if r.id.is_empty() {
                bail!("route id must not be empty");
            }
            if !route_ids.insert(r.id.as_str()) {
                bail!("duplicate route id '{}'", r.id);
            }
            if !provider_ids.contains(r.provider.as_str()) {
                bail!(
                    "route '{}' references unknown provider '{}'",
                    r.id,
                    r.provider
                );
            }
            match &r.parsed_match {
                RouteMatch::Exact(m) => {
                    if m.is_empty() {
                        bail!("route '{}' has empty exact match", r.id);
                    }
                    if !exact_matches.insert(m.as_str()) {
                        bail!("duplicate exact route match '{}'", m);
                    }
                }
                RouteMatch::Prefix(p) => {
                    if p.is_empty() {
                        bail!("route '{}' has empty prefix match", r.id);
                    }
                    if !prefix_matches.insert(p.as_str()) {
                        bail!("duplicate prefix route match '{}*'", p);
                    }
                }
            }
            if let Some(c) = &r.costs
                && (!c.input.is_finite()
                    || !c.output.is_finite()
                    || !c.cache_read.is_finite()
                    || c.input < 0.0
                    || c.output < 0.0
                    || c.cache_read < 0.0)
            {
                bail!("route '{}' has invalid costs", r.id);
            }
        }

        // Fallbacks must target existing exact routes and be acyclic.
        let by_id: HashMap<&str, &RouteConfig> =
            self.routes.iter().map(|r| (r.id.as_str(), r)).collect();
        for r in &self.routes {
            for fb in &r.fallbacks {
                let target = by_id.get(fb.as_str()).ok_or_else(|| {
                    anyhow!("route '{}' falls back to unknown route '{}'", r.id, fb)
                })?;
                if !target.is_exact() {
                    bail!(
                        "route '{}' falls back to '{}', which must be an exact-match route",
                        r.id,
                        fb
                    );
                }
            }
            let mut seen = HashSet::new();
            let mut stack: Vec<&str> = r.fallbacks.iter().map(|s| s.as_str()).collect();
            while let Some(id) = stack.pop() {
                if id == r.id {
                    bail!("route '{}' has a fallback cycle", r.id);
                }
                if seen.insert(id)
                    && let Some(node) = by_id.get(id)
                {
                    stack.extend(node.fallbacks.iter().map(|s| s.as_str()));
                }
            }
        }

        let mut token_ids = HashSet::new();
        for t in &self.tokens {
            if t.id.is_empty() {
                bail!("token id must not be empty");
            }
            if !token_ids.insert(t.id.as_str()) {
                bail!("duplicate token id '{}'", t.id);
            }
            if t.token_hash.is_none() {
                bail!("token '{}' has no hash", t.id);
            }
            for pat in &t.allowed_routes {
                let matches_any = route_ids
                    .iter()
                    .any(|rid| route_id_allowed(std::slice::from_ref(pat), rid));
                if !matches_any {
                    bail!(
                        "token '{}' allowed_routes pattern '{}' matches no route",
                        t.id,
                        pat
                    );
                }
            }
            if t.rpm == Some(0) {
                bail!("token '{}' rpm must be > 0", t.id);
            }
            if t.max_concurrent == Some(0) {
                bail!("token '{}' max_concurrent must be > 0", t.id);
            }
            if let Some(b) = t.monthly_usd_budget
                && (!b.is_finite() || b < 0.0)
            {
                bail!("token '{}' monthly_usd_budget must be >= 0", t.id);
            }
        }
        Ok(())
    }

    pub fn provider(&self, id: &str) -> Option<&ProviderConfig> {
        self.providers.iter().find(|p| p.id == id)
    }

    pub fn route(&self, id: &str) -> Option<&RouteConfig> {
        self.routes.iter().find(|r| r.id == id)
    }

    /// Normalize a client model name (strip `litellm/` compatibility prefix).
    pub fn normalize_model<'a>(&self, requested: &'a str) -> (&'a str, bool) {
        if self.compat.strip_litellm_prefix
            && let Some(rest) = requested.strip_prefix("litellm/")
        {
            return (rest, true);
        }
        (requested, false)
    }

    pub fn resolve_route(&self, requested: &str) -> Option<RouteResolution<'_>> {
        let (normalized, was_prefixed) = self.normalize_model(requested);

        // Exact wins; otherwise longest prefix.
        let mut selected: Option<&RouteConfig> = None;
        for r in &self.routes {
            if let RouteMatch::Exact(m) = &r.parsed_match
                && m == normalized
            {
                selected = Some(r);
                break;
            }
        }
        if selected.is_none() {
            let mut best_len = 0usize;
            for r in &self.routes {
                if let RouteMatch::Prefix(p) = &r.parsed_match
                    && normalized.starts_with(p.as_str())
                    && p.len() > best_len
                {
                    best_len = p.len();
                    selected = Some(r);
                }
            }
        }
        let route = selected?;
        let provider = self.provider(&route.provider)?;

        let suffix = match &route.parsed_match {
            RouteMatch::Prefix(p) => normalized.strip_prefix(p.as_str()).unwrap_or(""),
            RouteMatch::Exact(_) => "",
        };
        let upstream = match &route.upstream_model {
            Some(t) => t.replace("{suffix}", suffix),
            None => match &route.parsed_match {
                RouteMatch::Prefix(_) => suffix.to_string(),
                RouteMatch::Exact(_) => normalized.to_string(),
            },
        };
        if upstream.is_empty() {
            return None;
        }
        Some(RouteResolution {
            route,
            provider,
            normalized_model: normalized.to_string(),
            upstream_model: upstream,
            was_litellm_prefixed: was_prefixed,
        })
    }

    /// Resolve an exact route id used as a fallback target.
    pub fn resolve_route_id(&self, route_id: &str) -> Option<RouteResolution<'_>> {
        let route = self.route(route_id)?;
        let RouteMatch::Exact(m) = &route.parsed_match else {
            return None;
        };
        let provider = self.provider(&route.provider)?;
        let upstream = route.upstream_model.clone().unwrap_or_else(|| m.clone());
        Some(RouteResolution {
            route,
            provider,
            normalized_model: m.clone(),
            upstream_model: upstream,
            was_litellm_prefixed: false,
        })
    }
}

fn validate_provider_headers(p: &ProviderConfig) -> Result<()> {
    const FORBIDDEN_HEADERS: &[&str] = &[
        "authorization",
        "x-api-key",
        "cookie",
        "set-cookie",
        "host",
        "content-length",
        "content-type",
        "transfer-encoding",
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "upgrade",
        "forwarded",
        "via",
        "x-real-ip",
        "x-client-ip",
        "cf-connecting-ip",
        "true-client-ip",
    ];
    const FORBIDDEN_PREFIXES: &[&str] = &["proxy-", "x-proxy-", "x-forwarded-", "x-original-"];
    const IDENTIFYING_SUBSTRINGS: &[&str] = &["llmgate", "litellm", "llmproxy", "llm-proxy"];

    let mut has_session = false;
    for (name, value) in &p.headers {
        if http::HeaderName::from_bytes(name.as_bytes()).is_err() {
            bail!("provider '{}' has invalid header name '{}'", p.id, name);
        }
        let lower = name.to_ascii_lowercase();
        if FORBIDDEN_HEADERS.contains(&lower.as_str())
            || FORBIDDEN_PREFIXES
                .iter()
                .any(|prefix| lower.starts_with(prefix))
        {
            bail!(
                "provider '{}' header '{}' is reserved/forbidden",
                p.id,
                name
            );
        }
        // Validate header value syntax after placeholder substitution with
        // safe sample values (templates are expanded per request).
        let sample = value
            .replace("{session_id}", "ses_0123456789abcdef0123456789abcdef")
            .replace("{token_id}", "client")
            .replace("{request_id}", "0123456789abcdef0123456789abcdef");
        if http::HeaderValue::from_str(&sample).is_err() {
            bail!(
                "provider '{}' has invalid value for header '{}'",
                p.id,
                name
            );
        }
        let value_lower = value.to_ascii_lowercase();
        if IDENTIFYING_SUBSTRINGS
            .iter()
            .any(|s| lower.contains(s) || value_lower.contains(s))
        {
            bail!(
                "provider '{}' header '{}' must not identify the gateway/proxy",
                p.id,
                name
            );
        }
        if lower == "x-opencode-session" {
            if value != "{session_id}" {
                bail!(
                    "provider '{}' x-opencode-session must be exactly '{{session_id}}'",
                    p.id
                );
            }
            has_session = true;
        }
    }
    if p.requires_session && !has_session {
        bail!(
            "provider '{}' requires_session=true but has no x-opencode-session: '{{session_id}}' header",
            p.id
        );
    }
    Ok(())
}

pub fn parse_route_match(pattern: &str) -> Result<RouteMatch> {
    if pattern.is_empty() {
        bail!("empty match");
    }
    if let Some(prefix) = pattern.strip_suffix('*') {
        if prefix.contains('*') {
            bail!("only one trailing '*' is supported");
        }
        if prefix.is_empty() {
            bail!("'*' alone is not a valid route match");
        }
        Ok(RouteMatch::Prefix(prefix.to_string()))
    } else {
        if pattern.contains('*') {
            bail!("'*' is only allowed at the end");
        }
        Ok(RouteMatch::Exact(pattern.to_string()))
    }
}

fn resolve_secret<F>(raw: &str, getenv: &F) -> Result<String>
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(key) = raw.strip_prefix("env:") {
        let key = key.trim();
        if key.is_empty() {
            bail!("empty env: reference");
        }
        getenv(key).ok_or_else(|| anyhow!("environment variable '{}' is not set", key))
    } else {
        Ok(raw.to_string())
    }
}

pub fn sha256_bytes(data: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(data);
    h.finalize().into()
}

pub fn sha256_hex(data: &[u8]) -> String {
    hex_encode(&sha256_bytes(data))
}

pub fn hex_encode(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(s, "{:02x}", b);
    }
    s
}

pub fn parse_sha256_hex(hex: &str) -> Result<[u8; 32]> {
    let hex = hex.trim();
    if hex.len() != 64 {
        bail!("sha256 hex must be 64 characters");
    }
    let mut out = [0u8; 32];
    for i in 0..32 {
        out[i] = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16)
            .with_context(|| format!("invalid hex at byte {}", i))?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    const YAML: &str = r#"
version: 1
listen: "127.0.0.1:4010"
database: "/tmp/usage.sqlite"
limits:
  max_request_bytes: 1048576
providers:
  - id: opencode-go
    base_url: https://opencode.ai/inference/go/openai/v1
    api_key: "env:OPENCODE_API_KEY"
    requires_session: true
    headers:
      x-opencode-session: "{session_id}"
      User-Agent: "opencode/2.5.1"
  - id: openrouter
    base_url: https://openrouter.ai/api/v1
    api_key: "env:OPENROUTER_API_KEY"
  - id: deepseek
    base_url: https://api.deepseek.com/beta
    api_key: "env:DEEPSEEK_API_KEY"
routes:
  - id: opencode-go-deepseek
    match: "go/deepseek-v4.1-flash"
    provider: opencode-go
    upstream_model: "deepseek-v4.1-flash"
    fallbacks: [deepseek-direct]
    context_window: 1000000
  - id: opencode-go-muse
    match: "go/muse-ember-1.1"
    provider: opencode-go
    upstream_model: "muse-ember-1.1"
  - id: openrouter-any
    match: "openrouter/*"
    provider: openrouter
  - id: or-auto
    match: "or-auto"
    provider: openrouter
    upstream_model: "auto"
  - id: deepseek-direct
    match: "deepseek-flash"
    provider: deepseek
    upstream_model: "deepseek-flash"
tokens:
  - id: pi
    token: "env:TOKEN_PI"
    allowed_routes: ["opencode-go-*", "openrouter-any", "or-auto", "deepseek-direct"]
    rpm: 60
    max_concurrent: 4
"#;

    fn load() -> Config {
        Config::parse_with_env(YAML, |k| match k {
            "OPENCODE_API_KEY" => Some("oc-key".into()),
            "OPENROUTER_API_KEY" => Some("or-key".into()),
            "DEEPSEEK_API_KEY" => Some("ds-key".into()),
            "TOKEN_PI" => Some("client-token".into()),
            _ => None,
        })
        .expect("config should parse")
    }

    #[test]
    fn resolves_exact_and_prefix_routes() {
        let cfg = load();
        let r = cfg.resolve_route("go/deepseek-v4.1-flash").unwrap();
        assert_eq!(r.route.id, "opencode-go-deepseek");
        assert_eq!(r.upstream_model, "deepseek-v4.1-flash");
        assert_eq!(r.provider.id, "opencode-go");

        assert!(cfg.resolve_route("go/unknown").is_none());
    }

    #[test]
    fn strips_litellm_prefix() {
        let cfg = load();
        let r = cfg.resolve_route("litellm/go/deepseek-v4.1-flash").unwrap();
        assert_eq!(r.route.id, "opencode-go-deepseek");
        assert!(r.was_litellm_prefixed);
        assert_eq!(r.normalized_model, "go/deepseek-v4.1-flash");

        let r = cfg
            .resolve_route("litellm/openrouter/google/gemini-4-hydrogen")
            .unwrap();
        assert_eq!(r.route.id, "openrouter-any");
        assert_eq!(r.upstream_model, "google/gemini-4-hydrogen");
    }

    #[test]
    fn route_id_patterns() {
        let cfg = load();
        let t = &cfg.tokens[0];
        assert!(t.allows_route("opencode-go-deepseek"));
        assert!(t.allows_route("opencode-go-muse"));
        assert!(t.allows_route("openrouter-any"));
        assert!(!t.allows_route("other"));
    }

    #[test]
    fn sha256_token_hash_works() {
        let yaml = format!(
            r#"
version: 1
providers:
  - id: p
    base_url: http://localhost:1
    auth: none
routes:
  - id: r
    match: "m"
    provider: p
    upstream_model: "m"
tokens:
  - id: t
    token_sha256: "{}"
    allowed_routes: ["r"]
"#,
            sha256_hex(b"secret")
        );
        let cfg = Config::parse_with_env(&yaml, |_| None).unwrap();
        assert_eq!(cfg.tokens[0].token_hash.unwrap(), sha256_bytes(b"secret"));
    }

    #[test]
    fn rejects_bad_provider_headers_and_urls() {
        let env = |k: &str| match k {
            "OPENCODE_API_KEY" | "OPENROUTER_API_KEY" | "DEEPSEEK_API_KEY" | "TOKEN_PI" => {
                Some("x".into())
            }
            _ => None,
        };
        let cases = [
            (
                "x-opencode-session: \"{session_id}\"",
                "x-opencode-session: \"{token_id}\"",
            ),
            (
                "x-opencode-session: \"{session_id}\"",
                "x-real-ip: \"1.2.3.4\"",
            ),
            (
                "x-opencode-session: \"{session_id}\"",
                "x-proxy-id: \"foo\"",
            ),
            ("x-opencode-session: \"{session_id}\"", "bad header: \"x\""),
            (
                "x-opencode-session: \"{session_id}\"",
                "User-Agent: \"bad\nvalue\"",
            ),
            (
                "x-opencode-session: \"{session_id}\"",
                "authorization: \"Bearer x\"",
            ),
        ];
        for (from, to) in cases {
            let bad = YAML.replacen(from, to, 1);
            assert!(
                Config::parse_with_env(&bad, env).is_err(),
                "expected rejection for {to}"
            );
        }
        // base_url with userinfo/query/fragment is rejected
        for replacement in [
            "https://user:pass@opencode.ai/inference/go/openai/v1",
            "https://opencode.ai/inference/go/openai/v1?x=1",
            "https://opencode.ai/inference/go/openai/v1#frag",
            "https://opencode.ai/inference/go/../openai/v1",
        ] {
            let bad = YAML.replacen("https://opencode.ai/inference/go/openai/v1", replacement, 1);
            assert!(
                Config::parse_with_env(&bad, env).is_err(),
                "expected rejection for {replacement}"
            );
        }
    }

    #[test]
    fn rejects_bad_configs() {
        let base = |edit: &str| -> String {
            YAML.replace("  - id: pi", edit) // not used; placeholder
        };
        let _ = base;

        // fallback cycle
        let bad = YAML
            .replace(
                "    match: \"deepseek-flash\"\n    provider: deepseek\n    upstream_model: \"deepseek-flash\"",
                "    match: \"deepseek-flash\"\n    provider: deepseek\n    upstream_model: \"deepseek-flash\"\n    fallbacks: [opencode-go-deepseek]",
            );
        assert!(
            Config::parse_with_env(&bad, |k| match k {
                "OPENCODE_API_KEY" | "OPENROUTER_API_KEY" | "DEEPSEEK_API_KEY" | "TOKEN_PI" => {
                    Some("x".into())
                }
                _ => None,
            })
            .is_err()
        );

        // missing env secret
        let res = Config::parse_with_env(YAML, |_| None);
        assert!(res.is_err());

        // unknown allowed route pattern
        let bad = YAML.replace("\"deepseek-direct\"]", "\"nope-*\"]");
        assert!(
            Config::parse_with_env(&bad, |k| match k {
                "OPENCODE_API_KEY" | "OPENROUTER_API_KEY" | "DEEPSEEK_API_KEY" | "TOKEN_PI" => {
                    Some("x".into())
                }
                _ => None,
            })
            .is_err()
        );
    }
}

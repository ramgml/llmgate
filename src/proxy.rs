//! Proxy handlers: request rewrite, upstream forwarding, streaming, fallbacks.
//! OWNER: core worker.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use serde_json::{Map, Value, json};
use tokio::time::Instant;

use crate::auth::{self, TokenCtx};
use crate::config::{
    AuthScheme, Config, Costs, ProviderApi, ProviderConfig, RouteConfig, RouteMatch,
    RouteResolution,
};
use crate::db::{Db, NewUsage};
use crate::error::openai_error;
use crate::limits::LimitGuard;
use crate::state::AppState;
use crate::usage::UsageParser;

const SAFE_CLIENT_HEADERS: [&str; 4] = [
    "accept",
    "anthropic-version",
    "anthropic-beta",
    "openai-beta",
];

const SAFE_RESPONSE_HEADERS: [&str; 5] = [
    "content-type",
    "cache-control",
    "request-id",
    "x-request-id",
    "retry-after",
];

static REQUEST_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy, Debug)]
pub(crate) enum Endpoint {
    ChatCompletions,
    Responses,
    Messages,
}

impl Endpoint {
    pub(crate) fn path(self) -> &'static str {
        match self {
            Endpoint::ChatCompletions => "/v1/chat/completions",
            Endpoint::Responses => "/v1/responses",
            Endpoint::Messages => "/v1/messages",
        }
    }

    fn suffix(self) -> &'static str {
        match self {
            Endpoint::ChatCompletions => "/chat/completions",
            Endpoint::Responses => "/responses",
            Endpoint::Messages => "/messages",
        }
    }

    fn supported_by(self, api: ProviderApi) -> bool {
        match api {
            ProviderApi::OpenAi => true,
            ProviderApi::Anthropic => matches!(self, Endpoint::Messages),
        }
    }
}

pub async fn chat_completions(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    handle_proxy(state, headers, body, Endpoint::ChatCompletions).await
}

pub async fn responses(State(state): State<AppState>, headers: HeaderMap, body: Body) -> Response {
    handle_proxy(state, headers, body, Endpoint::Responses).await
}

pub async fn messages(State(state): State<AppState>, headers: HeaderMap, body: Body) -> Response {
    handle_proxy(state, headers, body, Endpoint::Messages).await
}

pub async fn healthz() -> Response {
    axum::Json(json!({ "status": "ok" })).into_response()
}

pub async fn list_models(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let cfg = state.config();
    let token = match auth::authenticate(&cfg, &headers) {
        Ok(token) => token,
        Err(err) => return auth_error(err),
    };

    let mut data = Vec::new();
    for route in &cfg.routes {
        let Some(id) = exact_route_id(&cfg, route) else {
            continue;
        };
        if !token.allows_route(&route.id) {
            continue;
        }
        data.push(model_list_entry(route, &id));
    }
    axum::Json(json!({ "object": "list", "data": data })).into_response()
}

pub async fn model_info(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let cfg = state.config();
    let token = match auth::authenticate(&cfg, &headers) {
        Ok(token) => token,
        Err(err) => return auth_error(err),
    };

    let mut data = Vec::new();
    for route in &cfg.routes {
        let Some(id) = exact_route_id(&cfg, route) else {
            continue;
        };
        if !token.allows_route(&route.id) {
            continue;
        }
        let upstream_model = route.upstream_model.clone().unwrap_or_else(|| id.clone());
        let supports_vision = route.input_modalities.as_ref().is_some_and(|mods| {
            mods.iter()
                .any(|m| m.eq_ignore_ascii_case("image") || m.eq_ignore_ascii_case("video"))
        });
        let mut info = Map::new();
        if let Some(cw) = route.context_window {
            info.insert("context_window".to_string(), json!(cw));
        }
        if let Some(max_tokens) = route.max_output_tokens {
            info.insert("max_tokens".to_string(), json!(max_tokens));
        }
        info.insert("supports_vision".to_string(), json!(supports_vision));
        if let Some(modalities) = &route.input_modalities {
            info.insert("input_modalities".to_string(), json!(modalities));
        }
        if let Some(costs) = &route.costs {
            info.insert("costs".to_string(), costs_json(costs));
        }
        data.push(json!({
            "model_name": id,
            "litellm_params": { "model": upstream_model },
            "model_info": Value::Object(info),
        }));
    }
    axum::Json(json!({ "data": data })).into_response()
}

fn auth_error(err: auth::AuthError) -> Response {
    openai_error(err.status(), "invalid_api_key", err.message(), None)
}

fn exact_route_id(cfg: &Config, route: &RouteConfig) -> Option<String> {
    match &route.parsed_match {
        RouteMatch::Exact(pattern) => {
            let (normalized, _) = cfg.normalize_model(pattern);
            Some(normalized.to_string())
        }
        RouteMatch::Prefix(_) => None,
    }
}

fn costs_json(costs: &Costs) -> Value {
    json!({
        "input": costs.input,
        "output": costs.output,
        "cache_read": costs.cache_read,
    })
}

fn model_list_entry(route: &RouteConfig, id: &str) -> Value {
    let mut entry = Map::new();
    entry.insert("id".to_string(), json!(id));
    entry.insert("object".to_string(), json!("model"));
    entry.insert("created".to_string(), json!(0));
    entry.insert("owned_by".to_string(), json!(route.provider));
    if let Some(display_name) = &route.display_name {
        entry.insert("display_name".to_string(), json!(display_name));
    }
    if let Some(context_window) = route.context_window {
        entry.insert("context_window".to_string(), json!(context_window));
    }
    if let Some(max_output_tokens) = route.max_output_tokens {
        entry.insert("max_output_tokens".to_string(), json!(max_output_tokens));
    }
    if let Some(input_modalities) = &route.input_modalities {
        entry.insert("input_modalities".to_string(), json!(input_modalities));
    }
    if let Some(costs) = &route.costs {
        entry.insert("costs".to_string(), costs_json(costs));
    }
    Value::Object(entry)
}

async fn handle_proxy(
    state: AppState,
    headers: HeaderMap,
    body: Body,
    endpoint: Endpoint,
) -> Response {
    let started_at_ms = now_ms();
    let cfg = state.config();
    let deadline = Instant::now() + Duration::from_secs(cfg.limits.max_response_secs);

    // 1. Size check (Content-Length early, then capped body read).
    let max_request_bytes = cfg.limits.max_request_bytes;
    let content_length = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<usize>().ok());
    if content_length.is_some_and(|len| len > max_request_bytes) {
        return too_large(max_request_bytes);
    }
    let raw_body = match read_limited_body(body, max_request_bytes).await {
        Ok(bytes) => bytes,
        Err(response) => return response,
    };

    // 2. Authenticate (401 is not recorded in usage).
    let token = match auth::authenticate(&cfg, &headers) {
        Ok(token) => token,
        Err(err) => return auth_error(err),
    };

    // 3. Parse JSON object, require string model.
    let value: Value = match serde_json::from_slice(&raw_body) {
        Ok(value) => value,
        Err(_) => {
            return openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "request body must be valid JSON",
                None,
            );
        }
    };
    let Some(object) = value.as_object() else {
        return openai_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "request body must be a JSON object",
            None,
        );
    };
    let requested_model = match object.get("model").and_then(Value::as_str) {
        Some(model) if !model.is_empty() => model.to_string(),
        Some(_) => {
            return openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "field 'model' must be a non-empty string",
                None,
            );
        }
        None => {
            return openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "missing required string field 'model'",
                None,
            );
        }
    };
    let stream_requested = object
        .get("stream")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    // 4. Resolve route.
    let resolution = match cfg.resolve_route(&requested_model) {
        Some(resolution) => resolution,
        None => {
            let message = format!("model '{requested_model}' is not configured");
            record_rejected(
                &state,
                started_at_ms,
                &token,
                &requested_model,
                None,
                endpoint,
                stream_requested,
                StatusCode::NOT_FOUND,
                message.clone(),
            )
            .await;
            return openai_error(StatusCode::NOT_FOUND, "model_not_found", &message, None);
        }
    };

    // 5. Primary route authorization.
    if !token.allows_route(&resolution.route.id) {
        let message = format!(
            "token '{}' is not allowed to use route '{}'",
            token.id, resolution.route.id
        );
        record_rejected(
            &state,
            started_at_ms,
            &token,
            &requested_model,
            Some((
                &resolution.route.id,
                &resolution.upstream_model,
                &resolution.provider.id,
            )),
            endpoint,
            stream_requested,
            StatusCode::FORBIDDEN,
            message.clone(),
        )
        .await;
        return openai_error(StatusCode::FORBIDDEN, "route_not_allowed", &message, None);
    }

    if !endpoint.supported_by(resolution.provider.api) {
        let message = format!(
            "provider '{}' does not support endpoint '{}'",
            resolution.provider.id,
            endpoint.path()
        );
        record_rejected(
            &state,
            started_at_ms,
            &token,
            &requested_model,
            Some((
                &resolution.route.id,
                &resolution.upstream_model,
                &resolution.provider.id,
            )),
            endpoint,
            stream_requested,
            StatusCode::BAD_REQUEST,
            message.clone(),
        )
        .await;
        return openai_error(
            StatusCode::BAD_REQUEST,
            "unsupported_endpoint",
            &message,
            None,
        );
    }

    // 6. Limits and monthly budget.
    let Some(token_cfg) = cfg.tokens.iter().find(|t| t.id == token.id) else {
        return openai_error(
            StatusCode::UNAUTHORIZED,
            "invalid_api_key",
            "API token no longer exists",
            None,
        );
    };
    let limit_guard = match state.limits.check_and_acquire(token_cfg, &cfg.limits) {
        Ok(guard) => guard,
        Err(err) => {
            record_rejected(
                &state,
                started_at_ms,
                &token,
                &requested_model,
                Some((
                    &resolution.route.id,
                    &resolution.upstream_model,
                    &resolution.provider.id,
                )),
                endpoint,
                stream_requested,
                err.status,
                err.message.clone(),
            )
            .await;
            let retry_after = if err.status == StatusCode::TOO_MANY_REQUESTS {
                err.retry_after.or(Some(1))
            } else {
                err.retry_after
            };
            return openai_error(err.status, "rate_limit_exceeded", &err.message, retry_after);
        }
    };
    if let Err(err) = state
        .db
        .check_monthly_budget(
            &token.id,
            token.monthly_token_budget,
            token.monthly_usd_budget,
        )
        .await
    {
        let status = StatusCode::TOO_MANY_REQUESTS;
        record_rejected(
            &state,
            started_at_ms,
            &token,
            &requested_model,
            Some((
                &resolution.route.id,
                &resolution.upstream_model,
                &resolution.provider.id,
            )),
            endpoint,
            stream_requested,
            status,
            err.message.clone(),
        )
        .await;
        return openai_error(
            status,
            "budget_exceeded",
            &err.message,
            Some(seconds_until_next_month()),
        );
    }

    // 7. Build fallback chain (allowed + compatible fallbacks only, in
    // configured order; nested fallback routes are flattened breadth-first).
    let primary_route_id = resolution.route.id.clone();
    let primary_fallbacks = resolution.route.fallbacks.clone();
    let mut attempts: Vec<RouteResolution<'_>> = vec![resolution];
    let mut seen: HashSet<String> = HashSet::new();
    seen.insert(primary_route_id);
    let mut queue: VecDeque<String> = primary_fallbacks.into();
    while let Some(fallback_id) = queue.pop_front() {
        if !seen.insert(fallback_id.clone()) {
            continue;
        }
        let Some(target) = cfg.resolve_route_id(&fallback_id) else {
            continue;
        };
        let nested = target.route.fallbacks.clone();
        let route_id = target.route.id.clone();
        let allowed = token.allows_route(&route_id);
        let compatible = endpoint.supported_by(target.provider.api);
        if !allowed {
            tracing::debug!(
                token = %token.id,
                fallback = %route_id,
                "skipping fallback route not allowed for token"
            );
        } else if !compatible {
            tracing::debug!(
                fallback = %route_id,
                "skipping fallback route incompatible with endpoint"
            );
        } else {
            attempts.push(target);
        }
        queue.extend(nested);
    }

    let mut rec = NewUsage {
        started_at_ms,
        finished_at_ms: None,
        token_id: token.id.clone(),
        route_id: None,
        requested_model: requested_model.clone(),
        upstream_model: None,
        provider: None,
        endpoint: endpoint.path().to_string(),
        status: None,
        stream: stream_requested,
        outcome: String::new(),
        input_tokens: None,
        output_tokens: None,
        cache_read_tokens: None,
        cost_usd: None,
        duration_ms: None,
        error: None,
    };
    let mut guard_opt = Some(limit_guard);
    let mut last_error: Option<String> = None;

    for (index, target) in attempts.iter().enumerate() {
        rec.route_id = Some(target.route.id.clone());
        rec.upstream_model = Some(target.upstream_model.clone());
        rec.provider = Some(target.provider.id.clone());
        rec.status = None;

        // Rewrite only `model`; keep every other field untouched.
        let mut attempt_body = value.clone();
        if let Some(map) = attempt_body.as_object_mut() {
            map.insert(
                "model".to_string(),
                Value::String(target.upstream_model.clone()),
            );
        }
        let body_bytes = match serde_json::to_vec(&attempt_body) {
            Ok(bytes) => bytes,
            Err(_) => {
                return openai_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal_error",
                    "failed to serialize request body",
                    None,
                );
            }
        };

        let url = format!(
            "{}{}",
            target.provider.base_url.trim_end_matches('/'),
            endpoint.suffix()
        );
        let request_id = new_request_id();
        let request_headers =
            match build_upstream_headers(&headers, target.provider, &token, &request_id) {
                Ok(headers) => headers,
                Err(err) => {
                    last_error = Some(err);
                    continue;
                }
            };

        let client = state.http();
        let request = client
            .post(&url)
            .headers(request_headers)
            .body(body_bytes);

        let headers_timeout = Duration::from_secs(
            target
                .provider
                .timeout_secs
                .unwrap_or(cfg.limits.provider_timeout_secs),
        );
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            last_error = Some("response deadline exceeded".to_string());
            break;
        }
        let wait = remaining.min(headers_timeout);

        let sent = tokio::time::timeout(wait, request.send()).await;
        match sent {
            Err(_) => {
                last_error = Some(format!(
                    "upstream request timed out after {}s",
                    wait.as_secs()
                ));
                tracing::warn!(
                    route = %target.route.id,
                    timeout_secs = wait.as_secs(),
                    "upstream request timed out"
                );
                continue;
            }
            Ok(Err(err)) => {
                last_error = Some(format!("upstream request failed: {err}"));
                tracing::warn!(
                    route = %target.route.id,
                    error = %err,
                    "upstream request failed"
                );
                continue;
            }
            Ok(Ok(upstream)) => {
                let status = upstream.status();
                rec.status = Some(status.as_u16());
                let retryable = status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error();
                if retryable && index + 1 < attempts.len() {
                    last_error = Some(format!("upstream returned HTTP {}", status.as_u16()));
                    tracing::warn!(
                        route = %target.route.id,
                        status = status.as_u16(),
                        "upstream error before response bytes, trying fallback"
                    );
                    continue;
                }

                let idle_timeout = Duration::from_secs(
                    target
                        .provider
                        .idle_timeout_secs
                        .unwrap_or(cfg.limits.upstream_idle_timeout_secs),
                );
                let costs = target.route.costs.clone();
                let upstream_headers = upstream.headers().clone();
                let upstream_stream = upstream.bytes_stream();
                let stream_state = StreamState {
                    upstream: Box::pin(upstream_stream),
                    parser: UsageParser::new(),
                    db: state.db.clone(),
                    _guard: guard_opt.take(),
                    rec,
                    costs,
                    deadline,
                    idle_timeout,
                    finalized: false,
                };
                return streaming_response(status, &upstream_headers, stream_state);
            }
        }
    }

    // All attempts failed before any upstream response was forwarded.
    let message = last_error.unwrap_or_else(|| "all upstream attempts failed".to_string());
    let finished = now_ms();
    rec.status = Some(StatusCode::BAD_GATEWAY.as_u16());
    rec.finished_at_ms = Some(finished);
    rec.duration_ms = Some((finished - rec.started_at_ms).max(0));
    rec.outcome = "error".to_string();
    rec.error = Some(message.clone());
    insert_best_effort(&state.db, rec).await;
    openai_error(
        StatusCode::BAD_GATEWAY,
        "upstream_unavailable",
        &format!("upstream request failed: {message}"),
        None,
    )
}

fn too_large(max: usize) -> Response {
    openai_error(
        StatusCode::PAYLOAD_TOO_LARGE,
        "request_too_large",
        &format!("request body exceeds {max} bytes"),
        None,
    )
}

async fn read_limited_body(body: Body, max: usize) -> Result<Bytes, Response> {
    let mut stream = body.into_data_stream();
    let mut buf = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(_) => {
                return Err(openai_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request",
                    "failed to read request body",
                    None,
                ));
            }
        };
        if buf.len().saturating_add(chunk.len()) > max {
            return Err(too_large(max));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(buf))
}

/// Stable per-token OpenCode-like session id: `ses_` + first 32 lowercase hex
/// chars of sha256("llmgate-session:" + token_id).
pub fn opencode_session_id(token_id: &str) -> String {
    let digest = crate::config::sha256_hex(format!("llmgate-session:{token_id}").as_bytes());
    format!("ses_{}", &digest[..32])
}

/// Expand `{session_id}`, `{token_id}`, and `{request_id}` placeholders in a
/// single header value template.
pub fn render_header_value(template: &str, token_id: &str, request_id: &str) -> String {
    if !template.contains('{') {
        return template.to_string();
    }
    let session_id = opencode_session_id(token_id);
    template
        .replace("{session_id}", &session_id)
        .replace("{token_id}", token_id)
        .replace("{request_id}", request_id)
}

/// Render provider-configured headers, expanding placeholder values.
pub fn render_headers(
    headers: &BTreeMap<String, String>,
    token_id: &str,
    request_id: &str,
) -> Result<HeaderMap, String> {
    let mut out = HeaderMap::new();
    for (name, template) in headers {
        let header_name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| format!("invalid provider header name '{name}'"))?;
        let rendered = render_header_value(template, token_id, request_id);
        let header_value = HeaderValue::from_str(&rendered)
            .map_err(|_| format!("invalid provider header value for '{name}'"))?;
        out.insert(header_name, header_value);
    }
    Ok(out)
}

fn build_upstream_headers(
    client: &HeaderMap,
    provider: &ProviderConfig,
    token: &TokenCtx,
    request_id: &str,
) -> Result<HeaderMap, String> {
    let mut headers = HeaderMap::new();

    // Forward only the explicit safe allowlist. Never authorization,
    // x-api-key, cookie, host, content-length, transfer-encoding, connection,
    // proxy headers, or client User-Agent.
    for name in SAFE_CLIENT_HEADERS {
        let header_name = HeaderName::from_static(name);
        for value in client.get_all(&header_name) {
            headers.append(header_name.clone(), value.clone());
        }
    }

    match provider.auth {
        AuthScheme::Bearer => {
            if let Some(key) = provider.api_key.as_deref() {
                let value = HeaderValue::from_str(&format!("Bearer {key}"))
                    .map_err(|_| "invalid provider api_key header value".to_string())?;
                headers.insert(header::AUTHORIZATION, value);
            }
        }
        AuthScheme::XApiKey => {
            if let Some(key) = provider.api_key.as_deref() {
                let value = HeaderValue::from_str(key)
                    .map_err(|_| "invalid provider api_key header value".to_string())?;
                headers.insert(HeaderName::from_static("x-api-key"), value);
            }
        }
        AuthScheme::None => {}
    }

    let rendered = render_headers(&provider.headers, &token.id, request_id)?;
    for (name, value) in rendered {
        if let Some(name) = name {
            headers.insert(name, value);
        }
    }

    // Request body is always re-serialized JSON.
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    Ok(headers)
}

fn new_request_id() -> String {
    use std::io::Read;
    let mut bytes = [0u8; 16];
    if std::fs::File::open("/dev/urandom")
        .and_then(|mut file| file.read_exact(&mut bytes))
        .is_ok()
    {
        return crate::config::hex_encode(&bytes);
    }
    let counter = REQUEST_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seed = format!("{nanos}:{}:{counter}", std::process::id());
    let digest = crate::config::sha256_hex(seed.as_bytes());
    digest[..32].to_string()
}

struct StreamState {
    upstream: std::pin::Pin<Box<dyn Stream<Item = Result<Bytes, reqwest::Error>> + Send>>,
    parser: UsageParser,
    db: Db,
    _guard: Option<LimitGuard>,
    rec: NewUsage,
    costs: Option<Costs>,
    deadline: Instant,
    idle_timeout: Duration,
    finalized: bool,
}

enum FinalizeReason {
    Eof,
    StreamError(String),
    Timeout(String),
    ClientDrop,
}

impl StreamState {
    fn finalize_record(&mut self, reason: FinalizeReason) -> Option<NewUsage> {
        if self.finalized {
            return None;
        }
        self.finalized = true;
        self.parser.finish();

        let status = self.rec.status.unwrap_or(0);
        let status_is_error = status >= 400;
        let (outcome, error): (&str, Option<String>) = match reason {
            FinalizeReason::Eof => {
                if status_is_error {
                    ("error", Some(format!("upstream returned HTTP {status}")))
                } else if self.parser.is_complete() {
                    ("ok", None)
                } else {
                    let message = if self.parser.has_error() {
                        self.parser
                            .error_message()
                            .map(str::to_string)
                            .unwrap_or_else(|| "upstream stream error".to_string())
                    } else if self.parser.is_incomplete() {
                        "upstream response incomplete".to_string()
                    } else {
                        "stream ended without terminal marker".to_string()
                    };
                    ("incomplete", Some(message))
                }
            }
            FinalizeReason::StreamError(message) | FinalizeReason::Timeout(message) => {
                if status_is_error {
                    ("error", Some(message))
                } else {
                    ("incomplete", Some(message))
                }
            }
            FinalizeReason::ClientDrop => {
                if status_is_error {
                    (
                        "error",
                        Some("client disconnected before response completed".to_string()),
                    )
                } else if self.parser.is_complete() {
                    ("ok", None)
                } else {
                    ("incomplete", Some("client disconnected".to_string()))
                }
            }
        };

        let finished = now_ms();
        self.rec.finished_at_ms = Some(finished);
        self.rec.duration_ms = Some((finished - self.rec.started_at_ms).max(0));
        self.rec.input_tokens = self.parser.input_tokens();
        self.rec.output_tokens = self.parser.output_tokens();
        self.rec.cache_read_tokens = self.parser.cache_read_tokens();
        self.rec.cost_usd = compute_cost(
            self.costs.as_ref(),
            self.rec.input_tokens,
            self.rec.output_tokens,
            self.rec.cache_read_tokens,
        );
        self.rec.outcome = outcome.to_string();
        self.rec.error = error;
        Some(self.rec.clone())
    }
}

impl Drop for StreamState {
    fn drop(&mut self) {
        if let Some(rec) = self.finalize_record(FinalizeReason::ClientDrop) {
            spawn_insert(&self.db, rec);
        }
    }
}

async fn finish_stream_state(state: &mut StreamState, reason: FinalizeReason) {
    if let Some(rec) = state.finalize_record(reason) {
        let db = state.db.clone();
        insert_best_effort(&db, rec).await;
    }
}

fn streaming_response(
    status: StatusCode,
    upstream_headers: &HeaderMap,
    stream_state: StreamState,
) -> Response {
    let stream = futures_util::stream::unfold(Some(stream_state), |state_opt| async move {
        let mut state = state_opt?;
        enum Wait {
            Item(Option<Result<Bytes, reqwest::Error>>),
            Idle,
            Deadline,
        }
        let idle_timeout = state.idle_timeout;
        let deadline = state.deadline;
        let wait = {
            let next_fut = state.upstream.next();
            let idle_sleep = tokio::time::sleep(idle_timeout);
            let deadline_sleep = tokio::time::sleep_until(deadline);
            tokio::pin!(next_fut);
            tokio::pin!(idle_sleep);
            tokio::pin!(deadline_sleep);
            tokio::select! {
                item = &mut next_fut => Wait::Item(item),
                _ = &mut idle_sleep => Wait::Idle,
                _ = &mut deadline_sleep => Wait::Deadline,
            }
        };
        match wait {
            Wait::Item(Some(Ok(chunk))) => {
                state.parser.feed(&chunk);
                Some((Ok::<Bytes, std::io::Error>(chunk), Some(state)))
            }
            Wait::Item(Some(Err(err))) => {
                finish_stream_state(
                    &mut state,
                    FinalizeReason::StreamError(format!("upstream stream error: {err}")),
                )
                .await;
                None
            }
            Wait::Item(None) => {
                finish_stream_state(&mut state, FinalizeReason::Eof).await;
                None
            }
            Wait::Idle => {
                finish_stream_state(
                    &mut state,
                    FinalizeReason::Timeout("upstream idle timeout".to_string()),
                )
                .await;
                None
            }
            Wait::Deadline => {
                finish_stream_state(
                    &mut state,
                    FinalizeReason::Timeout("response deadline exceeded".to_string()),
                )
                .await;
                None
            }
        }
    });

    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = status;
    let dst = response.headers_mut();
    for name in SAFE_RESPONSE_HEADERS {
        let header_name = HeaderName::from_static(name);
        for value in upstream_headers.get_all(&header_name) {
            dst.append(header_name.clone(), value.clone());
        }
    }
    response
}

fn compute_cost(
    costs: Option<&Costs>,
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    cache_read_tokens: Option<u64>,
) -> Option<f64> {
    let costs = costs?;
    if input_tokens.is_none() && output_tokens.is_none() && cache_read_tokens.is_none() {
        return None;
    }
    let input = input_tokens.unwrap_or(0) as f64;
    let output = output_tokens.unwrap_or(0) as f64;
    let cache_read = cache_read_tokens.unwrap_or(0) as f64;
    Some(
        (input * costs.input + output * costs.output + cache_read * costs.cache_read) / 1_000_000.0,
    )
}

async fn insert_best_effort(db: &Db, rec: NewUsage) {
    let _ = tokio::time::timeout(Duration::from_millis(250), db.insert_usage(rec)).await;
}

fn spawn_insert(db: &Db, rec: NewUsage) {
    let db = db.clone();
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => {
            handle.spawn(async move {
                db.insert_usage(rec).await;
            });
        }
        Err(_) => {
            tracing::warn!("no async runtime available to record usage row");
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn record_rejected(
    state: &AppState,
    started_at_ms: i64,
    token: &TokenCtx,
    requested_model: &str,
    target: Option<(&str, &str, &str)>,
    endpoint: Endpoint,
    stream: bool,
    status: StatusCode,
    message: String,
) {
    let finished = now_ms();
    let (route_id, upstream_model, provider) = match target {
        Some((route_id, upstream_model, provider)) => (
            Some(route_id.to_string()),
            Some(upstream_model.to_string()),
            Some(provider.to_string()),
        ),
        None => (None, None, None),
    };
    let rec = NewUsage {
        started_at_ms,
        finished_at_ms: Some(finished),
        token_id: token.id.clone(),
        route_id,
        requested_model: requested_model.to_string(),
        upstream_model,
        provider,
        endpoint: endpoint.path().to_string(),
        status: Some(status.as_u16()),
        stream,
        outcome: "rejected".to_string(),
        input_tokens: None,
        output_tokens: None,
        cache_read_tokens: None,
        cost_usd: None,
        duration_ms: Some((finished - started_at_ms).max(0)),
        error: Some(message),
    };
    insert_best_effort(&state.db, rec).await;
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn seconds_until_next_month() -> u64 {
    use chrono::{Datelike, TimeZone, Utc};
    let now = Utc::now();
    let (year, month) = if now.month() == 12 {
        (now.year() + 1, 1)
    } else {
        (now.year(), now.month() + 1)
    };
    match Utc.with_ymd_and_hms(year, month, 1, 0, 0, 0).single() {
        Some(next) => (next - now).num_seconds().max(1) as u64,
        None => 3600,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_headers_expands_placeholders() {
        let mut headers = BTreeMap::new();
        headers.insert("x-opencode-session".to_string(), "{session_id}".to_string());
        headers.insert("x-token".to_string(), "{token_id}".to_string());
        headers.insert("x-request".to_string(), "{request_id}".to_string());
        headers.insert("User-Agent".to_string(), "opencode/2.5.1".to_string());

        let rendered = render_headers(&headers, "pi", "abc123").unwrap();
        let session_id = opencode_session_id("pi");
        assert!(session_id.starts_with("ses_"));
        assert_eq!(session_id.len(), 36);
        assert!(
            session_id[4..]
                .chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );
        assert_eq!(
            rendered
                .get("x-opencode-session")
                .unwrap()
                .to_str()
                .unwrap(),
            session_id
        );
        assert_eq!(rendered.get("x-token").unwrap().to_str().unwrap(), "pi");
        assert_eq!(
            rendered.get("x-request").unwrap().to_str().unwrap(),
            "abc123"
        );
        assert_eq!(
            rendered.get("user-agent").unwrap().to_str().unwrap(),
            "opencode/2.5.1"
        );
        assert_eq!(session_id, opencode_session_id("pi"));
        assert_ne!(session_id, opencode_session_id("other"));
    }

    #[test]
    fn render_header_value_keeps_plain_values() {
        assert_eq!(
            render_header_value("opencode/2.5.1", "pi", "rid"),
            "opencode/2.5.1"
        );
        let value = render_header_value("{token_id}:{request_id}", "pi", "rid");
        assert_eq!(value, "pi:rid");
    }

    #[test]
    fn request_ids_are_unique_hex() {
        let a = new_request_id();
        let b = new_request_id();
        assert_ne!(a, b);
        assert_eq!(a.len(), 32);
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn computes_cost_per_million() {
        let costs = Costs {
            input: 1.0,
            output: 2.0,
            cache_read: 0.5,
        };
        let cost = compute_cost(Some(&costs), Some(1_000_000), Some(500_000), Some(200_000))
            .expect("cost");
        assert!((cost - (1.0 + 1.0 + 0.1)).abs() < 1e-9);
        assert_eq!(compute_cost(Some(&costs), None, None, None), None);
        assert_eq!(compute_cost(None, Some(1), Some(1), None), None);
    }
}

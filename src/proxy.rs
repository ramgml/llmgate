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
use crate::db::{AdmissionRequest, AdmitError, Db, NewUsage, Reservation, UsageFinalize};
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

pub async fn healthz(State(state): State<AppState>) -> Response {
    if state.db.health().await {
        axum::Json(json!({ "status": "ok" })).into_response()
    } else {
        let mut response = axum::Json(json!({ "status": "unavailable" })).into_response();
        *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
        response
    }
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
    // Snapshot the HTTP client with the config so SIGHUP swaps affect only
    // new requests, never fallback attempts of this request.
    let client = state.http();
    let deadline = Instant::now() + Duration::from_secs(cfg.limits.max_response_secs);

    // 1. Authenticate before buffering the body (401 is not recorded in usage).
    let token = match auth::authenticate(&cfg, &headers) {
        Ok(token) => token,
        Err(err) => return auth_error(err),
    };

    // 2. Size check (Content-Length early, then capped body read) for
    // authenticated requests only.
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
    let requested_output_tokens = object
        .get("max_tokens")
        .and_then(json_positive_u64)
        .or_else(|| {
            object
                .get("max_completion_tokens")
                .and_then(json_positive_u64)
        });

    // 4. Resolve route.
    let resolution = match cfg.resolve_route(&requested_model) {
        Some(resolution) => resolution,
        None => {
            record_rejected(
                &state,
                started_at_ms,
                &token,
                &requested_model,
                None,
                endpoint,
                stream_requested,
                StatusCode::NOT_FOUND,
                "model_not_found",
            )
            .await;
            return openai_error(
                StatusCode::NOT_FOUND,
                "model_not_found",
                "model not found",
                None,
            );
        }
    };

    // 5. Primary route authorization.
    if !token.allows_route(&resolution.route.id) {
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
            "route_not_allowed",
        )
        .await;
        tracing::debug!("route authorization rejected request");
        return openai_error(
            StatusCode::FORBIDDEN,
            "route_not_allowed",
            "route not allowed for this token",
            None,
        );
    }

    if !endpoint.supported_by(resolution.provider.api) {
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
            "unsupported_endpoint",
        )
        .await;
        tracing::debug!("provider API does not support requested endpoint");
        return openai_error(
            StatusCode::BAD_REQUEST,
            "unsupported_endpoint",
            "endpoint not supported for this model",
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
                "rate_limited",
            )
            .await;
            let retry_after = if err.status == StatusCode::TOO_MANY_REQUESTS {
                err.retry_after.or(Some(1))
            } else {
                err.retry_after
            };
            tracing::warn!(status = err.status.as_u16(), "rate limit rejected request");
            return openai_error(
                err.status,
                "rate_limit_exceeded",
                "rate limit exceeded",
                retry_after,
            );
        }
    };
    // 7. Build the allowed, endpoint-compatible fallback chain before
    // admission so reservations cover every possible attempt.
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

    // 8. Atomic budget admission (fail closed). Reserve conservatively across
    // all possible attempts: max output token estimate and max priced cost
    // estimate (routes without costs are skipped for USD estimation; configure
    // costs on every fallback when enforcing a USD budget).
    let input_est = (u64::try_from(raw_body.len()).unwrap_or(u64::MAX) / 4).max(1);
    let mut max_output_est: u64 = 0;
    let mut max_reserve_usd: f64 = 0.0;
    for target in &attempts {
        let attempt_output_est = requested_output_tokens
            .unwrap_or_else(|| target.route.max_output_tokens.unwrap_or(16_384).min(16_384));
        max_output_est = max_output_est.max(attempt_output_est);
        if let Some(costs) = &target.route.costs {
            // Upper-bound every compute_cost branch: an input token can be
            // billed either at the regular input rate or at the cache-read
            // rate (when cache_read > input), so reserve at max(input, cache_read).
            let input_rate = costs.input.max(costs.cache_read);
            let estimate = (input_est as f64 * input_rate
                + attempt_output_est as f64 * costs.output)
                / 1_000_000.0;
            if estimate.is_finite() && estimate > max_reserve_usd {
                max_reserve_usd = estimate;
            }
        }
    }
    let reserve = Reservation {
        tokens: input_est.saturating_add(max_output_est),
        usd: max_reserve_usd,
    };
    let primary = &attempts[0];
    let base_rec = NewUsage {
        started_at_ms,
        finished_at_ms: None,
        token_id: token.id.clone(),
        route_id: Some(primary.route.id.clone()),
        requested_model: requested_model.clone(),
        upstream_model: Some(primary.upstream_model.clone()),
        provider: Some(primary.provider.id.clone()),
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
    let admission = AdmissionRequest {
        rec: base_rec.clone(),
        token_budget: token.monthly_token_budget,
        usd_budget: token.monthly_usd_budget,
        reserve,
    };
    let row_id = match state.db.admit(admission).await {
        Ok(row_id) => row_id,
        Err(AdmitError::Budget(_)) => {
            let status = StatusCode::TOO_MANY_REQUESTS;
            record_rejected(
                &state,
                started_at_ms,
                &token,
                &requested_model,
                Some((
                    &primary.route.id,
                    &primary.upstream_model,
                    &primary.provider.id,
                )),
                endpoint,
                stream_requested,
                status,
                "budget_exceeded",
            )
            .await;
            tracing::warn!("monthly budget exceeded");
            return openai_error(
                status,
                "budget_exceeded",
                "monthly budget exceeded",
                Some(seconds_until_next_month()),
            );
        }
        Err(AdmitError::Unavailable(err)) => {
            tracing::error!(error = %err, "usage admission unavailable");
            return openai_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "service_unavailable",
                "service temporarily unavailable",
                None,
            );
        }
    };

    // Guard the admitted `in_progress` row: if the handler future is cancelled
    // (client disconnect before upstream response headers), finalize it instead
    // of leaving the reservation stuck until stale cleanup.
    let mut admission_guard = AdmissionGuard::new(state.db.clone(), row_id, base_rec.clone());

    let mut rec = base_rec;
    #[derive(Clone, Copy)]
    enum UpstreamFailureKind {
        Timeout,
        Unavailable,
    }

    let mut guard_opt = Some(limit_guard);
    let mut last_failure: Option<UpstreamFailureKind> = None;
    let mut last_request_id: Option<String> = None;

    for (index, target) in attempts.iter().enumerate() {
        rec.route_id = Some(target.route.id.clone());
        rec.upstream_model = Some(target.upstream_model.clone());
        rec.provider = Some(target.provider.id.clone());
        rec.status = None;
        admission_guard.rec.route_id = rec.route_id.clone();
        admission_guard.rec.upstream_model = rec.upstream_model.clone();
        admission_guard.rec.provider = rec.provider.clone();
        admission_guard.rec.status = None;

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
                last_failure = Some(UpstreamFailureKind::Unavailable);
                continue;
            }
        };

        let request_id = new_request_id();
        last_request_id = Some(request_id.clone());
        admission_guard.request_id = Some(request_id.clone());
        let Some(url) = upstream_url(&target.provider.base_url, endpoint.suffix()) else {
            last_failure = Some(UpstreamFailureKind::Unavailable);
            tracing::warn!(
                request_id = %request_id,
                route = %target.route.id,
                "invalid upstream base URL"
            );
            continue;
        };
        let request_headers =
            match build_upstream_headers(&headers, target.provider, &token, &request_id) {
                Ok(headers) => headers,
                Err(err) => {
                    last_failure = Some(UpstreamFailureKind::Unavailable);
                    tracing::warn!(
                        request_id = %request_id,
                        route = %target.route.id,
                        error = %err,
                        "invalid upstream request headers"
                    );
                    continue;
                }
            };

        let request = client.post(url).headers(request_headers).body(body_bytes);

        let headers_timeout = Duration::from_secs(
            target
                .provider
                .timeout_secs
                .unwrap_or(cfg.limits.provider_timeout_secs),
        );
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            last_failure = Some(UpstreamFailureKind::Timeout);
            tracing::warn!(
                request_id = %request_id,
                route = %target.route.id,
                "response deadline exceeded before upstream request"
            );
            break;
        }
        let wait = remaining.min(headers_timeout);

        let sent = tokio::time::timeout(wait, request.send()).await;
        match sent {
            Err(_) => {
                last_failure = Some(UpstreamFailureKind::Timeout);
                tracing::warn!(
                    request_id = %request_id,
                    route = %target.route.id,
                    timeout_secs = wait.as_secs(),
                    "upstream request timed out"
                );
                continue;
            }
            Ok(Err(err)) => {
                last_failure = Some(UpstreamFailureKind::Unavailable);
                let err = err.without_url();
                tracing::warn!(
                    request_id = %request_id,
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
                    last_failure = Some(UpstreamFailureKind::Unavailable);
                    tracing::warn!(
                        request_id = %request_id,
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
                    upstream: Some(Box::pin(upstream_stream)),
                    parser: UsageParser::new(),
                    db: state.db.clone(),
                    row_id,
                    _guard: guard_opt.take(),
                    rec,
                    costs,
                    deadline,
                    idle_timeout,
                    max_response_bytes: cfg.limits.max_response_bytes,
                    bytes_seen: 0,
                    request_id,
                    finalized: false,
                };
                admission_guard.disarm();
                return streaming_response(status, &upstream_headers, stream_state);
            }
        }
    }

    // All attempts failed before any upstream response was forwarded.
    let error_category = match last_failure.unwrap_or(UpstreamFailureKind::Unavailable) {
        UpstreamFailureKind::Timeout => "upstream_timeout",
        UpstreamFailureKind::Unavailable => "upstream_unavailable",
    };
    if let Some(request_id) = &last_request_id {
        tracing::warn!(
            request_id = %request_id,
            error = error_category,
            "all upstream attempts failed"
        );
    } else {
        tracing::warn!(error = error_category, "all upstream attempts failed");
    }
    let finished = now_ms();
    let upd = UsageFinalize {
        finished_at_ms: finished,
        route_id: rec.route_id.clone(),
        upstream_model: rec.upstream_model.clone(),
        provider: rec.provider.clone(),
        status: Some(StatusCode::BAD_GATEWAY.as_u16()),
        outcome: "error".to_string(),
        input_tokens: None,
        output_tokens: None,
        cache_read_tokens: None,
        cost_usd: None,
        duration_ms: Some((finished - rec.started_at_ms).max(0)),
        error: Some(error_category.to_string()),
    };
    state.db.finalize(row_id, upd).await;
    admission_guard.disarm();
    openai_error(
        StatusCode::BAD_GATEWAY,
        "upstream_unavailable",
        "upstream request failed",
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

fn json_positive_u64(value: &Value) -> Option<u64> {
    if let Some(n) = value.as_u64() {
        return (n > 0).then_some(n);
    }
    let f = value.as_f64()?;
    if f.is_finite() && f > 0.0 {
        Some(f.min(u64::MAX as f64) as u64)
    } else {
        None
    }
}

fn upstream_url(base_url: &str, suffix: &str) -> Option<reqwest::Url> {
    let mut url = reqwest::Url::parse(base_url).ok()?;
    {
        let mut segments = url.path_segments_mut().ok()?;
        segments.pop_if_empty();
        for segment in suffix.split('/').filter(|segment| !segment.is_empty()) {
            segments.push(segment);
        }
    }
    Some(url)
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

type UpstreamStream = std::pin::Pin<Box<dyn Stream<Item = Result<Bytes, reqwest::Error>> + Send>>;

/// Owns an admitted `in_progress` row until responsibility is handed to the
/// response stream or finalized normally. Dropping it while armed means the
/// request was cancelled before any response was produced.
struct AdmissionGuard {
    db: Db,
    row_id: i64,
    rec: NewUsage,
    request_id: Option<String>,
    armed: bool,
}

impl AdmissionGuard {
    fn new(db: Db, row_id: i64, rec: NewUsage) -> Self {
        Self {
            db,
            row_id,
            rec,
            request_id: None,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for AdmissionGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let finished = now_ms();
        let upd = UsageFinalize {
            finished_at_ms: finished,
            route_id: self.rec.route_id.clone(),
            upstream_model: self.rec.upstream_model.clone(),
            provider: self.rec.provider.clone(),
            status: self.rec.status,
            outcome: "incomplete".to_string(),
            input_tokens: None,
            output_tokens: None,
            cache_read_tokens: None,
            cost_usd: None,
            duration_ms: Some((finished - self.rec.started_at_ms).max(0)),
            error: Some("client_disconnect".to_string()),
        };
        if let Some(request_id) = &self.request_id {
            tracing::warn!(
                request_id = %request_id,
                "request cancelled before upstream response headers"
            );
        } else {
            tracing::warn!("request cancelled before upstream response headers");
        }
        spawn_finalize(&self.db, self.row_id, upd);
    }
}

struct StreamState {
    upstream: Option<UpstreamStream>,
    parser: UsageParser,
    db: Db,
    row_id: i64,
    _guard: Option<LimitGuard>,
    rec: NewUsage,
    costs: Option<Costs>,
    deadline: Instant,
    idle_timeout: Duration,
    max_response_bytes: usize,
    bytes_seen: usize,
    request_id: String,
    finalized: bool,
}

#[derive(Clone, Copy)]
enum FinalizeReason {
    Eof,
    StreamError,
    Timeout,
    ClientDrop,
    ResponseTooLarge,
}

impl StreamState {
    fn drop_upstream(&mut self) {
        self.upstream = None;
    }

    fn finalize_update(&mut self, reason: FinalizeReason) -> Option<UsageFinalize> {
        if self.finalized {
            return None;
        }
        self.finalized = true;
        self.parser.finish();

        let status = self.rec.status.unwrap_or(0);
        let status_is_error = status >= 400;
        let parser_error = self.parser.has_error();
        let (outcome, error): (&'static str, Option<&'static str>) = match reason {
            FinalizeReason::ResponseTooLarge => ("error", Some("response_too_large")),
            FinalizeReason::Eof => {
                if status_is_error || parser_error {
                    ("error", Some("upstream_error"))
                } else if self.parser.is_complete() || self.parser.overflowed() {
                    // Clean EOF is successful even when parsing was skipped due
                    // to intentional parser buffer caps (usage stays unknown),
                    // for both non-stream JSON and SSE.
                    ("ok", None)
                } else if self.parser.parse_failed() {
                    ("incomplete", Some("stream_parse_error"))
                } else {
                    ("incomplete", Some("stream_incomplete"))
                }
            }
            FinalizeReason::StreamError => {
                if status_is_error || parser_error {
                    ("error", Some("upstream_error"))
                } else {
                    ("incomplete", Some("stream_incomplete"))
                }
            }
            FinalizeReason::Timeout => {
                if status_is_error || parser_error {
                    ("error", Some("upstream_error"))
                } else {
                    ("incomplete", Some("upstream_timeout"))
                }
            }
            FinalizeReason::ClientDrop => {
                if status_is_error || parser_error {
                    ("error", Some("upstream_error"))
                } else if self.parser.is_complete() {
                    ("ok", None)
                } else {
                    ("incomplete", Some("client_disconnect"))
                }
            }
        };

        if outcome != "ok" {
            tracing::warn!(
                request_id = %self.request_id,
                outcome,
                error = error.unwrap_or(""),
                "proxy response finalized with non-ok outcome"
            );
        }

        let finished = now_ms();
        let input_tokens = self.parser.input_tokens();
        let output_tokens = self.parser.output_tokens();
        let cache_read_tokens = self.parser.cache_read_tokens();
        let cost_usd = compute_cost(
            self.costs.as_ref(),
            input_tokens,
            output_tokens,
            cache_read_tokens,
        );
        Some(UsageFinalize {
            finished_at_ms: finished,
            route_id: self.rec.route_id.clone(),
            upstream_model: self.rec.upstream_model.clone(),
            provider: self.rec.provider.clone(),
            status: self.rec.status,
            outcome: outcome.to_string(),
            input_tokens,
            output_tokens,
            cache_read_tokens,
            cost_usd,
            duration_ms: Some((finished - self.rec.started_at_ms).max(0)),
            error: error.map(str::to_string),
        })
    }
}

impl Drop for StreamState {
    fn drop(&mut self) {
        if let Some(upd) = self.finalize_update(FinalizeReason::ClientDrop) {
            spawn_finalize(&self.db, self.row_id, upd);
        }
    }
}

async fn finish_stream_state(state: &mut StreamState, reason: FinalizeReason) {
    if let Some(upd) = state.finalize_update(reason) {
        let row_id = state.row_id;
        let db = state.db.clone();
        db.finalize(row_id, upd).await;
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
            let upstream = state.upstream.as_mut()?;
            let next_fut = upstream.next();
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
                let next_total = state.bytes_seen.saturating_add(chunk.len());
                if next_total > state.max_response_bytes {
                    tracing::warn!(
                        request_id = %state.request_id,
                        max_response_bytes = state.max_response_bytes,
                        "upstream response exceeded max_response_bytes"
                    );
                    state.drop_upstream();
                    finish_stream_state(&mut state, FinalizeReason::ResponseTooLarge).await;
                    return None;
                }
                state.bytes_seen = next_total;
                state.parser.feed(&chunk);
                Some((Ok::<Bytes, std::io::Error>(chunk), Some(state)))
            }
            Wait::Item(Some(Err(_))) => {
                tracing::warn!(request_id = %state.request_id, "upstream stream error");
                state.drop_upstream();
                finish_stream_state(&mut state, FinalizeReason::StreamError).await;
                None
            }
            Wait::Item(None) => {
                finish_stream_state(&mut state, FinalizeReason::Eof).await;
                None
            }
            Wait::Idle => {
                tracing::warn!(request_id = %state.request_id, "upstream idle timeout");
                state.drop_upstream();
                finish_stream_state(&mut state, FinalizeReason::Timeout).await;
                None
            }
            Wait::Deadline => {
                tracing::warn!(request_id = %state.request_id, "response deadline exceeded");
                state.drop_upstream();
                finish_stream_state(&mut state, FinalizeReason::Timeout).await;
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
    let billable_input = (input - cache_read).max(0.0);
    Some(
        (billable_input * costs.input + cache_read * costs.cache_read + output * costs.output)
            / 1_000_000.0,
    )
}

async fn insert_best_effort(db: &Db, rec: NewUsage) {
    let _ = tokio::time::timeout(Duration::from_millis(250), db.insert_usage(rec)).await;
}

fn spawn_finalize(db: &Db, row_id: i64, upd: UsageFinalize) {
    let db = db.clone();
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => {
            handle.spawn(async move {
                db.finalize(row_id, upd).await;
            });
        }
        Err(_) => {
            tracing::warn!(row_id, "no async runtime available to finalize usage row");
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
    error_category: &'static str,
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
        error: Some(error_category.to_string()),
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
        // Cached tokens are billed at cache_read, not double-billed as input.
        let cost = compute_cost(Some(&costs), Some(1_000_000), Some(500_000), Some(200_000))
            .expect("cost");
        assert!((cost - 1.9).abs() < 1e-9, "cost={cost}");
        assert_eq!(compute_cost(Some(&costs), None, None, None), None);
        assert_eq!(compute_cost(None, Some(1), Some(1), None), None);

        let cost = compute_cost(Some(&costs), Some(40), Some(10), Some(4)).expect("cost");
        assert!((cost - 0.000058).abs() < 1e-12, "cost={cost}");
    }

    #[test]
    fn builds_upstream_urls_via_path_segments() {
        assert_eq!(
            upstream_url("http://127.0.0.1:8080/v1", "/chat/completions")
                .unwrap()
                .as_str(),
            "http://127.0.0.1:8080/v1/chat/completions"
        );
        assert_eq!(
            upstream_url("http://127.0.0.1:8080/v1/", "/messages")
                .unwrap()
                .as_str(),
            "http://127.0.0.1:8080/v1/messages"
        );
        assert_eq!(
            upstream_url("https://example.test", "/responses")
                .unwrap()
                .as_str(),
            "https://example.test/responses"
        );
        assert!(upstream_url("not a url", "/chat/completions").is_none());
    }
}

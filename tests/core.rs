use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::Response;
use bytes::Bytes;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use llmgate::config::Config;
use llmgate::db::Db;
use llmgate::limits::LimitTracker;
use llmgate::proxy::opencode_session_id;
use llmgate::server::build_router;
use llmgate::state::AppState;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug)]
struct Captured {
    path: String,
    headers: HeaderMap,
    body: Vec<u8>,
}

impl Captured {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("request body is JSON")
    }

    fn header(&self, name: &str) -> Option<String> {
        self.headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string)
    }
}

type Capture = Arc<Mutex<Vec<Captured>>>;

fn json_response(status: u16, value: Value) -> Response {
    let mut response = Response::new(Body::from(serde_json::to_vec(&value).unwrap()));
    *response.status_mut() = StatusCode::from_u16(status).unwrap();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

fn raw_response(status: u16, content_type: &'static str, body: impl Into<Bytes>) -> Response {
    let mut response = Response::new(Body::from(body.into()));
    *response.status_mut() = StatusCode::from_u16(status).unwrap();
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    response
}

async fn spawn_mock<F>(responder: F) -> (String, Capture)
where
    F: Fn(Captured) -> Response + Send + Sync + 'static,
{
    let capture: Capture = Arc::new(Mutex::new(Vec::new()));
    let cap = capture.clone();
    let responder = Arc::new(responder);
    let app = Router::new().fallback(move |req: Request| {
        let cap = cap.clone();
        let responder = responder.clone();
        async move {
            let path = req.uri().path().to_string();
            let headers = req.headers().clone();
            let body = axum::body::to_bytes(req.into_body(), usize::MAX)
                .await
                .unwrap_or_default()
                .to_vec();
            let captured = Captured {
                path,
                headers,
                body,
            };
            if let Ok(mut guard) = cap.lock() {
                guard.push(captured.clone());
            }
            responder(captured)
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), capture)
}

fn temp_db_path() -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "llmgate-core-test-{}-{nanos}-{n}.sqlite",
        std::process::id()
    ))
}

fn cleanup_db_files(path: &std::path::Path) {
    for suffix in ["", "-wal", "-shm"] {
        let mut p = path.as_os_str().to_os_string();
        p.push(suffix);
        let _ = std::fs::remove_file(std::path::PathBuf::from(p));
    }
}

struct DbGuard(PathBuf);

impl Drop for DbGuard {
    fn drop(&mut self) {
        cleanup_db_files(&self.0);
    }
}

struct TestApp {
    base: String,
    db_path: PathBuf,
    _guard: Arc<DbGuard>,
}

struct BaseUrl {
    base: String,
    _guard: Arc<DbGuard>,
}

impl std::ops::Deref for BaseUrl {
    type Target = str;
    fn deref(&self) -> &str {
        &self.base
    }
}

impl std::fmt::Display for BaseUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.base)
    }
}

async fn spawn_app_full(yaml: &str) -> TestApp {
    let db_path = temp_db_path();
    let db_path_str = db_path.display().to_string();
    let yaml = if yaml.contains("database:") {
        yaml.replace("/tmp/llmgate-test-unused.sqlite", &db_path_str)
    } else {
        yaml.replacen(
            "version: 1\n",
            &format!("version: 1\ndatabase: \"{db_path_str}\"\n"),
            1,
        )
    };
    let cfg = Config::parse_with_env(&yaml, |_| None).expect("test config parses");
    let db = Db::open(&db_path).await.expect("db open");
    let limits = Arc::new(LimitTracker::new(&cfg.limits));
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(cfg.limits.connect_timeout_secs))
        .build()
        .unwrap();
    let state = AppState::new(cfg, db, limits, http);
    let router = build_router(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    let guard = Arc::new(DbGuard(db_path.clone()));
    TestApp {
        base: format!("http://{addr}"),
        db_path,
        _guard: guard,
    }
}

async fn spawn_app(yaml: &str) -> BaseUrl {
    let full = spawn_app_full(yaml).await;
    BaseUrl {
        base: full.base.clone(),
        _guard: full._guard.clone(),
    }
}

#[derive(Debug, Clone)]
struct UsageRow {
    outcome: String,
    error: Option<String>,
    status: Option<i64>,
    stream: i64,
    input_tokens: Option<i64>,
    output_tokens: Option<i64>,
    cost_usd: Option<f64>,
}

fn read_usage_rows(db_path: &std::path::Path) -> Vec<UsageRow> {
    let Ok(conn) = rusqlite::Connection::open(db_path) else {
        return Vec::new();
    };
    let Ok(mut stmt) = conn.prepare(
        "SELECT outcome, error, status, stream, input_tokens, output_tokens, cost_usd
         FROM usage ORDER BY id",
    ) else {
        return Vec::new();
    };
    let rows = stmt.query_map([], |row| {
        Ok(UsageRow {
            outcome: row.get(0)?,
            error: row.get(1)?,
            status: row.get(2)?,
            stream: row.get(3)?,
            input_tokens: row.get(4)?,
            output_tokens: row.get(5)?,
            cost_usd: row.get(6)?,
        })
    });
    match rows {
        Ok(iter) => iter.filter_map(Result::ok).collect(),
        Err(_) => Vec::new(),
    }
}

async fn wait_for_usage_rows(db_path: &std::path::Path, min_rows: usize) -> Vec<UsageRow> {
    let mut last = Vec::new();
    for _ in 0..150 {
        last = read_usage_rows(db_path);
        if last.len() >= min_rows {
            return last;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    last
}

fn assert_body_redacted(body: &[u8], forbidden: &[&str]) {
    let text = String::from_utf8_lossy(body);
    for needle in forbidden {
        assert!(
            !text.contains(needle),
            "error body leaked {needle:?}: {text}"
        );
    }
}

fn base_yaml(primary_base: &str, secondary_base: &str, max_request_bytes: usize) -> String {
    format!(
        r#"
version: 1
listen: "127.0.0.1:0"
database: "/tmp/llmgate-test-unused.sqlite"
limits:
  max_request_bytes: {max_request_bytes}
  max_response_bytes: 67108864
  max_response_secs: 30
  connect_timeout_secs: 2
  upstream_idle_timeout_secs: 5
  provider_timeout_secs: 5
  global_max_concurrent: 16
providers:
  - id: mock
    base_url: "{primary_base}"
    api_key: "provider-secret"
    auth: bearer
    headers:
      x-opencode-session: "{{session_id}}"
      x-token-id: "{{token_id}}"
      x-request-id: "{{request_id}}"
      User-Agent: "opencode/2.5.1"
  - id: mock2
    base_url: "{secondary_base}"
    api_key: "second-secret"
    auth: x_api_key
    headers:
      User-Agent: "second-agent/1.0"
routes:
  - id: main
    match: "go/model-a"
    provider: mock
    upstream_model: "upstream-model-a"
    fallbacks: [fallback]
    display_name: "Model A"
    context_window: 128000
    max_output_tokens: 4096
    input_modalities: [text, image]
    costs:
      input: 1.0
      output: 2.0
      cache_read: 0.5
  - id: fallback
    match: "fallback-model"
    provider: mock
    upstream_model: "fallback-upstream"
    display_name: "Fallback"
  - id: other
    match: "other-model"
    provider: mock
    upstream_model: "other-upstream"
  - id: xkey
    match: "xkey-model"
    provider: mock2
    upstream_model: "xkey-upstream"
  - id: secret
    match: "secret-model"
    provider: mock
    upstream_model: "secret-upstream"
  - id: prefix-route
    match: "prefix/*"
    provider: mock
tokens:
  - id: pi
    token: "client-token"
    allowed_routes: ["main", "fallback", "other", "xkey", "prefix-route"]
  - id: limited
    token: "limited-token"
    allowed_routes: ["other"]
  - id: disabled
    token: "disabled-token"
    enabled: false
"#
    )
}

async fn post_json(
    base: &str,
    path: &str,
    token: Option<&str>,
    extra_headers: &[(&str, &str)],
    body: &Value,
) -> (StatusCode, HeaderMap, Bytes) {
    let client = reqwest::Client::new();
    let mut request = client.post(format!("{base}{path}")).json(body);
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    for (name, value) in extra_headers {
        request = request.header(*name, *value);
    }
    let response = request.send().await.unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response.bytes().await.unwrap();
    (status, headers, bytes)
}

async fn get_json(base: &str, path: &str, token: Option<&str>) -> (StatusCode, HeaderMap, Value) {
    let client = reqwest::Client::new();
    let mut request = client.get(format!("{base}{path}"));
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let response = request.send().await.unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response.bytes().await.unwrap();
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, headers, value)
}

#[tokio::test]
async fn rewrites_model_and_preserves_unknown_and_multimodal_fields() {
    let upstream_body = json!({
        "id": "chatcmpl-1",
        "object": "chat.completion",
        "usage": {"prompt_tokens": 10, "completion_tokens": 4}
    });
    let upstream_bytes = serde_json::to_vec(&upstream_body).unwrap();
    let expected = upstream_bytes.clone();
    let (mock_base, capture) =
        spawn_mock(move |_| raw_response(200, "application/json", upstream_bytes.clone())).await;
    let yaml = base_yaml(
        &format!("{mock_base}/v1"),
        &format!("{mock_base}/v1"),
        1_048_576,
    );
    let app = spawn_app(&yaml).await;

    let request_body = json!({
        "model": "litellm/go/model-a",
        "stream": false,
        "temperature": 0.2,
        "unknown_top": {"nested": [1, 2, 3], "flag": true},
        "messages": [{
            "role": "user",
            "content": [
                {"type": "text", "text": "describe"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA", "detail": "high"}}
            ]
        }],
        "metadata": {"trace": "xyz"}
    });
    let (status, headers, bytes) = post_json(
        &app,
        "/v1/chat/completions",
        Some("client-token"),
        &[],
        &request_body,
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes.as_ref(), expected.as_slice());
    assert_eq!(
        headers.get("content-type").and_then(|v| v.to_str().ok()),
        Some("application/json")
    );

    let captured = capture.lock().unwrap().clone();
    assert_eq!(captured.len(), 1);
    let req = &captured[0];
    assert_eq!(req.path, "/v1/chat/completions");
    assert_eq!(
        req.header("content-type").as_deref(),
        Some("application/json")
    );
    let upstream_json = req.json();
    assert_eq!(upstream_json["model"], "upstream-model-a");
    assert_eq!(upstream_json["unknown_top"], request_body["unknown_top"]);
    assert_eq!(upstream_json["messages"], request_body["messages"]);
    assert_eq!(upstream_json["metadata"], request_body["metadata"]);
    assert_eq!(upstream_json["temperature"], request_body["temperature"]);
    assert_eq!(upstream_json["stream"], false);
    assert_eq!(
        req.header("content-length"),
        Some(req.body.len().to_string())
    );
}

#[tokio::test]
async fn injects_provider_auth_headers_and_drops_forbidden_client_headers() {
    let (mock_base, capture) = spawn_mock(|_| {
        json_response(
            200,
            json!({"id": "x", "usage": {"prompt_tokens": 1, "completion_tokens": 2}}),
        )
    })
    .await;
    let yaml = base_yaml(
        &format!("{mock_base}/v1"),
        &format!("{mock_base}/v1"),
        1_048_576,
    );
    let app = spawn_app(&yaml).await;

    let body = json!({"model": "go/model-a", "messages": []});
    let extra = [
        ("x-api-key", "client-side-key"),
        ("cookie", "session=secret"),
        ("user-agent", "client-agent/9.9"),
        ("anthropic-version", "2023-06-01"),
        ("anthropic-beta", "tools-2024"),
        ("openai-beta", "assistants=v2"),
        ("accept", "application/json"),
        ("x-forwarded-for", "1.2.3.4"),
    ];
    let (status, _, _) = post_json(
        &app,
        "/v1/chat/completions",
        Some("client-token"),
        &extra,
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Second request: session id stable, request id unique.
    let (status, _, _) = post_json(
        &app,
        "/v1/chat/completions",
        Some("client-token"),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // x_api_key provider auth.
    let xkey_body = json!({"model": "xkey-model", "messages": []});
    let (status, _, _) = post_json(
        &app,
        "/v1/chat/completions",
        Some("client-token"),
        &[],
        &xkey_body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let captured = capture.lock().unwrap().clone();
    assert_eq!(captured.len(), 3);

    let first = &captured[0];
    assert_eq!(
        first.header("authorization").as_deref(),
        Some("Bearer provider-secret")
    );
    assert_eq!(first.header("x-api-key"), None);
    assert_eq!(first.header("cookie"), None);
    assert_eq!(first.header("x-forwarded-for"), None);
    assert_eq!(
        first.header("user-agent").as_deref(),
        Some("opencode/2.5.1")
    );
    assert_eq!(
        first.header("x-opencode-session").as_deref(),
        Some(opencode_session_id("pi").as_str())
    );
    assert_eq!(first.header("x-token-id").as_deref(), Some("pi"));
    let rid1 = first.header("x-request-id").expect("request id");
    assert_eq!(rid1.len(), 32);
    assert!(rid1.chars().all(|c| c.is_ascii_hexdigit()));
    assert_eq!(
        first.header("anthropic-version").as_deref(),
        Some("2023-06-01")
    );
    assert_eq!(
        first.header("anthropic-beta").as_deref(),
        Some("tools-2024")
    );
    assert_eq!(
        first.header("openai-beta").as_deref(),
        Some("assistants=v2")
    );
    assert_eq!(first.header("accept").as_deref(), Some("application/json"));
    assert_eq!(
        first.header("content-type").as_deref(),
        Some("application/json")
    );
    assert_eq!(
        first.header("content-length"),
        Some(first.body.len().to_string())
    );

    let second = &captured[1];
    assert_eq!(
        second.header("x-opencode-session"),
        first.header("x-opencode-session")
    );
    let rid2 = second.header("x-request-id").expect("request id");
    assert_ne!(rid1, rid2);

    let third = &captured[2];
    assert_eq!(third.header("authorization"), None);
    assert_eq!(third.header("x-api-key").as_deref(), Some("second-secret"));
    assert_eq!(
        third.header("user-agent").as_deref(),
        Some("second-agent/1.0")
    );
}

#[tokio::test]
async fn sse_passthrough_is_byte_for_byte_with_safe_headers() {
    let sse = concat!(
        ": keep-alive\n\n",
        "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hel\"}}]}\n\n",
        "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"lo\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":3,\"prompt_tokens_details\":{\"cached_tokens\":2}}}\n\n",
        "data: [DONE]\n\n",
    )
    .to_string();
    let upstream_bytes = Bytes::from(sse.clone());
    let (mock_base, capture) = spawn_mock(move |_| {
        let chunks: Vec<Result<Bytes, std::io::Error>> = upstream_bytes
            .chunks(23)
            .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
            .collect();
        let mut response = Response::new(Body::from_stream(futures_util::stream::iter(chunks)));
        *response.status_mut() = StatusCode::OK;
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream"),
        );
        response
            .headers_mut()
            .insert("x-request-id", HeaderValue::from_static("up-req-1"));
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        response
            .headers_mut()
            .insert("x-internal", HeaderValue::from_static("secret"));
        response
    })
    .await;
    let yaml = base_yaml(
        &format!("{mock_base}/v1"),
        &format!("{mock_base}/v1"),
        1_048_576,
    );
    let app = spawn_app(&yaml).await;

    let body = json!({"model": "go/model-a", "stream": true, "messages": []});
    let (status, headers, bytes) = post_json(
        &app,
        "/v1/chat/completions",
        Some("client-token"),
        &[],
        &body,
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes.as_ref(), sse.as_bytes());
    assert_eq!(
        headers.get("content-type").and_then(|v| v.to_str().ok()),
        Some("text/event-stream")
    );
    assert_eq!(
        headers.get("x-request-id").and_then(|v| v.to_str().ok()),
        Some("up-req-1")
    );
    assert_eq!(
        headers.get("cache-control").and_then(|v| v.to_str().ok()),
        Some("no-cache")
    );
    assert!(headers.get("content-length").is_none());
    assert!(headers.get("x-internal").is_none());
    assert_eq!(capture.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn auth_failures_return_401_and_are_not_proxied() {
    let (mock_base, capture) = spawn_mock(|_| json_response(200, json!({"ok": true}))).await;
    let yaml = base_yaml(
        &format!("{mock_base}/v1"),
        &format!("{mock_base}/v1"),
        1_048_576,
    );
    let app = spawn_app(&yaml).await;
    let body = json!({"model": "go/model-a", "messages": []});

    for token in [None, Some("wrong-token"), Some("disabled-token")] {
        let (status, _, bytes) = post_json(&app, "/v1/chat/completions", token, &[], &body).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(value["error"]["message"].is_string());
        assert!(value["error"]["code"].is_string());
    }
    assert!(capture.lock().unwrap().is_empty());

    let (status, _, _) = get_json(&app, "/v1/models", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn route_not_allowed_returns_403_and_is_not_proxied() {
    let (mock_base, capture) = spawn_mock(|_| json_response(200, json!({"ok": true}))).await;
    let yaml = base_yaml(
        &format!("{mock_base}/v1"),
        &format!("{mock_base}/v1"),
        1_048_576,
    );
    let app = spawn_app(&yaml).await;

    let body = json!({"model": "go/model-a", "messages": []});
    let (status, _, bytes) = post_json(
        &app,
        "/v1/chat/completions",
        Some("limited-token"),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["error"]["code"], "route_not_allowed");
    assert!(capture.lock().unwrap().is_empty());

    let allowed = json!({"model": "other-model", "messages": []});
    let (status, _, _) = post_json(
        &app,
        "/v1/chat/completions",
        Some("limited-token"),
        &[],
        &allowed,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(capture.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn fallback_on_503_before_bytes_sent() {
    let (mock_base, capture) = spawn_mock(|cap| {
        let model = cap.json()["model"].as_str().unwrap_or("").to_string();
        if model == "upstream-model-a" {
            json_response(
                503,
                json!({"error": {"message": "overloaded", "type": "server_error"}}),
            )
        } else {
            json_response(
                200,
                json!({
                    "id": "from-fallback",
                    "choices": [],
                    "usage": {"prompt_tokens": 5, "completion_tokens": 2}
                }),
            )
        }
    })
    .await;
    let yaml = base_yaml(
        &format!("{mock_base}/v1"),
        &format!("{mock_base}/v1"),
        1_048_576,
    );
    let app = spawn_app(&yaml).await;

    let body = json!({"model": "go/model-a", "messages": []});
    let (status, _, bytes) = post_json(
        &app,
        "/v1/chat/completions",
        Some("client-token"),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["id"], "from-fallback");

    let captured = capture.lock().unwrap().clone();
    assert_eq!(captured.len(), 2);
    assert_eq!(captured[0].json()["model"], "upstream-model-a");
    assert_eq!(captured[1].json()["model"], "fallback-upstream");
    assert_eq!(
        captured[1].header("authorization").as_deref(),
        Some("Bearer provider-secret")
    );
}

#[tokio::test]
async fn no_fallback_on_400_and_propagates_safe_headers() {
    let error_body = json!({"error": {"message": "bad request", "type": "invalid_request_error"}});
    let error_bytes = serde_json::to_vec(&error_body).unwrap();
    let expected = error_bytes.clone();
    let (mock_base, capture) = spawn_mock(move |_| {
        let mut response = raw_response(400, "application/json", error_bytes.clone());
        response
            .headers_mut()
            .insert("x-request-id", HeaderValue::from_static("up-400"));
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("7"));
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        response
            .headers_mut()
            .insert("x-internal", HeaderValue::from_static("hidden"));
        response
    })
    .await;
    let yaml = base_yaml(
        &format!("{mock_base}/v1"),
        &format!("{mock_base}/v1"),
        1_048_576,
    );
    let app = spawn_app(&yaml).await;

    let body = json!({"model": "go/model-a", "messages": []});
    let (status, headers, bytes) = post_json(
        &app,
        "/v1/chat/completions",
        Some("client-token"),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(bytes.as_ref(), expected.as_slice());
    assert_eq!(
        headers.get("x-request-id").and_then(|v| v.to_str().ok()),
        Some("up-400")
    );
    assert_eq!(
        headers.get("retry-after").and_then(|v| v.to_str().ok()),
        Some("7")
    );
    assert_eq!(
        headers.get("cache-control").and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    assert!(headers.get("x-internal").is_none());
    assert_eq!(capture.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn no_fallback_after_stream_started() {
    let first_chunk = Bytes::from_static(
        b"data: {\"id\":\"c1\",\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n",
    );
    let first_chunk_for_mock = first_chunk.clone();
    let (mock_base, capture) = spawn_mock(move |cap| {
        let model = cap.json()["model"].as_str().unwrap_or("").to_string();
        if model == "upstream-model-a" {
            let chunk = first_chunk_for_mock.clone();
            let broken_stream = futures_util::stream::unfold(0u8, move |state| {
                let chunk = chunk.clone();
                async move {
                    match state {
                        0 => Some((Ok::<Bytes, std::io::Error>(chunk), 1)),
                        1 => {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            Some((Err(std::io::Error::other("upstream connection aborted")), 2))
                        }
                        _ => None,
                    }
                }
            });
            let mut response = Response::new(Body::from_stream(broken_stream));
            *response.status_mut() = StatusCode::OK;
            response.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/event-stream"),
            );
            response
        } else {
            json_response(200, json!({"id": "should-not-be-called"}))
        }
    })
    .await;
    let yaml = base_yaml(
        &format!("{mock_base}/v1"),
        &format!("{mock_base}/v1"),
        1_048_576,
    );
    let app = spawn_app(&yaml).await;

    let body = json!({"model": "go/model-a", "stream": true, "messages": []});
    let (status, _, bytes) = post_json(
        &app,
        "/v1/chat/completions",
        Some("client-token"),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes.as_ref(), first_chunk.as_ref());
    let captured = capture.lock().unwrap().clone();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0].json()["model"], "upstream-model-a");
}

#[tokio::test]
async fn disallowed_fallback_is_skipped() {
    let (mock_base, capture) =
        spawn_mock(|_| json_response(503, json!({"error": {"message": "overloaded"}}))).await;
    let yaml = base_yaml(
        &format!("{mock_base}/v1"),
        &format!("{mock_base}/v1"),
        1_048_576,
    )
    .replace(
        "allowed_routes: [\"main\", \"fallback\", \"other\", \"xkey\", \"prefix-route\"]",
        "allowed_routes: [\"main\", \"other\", \"xkey\", \"prefix-route\"]",
    );
    let app = spawn_app(&yaml).await;

    let body = json!({"model": "go/model-a", "messages": []});
    let (status, _, _) = post_json(
        &app,
        "/v1/chat/completions",
        Some("client-token"),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(capture.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn connect_error_falls_back_and_all_failed_returns_502() {
    // Reserve a port then drop the listener so connections are refused.
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed_addr = closed.local_addr().unwrap();
    drop(closed);
    let closed_base = format!("http://{closed_addr}/v1");

    let (mock_base, capture) = spawn_mock(|_| {
        json_response(
            200,
            json!({"id": "fallback-ok", "usage": {"prompt_tokens": 1, "completion_tokens": 1}}),
        )
    })
    .await;

    let yaml = format!(
        r#"
version: 1
limits:
  connect_timeout_secs: 1
  provider_timeout_secs: 2
providers:
  - id: dead
    base_url: "{closed_base}"
    auth: none
  - id: live
    base_url: "{mock_base}/v1"
    api_key: "k"
    auth: bearer
routes:
  - id: primary
    match: "primary-model"
    provider: dead
    upstream_model: "dead-upstream"
    fallbacks: [backup]
  - id: backup
    match: "backup-model"
    provider: live
    upstream_model: "live-upstream"
  - id: alone
    match: "alone-model"
    provider: dead
    upstream_model: "dead-only"
tokens:
  - id: t
    token: "tok"
    allowed_routes: ["*"]
"#
    );
    let app = spawn_app(&yaml).await;

    let body = json!({"model": "primary-model", "messages": []});
    let (status, _, bytes) = post_json(&app, "/v1/chat/completions", Some("tok"), &[], &body).await;
    assert_eq!(status, StatusCode::OK);
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["id"], "fallback-ok");
    let captured = capture.lock().unwrap().clone();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0].json()["model"], "live-upstream");

    let alone_body = json!({"model": "alone-model", "messages": []});
    let (status, _, bytes) =
        post_json(&app, "/v1/chat/completions", Some("tok"), &[], &alone_body).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["error"]["code"], "upstream_unavailable");
}

#[tokio::test]
async fn models_and_model_info_are_filtered_by_token() {
    let (mock_base, _capture) = spawn_mock(|_| json_response(200, json!({}))).await;
    let yaml = base_yaml(
        &format!("{mock_base}/v1"),
        &format!("{mock_base}/v1"),
        1_048_576,
    );
    let app = spawn_app(&yaml).await;

    let (status, _, value) = get_json(&app, "/v1/models", Some("client-token")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["object"], "list");
    let ids: Vec<&str> = value["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids,
        vec!["go/model-a", "fallback-model", "other-model", "xkey-model"]
    );
    assert!(!ids.contains(&"secret-model"));
    assert!(!ids.iter().any(|id| id.starts_with("prefix/")));

    let model_a = value["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["id"] == "go/model-a")
        .unwrap();
    assert_eq!(model_a["object"], "model");
    assert_eq!(model_a["owned_by"], "mock");
    assert_eq!(model_a["display_name"], "Model A");
    assert_eq!(model_a["context_window"], 128000);
    assert_eq!(model_a["max_output_tokens"], 4096);
    assert_eq!(model_a["input_modalities"], json!(["text", "image"]));
    assert_eq!(model_a["costs"]["input"], 1.0);
    assert_eq!(model_a["costs"]["output"], 2.0);
    assert_eq!(model_a["costs"]["cache_read"], 0.5);

    let (status, _, value) = get_json(&app, "/v1/models", Some("limited-token")).await;
    assert_eq!(status, StatusCode::OK);
    let ids: Vec<&str> = value["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec!["other-model"]);

    let (status, _, info) = get_json(&app, "/v1/model/info", Some("client-token")).await;
    assert_eq!(status, StatusCode::OK);
    let entry = info["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["model_name"] == "go/model-a")
        .unwrap();
    assert_eq!(entry["litellm_params"]["model"], "upstream-model-a");
    assert_eq!(entry["model_info"]["context_window"], 128000);
    assert_eq!(entry["model_info"]["max_tokens"], 4096);
    assert_eq!(entry["model_info"]["supports_vision"], true);
    assert_eq!(
        entry["model_info"]["input_modalities"],
        json!(["text", "image"])
    );
    assert_eq!(entry["model_info"]["costs"]["input"], 1.0);

    let (status, _, _) = get_json(&app, "/healthz", None).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn oversized_request_returns_413() {
    let (mock_base, capture) = spawn_mock(|_| json_response(200, json!({}))).await;
    let yaml = base_yaml(&format!("{mock_base}/v1"), &format!("{mock_base}/v1"), 256);
    let app = spawn_app(&yaml).await;

    let body = json!({
        "model": "go/model-a",
        "messages": [{"role": "user", "content": "x".repeat(1024)}]
    });
    let (status, _, bytes) = post_json(
        &app,
        "/v1/chat/completions",
        Some("client-token"),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["error"]["code"], "request_too_large");
    assert!(capture.lock().unwrap().is_empty());
}

#[tokio::test]
async fn anthropic_messages_and_responses_endpoints() {
    let sse = concat!(
        "event: message_start\n",
        "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":20,\"cache_read_input_tokens\":5}}}\n\n",
        "event: message_delta\n",
        "data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":30}}\n\n",
        "event: message_stop\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    )
    .to_string();
    let sse_for_mock = sse.clone();
    let (mock_base, capture) = spawn_mock(move |cap| {
        if cap.path.ends_with("/messages") {
            raw_response(200, "text/event-stream", sse_for_mock.clone())
        } else {
            json_response(
                200,
                json!({
                    "id": "resp-1",
                    "object": "response",
                    "usage": {"input_tokens": 4, "output_tokens": 5}
                }),
            )
        }
    })
    .await;

    let yaml = format!(
        r#"
version: 1
limits:
  provider_timeout_secs: 5
providers:
  - id: anth
    base_url: "{mock_base}/v1"
    api_key: "anthropic-secret"
    auth: x_api_key
    api: anthropic
  - id: oai
    base_url: "{mock_base}/v1"
    api_key: "openai-secret"
    auth: bearer
routes:
  - id: claude
    match: "claude-a"
    provider: anth
    upstream_model: "claude-upstream"
  - id: resp
    match: "resp-a"
    provider: oai
    upstream_model: "resp-upstream"
tokens:
  - id: t
    token: "tok"
    allowed_routes: ["claude", "resp"]
"#
    );
    let app = spawn_app(&yaml).await;

    let msg_body = json!({
        "model": "claude-a",
        "max_tokens": 10,
        "stream": true,
        "messages": [{"role": "user", "content": "hi"}]
    });
    // /v1/messages accepts x-api-key as client auth.
    let client = reqwest::Client::new();
    let response = client
        .post(format!("{app}/v1/messages"))
        .header("x-api-key", "tok")
        .header("anthropic-version", "2023-06-01")
        .json(&msg_body)
        .send()
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.bytes().await.unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes.as_ref(), sse.as_bytes());

    let captured = capture.lock().unwrap().clone();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0].path, "/v1/messages");
    assert_eq!(
        captured[0].header("x-api-key").as_deref(),
        Some("anthropic-secret")
    );
    assert_eq!(captured[0].header("authorization"), None);
    assert_eq!(captured[0].header("user-agent"), None);
    assert_eq!(
        captured[0].header("anthropic-version").as_deref(),
        Some("2023-06-01")
    );
    assert_eq!(captured[0].json()["model"], "claude-upstream");

    let resp_body = json!({"model": "resp-a", "input": "hello"});
    let (status, _, bytes) = post_json(&app, "/v1/responses", Some("tok"), &[], &resp_body).await;
    assert_eq!(status, StatusCode::OK);
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["id"], "resp-1");
    let captured = capture.lock().unwrap().clone();
    assert_eq!(captured.len(), 2);
    assert_eq!(captured[1].path, "/v1/responses");
    assert_eq!(
        captured[1].header("authorization").as_deref(),
        Some("Bearer openai-secret")
    );
    assert_eq!(captured[1].json()["model"], "resp-upstream");
}

#[tokio::test]
async fn oversized_non_stream_response_is_aborted_and_records_error() {
    let big = json!({
        "id": "big",
        "padding": "x".repeat(5000),
        "usage": {"prompt_tokens": 7, "completion_tokens": 3}
    });
    let (mock_base, _capture) = spawn_mock(move |_| json_response(200, big.clone())).await;
    let yaml = base_yaml(
        &format!("{mock_base}/v1"),
        &format!("{mock_base}/v1"),
        1_048_576,
    )
    .replace("max_response_bytes: 67108864", "max_response_bytes: 512");
    let app = spawn_app_full(&yaml).await;

    let body = json!({"model": "other-model", "messages": []});
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("client-token"),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        bytes.len() <= 512,
        "forwarded {} bytes beyond cap",
        bytes.len()
    );

    let rows = wait_for_usage_rows(&app.db_path, 1).await;
    assert_eq!(rows.len(), 1, "rows: {rows:?}");
    assert_eq!(rows[0].outcome, "error");
    assert_eq!(rows[0].error.as_deref(), Some("response_too_large"));
    assert_eq!(rows[0].status, Some(200));
    assert_eq!(rows[0].input_tokens, None);
    assert_eq!(rows[0].output_tokens, None);
    assert_eq!(rows[0].cost_usd, None);
}

#[tokio::test]
async fn never_ending_sse_response_is_cut_at_max_response_bytes() {
    let (mock_base, _capture) = spawn_mock(|_| {
        let chunk = Bytes::from_static(
            b"data: {\"id\":\"s\",\"choices\":[{\"delta\":{\"content\":\"streaming\"}}]}\n\n",
        );
        let stream = futures_util::stream::unfold(0u64, move |n| {
            let chunk = chunk.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(2)).await;
                Some((Ok::<Bytes, std::io::Error>(chunk), n + 1))
            }
        });
        let mut response = Response::new(Body::from_stream(stream));
        *response.status_mut() = StatusCode::OK;
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream"),
        );
        response
    })
    .await;
    let yaml = base_yaml(
        &format!("{mock_base}/v1"),
        &format!("{mock_base}/v1"),
        1_048_576,
    )
    .replace("max_response_bytes: 67108864", "max_response_bytes: 512");
    let app = spawn_app_full(&yaml).await;

    let body = json!({"model": "other-model", "stream": true, "messages": []});
    let (status, _, bytes) = tokio::time::timeout(
        Duration::from_secs(3),
        post_json(
            &app.base,
            "/v1/chat/completions",
            Some("client-token"),
            &[],
            &body,
        ),
    )
    .await
    .expect("proxy must stop an unbounded SSE stream at max_response_bytes");
    assert_eq!(status, StatusCode::OK);
    assert!(bytes.len() <= 512, "forwarded {} bytes", bytes.len());
    assert!(!bytes.is_empty());

    let rows = wait_for_usage_rows(&app.db_path, 1).await;
    assert_eq!(rows.len(), 1, "rows: {rows:?}");
    assert_eq!(rows[0].outcome, "error");
    assert_eq!(rows[0].error.as_deref(), Some("response_too_large"));
    assert_eq!(rows[0].stream, 1);
}

#[tokio::test]
async fn client_errors_are_redacted_and_store_fixed_categories() {
    let (mock_base, _capture) = spawn_mock(|_| {
        json_response(
            200,
            json!({"id": "ok", "usage": {"prompt_tokens": 2, "completion_tokens": 1}}),
        )
    })
    .await;
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed_addr = closed.local_addr().unwrap();
    drop(closed);
    let yaml = format!(
        r#"
version: 1
limits:
  connect_timeout_secs: 1
  provider_timeout_secs: 2
providers:
  - id: provider-secret-id
    base_url: "{mock_base}/v1"
    api_key: "provider-secret-key"
    auth: bearer
  - id: dead-secret-id
    base_url: "http://{closed_addr}/v1"
    auth: none
  - id: anth-secret-id
    base_url: "{mock_base}/v1"
    api_key: "anth-secret-key"
    auth: x_api_key
    api: anthropic
routes:
  - id: route-secret-id
    match: "secret-model"
    provider: provider-secret-id
    upstream_model: "secret-upstream"
  - id: route-alone-secret
    match: "alone-model"
    provider: dead-secret-id
    upstream_model: "alone-upstream"
  - id: route-anth-secret
    match: "anth-model"
    provider: anth-secret-id
    upstream_model: "anth-upstream"
tokens:
  - id: tok-secret-id
    token: "tok-secret-value"
    allowed_routes: ["route-secret-id"]
    rpm: 1
  - id: limited-secret-id
    token: "limited-secret-value"
    allowed_routes: ["route-alone-secret", "route-anth-secret"]
  - id: budget-secret-id
    token: "budget-secret-value"
    allowed_routes: ["route-secret-id"]
    monthly_token_budget: 0
"#
    );
    let app = spawn_app_full(&yaml).await;
    let host = mock_base
        .trim_start_matches("http://")
        .split('/')
        .next()
        .unwrap()
        .to_string();
    let forbidden = [
        "tok-secret-id",
        "tok-secret-value",
        "limited-secret-id",
        "limited-secret-value",
        "budget-secret-id",
        "budget-secret-value",
        "route-secret-id",
        "route-alone-secret",
        "route-anth-secret",
        "provider-secret-id",
        "dead-secret-id",
        "anth-secret-id",
        "provider-secret-key",
        "secret-upstream",
        "alone-upstream",
        "anth-upstream",
        host.as_str(),
        "127.0.0.1",
        "http://",
        "https://",
        "reqwest",
        "connection refused",
    ];

    // 403 route_not_allowed.
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("limited-secret-value"),
        &[],
        &json!({"model": "secret-model", "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_body_redacted(&bytes, &forbidden);

    // 404 unknown model.
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("limited-secret-value"),
        &[],
        &json!({"model": "unknown-model", "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_body_redacted(&bytes, &forbidden);

    // 400 unsupported endpoint (Anthropic provider on /v1/chat/completions).
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("limited-secret-value"),
        &[],
        &json!({"model": "anth-model", "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_body_redacted(&bytes, &forbidden);

    // 400 invalid JSON body.
    let client = reqwest::Client::new();
    let response = client
        .post(format!("{}/v1/chat/completions", app.base))
        .bearer_auth("limited-secret-value")
        .body("{not json")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_body_redacted(&response.bytes().await.unwrap(), &forbidden);

    // 502 when all upstream attempts fail.
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("limited-secret-value"),
        &[],
        &json!({"model": "alone-model", "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_body_redacted(&bytes, &forbidden);

    // 429 monthly budget.
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("budget-secret-value"),
        &[],
        &json!({"model": "secret-model", "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_body_redacted(&bytes, &forbidden);

    // 429 RPM limit: first request succeeds, second is limited.
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("tok-secret-value"),
        &[],
        &json!({"model": "secret-model", "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_body_redacted(&bytes, &forbidden);
    let (status, headers, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("tok-secret-value"),
        &[],
        &json!({"model": "secret-model", "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert!(headers.get("retry-after").is_some());
    assert_body_redacted(&bytes, &forbidden);

    let rows = wait_for_usage_rows(&app.db_path, 7).await;
    assert!(rows.len() >= 7, "rows: {rows:?}");
    let categories: Vec<&str> = rows.iter().filter_map(|row| row.error.as_deref()).collect();
    for expected in [
        "route_not_allowed",
        "model_not_found",
        "unsupported_endpoint",
        "upstream_unavailable",
        "budget_exceeded",
        "rate_limited",
    ] {
        assert!(
            categories.contains(&expected),
            "missing category {expected}: {categories:?}"
        );
    }
    assert!(rows.iter().any(|row| row.outcome == "rejected"));
    assert!(rows.iter().any(|row| row.outcome == "error"));
}

#[tokio::test]
async fn two_xx_error_envelopes_record_error_outcome_without_provider_text() {
    let (mock_base, _capture) = spawn_mock(|cap| {
        if cap.json()["stream"].as_bool().unwrap_or(false) {
            raw_response(
                200,
                "text/event-stream",
                "event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"sse-secret-detail\"}}\n\n",
            )
        } else {
            json_response(
                200,
                json!({"error": {"message": "json-secret-detail", "type": "server_error"}}),
            )
        }
    })
    .await;
    let yaml = base_yaml(
        &format!("{mock_base}/v1"),
        &format!("{mock_base}/v1"),
        1_048_576,
    );
    let app = spawn_app_full(&yaml).await;

    let (status, _, _) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("client-token"),
        &[],
        &json!({"model": "other-model", "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("client-token"),
        &[],
        &json!({"model": "other-model", "stream": true, "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let rows = wait_for_usage_rows(&app.db_path, 2).await;
    assert_eq!(rows.len(), 2, "rows: {rows:?}");
    for row in &rows {
        assert_eq!(row.outcome, "error", "row: {row:?}");
        assert_eq!(row.error.as_deref(), Some("upstream_error"));
        assert_eq!(row.status, Some(200));
        let error = row.error.clone().unwrap_or_default();
        assert!(!error.contains("secret-detail"), "error leaked: {error}");
    }
    assert_eq!(rows[0].stream, 0);
    assert_eq!(rows[1].stream, 1);
    assert_eq!(rows[0].input_tokens, None);
    assert_eq!(rows[1].input_tokens, None);
}

#[tokio::test]
async fn admission_reservation_honors_max_tokens_and_finalizes_row() {
    let (mock_base, capture) = spawn_mock(|_| {
        json_response(
            200,
            json!({
                "id": "admitted",
                "usage": {"prompt_tokens": 5, "completion_tokens": 5}
            }),
        )
    })
    .await;
    let yaml = format!(
        r#"
version: 1
limits:
  connect_timeout_secs: 2
  provider_timeout_secs: 5
providers:
  - id: mock
    base_url: "{mock_base}/v1"
    auth: none
routes:
  - id: main
    match: "go/model-a"
    provider: mock
    upstream_model: "upstream-model-a"
    max_output_tokens: 4096
    costs:
      input: 1.0
      output: 2.0
      cache_read: 0.0
tokens:
  - id: budget
    token: "budget-token"
    allowed_routes: ["main"]
    monthly_token_budget: 100
"#
    );
    let app = spawn_app_full(&yaml).await;

    // Explicit max_tokens keeps the reservation under the 100-token budget.
    let (status, _, _) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("budget-token"),
        &[],
        &json!({"model": "go/model-a", "max_tokens": 10, "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Without max_tokens the route default (4096) reservation exceeds budget.
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("budget-token"),
        &[],
        &json!({"model": "go/model-a", "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["error"]["code"], "budget_exceeded");
    assert_eq!(value["error"]["message"], "monthly budget exceeded");
    assert_eq!(capture.lock().unwrap().len(), 1);

    let rows = wait_for_usage_rows(&app.db_path, 2).await;
    assert_eq!(rows.len(), 2, "rows: {rows:?}");
    assert_eq!(rows[0].outcome, "ok");
    assert_eq!(rows[0].error, None);
    assert_eq!(rows[0].input_tokens, Some(5));
    assert_eq!(rows[0].output_tokens, Some(5));
    let cost = rows[0].cost_usd.expect("cost");
    assert!((cost - 0.000015).abs() < 1e-12, "cost={cost}");
    assert_eq!(rows[1].outcome, "rejected");
    assert_eq!(rows[1].error.as_deref(), Some("budget_exceeded"));
    assert_eq!(rows[1].status, Some(429));
}

#[tokio::test]
async fn fallback_cost_is_reserved_before_admission_concurrently() {
    let (mock_base, capture) = spawn_mock(|_| {
        json_response(
            200,
            json!({"id": "ok", "usage": {"prompt_tokens": 1, "completion_tokens": 1}}),
        )
    })
    .await;
    let yaml = format!(
        r#"
version: 1
limits:
  connect_timeout_secs: 2
  provider_timeout_secs: 5
providers:
  - id: mock
    base_url: "{mock_base}/v1"
    auth: none
routes:
  - id: primary-free
    match: "free-model"
    provider: mock
    upstream_model: "primary-upstream"
    fallbacks: [fallback-expensive]
    max_output_tokens: 128
  - id: fallback-expensive
    match: "expensive-model"
    provider: mock
    upstream_model: "expensive-upstream"
    max_output_tokens: 4096
    costs:
      input: 1000.0
      output: 1000.0
      cache_read: 0.0
tokens:
  - id: usd
    token: "usd-token"
    allowed_routes: ["primary-free", "fallback-expensive"]
    monthly_usd_budget: 1.0
  - id: tokens
    token: "tok-token"
    allowed_routes: ["primary-free", "fallback-expensive"]
    monthly_token_budget: 1000
"#
    );
    let app = spawn_app_full(&yaml).await;
    let body = json!({"model": "free-model", "messages": []});

    // Concurrent requests: expensive fallback reservation (~4.1 USD) exceeds
    // the 1 USD budget even though the primary route has no configured costs.
    let mut handles = Vec::new();
    for _ in 0..8 {
        let base = app.base.clone();
        let body = body.clone();
        handles.push(tokio::spawn(async move {
            post_json(&base, "/v1/chat/completions", Some("usd-token"), &[], &body).await
        }));
    }
    for handle in handles {
        let (status, _, bytes) = handle.await.unwrap();
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["error"]["code"], "budget_exceeded");
        assert_eq!(value["error"]["message"], "monthly budget exceeded");
    }

    // Token reservation also uses the fallback route's larger max_output_tokens.
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("tok-token"),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["error"]["code"], "budget_exceeded");

    assert!(capture.lock().unwrap().is_empty());
    let rows = wait_for_usage_rows(&app.db_path, 9).await;
    assert!(rows.len() >= 9, "rows: {rows:?}");
    for row in &rows {
        assert_eq!(row.outcome, "rejected");
        assert_eq!(row.status, Some(429));
        assert_eq!(row.error.as_deref(), Some("budget_exceeded"));
    }
}

#[tokio::test]
async fn auth_precedes_body_buffering_and_size_check() {
    let (mock_base, capture) = spawn_mock(|_| json_response(200, json!({}))).await;
    let yaml = base_yaml(&format!("{mock_base}/v1"), &format!("{mock_base}/v1"), 256);
    let app = spawn_app_full(&yaml).await;
    let large_body = json!({
        "model": "go/model-a",
        "messages": [{"role": "user", "content": "x".repeat(2048)}]
    });

    for token in [None, Some("wrong-token")] {
        let (status, _, bytes) =
            post_json(&app.base, "/v1/chat/completions", token, &[], &large_body).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_body_redacted(&bytes, &["client-token", "limited-token", "main", "mock"]);
    }

    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("client-token"),
        &[],
        &large_body,
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_body_redacted(&bytes, &["client-token", "main", "mock"]);
    assert!(capture.lock().unwrap().is_empty());
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        read_usage_rows(&app.db_path).is_empty(),
        "401/413 must not record usage rows"
    );
}

#[tokio::test]
async fn large_valid_json_beyond_parser_cap_is_ok_with_unknown_usage() {
    let body_bytes = serde_json::to_vec(&json!({
        "id": "huge",
        "padding": "x".repeat(8_500_000),
        "usage": {"prompt_tokens": 1, "completion_tokens": 2}
    }))
    .unwrap();
    assert!(body_bytes.len() > llmgate::usage::MAX_JSON_BODY_BYTES);
    let expected_len = body_bytes.len();
    let upstream_bytes = Bytes::from(body_bytes);
    let (mock_base, _capture) =
        spawn_mock(move |_| raw_response(200, "application/json", upstream_bytes.clone())).await;
    let yaml = base_yaml(
        &format!("{mock_base}/v1"),
        &format!("{mock_base}/v1"),
        1_048_576,
    );
    let app = spawn_app_full(&yaml).await;

    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("client-token"),
        &[],
        &json!({"model": "other-model", "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes.len(), expected_len);

    let rows = wait_for_usage_rows(&app.db_path, 1).await;
    assert_eq!(rows.len(), 1, "rows: {rows:?}");
    assert_eq!(rows[0].outcome, "ok");
    assert_eq!(rows[0].error, None);
    assert_eq!(rows[0].status, Some(200));
    assert_eq!(rows[0].input_tokens, None);
    assert_eq!(rows[0].output_tokens, None);
    assert_eq!(rows[0].cost_usd, None);
}

#[tokio::test]
async fn cache_read_pricing_is_reserved_for_usd_budget() {
    let (mock_base, capture) = spawn_mock(|_| {
        json_response(
            200,
            json!({"id": "ok", "usage": {"prompt_tokens": 1, "completion_tokens": 1}}),
        )
    })
    .await;
    let yaml = format!(
        r#"
version: 1
limits:
  connect_timeout_secs: 2
  provider_timeout_secs: 5
providers:
  - id: mock
    base_url: "{mock_base}/v1"
    auth: none
routes:
  - id: cache-expensive
    match: "cache-model"
    provider: mock
    upstream_model: "upstream"
    max_output_tokens: 64
    costs:
      input: 0.1
      output: 0.1
      cache_read: 1000.0
tokens:
  - id: cacher
    token: "cache-token"
    allowed_routes: ["cache-expensive"]
    monthly_usd_budget: 0.5
"#
    );
    let app = spawn_app_full(&yaml).await;
    // ~4000 body bytes => input_est ~1000 tokens; cache rate 1000/1M reserves ~$1 > $0.5.
    let body = json!({
        "model": "cache-model",
        "messages": [{"role": "user", "content": "x".repeat(4000)}]
    });
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("cache-token"),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["error"]["code"], "budget_exceeded");
    assert!(capture.lock().unwrap().is_empty());
}

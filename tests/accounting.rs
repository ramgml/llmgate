//! Integration tests against the real router, SQLite database and mock upstreams.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::Response;
use bytes::Bytes;
use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use llmgate::config::Config;
use llmgate::db::{Db, NewUsage};
use llmgate::limits::LimitTracker;
use llmgate::server::build_router;
use llmgate::state::AppState;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

const TOKEN_PI: &str = "lgt_pi_0123456789abcdef";
const TOKEN_SECOND: &str = "lgt_second_0123456789abcd";
const TOKEN_LIMITED: &str = "lgt_limited_0123456789abc";
const TOKEN_DISABLED: &str = "lgt_disabled_0123456789ab";
const TOKEN_RPM: &str = "lgt_rpm_0123456789abcdef";
const TOKEN_RPM2: &str = "lgt_rpm2_0123456789abcde";
const TOKEN_BUDGET: &str = "lgt_budget_0123456789abc";
const TOKEN_USD_BUDGET: &str = "lgt_usdbudget_0123456789";
const TOKEN_RICH: &str = "lgt_rich_0123456789abcd";
const TOKEN_UNDER: &str = "lgt_under_0123456789abc";
const TOKEN_EXPIRED: &str = "lgt_expired_0123456789ab";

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

#[derive(Debug, Clone)]
struct UsageRow {
    id: i64,
    started_at: i64,
    finished_at: Option<i64>,
    token_id: String,
    route_id: Option<String>,
    requested_model: String,
    upstream_model: Option<String>,
    provider: Option<String>,
    endpoint: String,
    status: Option<i64>,
    stream: i64,
    outcome: String,
    input_tokens: Option<i64>,
    output_tokens: Option<i64>,
    cache_read_tokens: Option<i64>,
    cost_usd: Option<f64>,
    duration_ms: Option<i64>,
    error: Option<String>,
}

fn cleanup_db_files(path: &std::path::Path) {
    for suffix in ["", "-wal", "-shm"] {
        let mut p = path.as_os_str().to_os_string();
        p.push(suffix);
        let _ = std::fs::remove_file(std::path::PathBuf::from(p));
    }
}

impl Drop for TestApp {
    fn drop(&mut self) {
        cleanup_db_files(&self.db_path);
    }
}

struct TestApp {
    base: String,
    db: Db,
    db_path: PathBuf,
}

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
        "llmgate-accounting-test-{}-{nanos}-{n}.sqlite",
        std::process::id()
    ))
}

fn base_yaml(primary_base: &str, secondary_base: &str) -> String {
    format!(
        r#"
version: 1
listen: "127.0.0.1:0"
database: "/tmp/llmgate-test-unused.sqlite"
limits:
  max_request_bytes: 1048576
  max_response_secs: 30
  connect_timeout_secs: 2
  upstream_idle_timeout_secs: 5
  provider_timeout_secs: 5
  global_max_concurrent: 16
providers:
  - id: mock
    base_url: "{primary_base}/v1"
    api_key: "provider-secret"
    auth: bearer
    headers:
      x-opencode-session: "{{session_id}}"
      x-token-id: "{{token_id}}"
      x-request-id: "{{request_id}}"
      User-Agent: "opencode/2.5.1"
  - id: mock2
    base_url: "{secondary_base}/v1"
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
    token: "{TOKEN_PI}"
    allowed_routes: ["main", "fallback", "other", "xkey", "prefix-route"]
  - id: second
    token: "{TOKEN_SECOND}"
    allowed_routes: ["main", "other"]
  - id: limited
    token: "{TOKEN_LIMITED}"
    allowed_routes: ["other"]
  - id: disabled
    token: "{TOKEN_DISABLED}"
    enabled: false
    allowed_routes: ["main"]
  - id: rpm
    token: "{TOKEN_RPM}"
    allowed_routes: ["main"]
    rpm: 1
  - id: rpm2
    token: "{TOKEN_RPM2}"
    allowed_routes: ["main"]
    rpm: 1
  - id: budget
    token: "{TOKEN_BUDGET}"
    allowed_routes: ["main"]
    monthly_token_budget: 100
  - id: usdbudget
    token: "{TOKEN_USD_BUDGET}"
    allowed_routes: ["main"]
    monthly_usd_budget: 0.05
  - id: rich
    token: "{TOKEN_RICH}"
    allowed_routes: ["main"]
  - id: under
    token: "{TOKEN_UNDER}"
    allowed_routes: ["main"]
    monthly_token_budget: 10000
  - id: expired
    token: "{TOKEN_EXPIRED}"
    expires_at: 1
    allowed_routes: ["main"]
"#
    )
}

async fn spawn_app(yaml: &str) -> TestApp {
    let cfg = Config::parse_with_env(yaml, |_| None).expect("test config parses");
    let db_path = temp_db_path();
    let db = Db::open(&db_path).await.expect("db open");
    let limits = Arc::new(LimitTracker::new(&cfg.limits));
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(cfg.limits.connect_timeout_secs))
        .build()
        .unwrap();
    let state = AppState::new(cfg, db.clone(), limits, http);
    let router = build_router(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    TestApp {
        base: format!("http://{addr}"),
        db,
        db_path,
    }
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

fn read_rows(db_path: &Path) -> Vec<UsageRow> {
    let conn = rusqlite::Connection::open(db_path).expect("open raw sqlite");
    conn.busy_timeout(Duration::from_secs(2)).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT id, started_at, finished_at, token_id, route_id, requested_model,
                    upstream_model, provider, endpoint, status, stream, outcome,
                    input_tokens, output_tokens, cache_read_tokens, cost_usd,
                    duration_ms, error
             FROM usage ORDER BY id ASC",
        )
        .expect("prepare usage select");
    stmt.query_map([], |row| {
        Ok(UsageRow {
            id: row.get(0)?,
            started_at: row.get(1)?,
            finished_at: row.get(2)?,
            token_id: row.get(3)?,
            route_id: row.get(4)?,
            requested_model: row.get(5)?,
            upstream_model: row.get(6)?,
            provider: row.get(7)?,
            endpoint: row.get(8)?,
            status: row.get(9)?,
            stream: row.get(10)?,
            outcome: row.get(11)?,
            input_tokens: row.get(12)?,
            output_tokens: row.get(13)?,
            cache_read_tokens: row.get(14)?,
            cost_usd: row.get(15)?,
            duration_ms: row.get(16)?,
            error: row.get(17)?,
        })
    })
    .expect("query usage")
    .map(|row| row.expect("usage row"))
    .collect()
}

async fn wait_for_rows<F>(db_path: &Path, timeout: Duration, mut pred: F) -> Vec<UsageRow>
where
    F: FnMut(&[UsageRow]) -> bool,
{
    let start = Instant::now();
    loop {
        let rows = read_rows(db_path);
        if pred(&rows) {
            return rows;
        }
        if start.elapsed() >= timeout {
            return rows;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn approx_eq(a: Option<f64>, b: f64) -> bool {
    a.is_some_and(|value| (value - b).abs() < 1e-12)
}

fn seed_usage(
    token_id: &str,
    started_at_ms: i64,
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    cost_usd: Option<f64>,
) -> NewUsage {
    NewUsage {
        started_at_ms,
        finished_at_ms: Some(started_at_ms + 5),
        token_id: token_id.to_string(),
        route_id: Some("main".to_string()),
        requested_model: "seed-model".to_string(),
        upstream_model: Some("seed-upstream".to_string()),
        provider: Some("mock".to_string()),
        endpoint: "/v1/chat/completions".to_string(),
        status: Some(200),
        stream: false,
        outcome: "ok".to_string(),
        input_tokens,
        output_tokens,
        cache_read_tokens: None,
        cost_usd,
        duration_ms: Some(5),
        error: None,
    }
}

fn assert_session_id(value: &str) {
    assert!(
        value.starts_with("ses_"),
        "session id should start with ses_: {value}"
    );
    assert_eq!(value.len(), 36, "session id length");
    assert!(
        value[4..]
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
        "session id suffix must be lowercase hex: {value}"
    );
}

#[tokio::test]
async fn successful_requests_record_exactly_one_ok_usage_row() {
    let sse = concat!(
        "data: {\"id\":\"s1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n",
        "data: {\"id\":\"s1\",\"object\":\"chat.completion.chunk\",\"choices\":[],\"usage\":{\"prompt_tokens\":40,\"completion_tokens\":10,\"prompt_tokens_details\":{\"cached_tokens\":4}}}\n\n",
        "data: [DONE]\n\n",
    )
    .to_string();
    let sse_for_mock = sse.clone();
    let (mock_base, capture) = spawn_mock(move |cap| {
        if cap.json()["stream"].as_bool().unwrap_or(false) {
            raw_response(200, "text/event-stream", sse_for_mock.clone())
        } else {
            json_response(
                200,
                json!({
                    "id": "ns-1",
                    "object": "chat.completion",
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}}],
                    "usage": {
                        "prompt_tokens": 100,
                        "completion_tokens": 50,
                        "prompt_tokens_details": {"cached_tokens": 10}
                    }
                }),
            )
        }
    })
    .await;
    let app = spawn_app(&base_yaml(&mock_base, &mock_base)).await;

    let non_stream_body = json!({
        "model": "litellm/go/model-a",
        "stream": false,
        "messages": [{"role": "user", "content": "hi"}]
    });
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_PI),
        &[],
        &non_stream_body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["id"],
        "ns-1"
    );

    let rows = wait_for_rows(&app.db_path, Duration::from_secs(3), |rows| rows.len() == 1).await;
    assert_eq!(rows.len(), 1, "one row for non-streaming request: {rows:?}");
    let row = &rows[0];
    assert!(row.id >= 1);
    assert!(row.started_at > 0);
    assert!(row.finished_at.is_some_and(|f| f >= row.started_at));
    assert_eq!(row.token_id, "pi");
    assert_eq!(row.route_id.as_deref(), Some("main"));
    assert_eq!(row.requested_model, "litellm/go/model-a");
    assert_eq!(row.upstream_model.as_deref(), Some("upstream-model-a"));
    assert_eq!(row.provider.as_deref(), Some("mock"));
    assert_eq!(row.endpoint, "/v1/chat/completions");
    assert_eq!(row.status, Some(200));
    assert_eq!(row.stream, 0);
    assert_eq!(row.outcome, "ok");
    assert_eq!(row.input_tokens, Some(100));
    assert_eq!(row.output_tokens, Some(50));
    assert_eq!(row.cache_read_tokens, Some(10));
    // ((100 - 10) * 1.0 + 10 * 0.5 + 50 * 2.0) / 1e6
    assert!(
        approx_eq(row.cost_usd, 0.000195),
        "cost: {:?}",
        row.cost_usd
    );
    assert!(row.duration_ms.is_some_and(|d| d >= 0));
    assert_eq!(row.error, None);

    let stream_body = json!({
        "model": "go/model-a",
        "stream": true,
        "messages": [{"role": "user", "content": "hi"}]
    });
    let (status, headers, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_PI),
        &[],
        &stream_body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers.get("content-type").and_then(|v| v.to_str().ok()),
        Some("text/event-stream")
    );
    assert_eq!(bytes.as_ref(), sse.as_bytes());

    let rows = wait_for_rows(&app.db_path, Duration::from_secs(3), |rows| rows.len() == 2).await;
    assert_eq!(rows.len(), 2, "one row for streaming request too: {rows:?}");
    // Give a potential duplicate insert a chance to surface.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let rows = read_rows(&app.db_path);
    assert_eq!(rows.len(), 2, "no duplicate rows: {rows:?}");

    let row = &rows[1];
    assert_eq!(row.token_id, "pi");
    assert_eq!(row.route_id.as_deref(), Some("main"));
    assert_eq!(row.requested_model, "go/model-a");
    assert_eq!(row.upstream_model.as_deref(), Some("upstream-model-a"));
    assert_eq!(row.provider.as_deref(), Some("mock"));
    assert_eq!(row.endpoint, "/v1/chat/completions");
    assert_eq!(row.status, Some(200));
    assert_eq!(row.stream, 1);
    assert_eq!(row.outcome, "ok");
    assert_eq!(row.input_tokens, Some(40));
    assert_eq!(row.output_tokens, Some(10));
    assert_eq!(row.cache_read_tokens, Some(4));
    // ((40 - 4) * 1.0 + 4 * 0.5 + 10 * 2.0) / 1e6
    assert!(
        approx_eq(row.cost_usd, 0.000058),
        "cost: {:?}",
        row.cost_usd
    );
    assert_eq!(row.error, None);
    assert_eq!(capture.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn upstream_stream_error_records_incomplete_row() {
    let first_chunk = Bytes::from_static(
        b"data: {\"id\":\"err-1\",\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n",
    );
    let first_for_mock = first_chunk.clone();
    let (mock_base, capture) = spawn_mock(move |_| {
        let first = first_for_mock.clone();
        let stream = futures_util::stream::unfold(0u8, move |state| {
            let first = first.clone();
            async move {
                match state {
                    0 => Some((Ok::<Bytes, std::io::Error>(first), 1)),
                    1 => {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        Some((Err(std::io::Error::other("upstream reset")), 2))
                    }
                    _ => None,
                }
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
    let app = spawn_app(&base_yaml(&mock_base, &mock_base)).await;

    let body = json!({"model": "go/model-a", "stream": true, "messages": []});
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_PI),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes.as_ref(), first_chunk.as_ref());

    let rows = wait_for_rows(&app.db_path, Duration::from_secs(3), |rows| rows.len() == 1).await;
    assert_eq!(rows.len(), 1, "incomplete row: {rows:?}");
    let row = &rows[0];
    assert_eq!(row.outcome, "incomplete");
    assert_eq!(row.stream, 1);
    assert_eq!(row.status, Some(200));
    assert_eq!(row.input_tokens, None);
    assert_eq!(row.output_tokens, None);
    assert_eq!(row.cost_usd, None);
    assert_eq!(row.error.as_deref(), Some("stream_incomplete"));
    assert_eq!(capture.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn client_disconnect_records_incomplete_row() {
    let (mock_base, capture) = spawn_mock(|_| {
        let chunk = Bytes::from_static(
            b"data: {\"id\":\"d1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"x\"}}]}\n\n",
        );
        let stream = futures_util::stream::unfold(0u32, move |state| {
            let chunk = chunk.clone();
            async move {
                if state > 0 {
                    tokio::time::sleep(Duration::from_millis(40)).await;
                }
                Some((Ok::<Bytes, std::io::Error>(chunk), state + 1))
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
    let app = spawn_app(&base_yaml(&mock_base, &mock_base)).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{}/v1/chat/completions", app.base))
        .bearer_auth(TOKEN_PI)
        .json(&json!({"model": "go/model-a", "stream": true, "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.bytes_stream();
    let first = stream
        .next()
        .await
        .expect("first chunk")
        .expect("first chunk ok");
    assert!(!first.is_empty());
    drop(stream);

    let rows = wait_for_rows(&app.db_path, Duration::from_secs(5), |rows| {
        rows.len() == 1 && rows[0].outcome == "incomplete"
    })
    .await;
    assert_eq!(rows.len(), 1, "client disconnect row: {rows:?}");
    let row = &rows[0];
    assert_eq!(row.outcome, "incomplete");
    assert_eq!(row.stream, 1);
    assert_eq!(row.status, Some(200));
    assert_eq!(row.input_tokens, None);
    assert_eq!(row.output_tokens, None);
    assert_eq!(row.cost_usd, None);
    assert_eq!(
        row.error.as_deref(),
        Some("client_disconnect"),
        "unexpected disconnect error: {:?}",
        row.error
    );
    assert!(!capture.lock().unwrap().is_empty());
}

#[tokio::test]
async fn missing_usage_is_null_and_clean_sse_eof_is_incomplete() {
    let (mock_base, _capture) = spawn_mock(|cap| {
        if cap.json()["stream"].as_bool().unwrap_or(false) {
            raw_response(
                200,
                "text/event-stream",
                "data: {\"id\":\"eof-1\",\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
            )
        } else {
            json_response(200, json!({"id": "no-usage", "choices": []}))
        }
    })
    .await;
    let app = spawn_app(&base_yaml(&mock_base, &mock_base)).await;

    let (status, _, _) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_PI),
        &[],
        &json!({"model": "go/model-a", "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, _, _) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_PI),
        &[],
        &json!({"model": "go/model-a", "stream": true, "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let rows = wait_for_rows(&app.db_path, Duration::from_secs(3), |rows| rows.len() == 2).await;
    assert_eq!(rows.len(), 2, "rows: {rows:?}");
    assert_eq!(rows[0].stream, 0);
    assert_eq!(rows[0].outcome, "ok");
    assert_eq!(rows[0].input_tokens, None);
    assert_eq!(rows[0].output_tokens, None);
    assert_eq!(rows[0].cache_read_tokens, None);
    assert_eq!(rows[0].cost_usd, None);
    assert_eq!(rows[0].error, None);
    assert_eq!(rows[1].stream, 1);
    assert_eq!(rows[1].outcome, "incomplete");
    assert_eq!(rows[1].input_tokens, None);
    assert_eq!(rows[1].output_tokens, None);
    assert_eq!(rows[1].cost_usd, None);
    assert_eq!(rows[1].error.as_deref(), Some("stream_incomplete"));
}

#[tokio::test]
async fn rejected_requests_are_recorded_with_status() {
    let (mock_base, capture) = spawn_mock(|_| {
        json_response(
            200,
            json!({
                "id": "ok-1",
                "usage": {"prompt_tokens": 10, "completion_tokens": 5}
            }),
        )
    })
    .await;
    let app = spawn_app(&base_yaml(&mock_base, &mock_base)).await;

    // 403 route_not_allowed.
    let body = json!({"model": "go/model-a", "messages": []});
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_LIMITED),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["error"]["code"], "route_not_allowed");
    assert!(capture.lock().unwrap().is_empty());

    let rows = wait_for_rows(&app.db_path, Duration::from_secs(3), |rows| rows.len() == 1).await;
    assert_eq!(rows.len(), 1, "403 rejected row: {rows:?}");
    let row = &rows[0];
    assert_eq!(row.token_id, "limited");
    assert_eq!(row.outcome, "rejected");
    assert_eq!(row.status, Some(403));
    assert_eq!(row.route_id.as_deref(), Some("main"));
    assert_eq!(row.requested_model, "go/model-a");
    assert_eq!(row.upstream_model.as_deref(), Some("upstream-model-a"));
    assert_eq!(row.provider.as_deref(), Some("mock"));
    assert_eq!(row.endpoint, "/v1/chat/completions");
    assert_eq!(row.stream, 0);
    assert_eq!(row.input_tokens, None);
    assert_eq!(row.output_tokens, None);
    assert_eq!(row.cost_usd, None);
    assert_eq!(row.error.as_deref(), Some("route_not_allowed"));
    assert!(
        capture.lock().unwrap().is_empty(),
        "403 never reaches upstream"
    );

    // 429 rpm.
    let rpm_body = json!({"model": "go/model-a", "messages": []});
    let (status, _, _) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_RPM),
        &[],
        &rpm_body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let rows = wait_for_rows(&app.db_path, Duration::from_secs(3), |rows| rows.len() == 2).await;
    assert_eq!(rows.len(), 2, "seed ok row for rpm token: {rows:?}");
    assert_eq!(rows[1].outcome, "ok");
    assert_eq!(rows[1].token_id, "rpm");
    assert_eq!(capture.lock().unwrap().len(), 1);

    let (status, headers, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_RPM),
        &[],
        &rpm_body,
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    let retry_after: u64 = headers
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .expect("429 rpm retry-after header");
    assert!((1..=60).contains(&retry_after));
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["error"]["code"], "rate_limit_exceeded");
    assert_eq!(
        capture.lock().unwrap().len(),
        1,
        "rpm rejection must not reach upstream"
    );

    let rows = wait_for_rows(&app.db_path, Duration::from_secs(3), |rows| rows.len() == 3).await;
    assert_eq!(rows.len(), 3, "429 rejected row: {rows:?}");
    let row = &rows[2];
    assert_eq!(row.token_id, "rpm");
    assert_eq!(row.outcome, "rejected");
    assert_eq!(row.status, Some(429));
    assert_eq!(row.route_id.as_deref(), Some("main"));
    assert_eq!(row.requested_model, "go/model-a");
    assert_eq!(row.input_tokens, None);
    assert_eq!(row.output_tokens, None);
    assert_eq!(row.error.as_deref(), Some("rate_limited"));
}

#[tokio::test]
async fn monthly_budget_exceeded_returns_429_before_upstream_and_is_isolated() {
    let (mock_base, capture) = spawn_mock(|_| {
        json_response(
            200,
            json!({
                "id": "budget-ok",
                "usage": {"prompt_tokens": 10, "completion_tokens": 5}
            }),
        )
    })
    .await;
    let app = spawn_app(&base_yaml(&mock_base, &mock_base)).await;
    let now = chrono::Utc::now().timestamp_millis();

    app.db
        .insert_usage(seed_usage("budget", now, Some(60), Some(50), Some(0.01)))
        .await;
    app.db
        .insert_usage(seed_usage("usdbudget", now, Some(1), Some(1), Some(0.06)))
        .await;
    app.db
        .insert_usage(seed_usage("under", now, Some(20), Some(20), Some(0.01)))
        .await;
    let rows = wait_for_rows(&app.db_path, Duration::from_secs(3), |rows| rows.len() == 3).await;
    assert_eq!(rows.len(), 3, "seeded rows: {rows:?}");

    let body = json!({"model": "go/model-a", "messages": []});

    // Token budget exceeded (110 >= 100).
    let (status, headers, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_BUDGET),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    let retry_after: u64 = headers
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok())
        .expect("budget retry-after header");
    assert!(retry_after >= 1);
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["error"]["code"], "budget_exceeded");
    assert_eq!(
        value["error"]["message"].as_str().unwrap(),
        "monthly budget exceeded"
    );

    // USD budget exceeded (0.06 >= 0.05).
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_USD_BUDGET),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["error"]["code"], "budget_exceeded");
    assert_eq!(
        value["error"]["message"].as_str().unwrap(),
        "monthly budget exceeded"
    );
    assert!(
        capture.lock().unwrap().is_empty(),
        "budget rejection must happen before any upstream call"
    );

    let rows = wait_for_rows(&app.db_path, Duration::from_secs(3), |rows| rows.len() == 5).await;
    assert_eq!(rows.len(), 5, "two rejected budget rows: {rows:?}");
    for token in ["budget", "usdbudget"] {
        let token_rows: Vec<&UsageRow> = rows.iter().filter(|r| r.token_id == token).collect();
        assert_eq!(token_rows.len(), 2, "{token} rows: {token_rows:?}");
        let rejected = token_rows
            .iter()
            .find(|r| r.outcome == "rejected")
            .expect("rejected row");
        assert_eq!(rejected.status, Some(429));
        assert_eq!(rejected.route_id.as_deref(), Some("main"));
        assert_eq!(rejected.requested_model, "go/model-a");
        assert_eq!(rejected.input_tokens, None);
        assert_eq!(rejected.output_tokens, None);
        assert_eq!(rejected.cost_usd, None);
        assert!(
            rejected
                .error
                .as_deref()
                .is_some_and(|e| e.contains("budget"))
        );
    }
    assert!(capture.lock().unwrap().is_empty());

    // Another token on the same route is unaffected by exhausted budgets.
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_RICH),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["id"],
        "budget-ok"
    );
    // Under budget token also passes (40 + reservation < 10000).
    let (status, _, _) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_UNDER),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(capture.lock().unwrap().len(), 2);

    let rows = wait_for_rows(&app.db_path, Duration::from_secs(3), |rows| rows.len() == 7).await;
    assert_eq!(rows.len(), 7, "successful rows for other tokens: {rows:?}");
    assert_eq!(rows.iter().filter(|r| r.token_id == "rich").count(), 1);
    assert_eq!(
        rows.iter()
            .filter(|r| r.token_id == "under" && r.outcome == "ok")
            .count(),
        2
    );
}

#[tokio::test]
async fn auth_401_not_recorded_and_tokens_are_isolated() {
    let (mock_base, capture) = spawn_mock(|_| {
        json_response(
            200,
            json!({
                "id": "iso-ok",
                "usage": {"prompt_tokens": 3, "completion_tokens": 2}
            }),
        )
    })
    .await;
    let app = spawn_app(&base_yaml(&mock_base, &mock_base)).await;
    let body = json!({"model": "go/model-a", "messages": []});

    for token in [
        None,
        Some("wrong-token"),
        Some(TOKEN_DISABLED),
        Some(TOKEN_EXPIRED),
    ] {
        let (status, _, _) = post_json(&app.base, "/v1/chat/completions", token, &[], &body).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "token {token:?}");
    }
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(
        read_rows(&app.db_path).is_empty(),
        "401 responses must not be recorded"
    );
    assert!(capture.lock().unwrap().is_empty());

    // Token A (rpm 1) exhausts its own RPM; token B (also rpm 1) still works.
    let (status, _, _) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_RPM),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_RPM),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    let (status, _, _) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_RPM2),
        &[],
        &body,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "token A rpm exhaustion must not block token B"
    );
    assert_eq!(capture.lock().unwrap().len(), 2);

    // Token A allowlist limits routes; other tokens are unaffected.
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_LIMITED),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["error"]["code"],
        "route_not_allowed"
    );
    assert_eq!(capture.lock().unwrap().len(), 2);

    let other_body = json!({"model": "other-model", "messages": []});
    let (status, _, _) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_LIMITED),
        &[],
        &other_body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(capture.lock().unwrap().len(), 3);

    let rows = wait_for_rows(&app.db_path, Duration::from_secs(3), |rows| rows.len() == 5).await;
    assert_eq!(rows.len(), 5, "rows: {rows:?}");
    let outcomes: Vec<(&str, &str, Option<i64>)> = rows
        .iter()
        .map(|r| (r.token_id.as_str(), r.outcome.as_str(), r.status))
        .collect();
    assert_eq!(
        outcomes,
        vec![
            ("rpm", "ok", Some(200)),
            ("rpm", "rejected", Some(429)),
            ("rpm2", "ok", Some(200)),
            ("limited", "rejected", Some(403)),
            ("limited", "ok", Some(200)),
        ]
    );
    for row in rows.iter().filter(|r| r.outcome == "ok") {
        assert_eq!(row.input_tokens, Some(3), "row: {row:?}");
        assert_eq!(row.output_tokens, Some(2), "row: {row:?}");
    }
}

#[tokio::test]
async fn litellm_prefix_session_headers_and_user_agent_rewrite() {
    let (mock_base, capture) = spawn_mock(|_| {
        json_response(
            200,
            json!({
                "id": "hdr-ok",
                "usage": {"prompt_tokens": 1, "completion_tokens": 2}
            }),
        )
    })
    .await;
    let app = spawn_app(&base_yaml(&mock_base, &mock_base)).await;

    let body = json!({"model": "litellm/go/model-a", "messages": []});
    let extra = [
        ("user-agent", "client-agent/9.9"),
        ("x-opencode-session", "client-session"),
        ("x-litellm-proxy", "yes"),
    ];
    let (status, _, _) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_PI),
        &extra,
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_PI),
        &extra,
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_SECOND),
        &extra,
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let captured = capture.lock().unwrap().clone();
    assert_eq!(captured.len(), 3);
    for req in &captured {
        assert_eq!(req.path, "/v1/chat/completions");
        assert_eq!(
            req.json()["model"],
            "upstream-model-a",
            "litellm/ prefix must be stripped before upstream"
        );
        assert_eq!(
            req.header("user-agent").as_deref(),
            Some("opencode/2.5.1"),
            "provider User-Agent must override client UA"
        );
        assert_ne!(
            req.header("x-opencode-session").as_deref(),
            Some("client-session")
        );
        assert_ne!(req.header("x-litellm-proxy"), Some("yes".to_string()));
        assert_eq!(
            req.header("authorization").as_deref(),
            Some("Bearer provider-secret")
        );
        for (name, value) in req.headers.iter() {
            let name = name.as_str().to_ascii_lowercase();
            let value = value.to_str().unwrap_or("").to_ascii_lowercase();
            assert!(
                !name.contains("litellm") && !name.contains("llmgate"),
                "proxy-identifying header name leaked: {name}"
            );
            assert!(
                !value.contains("litellm") && !value.contains("llmgate"),
                "proxy-identifying header value leaked: {name}: {value}"
            );
        }
    }

    let session_pi1 = captured[0]
        .header("x-opencode-session")
        .expect("session id header");
    let session_pi2 = captured[1]
        .header("x-opencode-session")
        .expect("session id header");
    let session_second = captured[2]
        .header("x-opencode-session")
        .expect("session id header");
    assert_session_id(&session_pi1);
    assert_session_id(&session_second);
    assert_eq!(session_pi1, session_pi2, "session stable per token");
    assert_ne!(
        session_pi1, session_second,
        "session differs for another token"
    );
    let expected_pi = format!(
        "ses_{}",
        &llmgate::config::sha256_hex(b"llmgate-session:pi")[..32]
    );
    assert_eq!(session_pi1, expected_pi);
    assert_eq!(captured[0].header("x-token-id").as_deref(), Some("pi"));
    assert_eq!(captured[1].header("x-token-id").as_deref(), Some("pi"));
    assert_eq!(captured[2].header("x-token-id").as_deref(), Some("second"));
    let rid1 = captured[0].header("x-request-id").unwrap();
    let rid2 = captured[1].header("x-request-id").unwrap();
    assert_eq!(rid1.len(), 32);
    assert_ne!(rid1, rid2);

    let rows = wait_for_rows(&app.db_path, Duration::from_secs(3), |rows| rows.len() == 3).await;
    assert_eq!(rows.len(), 3);
    assert!(
        rows.iter()
            .all(|r| r.requested_model == "litellm/go/model-a"
                && r.upstream_model.as_deref() == Some("upstream-model-a")
                && r.outcome == "ok")
    );
}

#[tokio::test]
async fn anthropic_messages_accepts_x_api_key_forwards_version_and_records_usage() {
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
            if cap.json()["stream"].as_bool().unwrap_or(false) {
                raw_response(200, "text/event-stream", sse_for_mock.clone())
            } else {
                json_response(
                    200,
                    json!({
                        "id": "msg_1",
                        "type": "message",
                        "usage": {
                            "input_tokens": 11,
                            "output_tokens": 22,
                            "cache_read_input_tokens": 3
                        }
                    }),
                )
            }
        } else {
            json_response(404, json!({"error": {"message": "wrong endpoint"}}))
        }
    })
    .await;
    let token = "lgt_anth_0123456789abcdef";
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
    headers:
      User-Agent: "claude-cli/1.0"
routes:
  - id: claude
    match: "claude-a"
    provider: anth
    upstream_model: "claude-upstream"
    costs:
      input: 2.0
      output: 4.0
      cache_read: 1.0
tokens:
  - id: anth-token
    token: "{token}"
    allowed_routes: ["claude"]
"#
    );
    let app = spawn_app(&yaml).await;
    let client = reqwest::Client::new();

    let non_stream = json!({
        "model": "claude-a",
        "max_tokens": 10,
        "messages": [{"role": "user", "content": "hi"}]
    });
    let response = client
        .post(format!("{}/v1/messages", app.base))
        .header("x-api-key", token)
        .header("anthropic-version", "2023-06-01")
        .header("anthropic-beta", "tools-2024")
        .json(&non_stream)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let value: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    assert_eq!(value["id"], "msg_1");

    let stream_body = json!({
        "model": "claude-a",
        "max_tokens": 10,
        "stream": true,
        "messages": [{"role": "user", "content": "hi"}]
    });
    let response = client
        .post(format!("{}/v1/messages", app.base))
        .header("x-api-key", token)
        .header("anthropic-version", "2023-06-01")
        .header("anthropic-beta", "tools-2024")
        .json(&stream_body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.bytes().await.unwrap().as_ref(), sse.as_bytes());

    let captured = capture.lock().unwrap().clone();
    assert_eq!(captured.len(), 2);
    for req in &captured {
        assert_eq!(req.path, "/v1/messages");
        assert_eq!(req.json()["model"], "claude-upstream");
        assert_eq!(req.header("x-api-key").as_deref(), Some("anthropic-secret"));
        assert_eq!(req.header("authorization"), None);
        assert_eq!(
            req.header("anthropic-version").as_deref(),
            Some("2023-06-01")
        );
        assert_eq!(req.header("anthropic-beta").as_deref(), Some("tools-2024"));
        assert_eq!(req.header("user-agent").as_deref(), Some("claude-cli/1.0"));
    }

    let rows = wait_for_rows(&app.db_path, Duration::from_secs(3), |rows| rows.len() == 2).await;
    assert_eq!(rows.len(), 2, "anthropic usage rows: {rows:?}");
    for row in &rows {
        assert_eq!(row.token_id, "anth-token");
        assert_eq!(row.route_id.as_deref(), Some("claude"));
        assert_eq!(row.requested_model, "claude-a");
        assert_eq!(row.upstream_model.as_deref(), Some("claude-upstream"));
        assert_eq!(row.provider.as_deref(), Some("anth"));
        assert_eq!(row.endpoint, "/v1/messages");
        assert_eq!(row.status, Some(200));
        assert_eq!(row.outcome, "ok");
        assert_eq!(row.error, None);
    }
    let non_stream_row = rows.iter().find(|r| r.stream == 0).expect("json row");
    // Anthropic input_tokens is normalized inclusive of cache_read (11 + 3 = 14).
    assert_eq!(non_stream_row.input_tokens, Some(14));
    assert_eq!(non_stream_row.output_tokens, Some(22));
    assert_eq!(non_stream_row.cache_read_tokens, Some(3));
    // ((14 - 3) * 2.0 + 3 * 1.0 + 22 * 4.0) / 1e6
    assert!(approx_eq(non_stream_row.cost_usd, 0.000113));
    let stream_row = rows.iter().find(|r| r.stream == 1).expect("sse row");
    assert_eq!(stream_row.input_tokens, Some(25)); // 20 raw + 5 cache_read
    assert_eq!(stream_row.output_tokens, Some(30));
    assert_eq!(stream_row.cache_read_tokens, Some(5));
    // ((25 - 5) * 2.0 + 5 * 1.0 + 30 * 4.0) / 1e6
    assert!(approx_eq(stream_row.cost_usd, 0.000165));
}

#[tokio::test]
async fn sse_edge_cases_split_events_multiline_data_usage_and_done() {
    let sse = concat!(
        ": keep-alive\n\n",
        "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"привет\"}}]}\n\n",
        "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"choices\":[],\n",
        "data: \"usage\":{\"prompt_tokens\":33,\"completion_tokens\":7,\"prompt_tokens_details\":{\"cached_tokens\":2}}}\n\n",
        "data: [DONE]\n\n",
    )
    .to_string();

    let mut cuts = vec![
        sse.find("\n\n").unwrap() + 3,
        sse.find("привет").unwrap() + 1,
        sse.find("\"usage\"").unwrap() + 3,
        sse.find("[DONE]").unwrap() + 2,
    ]
    .into_iter()
    .filter(|pos| *pos > 0 && *pos < sse.len())
    .collect::<Vec<_>>();
    cuts.push(sse.len());
    cuts.sort_unstable();
    cuts.dedup();
    let raw = sse.as_bytes();
    let mut prev = 0;
    let mut chunks = Vec::new();
    for cut in cuts {
        if cut > prev {
            chunks.push(Bytes::copy_from_slice(&raw[prev..cut]));
            prev = cut;
        }
    }
    assert!(chunks.len() >= 4, "expected multiple mid-event chunks");
    let chunks_template = chunks.clone();

    let (mock_base, capture) = spawn_mock(move |_| {
        let chunks = chunks_template.clone();
        let stream = futures_util::stream::unfold((chunks, 0usize), |(chunks, idx)| async move {
            let chunk = chunks.get(idx)?.clone();
            tokio::time::sleep(Duration::from_millis(2)).await;
            Some((Ok::<Bytes, std::io::Error>(chunk), (chunks, idx + 1)))
        });
        let mut response = Response::new(Body::from_stream(stream));
        *response.status_mut() = StatusCode::OK;
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream"),
        );
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        response
    })
    .await;
    let app = spawn_app(&base_yaml(&mock_base, &mock_base)).await;

    let body = json!({"model": "go/model-a", "stream": true, "messages": []});
    let (status, headers, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some(TOKEN_PI),
        &[],
        &body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        bytes.as_ref(),
        sse.as_bytes(),
        "SSE bytes must pass through unchanged"
    );
    assert_eq!(
        headers.get("content-type").and_then(|v| v.to_str().ok()),
        Some("text/event-stream")
    );
    assert_eq!(
        headers.get("cache-control").and_then(|v| v.to_str().ok()),
        Some("no-cache")
    );
    assert_eq!(capture.lock().unwrap().len(), 1);

    let rows = wait_for_rows(&app.db_path, Duration::from_secs(3), |rows| rows.len() == 1).await;
    assert_eq!(rows.len(), 1, "SSE usage row: {rows:?}");
    let row = &rows[0];
    assert_eq!(row.outcome, "ok");
    assert_eq!(row.stream, 1);
    assert_eq!(row.status, Some(200));
    assert_eq!(row.token_id, "pi");
    assert_eq!(row.route_id.as_deref(), Some("main"));
    assert_eq!(row.input_tokens, Some(33));
    assert_eq!(row.output_tokens, Some(7));
    assert_eq!(row.cache_read_tokens, Some(2));
    // ((33 - 2) * 1.0 + 2 * 0.5 + 7 * 2.0) / 1e6
    assert!(
        approx_eq(row.cost_usd, 0.000046),
        "cost: {:?}",
        row.cost_usd
    );
    assert_eq!(row.error, None);
}

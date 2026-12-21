//! Adversarial integration tests for hardening fixes: atomic admission,
//! cancellation cleanup, bounded response/parser caps, redaction, reload
//! behavior and health checks.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::Response;
use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Notify;

use llmgate::config::Config;
use llmgate::db::Db;
use llmgate::limits::LimitTracker;
use llmgate::server::build_router;
use llmgate::state::AppState;
use llmgate::usage::{MAX_JSON_BODY_BYTES, MAX_SSE_LINE_BYTES, UsageParser};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug)]
struct Captured {
    body: Vec<u8>,
}

impl Captured {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("request body is JSON")
    }
}

type Capture = Arc<Mutex<Vec<Captured>>>;

#[derive(Debug, Clone)]
struct Row {
    id: i64,
    token_id: String,
    route_id: Option<String>,
    requested_model: String,
    upstream_model: Option<String>,
    provider: Option<String>,
    endpoint: String,
    status: Option<i64>,
    stream: i64,
    outcome: String,
    error: Option<String>,
    input_tokens: Option<i64>,
    output_tokens: Option<i64>,
    cache_read_tokens: Option<i64>,
    cost_usd: Option<f64>,
    duration_ms: Option<i64>,
    finished_at: Option<i64>,
    reserved_tokens: i64,
    reserved_usd: f64,
    finalized: i64,
}

fn cleanup_db_files(path: &std::path::Path) {
    for suffix in ["", "-wal", "-shm"] {
        let mut p = path.as_os_str().to_os_string();
        p.push(suffix);
        let _ = std::fs::remove_file(std::path::PathBuf::from(p));
    }
}

impl Drop for App {
    fn drop(&mut self) {
        cleanup_db_files(&self.db_path);
    }
}

struct App {
    base: String,
    db_path: PathBuf,
    state: AppState,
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

fn delayed_json_response(status: u16, value: Value, delay: Duration) -> Response {
    let bytes = Bytes::from(serde_json::to_vec(&value).unwrap());
    let stream = futures_util::stream::unfold(0u8, move |state| {
        let bytes = bytes.clone();
        async move {
            match state {
                0 => {
                    tokio::time::sleep(delay).await;
                    Some((Ok::<Bytes, std::io::Error>(bytes), 1))
                }
                _ => None,
            }
        }
    });
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = StatusCode::from_u16(status).unwrap();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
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
            let body = axum::body::to_bytes(req.into_body(), usize::MAX)
                .await
                .unwrap_or_default()
                .to_vec();
            let captured = Captured { body };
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

async fn spawn_async_mock<F>(handler: F) -> (String, Capture)
where
    F: Fn(Captured) -> BoxFuture<'static, Response> + Send + Sync + 'static,
{
    let capture: Capture = Arc::new(Mutex::new(Vec::new()));
    let cap = capture.clone();
    let handler = Arc::new(handler);
    let app = Router::new().fallback(move |req: Request| {
        let cap = cap.clone();
        let handler = handler.clone();
        async move {
            let body = axum::body::to_bytes(req.into_body(), usize::MAX)
                .await
                .unwrap_or_default()
                .to_vec();
            let captured = Captured { body };
            if let Ok(mut guard) = cap.lock() {
                guard.push(captured.clone());
            }
            handler(captured).await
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
        "llmgate-adversarial-test-{}-{nanos}-{n}.sqlite",
        std::process::id()
    ))
}

async fn spawn_app(yaml: &str) -> App {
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
    let http = llmgate::server::build_client(cfg.limits.connect_timeout_secs).unwrap();
    let state = AppState::new(cfg, db, limits, http);
    let router = build_router(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    App {
        base: format!("http://{addr}"),
        db_path,
        state,
    }
}

async fn post_json(
    base: &str,
    path: &str,
    token: Option<&str>,
    body: &Value,
) -> (StatusCode, HeaderMap, Bytes) {
    let client = reqwest::Client::new();
    let mut request = client.post(format!("{base}{path}")).json(body);
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let response = request.send().await.unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response.bytes().await.unwrap();
    (status, headers, bytes)
}

fn read_rows(db_path: &Path) -> Vec<Row> {
    let conn = rusqlite::Connection::open(db_path).expect("open raw sqlite");
    conn.busy_timeout(Duration::from_secs(2)).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT id, token_id, route_id, requested_model, upstream_model, provider,
                    endpoint, status, stream, outcome, error, input_tokens,
                    output_tokens, cache_read_tokens, cost_usd, duration_ms,
                    finished_at, reserved_tokens, reserved_usd, finalized
             FROM usage ORDER BY id ASC",
        )
        .expect("prepare usage select");
    stmt.query_map([], |row| {
        Ok(Row {
            id: row.get(0)?,
            token_id: row.get(1)?,
            route_id: row.get(2)?,
            requested_model: row.get(3)?,
            upstream_model: row.get(4)?,
            provider: row.get(5)?,
            endpoint: row.get(6)?,
            status: row.get(7)?,
            stream: row.get(8)?,
            outcome: row.get(9)?,
            error: row.get(10)?,
            input_tokens: row.get(11)?,
            output_tokens: row.get(12)?,
            cache_read_tokens: row.get(13)?,
            cost_usd: row.get(14)?,
            duration_ms: row.get(15)?,
            finished_at: row.get(16)?,
            reserved_tokens: row.get(17)?,
            reserved_usd: row.get(18)?,
            finalized: row.get(19)?,
        })
    })
    .expect("query usage")
    .map(|row| row.expect("usage row"))
    .collect()
}

async fn wait_rows<F>(db_path: &Path, timeout: Duration, mut pred: F) -> Vec<Row>
where
    F: FnMut(&[Row]) -> bool,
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
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn approx_eq(value: Option<f64>, expected: f64) -> bool {
    value.is_some_and(|v| (v - expected).abs() < 1e-12)
}

fn corrupt_db_files(db_path: &Path) {
    std::fs::write(db_path, b"not a sqlite database").expect("corrupt main db");
    for suffix in ["-wal", "-shm"] {
        let sidecar = PathBuf::from(format!("{}{}", db_path.display(), suffix));
        if sidecar.exists() {
            std::fs::write(&sidecar, b"corrupted sidecar").expect("corrupt sqlite sidecar");
        }
    }
}

#[tokio::test]
async fn concurrent_budget_admission_never_exceeds_budget_and_finalizes_all_rows() {
    let (mock_base, capture) = spawn_mock(|_| {
        delayed_json_response(
            200,
            json!({
                "id": "admitted",
                "usage": {"prompt_tokens": 10, "completion_tokens": 10}
            }),
            Duration::from_millis(300),
        )
    })
    .await;
    let budget = 100u64;
    let yaml = format!(
        r#"
version: 1
limits:
  max_request_bytes: 1048576
  max_response_bytes: 67108864
  max_response_secs: 30
  connect_timeout_secs: 2
  upstream_idle_timeout_secs: 5
  provider_timeout_secs: 5
  global_max_concurrent: 32
providers:
  - id: mock
    base_url: "{mock_base}/v1"
    auth: none
routes:
  - id: main
    match: "go/model-a"
    provider: mock
    upstream_model: "upstream-model-a"
    costs:
      input: 1.0
      output: 2.0
      cache_read: 0.0
tokens:
  - id: budget
    token: "budget-token-adversarial"
    allowed_routes: ["main"]
    monthly_token_budget: {budget}
"#
    );
    let app = spawn_app(&yaml).await;
    let body = json!({"model": "go/model-a", "max_tokens": 10, "messages": []});
    let raw_body =
        serde_json::to_vec(&json!({"model": "go/model-a", "max_tokens": 10, "messages": []}))
            .unwrap();
    let input_est = (raw_body.len() as u64 / 4).max(1);
    let reserve = input_est + 10;
    let expected_admitted = (budget / reserve) as usize;
    assert!(
        (2..8).contains(&expected_admitted),
        "test reserve setup should admit between 2 and 7 of 8 requests, got {expected_admitted} (reserve={reserve})"
    );

    let n = 8usize;
    let mut handles = Vec::new();
    for _ in 0..n {
        let base = app.base.clone();
        let body = body.clone();
        handles.push(tokio::spawn(async move {
            post_json(
                &base,
                "/v1/chat/completions",
                Some("budget-token-adversarial"),
                &body,
            )
            .await
        }));
    }

    // While upstream responses are delayed, observe reservations in progress.
    let start = Instant::now();
    let mut saw_active = false;
    while start.elapsed() < Duration::from_secs(2) {
        let rows = read_rows(&app.db_path);
        let active: Vec<&Row> = rows.iter().filter(|row| row.finalized == 0).collect();
        if active.len() == expected_admitted {
            let reserved_tokens: i64 = active.iter().map(|row| row.reserved_tokens).sum();
            assert_eq!(
                reserved_tokens,
                (expected_admitted as i64) * (reserve as i64),
                "active rows: {active:?}"
            );
            assert!(
                (reserved_tokens as u64) <= budget,
                "active reservations {reserved_tokens} exceed budget {budget}"
            );
            assert!(
                active.iter().all(|row| row.outcome == "in_progress"),
                "active rows: {active:?}"
            );
            let reserved_usd: f64 = active.iter().map(|row| row.reserved_usd).sum();
            assert!(
                reserved_usd > 0.0,
                "cost-bearing route should reserve USD, got {reserved_usd}"
            );
            saw_active = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        saw_active,
        "did not observe {expected_admitted} active in_progress rows; rows={:?}",
        read_rows(&app.db_path)
    );

    let mut ok_count = 0usize;
    let mut rejected_count = 0usize;
    for handle in handles {
        let (status, _, bytes) = handle.await.expect("parallel request task");
        if status == StatusCode::OK {
            ok_count += 1;
        } else if status == StatusCode::TOO_MANY_REQUESTS {
            rejected_count += 1;
            let value: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(value["error"]["code"], "budget_exceeded");
            assert_eq!(value["error"]["message"], "monthly budget exceeded");
        } else {
            panic!("unexpected status {status}: {bytes:?}");
        }
    }
    assert_eq!(ok_count, expected_admitted, "admitted request count");
    assert_eq!(
        rejected_count,
        n - expected_admitted,
        "rejected request count"
    );
    assert_eq!(
        capture.lock().unwrap().len(),
        expected_admitted,
        "rejected requests must not reach upstream"
    );

    let rows = wait_rows(&app.db_path, Duration::from_secs(5), |rows| {
        rows.len() == n && rows.iter().all(|row| row.finalized == 1)
    })
    .await;
    assert_eq!(rows.len(), n, "all requests must have one row: {rows:?}");
    assert!(
        rows.iter()
            .all(|row| row.finalized == 1 && row.outcome != "in_progress"),
        "stuck in_progress rows: {rows:?}"
    );
    let mut billed_tokens = 0i64;
    for row in &rows {
        assert!(row.id > 0);
        assert_eq!(row.token_id, "budget");
        assert_eq!(row.route_id.as_deref(), Some("main"));
        assert_eq!(row.requested_model, "go/model-a");
        assert_eq!(row.upstream_model.as_deref(), Some("upstream-model-a"));
        assert_eq!(row.provider.as_deref(), Some("mock"));
        assert_eq!(row.endpoint, "/v1/chat/completions");
        assert_eq!(row.stream, 0);
        assert_eq!(row.reserved_tokens, 0);
        assert_eq!(row.reserved_usd, 0.0);
        assert!(row.finished_at.is_some());
        assert!(row.duration_ms.is_some_and(|d| d >= 0));
        if row.outcome == "ok" {
            assert_eq!(row.status, Some(200));
            assert_eq!(row.input_tokens, Some(10));
            assert_eq!(row.output_tokens, Some(10));
            assert_eq!(row.cache_read_tokens, None);
            // (10 * 1.0 + 10 * 2.0) / 1e6
            assert!(approx_eq(row.cost_usd, 0.00003), "cost: {:?}", row.cost_usd);
            assert_eq!(row.error, None);
            billed_tokens += 10 + 10;
        } else {
            assert_eq!(row.outcome, "rejected");
            assert_eq!(row.status, Some(429));
            assert_eq!(row.error.as_deref(), Some("budget_exceeded"));
            assert_eq!(row.input_tokens, None);
            assert_eq!(row.output_tokens, None);
            assert_eq!(row.cost_usd, None);
        }
    }
    assert!(
        (billed_tokens as u64) <= budget,
        "actual billed tokens {billed_tokens} exceed budget {budget}"
    );
    assert_eq!(billed_tokens, (expected_admitted as i64) * 20);
}

#[tokio::test]
async fn client_disconnect_before_upstream_headers_finalizes_in_progress_row() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_for_mock = calls.clone();
    let (mock_base, _capture) = spawn_async_mock(move |_cap| {
        let calls = calls_for_mock.clone();
        Box::pin(async move {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
            json_response(
                200,
                json!({
                    "id": format!("call-{n}"),
                    "usage": {"prompt_tokens": 2, "completion_tokens": 2}
                }),
            )
        })
    })
    .await;
    let yaml = format!(
        r#"
version: 1
limits:
  max_request_bytes: 1048576
  max_response_secs: 30
  connect_timeout_secs: 2
  upstream_idle_timeout_secs: 5
  provider_timeout_secs: 10
  global_max_concurrent: 8
providers:
  - id: mock
    base_url: "{mock_base}/v1"
    auth: none
routes:
  - id: main
    match: "go/model-a"
    provider: mock
    upstream_model: "upstream-model-a"
tokens:
  - id: budget
    token: "cancel-budget-token"
    allowed_routes: ["main"]
    monthly_token_budget: 30
"#
    );
    let app = spawn_app(&yaml).await;
    let body = json!({"model": "go/model-a", "max_tokens": 10, "messages": []});
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    let fut = client
        .post(format!("{}/v1/chat/completions", app.base))
        .bearer_auth("cancel-budget-token")
        .json(&body)
        .send();
    let timed = tokio::time::timeout(Duration::from_millis(150), fut).await;
    assert!(
        timed.is_err(),
        "upstream headers should still be delayed while client disconnects"
    );
    drop(timed);

    let rows = wait_rows(&app.db_path, Duration::from_secs(2), |rows| {
        rows.len() == 1 && rows[0].finalized == 1
    })
    .await;
    assert_eq!(rows.len(), 1, "cancelled request row: {rows:?}");
    let row = &rows[0];
    assert_eq!(row.outcome, "incomplete");
    assert_eq!(row.error.as_deref(), Some("client_disconnect"));
    assert_eq!(row.status, None);
    assert_eq!(row.stream, 0);
    assert_eq!(row.token_id, "budget");
    assert_eq!(row.route_id.as_deref(), Some("main"));
    assert_eq!(row.provider.as_deref(), Some("mock"));
    assert_eq!(row.upstream_model.as_deref(), Some("upstream-model-a"));
    assert_eq!(row.input_tokens, None);
    assert_eq!(row.output_tokens, None);
    assert_eq!(row.cost_usd, None);
    assert_eq!(row.reserved_tokens, 0);
    assert_eq!(row.reserved_usd, 0.0);
    assert!(row.finished_at.is_some());
    assert!(row.duration_ms.is_some_and(|d| d >= 0));

    // Reservation was released, so a second request fits the 30-token budget.
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("cancel-budget-token"),
        &body,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "stuck reservation would exhaust the 30-token budget: {bytes:?}"
    );
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["id"], "call-1");

    let rows = wait_rows(&app.db_path, Duration::from_secs(3), |rows| {
        rows.len() == 2 && rows.iter().all(|row| row.finalized == 1)
    })
    .await;
    assert_eq!(rows.len(), 2, "rows: {rows:?}");
    let second = rows
        .iter()
        .find(|row| row.outcome == "ok")
        .expect("second request ok row");
    assert_eq!(second.status, Some(200));
    assert_eq!(second.input_tokens, Some(2));
    assert_eq!(second.output_tokens, Some(2));
    assert_eq!(second.reserved_tokens, 0);
    assert_eq!(second.error, None);
}

#[tokio::test]
async fn client_disconnect_during_blocked_admission_leaves_no_stuck_row() {
    let yaml = r#"
version: 1
limits:
  max_request_bytes: 1048576
  max_response_secs: 30
  connect_timeout_secs: 2
  upstream_idle_timeout_secs: 5
  provider_timeout_secs: 5
providers:
  - id: mock
    base_url: "http://127.0.0.1:1/v1"
    auth: none
routes:
  - id: main
    match: "go/model-a"
    provider: mock
    upstream_model: "upstream-model-a"
tokens:
  - id: t
    token: "lock-cancel-token"
    allowed_routes: ["main"]
"#;
    let app = spawn_app(yaml).await;

    // Hold a write transaction so the admission runs into the SQLite busy
    // handler and stays pending while the client disconnects.
    let lock = rusqlite::Connection::open(&app.db_path).expect("open lock connection");
    lock.execute_batch("BEGIN IMMEDIATE;")
        .expect("acquire write lock");

    let client = reqwest::Client::new();
    let fut = client
        .post(format!("{}/v1/chat/completions", app.base))
        .bearer_auth("lock-cancel-token")
        .json(&json!({"model": "go/model-a", "messages": []}))
        .send();
    let timed = tokio::time::timeout(Duration::from_millis(250), fut).await;
    assert!(
        timed.is_err(),
        "admission should be blocked by the write lock"
    );
    drop(timed);

    lock.execute_batch("COMMIT;").expect("release write lock");
    drop(lock);

    let rows = wait_rows(&app.db_path, Duration::from_secs(3), |rows| {
        rows.len() == 1 && rows.iter().all(|row| row.finalized == 1)
    })
    .await;
    assert!(
        rows.iter()
            .all(|row| row.finalized == 1 && row.outcome != "in_progress"),
        "admission cancelled before ack left a stuck row: {rows:?}"
    );
    assert_eq!(rows.len(), 1, "cancelled request row: {rows:?}");
    assert_eq!(rows[0].outcome, "incomplete");
    assert_eq!(rows[0].error.as_deref(), Some("client_disconnect"));
    assert_eq!(rows[0].reserved_tokens, 0);
    assert_eq!(rows[0].reserved_usd, 0.0);
}

#[tokio::test]
async fn client_disconnect_after_done_marker_records_ok() {
    let (mock_base, _capture) = spawn_mock(|_| {
        let full = Bytes::from_static(
            b"data: {\"id\":\"done-1\",\"choices\":[],\"usage\":{\"prompt_tokens\":6,\"completion_tokens\":3}}\n\ndata: [DONE]\n\n",
        );
        let stream = futures_util::stream::unfold(0u8, move |state| {
            let full = full.clone();
            async move {
                match state {
                    0 => Some((Ok::<Bytes, std::io::Error>(full), 1)),
                    1 => {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        None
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
    let yaml = format!(
        r#"
version: 1
limits:
  max_request_bytes: 1048576
  max_response_secs: 30
  connect_timeout_secs: 2
  upstream_idle_timeout_secs: 10
  provider_timeout_secs: 10
providers:
  - id: mock
    base_url: "{mock_base}/v1"
    auth: none
routes:
  - id: main
    match: "go/model-a"
    provider: mock
    upstream_model: "upstream-model-a"
    costs:
      input: 1.0
      output: 2.0
      cache_read: 0.5
tokens:
  - id: t
    token: "disconnect-done-token"
    allowed_routes: ["main"]
"#
    );
    let app = spawn_app(&yaml).await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    let response = client
        .post(format!("{}/v1/chat/completions", app.base))
        .bearer_auth("disconnect-done-token")
        .json(&json!({"model": "go/model-a", "stream": true, "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.bytes_stream();
    let first = stream
        .next()
        .await
        .expect("first SSE chunk")
        .expect("chunk ok");
    assert!(
        first.windows(6).any(|window| window == b"[DONE]"),
        "first chunk should contain [DONE]: {:?}",
        String::from_utf8_lossy(&first)
    );
    drop(stream);

    let rows = wait_rows(&app.db_path, Duration::from_secs(3), |rows| {
        rows.len() == 1 && rows[0].finalized == 1
    })
    .await;
    assert_eq!(rows.len(), 1, "rows: {rows:?}");
    let row = &rows[0];
    assert_eq!(row.outcome, "ok");
    assert_eq!(row.error, None);
    assert_eq!(row.status, Some(200));
    assert_eq!(row.stream, 1);
    assert_eq!(row.input_tokens, Some(6));
    assert_eq!(row.output_tokens, Some(3));
    assert_eq!(row.cache_read_tokens, None);
    // (6 * 1.0 + 3 * 2.0) / 1e6
    assert!(
        approx_eq(row.cost_usd, 0.000012),
        "cost: {:?}",
        row.cost_usd
    );
    assert_eq!(row.reserved_tokens, 0);
    assert_eq!(row.reserved_usd, 0.0);
}

#[tokio::test]
async fn healthz_returns_503_when_database_schema_is_unavailable() {
    let yaml = r#"
version: 1
providers:
  - id: mock
    base_url: "http://127.0.0.1:1/v1"
    auth: none
routes:
  - id: main
    match: "go/model-a"
    provider: mock
    upstream_model: "upstream-model-a"
tokens:
  - id: tok-secret-id
    token: "lgt_health_secret_value_0123456789"
    allowed_routes: ["main"]
"#;
    let app = spawn_app(yaml).await;
    let client = reqwest::Client::new();
    let response = client
        .get(format!("{}/healthz", app.base))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let value: Value = response.json().await.unwrap();
    assert_eq!(value["status"], "ok");

    corrupt_db_files(&app.db_path);
    let response = client
        .get(format!("{}/healthz", app.base))
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "healthz must report DB unavailability"
    );
    let bytes = response.bytes().await.unwrap();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["status"], "unavailable");
    let text = String::from_utf8_lossy(&bytes);
    assert!(!text.contains("tok-secret-id"));
    assert!(!text.contains("lgt_health_secret_value"));
    assert!(!text.contains("not a sqlite database"));
}

#[tokio::test]
async fn oversized_sse_line_passes_through_but_usage_stays_unknown_with_parse_error() {
    let mut sse = String::new();
    sse.push_str("data: {\"pad\":\"");
    sse.push_str(&"a".repeat(MAX_SSE_LINE_BYTES + 100));
    sse.push_str("\"}\n\n");
    sse.push_str(
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":9,\"completion_tokens\":4}}\n\n",
    );
    sse.push_str("data: [DONE]\n\n");
    let expected = Bytes::from(sse.clone());
    let sse_for_mock = expected.clone();
    let (mock_base, capture) =
        spawn_mock(move |_| raw_response(200, "text/event-stream", sse_for_mock.clone())).await;
    let yaml = format!(
        r#"
version: 1
limits:
  max_request_bytes: 1048576
  max_response_bytes: 4194304
  max_response_secs: 30
  connect_timeout_secs: 2
  upstream_idle_timeout_secs: 5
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
tokens:
  - id: t
    token: "sse-overflow-token"
    allowed_routes: ["main"]
"#
    );
    let app = spawn_app(&yaml).await;
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("sse-overflow-token"),
        &json!({"model": "go/model-a", "stream": true, "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        bytes, expected,
        "oversized SSE line must still pass through unchanged"
    );
    assert_eq!(capture.lock().unwrap().len(), 1);

    let rows = wait_rows(&app.db_path, Duration::from_secs(3), |rows| {
        rows.len() == 1 && rows[0].finalized == 1
    })
    .await;
    assert_eq!(rows.len(), 1, "rows: {rows:?}");
    let row = &rows[0];
    // Round-3 decision (docs/DESIGN.md): clean EOF after intentional parser-cap
    // overflow is recorded as ok with unknown usage (no error category).
    assert_eq!(row.outcome, "ok");
    assert_eq!(row.error, None);
    assert_eq!(row.input_tokens, None);
    assert_eq!(row.output_tokens, None);
    assert_eq!(row.status, Some(200));
    assert_eq!(row.stream, 1);
    assert_eq!(row.input_tokens, None);
    assert_eq!(row.output_tokens, None);
    assert_eq!(row.cost_usd, None);
    assert_eq!(row.reserved_tokens, 0);
}

#[test]
fn parser_memory_bounds_error_envelopes_and_anthropic_variants() {
    // Exactly at the SSE line bound is accepted; one byte over overflows and
    // subsequent valid events are ignored.
    let at_limit = vec![b'x'; MAX_SSE_LINE_BYTES - b"data: ".len()];
    let mut p = UsageParser::new();
    p.feed(b"data: ");
    p.feed(&at_limit);
    p.feed(b"\n\n");
    p.finish();
    assert!(!p.overflowed(), "line exactly at bound must parse");

    let over_limit = vec![b'x'; MAX_SSE_LINE_BYTES];
    let mut p = UsageParser::new();
    p.feed(b"data: ");
    p.feed(&over_limit);
    assert!(p.overflowed());
    p.feed(b"\ndata: [DONE]\n\n");
    p.finish();
    assert!(p.overflowed());
    assert!(!p.is_complete());
    assert!(!p.has_error());
    assert!(!p.parse_failed());
    assert_eq!(p.input_tokens(), None);
    assert_eq!(p.output_tokens(), None);
    assert_eq!(p.cache_read_tokens(), None);

    // Multi-line event data also counts toward the same bound.
    let mut p = UsageParser::new();
    p.feed(b"data: ");
    p.feed(&vec![b'a'; 600_000]);
    p.feed(b"\n");
    p.feed(b"data: ");
    p.feed(&vec![b'b'; 600_000]);
    p.feed(b"\n\n");
    assert!(p.overflowed(), "multi-line event over bound must overflow");

    // JSON body bound: beyond MAX_JSON_BODY_BYTES parsing stops and usage is unknown.
    let mut p = UsageParser::new();
    p.feed(b"{");
    let chunk = vec![b' '; 1024 * 1024];
    let mut fed = 1usize;
    while fed <= MAX_JSON_BODY_BYTES {
        p.feed(&chunk);
        fed += chunk.len();
    }
    assert!(p.overflowed(), "JSON body over bound must overflow");
    p.feed(br#"{"usage":{"prompt_tokens":99,"completion_tokens":99}}"#);
    p.finish();
    assert!(p.overflowed());
    assert!(!p.is_complete());
    assert!(!p.parse_failed());
    assert_eq!(p.input_tokens(), None);
    assert_eq!(p.output_tokens(), None);

    // 2xx JSON error envelopes of several shapes are errors, not complete.
    for body in [
        r#"{"error":{"message":"secret-json-detail"}}"#.as_bytes(),
        r#"{"type":"error","error":null}"#.as_bytes(),
        r#"{"error":"secret-string-error"}"#.as_bytes(),
    ] {
        let mut p = UsageParser::new();
        p.feed(body);
        p.finish();
        assert!(
            p.has_error(),
            "body should be error: {:?}",
            String::from_utf8_lossy(body)
        );
        assert_eq!(p.error_category(), Some("upstream_error"));
        assert!(!p.is_complete());
    }

    // SSE error envelopes: event: error, response.failed, and top-level error.
    let sse_errors = [
        "event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"secret\"}}\n\n",
        "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"error\":{\"message\":\"secret\"}}}\n\n",
        "data: {\"error\":{\"message\":\"secret\"}}\n\n",
    ];
    for sse in sse_errors {
        let mut p = UsageParser::new();
        for chunk in sse.as_bytes().chunks(5) {
            p.feed(chunk);
        }
        p.finish();
        assert!(p.has_error(), "SSE should be error: {sse}");
        assert_eq!(p.error_category(), Some("upstream_error"));
        assert!(!p.is_complete());
    }

    // Anthropic streaming: input_tokens is normalized inclusive of cache_read
    // and cache_creation (billed at input rate via subtraction of cache_read).
    let sse = concat!(
        "event: message_start\n",
        "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":20,\"cache_read_input_tokens\":5,\"cache_creation_input_tokens\":7,\"output_tokens\":1}}}\n\n",
        "event: content_block_delta\n",
        "data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\n",
        "event: message_delta\n",
        "data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":30,\"input_tokens\":25,\"cache_read_input_tokens\":8,\"cache_creation_input_tokens\":9}}\n\n",
        "event: message_stop\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let mut p = UsageParser::new();
    for chunk in sse.as_bytes().chunks(7) {
        p.feed(chunk);
    }
    p.finish();
    assert!(p.is_complete());
    assert!(!p.has_error());
    assert_eq!(p.error_category(), None);
    assert_eq!(p.input_tokens(), Some(42)); // 25 raw + 8 cache_read + 9 cache_creation
    assert_eq!(p.output_tokens(), Some(30));
    assert_eq!(p.cache_read_tokens(), Some(8));

    // message_delta without input/cache fields preserves message_start values.
    let sse_delta_only = concat!(
        "event: message_start\n",
        "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":20,\"cache_read_input_tokens\":5}}}\n\n",
        "event: message_delta\n",
        "data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":30}}\n\n",
        "event: message_stop\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let mut p = UsageParser::new();
    p.feed(sse_delta_only.as_bytes());
    p.finish();
    assert!(p.is_complete());
    assert_eq!(p.input_tokens(), Some(25)); // 20 raw + 5 cache_read
    assert_eq!(p.output_tokens(), Some(30));
    assert_eq!(p.cache_read_tokens(), Some(5));

    // Anthropic non-streaming JSON with cache_creation (billed as input) and cache_read.
    let mut p = UsageParser::new();
    p.feed(
        br#"{"type":"message","usage":{"input_tokens":11,"output_tokens":22,"cache_read_input_tokens":4,"cache_creation_input_tokens":6}}"#,
    );
    p.finish();
    assert!(p.is_complete());
    assert_eq!(p.input_tokens(), Some(21)); // 11 raw + 4 cache_read + 6 cache_creation
    assert_eq!(p.output_tokens(), Some(22));
    assert_eq!(p.cache_read_tokens(), Some(4));

    // Responses API terminal events.
    let mut p = UsageParser::new();
    p.feed(
        b"event: response.incomplete\ndata: {\"type\":\"response.incomplete\",\"response\":{\"usage\":{\"input_tokens\":4,\"output_tokens\":6}}}\n\n",
    );
    p.finish();
    assert!(p.is_incomplete());
    assert!(!p.is_complete());
    assert!(!p.has_error());
    assert_eq!(p.input_tokens(), Some(4));
    assert_eq!(p.output_tokens(), Some(6));

    let mut p = UsageParser::new();
    p.feed(
        b"event: response.failed\ndata: {\"type\":\"response.failed\",\"error\":{\"message\":\"secret\"}}\n\n",
    );
    p.finish();
    assert!(p.has_error());
    assert_eq!(p.error_category(), Some("upstream_error"));
    assert!(!p.is_complete());
}

#[tokio::test]
async fn response_cap_is_enforced_at_exact_boundary() {
    let body = json!({
        "id": "cap",
        "padding": "x".repeat(200),
        "usage": {"prompt_tokens": 5, "completion_tokens": 2}
    });
    let bytes = Bytes::from(serde_json::to_vec(&body).unwrap());
    let len = bytes.len();
    let bytes_for_mock = bytes.clone();
    let (mock_base, _capture) =
        spawn_mock(move |_| raw_response(200, "application/json", bytes_for_mock.clone())).await;
    let yaml_for = |cap: usize| {
        format!(
            r#"
version: 1
limits:
  max_request_bytes: 1048576
  max_response_bytes: {cap}
  max_response_secs: 30
  connect_timeout_secs: 2
  upstream_idle_timeout_secs: 5
  provider_timeout_secs: 5
providers:
  - id: mock
    base_url: "{mock_base}/v1"
    auth: none
routes:
  - id: other
    match: "other-model"
    provider: mock
    upstream_model: "other-upstream"
tokens:
  - id: t
    token: "cap-token-0123456789abcdef"
    allowed_routes: ["other"]
"#
        )
    };

    // Exactly at the cap succeeds with populated usage.
    let app = spawn_app(&yaml_for(len)).await;
    let (status, _, response_bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("cap-token-0123456789abcdef"),
        &json!({"model": "other-model", "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response_bytes, bytes);
    let rows = wait_rows(&app.db_path, Duration::from_secs(3), |rows| {
        rows.len() == 1 && rows[0].finalized == 1
    })
    .await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].outcome, "ok");
    assert_eq!(rows[0].input_tokens, Some(5));
    assert_eq!(rows[0].output_tokens, Some(2));
    assert_eq!(rows[0].error, None);

    // One byte below the cap aborts the response before forwarding it all.
    let app = spawn_app(&yaml_for(len - 1)).await;
    let (status, _, response_bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("cap-token-0123456789abcdef"),
        &json!({"model": "other-model", "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        response_bytes.len() < len,
        "forwarded {} bytes with cap {}",
        response_bytes.len(),
        len - 1
    );
    let rows = wait_rows(&app.db_path, Duration::from_secs(3), |rows| {
        rows.len() == 1 && rows[0].finalized == 1
    })
    .await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].outcome, "error");
    assert_eq!(rows[0].error.as_deref(), Some("response_too_large"));
    assert_eq!(rows[0].status, Some(200));
    assert_eq!(rows[0].input_tokens, None);
    assert_eq!(rows[0].output_tokens, None);
    assert_eq!(rows[0].cost_usd, None);
    assert_eq!(rows[0].reserved_tokens, 0);
}

#[tokio::test]
async fn lowered_global_concurrency_limit_counts_in_flight_requests() {
    let notify = Arc::new(Notify::new());
    let notify_for_mock = notify.clone();
    let (mock_base, capture) = spawn_mock(move |cap| {
        if cap.json()["stream"].as_bool().unwrap_or(false) {
            let notify = notify_for_mock.clone();
            let first = Bytes::from_static(
                b"data: {\"id\":\"c1\",\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
            );
            let done = Bytes::from_static(b"data: [DONE]\n\n");
            let stream = futures_util::stream::unfold(0u8, move |state| {
                let notify = notify.clone();
                let first = first.clone();
                let done = done.clone();
                async move {
                    match state {
                        0 => Some((Ok::<Bytes, std::io::Error>(first), 1)),
                        1 => {
                            notify.notified().await;
                            Some((Ok::<Bytes, std::io::Error>(done), 2))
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
        } else {
            json_response(
                200,
                json!({
                    "id": "second",
                    "usage": {"prompt_tokens": 3, "completion_tokens": 2}
                }),
            )
        }
    })
    .await;
    let yaml = format!(
        r#"
version: 1
limits:
  max_request_bytes: 1048576
  max_response_secs: 30
  connect_timeout_secs: 2
  upstream_idle_timeout_secs: 10
  provider_timeout_secs: 10
  global_max_concurrent: 2
providers:
  - id: mock
    base_url: "{mock_base}/v1"
    auth: none
routes:
  - id: main
    match: "go/model-a"
    provider: mock
    upstream_model: "upstream-model-a"
tokens:
  - id: t
    token: "concurrency-token"
    allowed_routes: ["main"]
"#
    );
    let app = spawn_app(&yaml).await;
    let client = reqwest::Client::new();
    let response = client
        .post(format!("{}/v1/chat/completions", app.base))
        .bearer_auth("concurrency-token")
        .json(&json!({"model": "go/model-a", "stream": true, "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut first_stream = response.bytes_stream();
    let first_chunk = first_stream
        .next()
        .await
        .expect("first chunk")
        .expect("chunk ok");
    assert!(!first_chunk.is_empty());

    // Lower the global limit while the first streaming request is active.
    let lowered = yaml.replace("global_max_concurrent: 2", "global_max_concurrent: 1");
    let new_cfg = Config::parse_with_env(&lowered, |_| None).unwrap();
    app.state.replace_config(new_cfg);

    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("concurrency-token"),
        &json!({"model": "go/model-a", "messages": []}),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::TOO_MANY_REQUESTS,
        "in-flight request must count against lowered global limit"
    );
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["error"]["code"], "rate_limit_exceeded");
    assert_eq!(value["error"]["message"], "rate limit exceeded");
    assert_eq!(capture.lock().unwrap().len(), 1);

    notify.notify_one();
    let mut rest = Vec::new();
    while let Some(chunk) = first_stream.next().await {
        rest.extend_from_slice(&chunk.expect("chunk ok"));
    }
    assert!(
        rest.windows(6).any(|window| window == b"[DONE]"),
        "first stream should finish after release"
    );
    drop(first_stream);

    let rows = wait_rows(&app.db_path, Duration::from_secs(3), |rows| {
        rows.len() == 2 && rows.iter().all(|row| row.finalized == 1)
    })
    .await;
    assert_eq!(rows.len(), 2, "rows: {rows:?}");
    assert_eq!(rows[0].outcome, "ok");
    assert_eq!(rows[0].stream, 1);
    assert_eq!(rows[1].outcome, "rejected");
    assert_eq!(rows[1].status, Some(429));
    assert_eq!(rows[1].error.as_deref(), Some("rate_limited"));

    // Once the in-flight stream finishes, a new request is admitted.
    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("concurrency-token"),
        &json!({"model": "go/model-a", "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "request after release: {bytes:?}");
    assert_eq!(capture.lock().unwrap().len(), 2);
    let rows = wait_rows(&app.db_path, Duration::from_secs(3), |rows| {
        rows.len() == 3 && rows.iter().all(|row| row.finalized == 1)
    })
    .await;
    assert_eq!(rows.len(), 3, "rows: {rows:?}");
    assert_eq!(rows[2].outcome, "ok");
}

#[tokio::test]
async fn provider_timeout_and_fallback_failure_are_redacted_with_fixed_categories() {
    let (mock_base, capture) = spawn_async_mock(move |cap| {
        let model = cap.json()["model"].as_str().unwrap_or("").to_string();
        Box::pin(async move {
            if model == "slow-upstream-secret" {
                tokio::time::sleep(Duration::from_secs(2)).await;
                json_response(
                    200,
                    json!({"id": "slow", "usage": {"prompt_tokens": 1, "completion_tokens": 1}}),
                )
            } else if model == "mock-503-upstream-secret" {
                json_response(
                    503,
                    json!({"error": {"message": "provider-body-secret-detail"}}),
                )
            } else {
                json_response(
                    200,
                    json!({"id": "ok", "usage": {"prompt_tokens": 1, "completion_tokens": 1}}),
                )
            }
        })
    })
    .await;
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed_addr = closed.local_addr().unwrap();
    drop(closed);
    let host = mock_base
        .trim_start_matches("http://")
        .split('/')
        .next()
        .unwrap()
        .to_string();
    let yaml = format!(
        r#"
version: 1
limits:
  max_request_bytes: 1048576
  max_response_secs: 10
  connect_timeout_secs: 1
  upstream_idle_timeout_secs: 5
  provider_timeout_secs: 5
providers:
  - id: provider-secret-id
    base_url: "{mock_base}/secret-base-path/v1"
    auth: none
  - id: slow-provider-secret
    base_url: "{mock_base}/slow-secret-path/v1"
    auth: none
    timeout_secs: 1
  - id: dead-provider-secret
    base_url: "http://{closed_addr}/dead-secret-path/v1"
    auth: none
routes:
  - id: timeout-route-secret
    match: "timeout-model"
    provider: slow-provider-secret
    upstream_model: "slow-upstream-secret"
  - id: fallback-route-secret
    match: "fallback-model"
    provider: provider-secret-id
    upstream_model: "mock-503-upstream-secret"
    fallbacks: [dead-route-secret]
  - id: dead-route-secret
    match: "dead-model"
    provider: dead-provider-secret
    upstream_model: "dead-upstream-secret"
tokens:
  - id: token-secret-id
    token: "lgt_redact_secret_value_0123456789"
    allowed_routes: ["timeout-route-secret", "fallback-route-secret", "dead-route-secret"]
"#
    );
    let app = spawn_app(&yaml).await;
    let forbidden = [
        "token-secret-id",
        "lgt_redact_secret_value_0123456789",
        "provider-secret-id",
        "slow-provider-secret",
        "dead-provider-secret",
        "timeout-route-secret",
        "fallback-route-secret",
        "dead-route-secret",
        "slow-upstream-secret",
        "mock-503-upstream-secret",
        "dead-upstream-secret",
        "secret-base-path",
        "slow-secret-path",
        "dead-secret-path",
        "provider-body-secret-detail",
        host.as_str(),
        "127.0.0.1",
        "http://",
        "https://",
        "reqwest",
        "connection refused",
    ];
    let assert_redacted = |bytes: &[u8]| {
        let text = String::from_utf8_lossy(bytes);
        for needle in forbidden {
            assert!(!text.contains(needle), "response leaked {needle:?}: {text}");
        }
    };

    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("lgt_redact_secret_value_0123456789"),
        &json!({"model": "timeout-model", "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_redacted(&bytes);
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["error"]["code"], "upstream_unavailable");
    assert_eq!(value["error"]["message"], "upstream request failed");

    let (status, _, bytes) = post_json(
        &app.base,
        "/v1/chat/completions",
        Some("lgt_redact_secret_value_0123456789"),
        &json!({"model": "fallback-model", "messages": []}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_redacted(&bytes);
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["error"]["code"], "upstream_unavailable");
    assert_eq!(value["error"]["message"], "upstream request failed");

    let rows = wait_rows(&app.db_path, Duration::from_secs(4), |rows| {
        rows.len() == 2 && rows.iter().all(|row| row.finalized == 1)
    })
    .await;
    assert_eq!(rows.len(), 2, "rows: {rows:?}");
    let categories: Vec<&str> = rows.iter().filter_map(|row| row.error.as_deref()).collect();
    assert_eq!(categories, vec!["upstream_timeout", "upstream_unavailable"]);
    for row in &rows {
        assert_eq!(row.outcome, "error");
        assert_eq!(row.status, Some(502));
        assert_eq!(row.input_tokens, None);
        assert_eq!(row.output_tokens, None);
        assert_eq!(row.reserved_tokens, 0);
        assert_eq!(row.finalized, 1);
        let error = row.error.clone().unwrap_or_default();
        for needle in forbidden {
            assert!(
                !error.contains(needle),
                "usage.error leaked {needle:?}: {error}"
            );
        }
    }
    let captured = capture.lock().unwrap().clone();
    assert!(
        captured
            .iter()
            .any(|cap| cap.json()["model"] == "slow-upstream-secret"),
        "timeout attempt should have been sent"
    );
    assert!(
        captured
            .iter()
            .any(|cap| cap.json()["model"] == "mock-503-upstream-secret"),
        "primary fallback attempt should have been sent"
    );
    assert!(
        !captured
            .iter()
            .any(|cap| cap.json()["model"] == "dead-upstream-secret"),
        "dead fallback route cannot be reached"
    );
}

#[tokio::test]
async fn anthropic_two_xx_error_envelopes_are_error_outcome_without_provider_text() {
    let (mock_base, _capture) = spawn_mock(|cap| {
        if cap.json()["stream"].as_bool().unwrap_or(false) {
            raw_response(
                200,
                "text/event-stream",
                "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"anthropic-sse-secret\"}}\n\n",
            )
        } else {
            json_response(
                200,
                json!({
                    "type": "error",
                    "error": {"type": "overloaded_error", "message": "anthropic-json-secret"}
                }),
            )
        }
    })
    .await;
    let yaml = format!(
        r#"
version: 1
limits:
  max_request_bytes: 1048576
  max_response_secs: 30
  connect_timeout_secs: 2
  upstream_idle_timeout_secs: 5
  provider_timeout_secs: 5
providers:
  - id: anth-secret-provider
    base_url: "{mock_base}/v1"
    api_key: "anthropic-secret-key"
    auth: x_api_key
    api: anthropic
routes:
  - id: claude-secret-route
    match: "claude-a"
    provider: anth-secret-provider
    upstream_model: "claude-upstream-secret"
tokens:
  - id: anth-secret-token-id
    token: "lgt_anthropic_secret_token_0123456789"
    allowed_routes: ["claude-secret-route"]
"#
    );
    let app = spawn_app(&yaml).await;
    let client = reqwest::Client::new();
    for stream in [false, true] {
        let mut body = json!({
            "model": "claude-a",
            "max_tokens": 10,
            "messages": [{"role": "user", "content": "hi"}]
        });
        if stream {
            body["stream"] = json!(true);
        }
        let response = client
            .post(format!("{}/v1/messages", app.base))
            .header("x-api-key", "lgt_anthropic_secret_token_0123456789")
            .header("anthropic-version", "2023-06-01")
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await.unwrap();
    }
    let rows = wait_rows(&app.db_path, Duration::from_secs(3), |rows| {
        rows.len() == 2 && rows.iter().all(|row| row.finalized == 1)
    })
    .await;
    assert_eq!(rows.len(), 2, "rows: {rows:?}");
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(row.outcome, "error");
        assert_eq!(row.error.as_deref(), Some("upstream_error"));
        assert_eq!(row.status, Some(200));
        assert_eq!(row.stream, if index == 0 { 0 } else { 1 });
        assert_eq!(row.input_tokens, None);
        assert_eq!(row.output_tokens, None);
        assert_eq!(row.cost_usd, None);
        assert_eq!(row.reserved_tokens, 0);
        let error = row.error.clone().unwrap_or_default();
        for needle in [
            "anthropic-json-secret",
            "anthropic-sse-secret",
            "anth-secret-provider",
            "claude-secret-route",
            "claude-upstream-secret",
            "anthropic-secret-key",
        ] {
            assert!(!error.contains(needle), "error leaked {needle}: {error}");
        }
    }
}

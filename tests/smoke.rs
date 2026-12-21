//! Local smoke tests for the `llmgate serve` binary: startup, healthz, models,
//! and SIGHUP reload (invalid config kept, valid config swaps routes).

#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use serde_json::Value;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

const SMOKE_TOKEN: &str = "lgt_smoke_0123456789abcdef";

struct ProcGuard {
    child: Option<Child>,
}

impl ProcGuard {
    fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

    fn pid(&self) -> u32 {
        self.child.as_ref().expect("child running").id()
    }

    fn stop(&mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        let _ = Command::new("kill")
            .arg("-TERM")
            .arg(child.id().to_string())
            .status();
        let start = Instant::now();
        loop {
            match child.try_wait() {
                Ok(Some(_)) => return,
                Ok(None) if start.elapsed() < Duration::from_secs(3) => {
                    std::thread::sleep(Duration::from_millis(25));
                }
                _ => break,
            }
        }
        let _ = child.kill();
        let _ = child.wait();
    }
}

impl Drop for ProcGuard {
    fn drop(&mut self) {
        self.stop();
    }
}

fn temp_dir() -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!(
        "llmgate-smoke-it-{}-{nanos}-{n}",
        std::process::id()
    ));
    std::fs::create_dir_all(&path).expect("create temp dir");
    path
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind free port");
    listener.local_addr().unwrap().port()
}

fn write_config(path: &Path, content: &str) {
    let tmp = path.with_extension("yaml.tmp");
    std::fs::write(&tmp, content).expect("write temp config");
    std::fs::rename(&tmp, path).expect("rename config");
}

fn config_yaml(
    listen_port: u16,
    db_path: &Path,
    connect_timeout_secs: u64,
    route_id: &str,
    match_model: &str,
    upstream_model: &str,
) -> String {
    format!(
        r#"
version: 1
listen: "127.0.0.1:{listen_port}"
database: "{}"
limits:
  max_request_bytes: 1048576
  max_response_secs: 30
  connect_timeout_secs: {connect_timeout_secs}
  upstream_idle_timeout_secs: 5
  provider_timeout_secs: 5
  global_max_concurrent: 8
providers:
  - id: mock
    base_url: "http://127.0.0.1:1/v1"
    auth: none
routes:
  - id: {route_id}
    match: "{match_model}"
    provider: mock
    upstream_model: "{upstream_model}"
    display_name: "Smoke Route"
tokens:
  - id: smoke
    token: "{SMOKE_TOKEN}"
    allowed_routes: ["{route_id}"]
"#,
        db_path.display()
    )
}

fn wait_log_contains(path: &Path, needle: &str, timeout: Duration) -> String {
    let start = Instant::now();
    loop {
        let content = std::fs::read_to_string(path).unwrap_or_default();
        if content.contains(needle) {
            return content;
        }
        if start.elapsed() >= timeout {
            return content;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

async fn wait_models(base: &str, client: &reqwest::Client, expected: &[&str]) -> Vec<String> {
    let start = Instant::now();
    loop {
        let result = client
            .get(format!("{base}/v1/models"))
            .bearer_auth(SMOKE_TOKEN)
            .send()
            .await;
        if let Ok(response) = result
            && response.status() == StatusCode::OK
            && let Ok(value) = response.json::<Value>().await
            && let Some(data) = value["data"].as_array()
        {
            let ids: Vec<String> = data
                .iter()
                .filter_map(|entry| entry["id"].as_str().map(str::to_string))
                .collect();
            if ids == expected {
                return ids;
            }
        }
        if start.elapsed() >= Duration::from_secs(5) {
            return Vec::new();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn serve_binary_health_models_and_sighup_reload() {
    let dir = temp_dir();
    let config_path = dir.join("config.yaml");
    let db_path = dir.join("usage.sqlite");
    let log_path = dir.join("server.log");
    let port = free_port();
    let base = format!("http://127.0.0.1:{port}");

    write_config(
        &config_path,
        &config_yaml(port, &db_path, 1, "r1", "model-one", "upstream-one"),
    );

    let log_stdout = std::fs::File::create(&log_path).expect("create log");
    let log_stderr = log_stdout.try_clone().expect("clone log handle");
    let child = Command::new(env!("CARGO_BIN_EXE_llmgate"))
        .arg("serve")
        .arg("--config")
        .arg(&config_path)
        .env("RUST_LOG", "info")
        .env("NO_COLOR", "1")
        .stdout(Stdio::from(log_stdout))
        .stderr(Stdio::from(log_stderr))
        .spawn()
        .expect("spawn llmgate serve");
    let mut guard = ProcGuard::new(child);

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();

    // Wait for startup and readiness.
    let logs = wait_log_contains(&log_path, "llmgate listening", Duration::from_secs(10));
    assert!(
        logs.contains("llmgate listening"),
        "startup log missing:\n{logs}"
    );
    let start = Instant::now();
    loop {
        match client.get(format!("{base}/healthz")).send().await {
            Ok(resp) if resp.status() == StatusCode::OK => break,
            _ if start.elapsed() < Duration::from_secs(10) => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            _ => panic!("healthz never became ready; logs:\n{logs}"),
        }
    }

    let response = client.get(format!("{base}/healthz")).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["status"], "ok");

    let response = client
        .get(format!("{base}/v1/models"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let ids = wait_models(&base, &client, &["model-one"]).await;
    assert_eq!(ids, vec!["model-one"], "initial model list");

    // Invalid config on SIGHUP: old config must stay active.
    write_config(&config_path, "version: 2\n");
    let status = Command::new("kill")
        .arg("-HUP")
        .arg(guard.pid().to_string())
        .status()
        .expect("send SIGHUP");
    assert!(status.success());
    let logs = wait_log_contains(
        &log_path,
        "config reload failed, keeping previous config",
        Duration::from_secs(5),
    );
    assert!(
        logs.contains("config reload failed, keeping previous config"),
        "reload failure log missing:\n{logs}"
    );
    let ids = wait_models(&base, &client, &["model-one"]).await;
    assert_eq!(
        ids,
        vec!["model-one"],
        "old config kept after invalid reload"
    );
    let response = client.get(format!("{base}/healthz")).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    // Valid config on SIGHUP: routes swapped.
    write_config(
        &config_path,
        &config_yaml(port, &db_path, 1, "r2", "model-two", "upstream-two"),
    );
    let status = Command::new("kill")
        .arg("-HUP")
        .arg(guard.pid().to_string())
        .status()
        .expect("send SIGHUP");
    assert!(status.success());
    let logs = wait_log_contains(
        &log_path,
        "configuration reloaded on SIGHUP",
        Duration::from_secs(5),
    );
    assert!(
        logs.contains("configuration reloaded on SIGHUP"),
        "reload success log missing:\n{logs}"
    );
    let ids = wait_models(&base, &client, &["model-two"]).await;
    assert_eq!(
        ids,
        vec!["model-two"],
        "new routes active after valid reload"
    );

    // Changing connect_timeout_secs rebuilds the upstream HTTP client.
    write_config(
        &config_path,
        &config_yaml(port, &db_path, 2, "r2", "model-two", "upstream-two"),
    );
    let status = Command::new("kill")
        .arg("-HUP")
        .arg(guard.pid().to_string())
        .status()
        .expect("send SIGHUP");
    assert!(status.success());
    let logs = wait_log_contains(
        &log_path,
        "rebuilt upstream HTTP client after connect timeout change",
        Duration::from_secs(5),
    );
    assert!(
        logs.contains("rebuilt upstream HTTP client after connect timeout change"),
        "client rebuild log missing:\n{logs}"
    );
    let ids = wait_models(&base, &client, &["model-two"]).await;
    assert_eq!(
        ids,
        vec!["model-two"],
        "routes remain active after client rebuild"
    );

    guard.stop();
    drop(guard);
    let logs = std::fs::read_to_string(&log_path).unwrap_or_default();
    assert!(
        logs.contains("shutdown signal received"),
        "graceful shutdown log missing:\n{logs}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

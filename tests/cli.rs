//! CLI integration tests: hash-token, validate-config, usage.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use chrono::{TimeZone, Utc};
use serde_json::{Value, json};

use llmgate::db::{Db, NewUsage};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

fn binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_llmgate"))
}

fn temp_dir(label: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!(
        "llmgate-cli-it-{label}-{}-{nanos}-{n}",
        std::process::id()
    ));
    std::fs::create_dir_all(&path).expect("create temp dir");
    path
}

fn run_with_stdin(args: &[&str], stdin: Option<&str>) -> std::process::Output {
    let mut child = Command::new(binary())
        .args(args)
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn llmgate");
    if let Some(input) = stdin {
        child
            .stdin
            .take()
            .expect("stdin pipe")
            .write_all(input.as_bytes())
            .expect("write stdin");
    }
    child.wait_with_output().expect("wait for llmgate")
}

#[test]
fn hash_token_cli_rejects_short_tokens_and_prints_sha256_hex() {
    // Short token rejected with non-zero exit and no stdout.
    let out = run_with_stdin(&["hash-token"], Some("short\n"));
    assert!(!out.status.success(), "short token must be rejected");
    assert!(out.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("too short"), "stderr: {stderr}");

    // Empty stdin rejected.
    let out = run_with_stdin(&["hash-token"], Some(""));
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("empty"), "stderr: {stderr}");

    // Normal token: trimmed, sha256 hex, 64 lowercase hex characters.
    let token = "lgt_0123456789abcdef0123456789abcdef";
    let out = run_with_stdin(&["hash-token"], Some(&format!("{token}\n")));
    assert!(
        out.status.success(),
        "hash-token failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let printed = stdout.trim();
    assert_eq!(printed.len(), 64);
    assert!(
        printed
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
    );
    assert_eq!(printed, llmgate::config::sha256_hex(token.as_bytes()));

    // Surrounding whitespace is trimmed before hashing.
    let out = run_with_stdin(&["hash-token"], Some(&format!("  {token}  \n")));
    assert!(out.status.success());
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), printed);
}

#[test]
fn validate_config_cli_works_with_example_config_and_env() {
    let example = Path::new(env!("CARGO_MANIFEST_DIR")).join("config.example.yaml");
    let out = Command::new(binary())
        .arg("validate-config")
        .arg("--config")
        .arg(&example)
        .env("OPENCODE_API_KEY", "oc-test-key")
        .env("OPENROUTER_API_KEY", "or-test-key")
        .env("DEEPSEEK_API_KEY", "ds-test-key")
        .env("LLMGATE_TOKEN_PI", "lgt_pi_test_0123456789abcdef")
        .env("LLMGATE_TOKEN_OPENCODE", "lgt_oc_test_0123456789abcdef")
        .output()
        .expect("run validate-config");
    assert!(
        out.status.success(),
        "validate-config failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("config ok: 3 providers, 7 routes, 2 tokens, listen 127.0.0.1:4010"),
        "stdout: {stdout}"
    );

    // Missing env variable fails cleanly and names the variable.
    let out = Command::new(binary())
        .arg("validate-config")
        .arg("--config")
        .arg(&example)
        .env_remove("OPENCODE_API_KEY")
        .env("OPENROUTER_API_KEY", "or-test-key")
        .env("DEEPSEEK_API_KEY", "ds-test-key")
        .env("LLMGATE_TOKEN_PI", "lgt_pi_test_0123456789abcdef")
        .env("LLMGATE_TOKEN_OPENCODE", "lgt_oc_test_0123456789abcdef")
        .output()
        .expect("run validate-config with missing env");
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("OPENCODE_API_KEY"),
        "stderr should name missing env var: {stderr}"
    );
}

#[allow(clippy::too_many_arguments)]
fn usage_new(
    started_at_ms: i64,
    token_id: &str,
    model: &str,
    outcome: &str,
    input: Option<u64>,
    output: Option<u64>,
    cache: Option<u64>,
    cost: Option<f64>,
) -> NewUsage {
    NewUsage {
        started_at_ms,
        finished_at_ms: Some(started_at_ms + 10),
        token_id: token_id.to_string(),
        route_id: Some("r".to_string()),
        requested_model: model.to_string(),
        upstream_model: Some(model.to_string()),
        provider: Some("p".to_string()),
        endpoint: "/v1/chat/completions".to_string(),
        status: Some(if outcome == "ok" { 200 } else { 403 }),
        stream: false,
        outcome: outcome.to_string(),
        input_tokens: input,
        output_tokens: output,
        cache_read_tokens: cache,
        cost_usd: cost,
        duration_ms: Some(10),
        error: None,
    }
}

fn wait_row_count(db_path: &Path, expected: i64) {
    let start = Instant::now();
    loop {
        let conn = rusqlite::Connection::open(db_path).expect("open usage db");
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM usage", [], |row| row.get(0))
            .expect("count usage");
        if count == expected {
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "timeout waiting for {expected} rows, have {count}"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

#[tokio::test]
async fn usage_cli_filters_month_token_and_prints_json() {
    let dir = temp_dir("usage");
    let db_path = dir.join("usage.sqlite");
    let config_path = dir.join("config.yaml");
    std::fs::write(
        &config_path,
        format!(
            r#"
version: 1
listen: "127.0.0.1:0"
database: "{}"
providers:
  - id: p
    base_url: "http://127.0.0.1:1"
    auth: none
routes:
  - id: r
    match: "m"
    provider: p
    upstream_model: "m"
tokens:
  - id: alice
    token: "lgt_alice_test_0123456789abcdef"
    allowed_routes: ["r"]
  - id: bob
    token: "lgt_bob_test_0123456789abcdef"
    allowed_routes: ["r"]
"#,
            db_path.display()
        ),
    )
    .expect("write config");

    let may = Utc
        .with_ymd_and_hms(2026, 5, 15, 0, 0, 0)
        .unwrap()
        .timestamp_millis();
    let june = Utc
        .with_ymd_and_hms(2026, 6, 15, 0, 0, 0)
        .unwrap()
        .timestamp_millis();
    let april = Utc
        .with_ymd_and_hms(2026, 4, 15, 0, 0, 0)
        .unwrap()
        .timestamp_millis();

    let db = Db::open(&db_path).await.expect("open db");
    db.insert_usage(usage_new(
        may,
        "alice",
        "model-a",
        "ok",
        Some(100),
        Some(20),
        Some(5),
        Some(0.10),
    ))
    .await;
    db.insert_usage(usage_new(
        may + 1,
        "alice",
        "model-a",
        "error",
        Some(10),
        None,
        None,
        Some(0.01),
    ))
    .await;
    db.insert_usage(usage_new(
        may + 2,
        "alice",
        "model-b",
        "incomplete",
        None,
        Some(30),
        Some(2),
        None,
    ))
    .await;
    db.insert_usage(usage_new(
        may + 3,
        "bob",
        "model-a",
        "ok",
        Some(7),
        Some(3),
        Some(1),
        Some(0.02),
    ))
    .await;
    db.insert_usage(usage_new(
        may + 4,
        "bob",
        "model-a",
        "rejected",
        None,
        None,
        None,
        None,
    ))
    .await;
    db.insert_usage(usage_new(
        june,
        "alice",
        "model-a",
        "ok",
        Some(999),
        Some(999),
        Some(999),
        Some(9.99),
    ))
    .await;
    db.insert_usage(usage_new(
        april,
        "alice",
        "model-a",
        "ok",
        Some(888),
        Some(888),
        Some(888),
        Some(8.88),
    ))
    .await;
    wait_row_count(&db_path, 7);

    let run_usage = |args: &[&str]| -> std::process::Output {
        let mut cmd = Command::new(binary());
        cmd.arg("usage")
            .arg("--config")
            .arg(&config_path)
            .args(args);
        cmd.output().expect("run usage")
    };

    // Month filter + --json: only May rows, aggregated per token/model.
    let out = run_usage(&["--month", "2026-05", "--json"]);
    assert!(
        out.status.success(),
        "usage failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let rows: Value = serde_json::from_slice(&out.stdout).expect("usage JSON");
    let rows = rows.as_array().expect("JSON array");
    assert_eq!(rows.len(), 3, "rows: {rows:?}");

    let alice_a = rows
        .iter()
        .find(|r| r["token_id"] == "alice" && r["model"] == "model-a")
        .expect("alice model-a");
    assert_eq!(alice_a["requests"], 2);
    assert_eq!(alice_a["input_tokens"], 110);
    assert_eq!(alice_a["output_tokens"], 20);
    assert_eq!(alice_a["cache_read_tokens"], 5);
    let cost = alice_a["cost_usd"].as_f64().unwrap();
    assert!((cost - 0.11).abs() < 1e-9, "cost: {cost}");
    assert_eq!(alice_a["errors_incomplete"], 1);

    let alice_b = rows
        .iter()
        .find(|r| r["token_id"] == "alice" && r["model"] == "model-b")
        .expect("alice model-b");
    assert_eq!(alice_b["requests"], 1);
    assert_eq!(alice_b["input_tokens"], 0);
    assert_eq!(alice_b["output_tokens"], 30);
    assert_eq!(alice_b["cache_read_tokens"], 2);
    assert_eq!(alice_b["cost_usd"], 0.0);
    assert_eq!(alice_b["errors_incomplete"], 1);

    let bob_a = rows
        .iter()
        .find(|r| r["token_id"] == "bob" && r["model"] == "model-a")
        .expect("bob model-a");
    assert_eq!(bob_a["requests"], 2);
    assert_eq!(bob_a["input_tokens"], 7);
    assert_eq!(bob_a["output_tokens"], 3);
    assert_eq!(bob_a["cache_read_tokens"], 1);
    let cost = bob_a["cost_usd"].as_f64().unwrap();
    assert!((cost - 0.02).abs() < 1e-9, "cost: {cost}");
    assert_eq!(bob_a["errors_incomplete"], 0);

    // Token filter.
    let out = run_usage(&["--month", "2026-05", "--token", "alice", "--json"]);
    assert!(out.status.success());
    let rows: Value = serde_json::from_slice(&out.stdout).unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|r| r["token_id"] == "alice"));

    let out = run_usage(&["--month", "2026-05", "--token", "bob", "--json"]);
    assert!(out.status.success());
    let rows: Value = serde_json::from_slice(&out.stdout).unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["token_id"], "bob");

    // Human-readable table.
    let out = run_usage(&["--month", "2026-05", "--token", "bob"]);
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("Usage for 2026-05 (UTC), token bob"),
        "{stdout}"
    );
    assert!(stdout.contains("TOKEN"), "{stdout}");
    assert!(stdout.contains("MODEL"), "{stdout}");
    assert!(stdout.contains("bob"), "{stdout}");
    assert!(stdout.contains("model-a"), "{stdout}");
    assert!(stdout.contains("0.020000"), "{stdout}");
    assert!(!stdout.contains("alice"), "{stdout}");

    // Empty month in JSON and table form.
    let out = run_usage(&["--month", "2026-07", "--json"]);
    assert!(out.status.success());
    let empty: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(empty, json!([]));

    let out = run_usage(&["--month", "2026-07"]);
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("(no usage)"), "{stdout}");

    // Invalid month rejected.
    let out = run_usage(&["--month", "2026-13"]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("invalid month"), "stderr: {stderr}");

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

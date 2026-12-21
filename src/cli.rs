//! CLI subcommands: usage report and token hashing.
//! OWNER: control worker.

use std::io::{self, BufRead, Write};
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, anyhow, bail};
use chrono::{Datelike, NaiveDate, Utc};
use rusqlite::{Connection, params};
use serde::Serialize;

use crate::config::{Config, sha256_hex};

#[derive(Debug, Clone, PartialEq, Serialize)]
struct UsageRow {
    token_id: String,
    model: String,
    requests: i64,
    input_tokens: i64,
    output_tokens: i64,
    cache_read_tokens: i64,
    cost_usd: f64,
    errors_incomplete: i64,
}

pub async fn cmd_usage(
    config_path: &Path,
    token: Option<&str>,
    month: Option<&str>,
    json: bool,
) -> anyhow::Result<()> {
    let cfg = Config::load(config_path)?;
    let db_path = Path::new(&cfg.database);
    let (label, start_ms, end_ms) = resolve_month_bounds(month)?;
    let rows = load_usage_rows(db_path, start_ms, end_ms, token)
        .with_context(|| format!("reading usage database {}", db_path.display()))?;

    if json {
        let stdout = io::stdout();
        let mut out = stdout.lock();
        serde_json::to_writer_pretty(&mut out, &rows).context("writing usage JSON")?;
        writeln!(out).context("writing usage JSON newline")?;
    } else {
        print_usage_table(&label, token, &rows);
    }
    Ok(())
}

pub fn cmd_hash_token() -> anyhow::Result<()> {
    let stdin = io::stdin();
    let mut handle = stdin.lock();
    let mut line = String::new();
    let read = handle
        .read_line(&mut line)
        .context("reading token from stdin")?;
    if read == 0 {
        bail!("token must not be empty");
    }
    let hash = hash_token_input(&line)?;
    let stdout = io::stdout();
    let mut out = stdout.lock();
    writeln!(out, "{hash}").context("writing token hash")?;
    Ok(())
}

fn hash_token_input(raw: &str) -> anyhow::Result<String> {
    let token = raw.trim();
    if token.is_empty() {
        bail!("token must not be empty");
    }
    if token.chars().count() < 16 {
        bail!("token is too short: expected at least 16 characters");
    }
    Ok(sha256_hex(token.as_bytes()))
}

fn resolve_month_bounds(month: Option<&str>) -> anyhow::Result<(String, i64, i64)> {
    let (year, mon) = match month {
        Some(raw) => parse_month(raw)?,
        None => {
            let now = Utc::now();
            (now.year(), now.month())
        }
    };
    let (start_ms, end_ms) = month_bounds(year, mon)?;
    Ok((format!("{year:04}-{mon:02}"), start_ms, end_ms))
}

fn parse_month(raw: &str) -> anyhow::Result<(i32, u32)> {
    let trimmed = raw.trim();
    let parts: Vec<&str> = trimmed.split('-').collect();
    let format_ok = parts.len() == 2
        && parts[0].len() == 4
        && parts[1].len() == 2
        && parts
            .iter()
            .all(|part| part.chars().all(|c| c.is_ascii_digit()));
    if !format_ok {
        bail!("invalid month '{raw}': expected YYYY-MM (UTC), e.g. 2026-05");
    }
    let year: i32 = parts[0]
        .parse()
        .map_err(|_| anyhow!("invalid month '{raw}': expected YYYY-MM (UTC)"))?;
    let mon: u32 = parts[1]
        .parse()
        .map_err(|_| anyhow!("invalid month '{raw}': expected YYYY-MM (UTC)"))?;
    if !(1..=12).contains(&mon) {
        bail!("invalid month '{raw}': month must be between 01 and 12");
    }
    if NaiveDate::from_ymd_opt(year, mon, 1).is_none() {
        bail!("invalid month '{raw}': year is out of range");
    }
    Ok((year, mon))
}

fn month_bounds(year: i32, month: u32) -> anyhow::Result<(i64, i64)> {
    let start_date = NaiveDate::from_ymd_opt(year, month, 1)
        .ok_or_else(|| anyhow!("invalid month {year:04}-{month:02}"))?;
    let (next_year, next_month) = if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    };
    let end_date = NaiveDate::from_ymd_opt(next_year, next_month, 1)
        .ok_or_else(|| anyhow!("invalid month bounds for {year:04}-{month:02}"))?;
    let start = start_date
        .and_hms_opt(0, 0, 0)
        .ok_or_else(|| anyhow!("invalid month start for {year:04}-{month:02}"))?
        .and_utc()
        .timestamp_millis();
    let end = end_date
        .and_hms_opt(0, 0, 0)
        .ok_or_else(|| anyhow!("invalid month end for {year:04}-{month:02}"))?
        .and_utc()
        .timestamp_millis();
    Ok((start, end))
}

fn load_usage_rows(
    db_path: &Path,
    start_ms: i64,
    end_ms: i64,
    token: Option<&str>,
) -> anyhow::Result<Vec<UsageRow>> {
    if !db_path.exists() {
        return Ok(Vec::new());
    }
    let conn =
        Connection::open(db_path).with_context(|| format!("opening {}", db_path.display()))?;
    conn.busy_timeout(Duration::from_secs(5))
        .context("setting busy_timeout")?;
    aggregate_usage(&conn, start_ms, end_ms, token)
        .with_context(|| format!("querying {}", db_path.display()))
}

fn aggregate_usage(
    conn: &Connection,
    start_ms: i64,
    end_ms: i64,
    token: Option<&str>,
) -> anyhow::Result<Vec<UsageRow>> {
    let has_usage_table: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'usage'",
        [],
        |row| row.get(0),
    )?;
    if has_usage_table == 0 {
        return Ok(Vec::new());
    }

    let has_finalized = has_column(conn, "usage", "finalized")?;
    let finalized_filter = if has_finalized {
        " AND finalized = 1"
    } else {
        ""
    };
    let sql = format!(
        "SELECT token_id,
                requested_model,
                COUNT(*) AS requests,
                COALESCE(SUM(COALESCE(input_tokens, 0)), 0) AS input_tokens,
                COALESCE(SUM(COALESCE(output_tokens, 0)), 0) AS output_tokens,
                COALESCE(SUM(COALESCE(cache_read_tokens, 0)), 0) AS cache_read_tokens,
                COALESCE(SUM(COALESCE(cost_usd, 0.0)), 0.0) AS cost_usd,
                COALESCE(SUM(CASE WHEN outcome IN ('error', 'incomplete') THEN 1 ELSE 0 END), 0)
                    AS errors_incomplete
         FROM usage
         WHERE started_at >= ?1 AND started_at < ?2
           AND (?3 IS NULL OR token_id = ?3){finalized_filter}
         GROUP BY token_id, requested_model
         ORDER BY token_id ASC, requested_model ASC"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map(params![start_ms, end_ms, token], |row| {
            Ok(UsageRow {
                token_id: row.get(0)?,
                model: row.get(1)?,
                requests: row.get(2)?,
                input_tokens: row.get(3)?,
                output_tokens: row.get(4)?,
                cache_read_tokens: row.get(5)?,
                cost_usd: row.get(6)?,
                errors_incomplete: row.get(7)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

fn has_column(conn: &Connection, table: &str, column: &str) -> rusqlite::Result<bool> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let name: String = row.get(1)?;
        if name == column {
            return Ok(true);
        }
    }
    Ok(false)
}

fn print_usage_table(month_label: &str, token: Option<&str>, rows: &[UsageRow]) {
    match token {
        Some(token_id) => println!("Usage for {month_label} (UTC), token {token_id}"),
        None => println!("Usage for {month_label} (UTC)"),
    }

    let headers = [
        "TOKEN",
        "MODEL",
        "REQUESTS",
        "INPUT",
        "OUTPUT",
        "CACHE_READ",
        "COST_USD",
        "ERRORS_INCOMPLETE",
    ];
    let header_cells: Vec<String> = headers.iter().map(|h| (*h).to_string()).collect();
    let body: Vec<Vec<String>> = rows
        .iter()
        .map(|row| {
            vec![
                row.token_id.clone(),
                row.model.clone(),
                row.requests.to_string(),
                row.input_tokens.to_string(),
                row.output_tokens.to_string(),
                row.cache_read_tokens.to_string(),
                format!("{:.6}", row.cost_usd),
                row.errors_incomplete.to_string(),
            ]
        })
        .collect();

    let mut widths: Vec<usize> = header_cells.iter().map(|h| h.len()).collect();
    for cells in &body {
        for (index, cell) in cells.iter().enumerate() {
            widths[index] = widths[index].max(cell.chars().count());
        }
    }

    println!("{}", format_table_row(&header_cells, &widths));
    if body.is_empty() {
        println!("(no usage)");
        return;
    }
    for cells in &body {
        println!("{}", format_table_row(cells, &widths));
    }
}

fn format_table_row(cells: &[String], widths: &[usize]) -> String {
    let mut line = String::new();
    for (index, cell) in cells.iter().enumerate() {
        if index > 0 {
            line.push_str("  ");
        }
        let pad = widths[index].saturating_sub(cell.chars().count());
        if index < 2 {
            line.push_str(cell);
            line.push_str(&" ".repeat(pad));
        } else {
            line.push_str(&" ".repeat(pad));
            line.push_str(cell);
        }
    }
    line
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let counter = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "llmgate-cli-test-{label}-{}-{nanos}-{counter}",
                std::process::id()
            ));
            std::fs::create_dir_all(&path).expect("create temp dir");
            Self { path }
        }

        fn file(&self) -> PathBuf {
            self.path.join("usage.sqlite")
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    fn create_usage_db(path: &Path) {
        let conn = Connection::open(path).expect("open test db");
        conn.execute_batch(
            "CREATE TABLE usage (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                started_at INTEGER NOT NULL,
                finished_at INTEGER,
                token_id TEXT NOT NULL,
                route_id TEXT,
                requested_model TEXT NOT NULL,
                upstream_model TEXT,
                provider TEXT,
                endpoint TEXT NOT NULL,
                status INTEGER,
                stream INTEGER NOT NULL DEFAULT 0,
                outcome TEXT NOT NULL,
                input_tokens INTEGER,
                output_tokens INTEGER,
                cache_read_tokens INTEGER,
                cost_usd REAL,
                duration_ms INTEGER,
                error TEXT,
                reserved_tokens INTEGER NOT NULL DEFAULT 0,
                reserved_usd REAL NOT NULL DEFAULT 0.0,
                finalized INTEGER NOT NULL DEFAULT 1
            );",
        )
        .expect("create schema");
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_row(
        conn: &Connection,
        started_at: i64,
        token_id: &str,
        model: &str,
        outcome: &str,
        input: Option<i64>,
        output: Option<i64>,
        cache: Option<i64>,
        cost: Option<f64>,
    ) {
        let finalized: i64 = i64::from(outcome != "in_progress");
        let reserved_tokens: i64 = if finalized == 0 { 500 } else { 0 };
        let reserved_usd: f64 = if finalized == 0 { 5.0 } else { 0.0 };
        conn.execute(
            "INSERT INTO usage (started_at, token_id, requested_model, endpoint, outcome,
                                input_tokens, output_tokens, cache_read_tokens, cost_usd,
                                reserved_tokens, reserved_usd, finalized)
             VALUES (?1, ?2, ?3, '/v1/chat/completions', ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                started_at,
                token_id,
                model,
                outcome,
                input,
                output,
                cache,
                cost,
                reserved_tokens,
                reserved_usd,
                finalized
            ],
        )
        .expect("insert usage row");
    }

    #[test]
    fn parses_month_and_bounds() {
        assert_eq!(parse_month("2026-05").unwrap(), (2026, 5));
        assert_eq!(parse_month(" 2024-02 ").unwrap(), (2024, 2));

        for bad in [
            "",
            "2026",
            "2026-5",
            "2026-13",
            "2026-00",
            "abcd-ef",
            "2026/05",
            "2026-05-01",
        ] {
            assert!(parse_month(bad).is_err(), "should reject {bad:?}");
        }

        let (label, start, end) = resolve_month_bounds(Some("2025-12")).unwrap();
        assert_eq!(label, "2025-12");
        assert_eq!(
            start,
            Utc.with_ymd_and_hms(2025, 12, 1, 0, 0, 0)
                .unwrap()
                .timestamp_millis()
        );
        assert_eq!(
            end,
            Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
                .unwrap()
                .timestamp_millis()
        );
    }

    #[test]
    fn hashes_trimmed_token_and_rejects_short_input() {
        let expected = sha256_hex(b"0123456789abcdef");
        assert_eq!(hash_token_input("0123456789abcdef\n").unwrap(), expected);
        assert_eq!(hash_token_input("  0123456789abcdef  ").unwrap(), expected);
        assert_eq!(expected.len(), 64);
        assert!(
            expected
                .chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );

        assert!(hash_token_input("").is_err());
        assert!(hash_token_input("   \n").is_err());
        assert!(hash_token_input("0123456789abcde").is_err());
        assert!(hash_token_input("0123456789abcde\n").is_err());
    }

    #[test]
    fn aggregates_per_token_and_model_for_month() {
        let tmp = TempDir::new("aggregate");
        let db_path = tmp.file();
        create_usage_db(&db_path);
        let conn = Connection::open(&db_path).expect("open test db");

        let (start, end) = month_bounds(2026, 5).unwrap();
        let mid = start + 10_000;
        insert_row(
            &conn,
            mid,
            "alice",
            "model-a",
            "ok",
            Some(100),
            Some(20),
            Some(5),
            Some(0.10),
        );
        insert_row(
            &conn,
            mid + 1,
            "alice",
            "model-a",
            "error",
            Some(10),
            None,
            None,
            Some(0.01),
        );
        insert_row(
            &conn,
            mid + 2,
            "alice",
            "model-b",
            "incomplete",
            None,
            Some(30),
            Some(2),
            None,
        );
        insert_row(
            &conn,
            mid + 3,
            "bob",
            "model-a",
            "ok",
            Some(7),
            Some(3),
            Some(1),
            Some(0.02),
        );
        insert_row(
            &conn,
            mid + 4,
            "bob",
            "model-a",
            "rejected",
            None,
            None,
            None,
            None,
        );
        // In-progress (finalized = 0) rows and their reservations are excluded.
        insert_row(
            &conn,
            mid + 5,
            "alice",
            "model-a",
            "in_progress",
            Some(1000),
            Some(1000),
            Some(1000),
            Some(10.0),
        );
        // Outside the requested month.
        insert_row(
            &conn,
            start - 1,
            "alice",
            "model-a",
            "ok",
            Some(999),
            Some(999),
            Some(999),
            Some(99.0),
        );
        insert_row(
            &conn,
            end,
            "alice",
            "model-a",
            "ok",
            Some(888),
            Some(888),
            Some(888),
            Some(88.0),
        );

        let rows = aggregate_usage(&conn, start, end, None).unwrap();
        assert_eq!(rows.len(), 3);

        let alice_a = rows
            .iter()
            .find(|r| r.token_id == "alice" && r.model == "model-a")
            .expect("alice model-a row");
        assert_eq!(alice_a.requests, 2);
        assert_eq!(alice_a.input_tokens, 110);
        assert_eq!(alice_a.output_tokens, 20);
        assert_eq!(alice_a.cache_read_tokens, 5);
        assert!((alice_a.cost_usd - 0.11).abs() < 1e-9);
        assert_eq!(alice_a.errors_incomplete, 1);

        let alice_b = rows
            .iter()
            .find(|r| r.token_id == "alice" && r.model == "model-b")
            .expect("alice model-b row");
        assert_eq!(alice_b.requests, 1);
        assert_eq!(alice_b.input_tokens, 0);
        assert_eq!(alice_b.output_tokens, 30);
        assert_eq!(alice_b.cache_read_tokens, 2);
        assert_eq!(alice_b.cost_usd, 0.0);
        assert_eq!(alice_b.errors_incomplete, 1);

        let bob_a = rows
            .iter()
            .find(|r| r.token_id == "bob" && r.model == "model-a")
            .expect("bob model-a row");
        assert_eq!(bob_a.requests, 2);
        assert_eq!(bob_a.input_tokens, 7);
        assert_eq!(bob_a.output_tokens, 3);
        assert_eq!(bob_a.cache_read_tokens, 1);
        assert!((bob_a.cost_usd - 0.02).abs() < 1e-9);
        assert_eq!(bob_a.errors_incomplete, 0);

        let filtered = aggregate_usage(&conn, start, end, Some("bob")).unwrap();
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].token_id, "bob");

        let json = serde_json::to_value(&rows).unwrap();
        assert!(json.is_array());
        assert_eq!(json.as_array().unwrap().len(), 3);
        assert!(json[0].get("cost_usd").is_some());
        assert!(json[0].get("errors_incomplete").is_some());

        // Missing database path yields an empty report without creating a file.
        let missing = tmp.path.join("missing.sqlite");
        assert!(
            load_usage_rows(&missing, start, end, None)
                .unwrap()
                .is_empty()
        );
        assert!(!missing.exists());
    }

    #[test]
    fn aggregates_legacy_schema_without_finalized_column() {
        let tmp = TempDir::new("legacy");
        let db_path = tmp.file();
        let conn = Connection::open(&db_path).expect("open test db");
        conn.execute_batch(
            "CREATE TABLE usage (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                started_at INTEGER NOT NULL,
                finished_at INTEGER,
                token_id TEXT NOT NULL,
                route_id TEXT,
                requested_model TEXT NOT NULL,
                upstream_model TEXT,
                provider TEXT,
                endpoint TEXT NOT NULL,
                status INTEGER,
                stream INTEGER NOT NULL DEFAULT 0,
                outcome TEXT NOT NULL,
                input_tokens INTEGER,
                output_tokens INTEGER,
                cache_read_tokens INTEGER,
                cost_usd REAL,
                duration_ms INTEGER,
                error TEXT
            );",
        )
        .expect("create legacy schema");
        let (start, end) = month_bounds(2026, 5).unwrap();
        conn.execute(
            "INSERT INTO usage (started_at, token_id, requested_model, endpoint, outcome,
                                input_tokens, output_tokens, cost_usd)
             VALUES (?1, 'alice', 'model-a', '/v1/chat/completions', 'ok', 10, 5, 0.01)",
            params![start + 1],
        )
        .expect("insert legacy row");
        let rows = aggregate_usage(&conn, start, end, None).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].requests, 1);
        assert_eq!(rows[0].input_tokens, 10);
        assert_eq!(rows[0].output_tokens, 5);
    }
}

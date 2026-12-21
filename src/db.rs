//! SQLite usage accounting and budget checks.
//! OWNER: control worker.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use chrono::{DateTime, Datelike, NaiveDate, Utc};
use rusqlite::{Connection, params};
use tokio::sync::mpsc;

const WRITE_QUEUE_CAPACITY: usize = 1024;
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS usage (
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
);
CREATE INDEX IF NOT EXISTS idx_usage_token_started ON usage (token_id, started_at);
CREATE INDEX IF NOT EXISTS idx_usage_started ON usage (started_at);
"#;

#[derive(Clone)]
pub struct Db {
    tx: mpsc::Sender<WriteMsg>,
    read_conn: Arc<Mutex<Connection>>,
}

enum WriteMsg {
    Insert(Box<NewUsage>),
    #[cfg(test)]
    Flush(tokio::sync::oneshot::Sender<()>),
}

#[derive(Clone, Debug, Default)]
pub struct NewUsage {
    pub started_at_ms: i64,
    pub finished_at_ms: Option<i64>,
    pub token_id: String,
    pub route_id: Option<String>,
    pub requested_model: String,
    pub upstream_model: Option<String>,
    pub provider: Option<String>,
    pub endpoint: String,
    pub status: Option<u16>,
    pub stream: bool,
    /// ok | error | incomplete | rejected
    pub outcome: String,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cache_read_tokens: Option<u64>,
    pub cost_usd: Option<f64>,
    pub duration_ms: Option<i64>,
    pub error: Option<String>,
}

#[derive(Clone, Debug)]
pub struct BudgetExceeded {
    pub message: String,
}

impl std::fmt::Display for BudgetExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for BudgetExceeded {}

impl Db {
    pub async fn open(path: &Path) -> anyhow::Result<Db> {
        let path = path.to_path_buf();
        tokio::task::spawn_blocking(move || Db::open_sync(&path)).await?
    }

    fn open_sync(path: &Path) -> anyhow::Result<Db> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("creating database directory {}", parent.display()))?;
        }

        #[cfg(unix)]
        if path != Path::new(":memory:") && !path.as_os_str().is_empty() {
            use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
            // Create with 0600 from the start, then enforce it for pre-existing files.
            let file = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .mode(0o600)
                .open(path)
                .with_context(|| format!("creating database file {}", path.display()))?;
            drop(file);
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
                .with_context(|| format!("setting database permissions on {}", path.display()))?;
        }

        let writer_conn = Connection::open(path)
            .with_context(|| format!("opening SQLite database {}", path.display()))?;
        writer_conn
            .busy_timeout(BUSY_TIMEOUT)
            .context("setting SQLite busy_timeout")?;
        writer_conn
            .execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")
            .context("configuring SQLite WAL mode")?;
        writer_conn
            .execute_batch(SCHEMA_SQL)
            .context("initializing usage schema")?;

        let read_conn = Connection::open(path)
            .with_context(|| format!("opening SQLite read connection {}", path.display()))?;
        read_conn
            .busy_timeout(BUSY_TIMEOUT)
            .context("setting SQLite busy_timeout")?;
        read_conn
            .execute_batch("PRAGMA query_only=ON;")
            .context("setting SQLite query_only")?;

        let (tx, rx) = mpsc::channel(WRITE_QUEUE_CAPACITY);
        std::thread::Builder::new()
            .name("llmgate-db-writer".to_string())
            .spawn(move || writer_loop(writer_conn, rx))
            .context("spawning SQLite writer thread")?;

        Ok(Db {
            tx,
            read_conn: Arc::new(Mutex::new(read_conn)),
        })
    }

    /// Checks current UTC month usage for a token against optional budgets.
    pub async fn check_monthly_budget(
        &self,
        token_id: &str,
        monthly_token_budget: Option<u64>,
        monthly_usd_budget: Option<f64>,
    ) -> Result<(), BudgetExceeded> {
        if monthly_token_budget.is_none() && monthly_usd_budget.is_none() {
            return Ok(());
        }

        let (start_ms, end_ms) = month_bounds_utc(Utc::now());
        let conn = Arc::clone(&self.read_conn);
        let token = token_id.to_string();
        let query = tokio::task::spawn_blocking(move || -> rusqlite::Result<(i64, f64)> {
            let conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.query_row(
                "SELECT COALESCE(SUM(COALESCE(input_tokens, 0) + COALESCE(output_tokens, 0)), 0),
                        COALESCE(SUM(COALESCE(cost_usd, 0.0)), 0.0)
                 FROM usage
                 WHERE token_id = ?1 AND started_at >= ?2 AND started_at < ?3",
                params![token, start_ms, end_ms],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, f64>(1)?)),
            )
        })
        .await;

        let (tokens_used, usd_used) = match query {
            Ok(Ok(values)) => values,
            Ok(Err(err)) => {
                tracing::warn!(
                    error = %err,
                    token_id = %token_id,
                    "monthly budget query failed; allowing request"
                );
                return Ok(());
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    token_id = %token_id,
                    "monthly budget query task failed; allowing request"
                );
                return Ok(());
            }
        };
        let tokens_used = tokens_used.max(0) as u64;
        let usd_used = if usd_used.is_finite() {
            usd_used.max(0.0)
        } else {
            0.0
        };

        let mut reasons = Vec::new();
        if let Some(limit) = monthly_token_budget
            && tokens_used >= limit
        {
            reasons.push(format!(
                "monthly token budget exceeded for token '{token_id}': used {tokens_used} of {limit} tokens"
            ));
        }
        if let Some(limit) = monthly_usd_budget
            && usd_used >= limit
        {
            reasons.push(format!(
                "monthly USD budget exceeded for token '{token_id}': used ${usd_used:.4} of ${limit:.4}"
            ));
        }
        if reasons.is_empty() {
            Ok(())
        } else {
            Err(BudgetExceeded {
                message: reasons.join("; "),
            })
        }
    }

    /// Best-effort insert; must never panic on DB errors (log and continue).
    pub async fn insert_usage(&self, rec: NewUsage) {
        match self.tx.try_send(WriteMsg::Insert(Box::new(rec))) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                tracing::warn!("usage write queue full; dropping usage record");
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                tracing::warn!("usage writer closed; dropping usage record");
            }
        }
    }

    #[cfg(test)]
    async fn flush(&self) {
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        if self.tx.send(WriteMsg::Flush(ack_tx)).await.is_ok() {
            let _ = ack_rx.await;
        }
    }
}

fn writer_loop(conn: Connection, mut rx: mpsc::Receiver<WriteMsg>) {
    while let Some(msg) = rx.blocking_recv() {
        match msg {
            WriteMsg::Insert(rec) => {
                if let Err(err) = insert_row(&conn, &rec) {
                    tracing::warn!(
                        error = %err,
                        token_id = %rec.token_id,
                        outcome = %rec.outcome,
                        "failed to record usage row"
                    );
                }
            }
            #[cfg(test)]
            WriteMsg::Flush(ack) => {
                let _ = ack.send(());
            }
        }
    }
}

fn insert_row(conn: &Connection, rec: &NewUsage) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO usage (
            started_at, finished_at, token_id, route_id, requested_model,
            upstream_model, provider, endpoint, status, stream, outcome,
            input_tokens, output_tokens, cache_read_tokens, cost_usd,
            duration_ms, error
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)",
        params![
            rec.started_at_ms,
            rec.finished_at_ms,
            rec.token_id,
            rec.route_id,
            rec.requested_model,
            rec.upstream_model,
            rec.provider,
            rec.endpoint,
            rec.status.map(i64::from),
            if rec.stream { 1_i64 } else { 0_i64 },
            rec.outcome,
            rec.input_tokens.map(u64_to_i64),
            rec.output_tokens.map(u64_to_i64),
            rec.cache_read_tokens.map(u64_to_i64),
            rec.cost_usd,
            rec.duration_ms,
            rec.error,
        ],
    )?;
    Ok(())
}

fn u64_to_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// Returns `[start, end)` unix millisecond bounds for the UTC calendar month of `now`.
fn month_bounds_utc(now: DateTime<Utc>) -> (i64, i64) {
    let year = now.year();
    let month = now.month();
    let (next_year, next_month) = if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    };
    let start = month_start_ms(year, month).unwrap_or(i64::MIN);
    let end = month_start_ms(next_year, next_month).unwrap_or(i64::MAX);
    (start, end)
}

fn month_start_ms(year: i32, month: u32) -> Option<i64> {
    Some(
        NaiveDate::from_ymd_opt(year, month, 1)?
            .and_hms_opt(0, 0, 0)?
            .and_utc()
            .timestamp_millis(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use rusqlite::Connection as SqlConnection;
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
                "llmgate-db-test-{label}-{}-{nanos}-{counter}",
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

    fn sample_usage(
        token_id: &str,
        model: &str,
        started_at_ms: i64,
        input: Option<u64>,
        output: Option<u64>,
        cost: Option<f64>,
    ) -> NewUsage {
        NewUsage {
            started_at_ms,
            finished_at_ms: Some(started_at_ms + 10),
            token_id: token_id.to_string(),
            route_id: Some("route-1".to_string()),
            requested_model: model.to_string(),
            upstream_model: Some("upstream-model".to_string()),
            provider: Some("provider-1".to_string()),
            endpoint: "/v1/chat/completions".to_string(),
            status: Some(200),
            stream: true,
            outcome: "ok".to_string(),
            input_tokens: input,
            output_tokens: output,
            cache_read_tokens: Some(5),
            cost_usd: cost,
            duration_ms: Some(123),
            error: None,
        }
    }

    #[test]
    fn db_is_send_sync_clone() {
        fn assert_traits<T: Send + Sync + Clone + 'static>() {}
        assert_traits::<Db>();
    }

    #[tokio::test]
    async fn opens_creates_schema_and_permissions() {
        let tmp = TempDir::new("schema");
        let db_path = tmp.path.join("nested").join("usage.sqlite");
        let db = Db::open(&db_path).await.expect("open db");

        assert!(db_path.exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&db_path)
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }

        let conn = SqlConnection::open(&db_path).expect("open raw sqlite");
        let journal: String = conn
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .expect("journal mode");
        assert_eq!(journal.to_lowercase(), "wal");

        let mut stmt = conn
            .prepare("PRAGMA table_info(usage)")
            .expect("table_info");
        let columns: Vec<String> = stmt
            .query_map([], |row| row.get::<_, String>(1))
            .expect("query columns")
            .map(|row| row.expect("column name"))
            .collect();
        assert_eq!(
            columns,
            vec![
                "id",
                "started_at",
                "finished_at",
                "token_id",
                "route_id",
                "requested_model",
                "upstream_model",
                "provider",
                "endpoint",
                "status",
                "stream",
                "outcome",
                "input_tokens",
                "output_tokens",
                "cache_read_tokens",
                "cost_usd",
                "duration_ms",
                "error",
            ]
        );

        let index_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type = 'index' AND tbl_name = 'usage'
                   AND name IN ('idx_usage_token_started', 'idx_usage_started')",
                [],
                |row| row.get(0),
            )
            .expect("index count");
        assert_eq!(index_count, 2);

        let busy_timeout: i64 = {
            let guard = db.read_conn.lock().expect("read conn lock");
            guard
                .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
                .expect("busy_timeout")
        };
        assert_eq!(busy_timeout, 5000);
    }

    #[tokio::test]
    async fn records_usage_and_checks_monthly_budgets() {
        let tmp = TempDir::new("budget");
        let db = Db::open(&tmp.file()).await.expect("open db");
        let (month_start, month_end) = month_bounds_utc(Utc::now());
        let in_month = month_start + 1_000;

        db.insert_usage(sample_usage(
            "alice",
            "model-a",
            in_month,
            Some(100),
            Some(50),
            Some(0.5),
        ))
        .await;
        db.insert_usage(sample_usage(
            "alice",
            "model-b",
            in_month + 1,
            Some(20),
            Some(30),
            Some(0.25),
        ))
        .await;
        // Previous month: excluded from the current window.
        db.insert_usage(sample_usage(
            "alice",
            "model-a",
            month_start - 1,
            Some(9_999),
            Some(9_999),
            Some(99.0),
        ))
        .await;
        // Next month: excluded from the current window.
        db.insert_usage(sample_usage(
            "alice",
            "model-a",
            month_end,
            Some(8_888),
            Some(8_888),
            Some(88.0),
        ))
        .await;
        db.insert_usage(sample_usage(
            "bob",
            "model-a",
            in_month,
            Some(5_000),
            Some(5_000),
            Some(50.0),
        ))
        .await;
        // NULL token columns count as zero.
        db.insert_usage(sample_usage(
            "alice",
            "model-null",
            in_month,
            None,
            None,
            None,
        ))
        .await;
        db.flush().await;

        // alice: 100 + 50 + 20 + 30 = 200 tokens, USD 0.75.
        assert!(
            db.check_monthly_budget("alice", Some(100), None)
                .await
                .is_err()
        );
        assert!(
            db.check_monthly_budget("alice", Some(200), None)
                .await
                .is_err()
        );
        assert!(
            db.check_monthly_budget("alice", Some(201), None)
                .await
                .is_ok()
        );
        assert!(
            db.check_monthly_budget("alice", None, Some(0.5))
                .await
                .is_err()
        );
        assert!(
            db.check_monthly_budget("alice", None, Some(1.0))
                .await
                .is_ok()
        );
        assert!(db.check_monthly_budget("alice", None, None).await.is_ok());

        let err = db
            .check_monthly_budget("alice", Some(100), Some(0.1))
            .await
            .expect_err("both budgets exceeded");
        let msg = err.message.to_lowercase();
        assert!(msg.contains("token"));
        assert!(msg.contains("usd"));

        assert!(
            db.check_monthly_budget("bob", Some(1_000), None)
                .await
                .is_err()
        );
        assert!(
            db.check_monthly_budget("bob", Some(20_000), Some(100.0))
                .await
                .is_ok()
        );
        // No rows for this token: zero usage against non-zero budgets.
        assert!(
            db.check_monthly_budget("nobody", Some(1), Some(0.01))
                .await
                .is_ok()
        );

        let conn = SqlConnection::open(tmp.file()).expect("open raw sqlite");
        let (stream, status, input, output, cache, cost, outcome): (
            i64,
            i64,
            i64,
            i64,
            i64,
            f64,
            String,
        ) = conn
            .query_row(
                "SELECT stream, status, input_tokens, output_tokens, cache_read_tokens,
                        cost_usd, outcome
                 FROM usage
                 WHERE token_id = 'alice' AND requested_model = 'model-a' AND started_at = ?1",
                [in_month],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                    ))
                },
            )
            .expect("stored usage row");
        assert_eq!(stream, 1);
        assert_eq!(status, 200);
        assert_eq!(input, 100);
        assert_eq!(output, 50);
        assert_eq!(cache, 5);
        assert_eq!(cost, 0.5);
        assert_eq!(outcome, "ok");
    }

    #[test]
    fn month_bounds_cover_utc_calendar_month() {
        let now = Utc.with_ymd_and_hms(2025, 12, 15, 12, 30, 0).unwrap();
        let (start, end) = month_bounds_utc(now);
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

        let feb = Utc.with_ymd_and_hms(2024, 2, 29, 23, 59, 59).unwrap();
        let (feb_start, feb_end) = month_bounds_utc(feb);
        assert_eq!(
            feb_start,
            Utc.with_ymd_and_hms(2024, 2, 1, 0, 0, 0)
                .unwrap()
                .timestamp_millis()
        );
        assert_eq!(
            feb_end,
            Utc.with_ymd_and_hms(2024, 3, 1, 0, 0, 0)
                .unwrap()
                .timestamp_millis()
        );
    }
}

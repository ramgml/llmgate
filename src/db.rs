//! SQLite usage accounting and budget checks.
//! OWNER: control worker.

use std::collections::HashSet;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use chrono::{DateTime, Datelike, NaiveDate, Utc};
use rusqlite::{Connection, TransactionBehavior, params};
use tokio::sync::{mpsc, oneshot};

const WRITE_QUEUE_CAPACITY: usize = 1024;
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const INSERT_SEND_TIMEOUT: Duration = Duration::from_secs(5);
const ADMIT_TIMEOUT: Duration = Duration::from_secs(10);
const HEALTH_TIMEOUT: Duration = Duration::from_secs(2);
// Config timeouts are capped at MAX_TIMEOUT_SECS (24h), so keep stale cleanup
// safely beyond the longest possible request lifetime (24h plus a 2h margin).
// Reservations abandoned by a crashed process may persist for up to ~26h,
// which is acceptable for budget safety.
const STALE_IN_PROGRESS_MS: i64 = 26 * 60 * 60 * 1000;
const BUDGET_EXCEEDED_MESSAGE: &str = "monthly budget exceeded";
const DB_UNAVAILABLE_MESSAGE: &str = "database unavailable";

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
    error TEXT,
    reserved_tokens INTEGER NOT NULL DEFAULT 0,
    reserved_usd REAL NOT NULL DEFAULT 0.0,
    finalized INTEGER NOT NULL DEFAULT 1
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
    Admit {
        req: Box<AdmissionRequest>,
        ack: oneshot::Sender<Result<i64, AdmitError>>,
    },
    Finalize {
        row_id: i64,
        upd: Box<UsageFinalize>,
        ack: oneshot::Sender<Result<(), String>>,
    },
    #[cfg(test)]
    Flush(oneshot::Sender<()>),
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

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Reservation {
    pub tokens: u64,
    pub usd: f64,
}

#[derive(Clone, Debug, Default)]
pub struct AdmissionRequest {
    pub rec: NewUsage,
    pub token_budget: Option<u64>,
    pub usd_budget: Option<f64>,
    pub reserve: Reservation,
}

#[derive(Clone, Debug, Default)]
pub struct UsageFinalize {
    pub finished_at_ms: i64,
    pub route_id: Option<String>,
    pub upstream_model: Option<String>,
    pub provider: Option<String>,
    pub status: Option<u16>,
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
        f.write_str(BUDGET_EXCEEDED_MESSAGE)
    }
}

impl std::error::Error for BudgetExceeded {}

#[derive(Clone, Debug)]
pub enum AdmitError {
    Budget(BudgetExceeded),
    Unavailable(String),
}

impl std::fmt::Display for AdmitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AdmitError::Budget(err) => write!(f, "{err}"),
            AdmitError::Unavailable(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for AdmitError {}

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
        initialize_schema(&writer_conn)
            .with_context(|| format!("initializing usage schema in {}", path.display()))?;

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

    /// Cheap database readiness check (reads the `usage` table via the read
    /// connection so a corrupt/unavailable database file is detected). Returns
    /// `false` on any SQLite error or timeout.
    pub async fn health(&self) -> bool {
        let conn = Arc::clone(&self.read_conn);
        let query = tokio::task::spawn_blocking(move || -> rusqlite::Result<bool> {
            let conn = conn.lock().unwrap_or_else(|e| e.into_inner());
            match conn.query_row("SELECT 1 FROM usage LIMIT 1", [], |row| {
                row.get::<_, i64>(0)
            }) {
                Ok(_) | Err(rusqlite::Error::QueryReturnedNoRows) => Ok(true),
                Err(err) => Err(err),
            }
        });
        matches!(
            tokio::time::timeout(HEALTH_TIMEOUT, query).await,
            Ok(Ok(Ok(true)))
        )
    }

    /// Checks current UTC month usage for a token against optional budgets.
    ///
    /// Legacy read-only (non-reserving) budget check kept for compatibility.
    /// New admission code should use [`Db::admit`]. Any database error fails
    /// closed with a generic budget error.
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
                 WHERE token_id = ?1 AND started_at >= ?2 AND started_at < ?3
                   AND finalized = 1",
                params![token, start_ms, end_ms],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, f64>(1)?)),
            )
        })
        .await;

        let (used_tokens, used_usd) = match query {
            Ok(Ok(values)) => values,
            Ok(Err(err)) => {
                tracing::warn!(
                    error = %err,
                    token_id = %token_id,
                    "monthly budget query failed; failing closed"
                );
                return Err(BudgetExceeded {
                    message: BUDGET_EXCEEDED_MESSAGE.to_string(),
                });
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    token_id = %token_id,
                    "monthly budget query task failed; failing closed"
                );
                return Err(BudgetExceeded {
                    message: BUDGET_EXCEEDED_MESSAGE.to_string(),
                });
            }
        };

        let mut exceeded = false;
        if let Some(limit) = monthly_token_budget {
            let used = u128::try_from(used_tokens.max(0)).unwrap_or(0);
            if used > u128::from(limit) {
                exceeded = true;
            }
        }
        if let Some(limit) = monthly_usd_budget
            && (used_usd > limit || used_usd.is_nan())
        {
            exceeded = true;
        }
        if exceeded {
            Err(BudgetExceeded {
                message: BUDGET_EXCEEDED_MESSAGE.to_string(),
            })
        } else {
            Ok(())
        }
    }

    /// Atomically checks monthly budgets, reserves estimated usage, and inserts
    /// an `in_progress` row through the SQLite writer thread.
    ///
    /// Budgets reject only when `used + reservation > limit`; equality is
    /// allowed. Any database, queue, or timeout failure fails closed with
    /// [`AdmitError::Unavailable`].
    pub async fn admit(&self, req: AdmissionRequest) -> Result<i64, AdmitError> {
        let (ack_tx, ack_rx) = oneshot::channel();
        let msg = WriteMsg::Admit {
            req: Box::new(req),
            ack: ack_tx,
        };
        let result = tokio::time::timeout(ADMIT_TIMEOUT, async {
            self.tx.send(msg).await.map_err(|_| ())?;
            ack_rx.await.map_err(|_| ())
        })
        .await;
        match result {
            Ok(Ok(inner)) => inner,
            Ok(Err(())) => {
                tracing::error!("usage admission queue failed; failing closed");
                Err(AdmitError::Unavailable(DB_UNAVAILABLE_MESSAGE.to_string()))
            }
            Err(_) => {
                tracing::error!("usage admission timed out; failing closed");
                Err(AdmitError::Unavailable(DB_UNAVAILABLE_MESSAGE.to_string()))
            }
        }
    }

    /// Applies final usage fields to an admitted row and clears its reservation.
    ///
    /// Uses the bounded writer channel with `send().await` (waits for capacity
    /// rather than dropping on a full queue), then waits for the writer thread
    /// to apply the update. Queue closure or writer failure is logged; this
    /// method never panics.
    pub async fn finalize(&self, row_id: i64, upd: UsageFinalize) {
        let (ack_tx, ack_rx) = oneshot::channel();
        let msg = WriteMsg::Finalize {
            row_id,
            upd: Box::new(upd),
            ack: ack_tx,
        };
        if self.tx.send(msg).await.is_err() {
            tracing::error!(row_id, "usage writer closed; failed to finalize row");
            return;
        }
        match ack_rx.await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                tracing::error!(row_id, error = %err, "usage writer failed to finalize row");
            }
            Err(_) => {
                tracing::error!(row_id, "usage writer dropped finalize acknowledgement");
            }
        }
    }

    /// Best-effort insert of a finalized row (e.g. rejected requests); never
    /// panics. Waits on the bounded channel with a timeout and logs if the
    /// record must be dropped.
    pub async fn insert_usage(&self, rec: NewUsage) {
        let msg = WriteMsg::Insert(Box::new(rec));
        match tokio::time::timeout(INSERT_SEND_TIMEOUT, self.tx.send(msg)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                tracing::warn!("usage writer closed; dropping usage record");
            }
            Err(_) => {
                tracing::warn!("usage write queue full; dropping usage record after timeout");
            }
        }
    }

    #[cfg(test)]
    async fn flush(&self) {
        let (ack_tx, ack_rx) = oneshot::channel();
        if self.tx.send(WriteMsg::Flush(ack_tx)).await.is_ok() {
            let _ = ack_rx.await;
        }
    }
}

fn initialize_schema(conn: &Connection) -> anyhow::Result<()> {
    conn.execute_batch(SCHEMA_SQL)?;
    let mut stmt = conn.prepare("PRAGMA table_info(usage)")?;
    let existing: HashSet<String> = stmt
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<rusqlite::Result<HashSet<_>>>()?;
    drop(stmt);
    for (name, declaration) in [
        ("reserved_tokens", "INTEGER NOT NULL DEFAULT 0"),
        ("reserved_usd", "REAL NOT NULL DEFAULT 0.0"),
        ("finalized", "INTEGER NOT NULL DEFAULT 1"),
    ] {
        if !existing.contains(name) {
            conn.execute(
                &format!("ALTER TABLE usage ADD COLUMN {name} {declaration}"),
                [],
            )?;
        }
    }
    Ok(())
}

fn writer_loop(mut conn: Connection, mut rx: mpsc::Receiver<WriteMsg>) {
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
            WriteMsg::Admit { req, ack } => match admit_in_tx(&mut conn, &req) {
                Ok(Ok(row_id)) => {
                    if ack.send(Ok(row_id)).is_err() {
                        // The requester was cancelled (or timed out) before it
                        // received the row id. Finalize the admitted row so it
                        // does not stay `in_progress` with a live reservation.
                        let finished = Utc::now().timestamp_millis();
                        let upd = UsageFinalize {
                            finished_at_ms: finished,
                            route_id: req.rec.route_id.clone(),
                            upstream_model: req.rec.upstream_model.clone(),
                            provider: req.rec.provider.clone(),
                            status: None,
                            outcome: "incomplete".to_string(),
                            input_tokens: None,
                            output_tokens: None,
                            cache_read_tokens: None,
                            cost_usd: None,
                            duration_ms: Some((finished - req.rec.started_at_ms).max(0)),
                            error: Some("client_disconnect".to_string()),
                        };
                        if let Err(err) = finalize_row(&conn, row_id, &upd) {
                            tracing::error!(
                                error = %err,
                                row_id,
                                "failed to finalize cancelled admission row"
                            );
                        } else {
                            tracing::warn!(
                                row_id,
                                "admission requester cancelled; finalized row as client_disconnect"
                            );
                        }
                    }
                }
                Ok(Err(budget)) => {
                    tracing::warn!(
                        token_id = %req.rec.token_id,
                        "usage admission rejected: monthly budget exceeded"
                    );
                    let _ = ack.send(Err(AdmitError::Budget(budget)));
                }
                Err(err) => {
                    tracing::error!(
                        error = %err,
                        token_id = %req.rec.token_id,
                        "usage admission database error; failing closed"
                    );
                    let _ = ack.send(Err(AdmitError::Unavailable(
                        DB_UNAVAILABLE_MESSAGE.to_string(),
                    )));
                }
            },
            WriteMsg::Finalize { row_id, upd, ack } => match finalize_row(&conn, row_id, &upd) {
                Ok(0) => {
                    tracing::debug!(
                        row_id,
                        "usage finalize skipped: row missing or already finalized"
                    );
                    let _ = ack.send(Ok(()));
                }
                Ok(_) => {
                    let _ = ack.send(Ok(()));
                }
                Err(err) => {
                    tracing::error!(
                        error = %err,
                        row_id,
                        "failed to finalize usage row"
                    );
                    let _ = ack.send(Err(DB_UNAVAILABLE_MESSAGE.to_string()));
                }
            },
            #[cfg(test)]
            WriteMsg::Flush(ack) => {
                let _ = ack.send(());
            }
        }
    }
}

fn admit_in_tx(
    conn: &mut Connection,
    req: &AdmissionRequest,
) -> rusqlite::Result<Result<i64, BudgetExceeded>> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let now = Utc::now();
    let now_ms = now.timestamp_millis();
    let stale_before = now_ms.saturating_sub(STALE_IN_PROGRESS_MS);
    tx.execute(
        "DELETE FROM usage WHERE finalized = 0 AND started_at < ?1",
        params![stale_before],
    )?;

    if req.token_budget.is_some() || req.usd_budget.is_some() {
        let (start_ms, end_ms) = month_bounds_utc(now);
        let (used_tokens, used_usd): (i64, f64) = tx.query_row(
            "SELECT COALESCE(SUM(CASE WHEN finalized = 0 THEN reserved_tokens
                                      ELSE COALESCE(input_tokens, 0) + COALESCE(output_tokens, 0)
                                 END), 0),
                    COALESCE(SUM(CASE WHEN finalized = 0 THEN reserved_usd
                                      ELSE COALESCE(cost_usd, 0.0)
                                 END), 0.0)
             FROM usage
             WHERE token_id = ?1 AND started_at >= ?2 AND started_at < ?3",
            params![req.rec.token_id, start_ms, end_ms],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, f64>(1)?)),
        )?;

        let mut exceeded = false;
        if let Some(limit) = req.token_budget {
            let used = u128::try_from(used_tokens.max(0)).unwrap_or(0);
            if used + u128::from(req.reserve.tokens) > u128::from(limit) {
                exceeded = true;
            }
        }
        if let Some(limit) = req.usd_budget {
            let total_usd = used_usd + req.reserve.usd;
            if total_usd > limit || total_usd.is_nan() {
                exceeded = true;
            }
        }
        if exceeded {
            return Ok(Err(BudgetExceeded {
                message: BUDGET_EXCEEDED_MESSAGE.to_string(),
            }));
        }
    }

    let rec = &req.rec;
    tx.execute(
        "INSERT INTO usage (
            started_at, finished_at, token_id, route_id, requested_model,
            upstream_model, provider, endpoint, status, stream, outcome,
            input_tokens, output_tokens, cache_read_tokens, cost_usd,
            duration_ms, error, reserved_tokens, reserved_usd, finalized
         ) VALUES (
            ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'in_progress',
            ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, 0
         )",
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
            rec.input_tokens.map(u64_to_i64),
            rec.output_tokens.map(u64_to_i64),
            rec.cache_read_tokens.map(u64_to_i64),
            rec.cost_usd,
            rec.duration_ms,
            rec.error,
            u64_to_i64(req.reserve.tokens),
            req.reserve.usd,
        ],
    )?;
    let row_id = tx.last_insert_rowid();
    tx.commit()?;
    Ok(Ok(row_id))
}

fn finalize_row(conn: &Connection, row_id: i64, upd: &UsageFinalize) -> rusqlite::Result<usize> {
    conn.execute(
        "UPDATE usage SET
            finished_at = ?1,
            route_id = COALESCE(?2, route_id),
            upstream_model = COALESCE(?3, upstream_model),
            provider = COALESCE(?4, provider),
            status = ?5,
            stream = stream,
            outcome = ?6,
            input_tokens = ?7,
            output_tokens = ?8,
            cache_read_tokens = ?9,
            cost_usd = ?10,
            duration_ms = ?11,
            error = ?12,
            reserved_tokens = 0,
            reserved_usd = 0,
            finalized = 1
         WHERE id = ?13 AND finalized = 0",
        params![
            upd.finished_at_ms,
            upd.route_id,
            upd.upstream_model,
            upd.provider,
            upd.status.map(i64::from),
            upd.outcome,
            upd.input_tokens.map(u64_to_i64),
            upd.output_tokens.map(u64_to_i64),
            upd.cache_read_tokens.map(u64_to_i64),
            upd.cost_usd,
            upd.duration_ms,
            upd.error,
            row_id,
        ],
    )
}

fn insert_row(conn: &Connection, rec: &NewUsage) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO usage (
            started_at, finished_at, token_id, route_id, requested_model,
            upstream_model, provider, endpoint, status, stream, outcome,
            input_tokens, output_tokens, cache_read_tokens, cost_usd,
            duration_ms, error, reserved_tokens, reserved_usd, finalized
         ) VALUES (
            ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11,
            ?12, ?13, ?14, ?15, ?16, ?17, 0, 0.0, 1
         )",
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

    struct FinalizedRow {
        finalized: i64,
        outcome: String,
        reserved_tokens: i64,
        reserved_usd: f64,
        input: i64,
        output: i64,
        cache: i64,
        cost: f64,
        finished_at: i64,
        duration: i64,
        route: String,
        provider: String,
        upstream: String,
        status: i64,
        error: Option<String>,
    }

    fn read_usage_row(conn: &Connection, row_id: i64) -> FinalizedRow {
        conn.query_row(
            "SELECT finalized, outcome, reserved_tokens, reserved_usd, input_tokens,
                    output_tokens, cache_read_tokens, cost_usd, finished_at, duration_ms,
                    route_id, provider, upstream_model, status, error
             FROM usage WHERE id = ?1",
            [row_id],
            |row| {
                Ok(FinalizedRow {
                    finalized: row.get(0)?,
                    outcome: row.get(1)?,
                    reserved_tokens: row.get(2)?,
                    reserved_usd: row.get(3)?,
                    input: row.get(4)?,
                    output: row.get(5)?,
                    cache: row.get(6)?,
                    cost: row.get(7)?,
                    finished_at: row.get(8)?,
                    duration: row.get(9)?,
                    route: row.get(10)?,
                    provider: row.get(11)?,
                    upstream: row.get(12)?,
                    status: row.get(13)?,
                    error: row.get(14)?,
                })
            },
        )
        .expect("usage row")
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

    fn admission_request(
        token_id: &str,
        model: &str,
        started_at_ms: i64,
        reserve: Reservation,
        token_budget: Option<u64>,
        usd_budget: Option<f64>,
    ) -> AdmissionRequest {
        AdmissionRequest {
            rec: NewUsage {
                started_at_ms,
                token_id: token_id.to_string(),
                route_id: Some("route-1".to_string()),
                requested_model: model.to_string(),
                upstream_model: Some("upstream-model".to_string()),
                provider: Some("provider-1".to_string()),
                endpoint: "/v1/chat/completions".to_string(),
                stream: true,
                outcome: "in_progress".to_string(),
                ..Default::default()
            },
            token_budget,
            usd_budget,
            reserve,
        }
    }

    #[test]
    fn db_is_send_sync_clone() {
        fn assert_traits<T: Send + Sync + Clone + 'static>() {}
        assert_traits::<Db>();
    }

    #[tokio::test]
    async fn opens_creates_schema_permissions_and_health() {
        let tmp = TempDir::new("schema");
        let db_path = tmp.path.join("nested").join("usage.sqlite");
        let db = Db::open(&db_path).await.expect("open db");

        assert!(db_path.exists());
        assert!(db.health().await);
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
                "reserved_tokens",
                "reserved_usd",
                "finalized",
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
    async fn migrates_existing_database_without_new_columns() {
        let tmp = TempDir::new("migrate");
        let db_path = tmp.file();
        {
            let conn = SqlConnection::open(&db_path).expect("open old db");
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
                );
                INSERT INTO usage (started_at, token_id, requested_model, endpoint, outcome,
                                   input_tokens, output_tokens, cost_usd)
                VALUES (1000, 'old', 'model', '/v1/chat/completions', 'ok', 10, 5, 0.01);",
            )
            .expect("create old schema");
        }

        let db = Db::open(&db_path).await.expect("open migrated db");
        let conn = SqlConnection::open(&db_path).expect("open raw sqlite");
        let mut stmt = conn
            .prepare("PRAGMA table_info(usage)")
            .expect("table_info");
        let columns: HashSet<String> = stmt
            .query_map([], |row| row.get::<_, String>(1))
            .expect("query columns")
            .map(|row| row.expect("column name"))
            .collect();
        assert!(columns.contains("reserved_tokens"));
        assert!(columns.contains("reserved_usd"));
        assert!(columns.contains("finalized"));

        let (reserved_tokens, reserved_usd, finalized): (i64, f64, i64) = conn
            .query_row(
                "SELECT reserved_tokens, reserved_usd, finalized FROM usage WHERE token_id = 'old'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .expect("old row migrated defaults");
        assert_eq!(reserved_tokens, 0);
        assert_eq!(reserved_usd, 0.0);
        assert_eq!(finalized, 1);

        // New reserved in-progress rows clean up against the migrated table.
        let row_id = db
            .admit(admission_request(
                "new",
                "model",
                Utc::now().timestamp_millis(),
                Reservation {
                    tokens: 5,
                    usd: 0.1,
                },
                Some(5),
                Some(0.1),
            ))
            .await
            .expect("admit after migration");
        db.finalize(
            row_id,
            UsageFinalize {
                finished_at_ms: Utc::now().timestamp_millis(),
                outcome: "ok".to_string(),
                input_tokens: Some(2),
                output_tokens: Some(1),
                ..Default::default()
            },
        )
        .await;
    }

    #[tokio::test]
    async fn legacy_insert_usage_and_monthly_budget_window() {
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
                .is_ok()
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
            db.check_monthly_budget("alice", None, Some(0.75))
                .await
                .is_ok()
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
        assert_eq!(err.to_string(), "monthly budget exceeded");
        assert_eq!(err.message, "monthly budget exceeded");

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
        let (stream, status, input, output, cache, cost, outcome, finalized, reserved_tokens): (
            i64,
            i64,
            i64,
            i64,
            i64,
            f64,
            String,
            i64,
            i64,
        ) = conn
            .query_row(
                "SELECT stream, status, input_tokens, output_tokens, cache_read_tokens,
                        cost_usd, outcome, finalized, reserved_tokens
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
                        row.get(7)?,
                        row.get(8)?,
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
        assert_eq!(finalized, 1);
        assert_eq!(reserved_tokens, 0);
    }

    #[tokio::test]
    async fn admit_finalize_updates_row_and_replaces_reservation_with_actuals() {
        let tmp = TempDir::new("admit-finalize");
        let db = Db::open(&tmp.file()).await.expect("open db");
        let now = Utc::now().timestamp_millis();

        let row_id = db
            .admit(admission_request(
                "alice",
                "model-a",
                now,
                Reservation {
                    tokens: 50,
                    usd: 0.5,
                },
                Some(50),
                Some(0.5),
            ))
            .await
            .expect("equality with budget is allowed");

        let conn = SqlConnection::open(tmp.file()).expect("open raw sqlite");
        let (outcome, finalized, reserved_tokens, reserved_usd, route_id, upstream, status): (
            String,
            i64,
            i64,
            f64,
            String,
            String,
            Option<i64>,
        ) = conn
            .query_row(
                "SELECT outcome, finalized, reserved_tokens, reserved_usd,
                        route_id, upstream_model, status
                 FROM usage WHERE id = ?1",
                [row_id],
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
            .expect("in-progress row");
        assert_eq!(outcome, "in_progress");
        assert_eq!(finalized, 0);
        assert_eq!(reserved_tokens, 50);
        assert_eq!(reserved_usd, 0.5);
        assert_eq!(route_id, "route-1");
        assert_eq!(upstream, "upstream-model");
        assert_eq!(status, None);

        // While reserved, no more budget is available.
        let budget_err = db
            .admit(admission_request(
                "alice",
                "model-a",
                now,
                Reservation {
                    tokens: 1,
                    usd: 0.0,
                },
                Some(50),
                Some(0.5),
            ))
            .await
            .expect_err("reservation exhausts budget");
        assert!(matches!(budget_err, AdmitError::Budget(_)));
        assert_eq!(budget_err.to_string(), "monthly budget exceeded");

        db.finalize(
            row_id,
            UsageFinalize {
                finished_at_ms: now + 25,
                route_id: Some("route-final".to_string()),
                upstream_model: None,
                provider: Some("provider-final".to_string()),
                status: Some(200),
                outcome: "ok".to_string(),
                input_tokens: Some(30),
                output_tokens: Some(10),
                cache_read_tokens: Some(2),
                cost_usd: Some(0.25),
                duration_ms: Some(42),
                error: None,
            },
        )
        .await;

        let finalized_row = read_usage_row(&conn, row_id);
        assert_eq!(finalized_row.finalized, 1);
        assert_eq!(finalized_row.outcome, "ok");
        assert_eq!(finalized_row.reserved_tokens, 0);
        assert_eq!(finalized_row.reserved_usd, 0.0);
        assert_eq!(finalized_row.input, 30);
        assert_eq!(finalized_row.output, 10);
        assert_eq!(finalized_row.cache, 2);
        assert_eq!(finalized_row.cost, 0.25);
        assert_eq!(finalized_row.finished_at, now + 25);
        assert_eq!(finalized_row.duration, 42);
        assert_eq!(finalized_row.route, "route-final");
        assert_eq!(finalized_row.provider, "provider-final");
        // COALESCE preserves the admitted value when finalize leaves it None.
        assert_eq!(finalized_row.upstream, "upstream-model");
        assert_eq!(finalized_row.status, 200);

        // Actual usage is 40 tokens / USD 0.25, so a fresh 10-token / USD 0.25
        // reservation fits exactly and a larger one is rejected.
        let row2 = db
            .admit(admission_request(
                "alice",
                "model-a",
                now,
                Reservation {
                    tokens: 10,
                    usd: 0.25,
                },
                Some(50),
                Some(0.5),
            ))
            .await
            .expect("finalize freed the old reservation");
        let over = db
            .admit(admission_request(
                "alice",
                "model-a",
                now,
                Reservation {
                    tokens: 1,
                    usd: 0.0,
                },
                Some(50),
                Some(0.5),
            ))
            .await
            .expect_err("budget now exhausted");
        assert!(matches!(over, AdmitError::Budget(_)));
        db.finalize(
            row2,
            UsageFinalize {
                finished_at_ms: now + 30,
                outcome: "ok".to_string(),
                ..Default::default()
            },
        )
        .await;
    }

    #[tokio::test]
    async fn concurrent_admits_are_atomic_and_finalize_frees_reservation() {
        let tmp = TempDir::new("concurrent");
        let db = Db::open(&tmp.file()).await.expect("open db");
        let now = Utc::now().timestamp_millis();

        let mut tasks = Vec::new();
        for _ in 0..20 {
            let db = db.clone();
            tasks.push(tokio::spawn(async move {
                db.admit(admission_request(
                    "alice",
                    "model-a",
                    now,
                    Reservation {
                        tokens: 5,
                        usd: 0.0,
                    },
                    Some(10),
                    None,
                ))
                .await
            }));
        }

        let mut successes = Vec::new();
        let mut budget_rejections = 0;
        for task in tasks {
            match task.await.expect("admit task join") {
                Ok(row_id) => successes.push(row_id),
                Err(AdmitError::Budget(_)) => budget_rejections += 1,
                Err(AdmitError::Unavailable(msg)) => panic!("unexpected unavailable: {msg}"),
            }
        }
        assert_eq!(successes.len(), 2);
        assert_eq!(budget_rejections, 18);
        assert_ne!(successes[0], successes[1]);

        let conn = SqlConnection::open(tmp.file()).expect("open raw sqlite");
        let (count, reserved_sum): (i64, i64) = conn
            .query_row(
                "SELECT COUNT(*), COALESCE(SUM(reserved_tokens), 0)
                 FROM usage WHERE token_id = 'alice' AND finalized = 0",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("in-progress rows");
        assert_eq!(count, 2);
        assert_eq!(reserved_sum, 10);

        // Finalize one reserved row with only 2 actual tokens. Used becomes
        // 2 actual + 5 remaining reservation = 7, leaving room for 3.
        db.finalize(
            successes[0],
            UsageFinalize {
                finished_at_ms: now + 5,
                outcome: "ok".to_string(),
                input_tokens: Some(1),
                output_tokens: Some(1),
                cost_usd: Some(0.0),
                ..Default::default()
            },
        )
        .await;
        let next = db
            .admit(admission_request(
                "alice",
                "model-a",
                now,
                Reservation {
                    tokens: 3,
                    usd: 0.0,
                },
                Some(10),
                None,
            ))
            .await
            .expect("finalize released the reservation difference");
        db.finalize(
            next,
            UsageFinalize {
                finished_at_ms: now + 6,
                outcome: "ok".to_string(),
                ..Default::default()
            },
        )
        .await;
    }

    #[tokio::test]
    async fn stale_in_progress_rows_older_than_26h_are_removed_on_admission() {
        let tmp = TempDir::new("stale");
        let db = Db::open(&tmp.file()).await.expect("open db");
        let now = Utc::now().timestamp_millis();
        let stale_start = now - STALE_IN_PROGRESS_MS - 60_000;

        let stale_id = db
            .admit(admission_request(
                "alice",
                "model-a",
                stale_start,
                Reservation {
                    tokens: 7,
                    usd: 0.7,
                },
                None,
                None,
            ))
            .await
            .expect("insert stale reservation");

        let fresh_id = db
            .admit(admission_request(
                "alice",
                "model-a",
                now,
                Reservation {
                    tokens: 10,
                    usd: 0.0,
                },
                Some(10),
                None,
            ))
            .await
            .expect("stale reservation must not count against budget");

        let conn = SqlConnection::open(tmp.file()).expect("open raw sqlite");
        let stale_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM usage WHERE id = ?1",
                [stale_id],
                |row| row.get(0),
            )
            .expect("stale row count");
        assert_eq!(stale_count, 0);
        let fresh_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM usage WHERE id = ?1 AND finalized = 0",
                [fresh_id],
                |row| row.get(0),
            )
            .expect("fresh row count");
        assert_eq!(fresh_count, 1);
    }

    #[tokio::test]
    async fn long_running_in_progress_row_survives_cleanup_and_counts_in_budget() {
        let tmp = TempDir::new("long-running");
        let db = Db::open(&tmp.file()).await.expect("open db");
        let now = Utc::now().timestamp_millis();
        // Older than the old 2h threshold, but well within the 26h lease that
        // exceeds the maximum configured 24h request lifetime.
        let active_start = now - 3 * 60 * 60 * 1000;
        let active_id = db
            .admit(admission_request(
                "alice",
                "model-a",
                active_start,
                Reservation {
                    tokens: 5,
                    usd: 0.5,
                },
                None,
                None,
            ))
            .await
            .expect("insert long-running reservation");

        // The active 5-token / USD 0.5 reservation must still count: a 6-token
        // reservation would exceed the 10-token budget.
        let over = db
            .admit(admission_request(
                "alice",
                "model-a",
                now,
                Reservation {
                    tokens: 6,
                    usd: 0.0,
                },
                Some(10),
                Some(1.0),
            ))
            .await
            .expect_err("long-running reservation still counts against budget");
        assert!(matches!(over, AdmitError::Budget(_)));

        // Exactly filling the remaining budget succeeds, proving the old
        // reservation was neither deleted nor ignored.
        let fresh_id = db
            .admit(admission_request(
                "alice",
                "model-a",
                now,
                Reservation {
                    tokens: 5,
                    usd: 0.5,
                },
                Some(10),
                Some(1.0),
            ))
            .await
            .expect("remaining budget covers the new reservation");

        let conn = SqlConnection::open(tmp.file()).expect("open raw sqlite");
        let active_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM usage WHERE id = ?1 AND finalized = 0 AND reserved_tokens = 5",
                [active_id],
                |row| row.get(0),
            )
            .expect("long-running row count");
        assert_eq!(active_count, 1);
        let (fresh_finalized, fresh_outcome): (i64, String) = conn
            .query_row(
                "SELECT finalized, outcome FROM usage WHERE id = ?1",
                [fresh_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("fresh usage row");
        assert_eq!(fresh_finalized, 0);
        assert_eq!(fresh_outcome, "in_progress");
    }

    #[tokio::test]
    async fn duplicate_finalize_is_noop_and_keeps_original_values() {
        let tmp = TempDir::new("finalize-idempotent");
        let db = Db::open(&tmp.file()).await.expect("open db");
        let now = Utc::now().timestamp_millis();
        let row_id = db
            .admit(admission_request(
                "alice",
                "model-a",
                now,
                Reservation {
                    tokens: 20,
                    usd: 0.5,
                },
                None,
                None,
            ))
            .await
            .expect("admit row");

        db.finalize(
            row_id,
            UsageFinalize {
                finished_at_ms: now + 10,
                route_id: Some("route-first".to_string()),
                upstream_model: Some("upstream-first".to_string()),
                provider: Some("provider-first".to_string()),
                status: Some(200),
                outcome: "ok".to_string(),
                input_tokens: Some(10),
                output_tokens: Some(5),
                cache_read_tokens: Some(2),
                cost_usd: Some(0.25),
                duration_ms: Some(15),
                error: Some("first-category".to_string()),
            },
        )
        .await;

        // A duplicate finalize must be a no-op and must not overwrite the
        // original finalized values.
        db.finalize(
            row_id,
            UsageFinalize {
                finished_at_ms: now + 999,
                route_id: Some("route-second".to_string()),
                upstream_model: Some("upstream-second".to_string()),
                provider: Some("provider-second".to_string()),
                status: Some(500),
                outcome: "error".to_string(),
                input_tokens: Some(999),
                output_tokens: Some(888),
                cache_read_tokens: Some(777),
                cost_usd: Some(99.0),
                duration_ms: Some(999),
                error: Some("second-category".to_string()),
            },
        )
        .await;

        let conn = SqlConnection::open(tmp.file()).expect("open raw sqlite");
        let row = read_usage_row(&conn, row_id);
        assert_eq!(row.finalized, 1);
        assert_eq!(row.outcome, "ok");
        assert_eq!(row.reserved_tokens, 0);
        assert_eq!(row.reserved_usd, 0.0);
        assert_eq!(row.input, 10);
        assert_eq!(row.output, 5);
        assert_eq!(row.cache, 2);
        assert_eq!(row.cost, 0.25);
        assert_eq!(row.finished_at, now + 10);
        assert_eq!(row.duration, 15);
        assert_eq!(row.route, "route-first");
        assert_eq!(row.provider, "provider-first");
        assert_eq!(row.upstream, "upstream-first");
        assert_eq!(row.status, 200);
        assert_eq!(row.error.as_deref(), Some("first-category"));

        // Finalizing a missing row is also a logged no-op, not a panic/error.
        db.finalize(
            row_id + 1_000,
            UsageFinalize {
                finished_at_ms: now + 1,
                outcome: "ok".to_string(),
                ..Default::default()
            },
        )
        .await;
    }

    #[tokio::test]
    async fn over_budget_admission_inserts_no_row() {
        let tmp = TempDir::new("reject-no-row");
        let db = Db::open(&tmp.file()).await.expect("open db");
        let now = Utc::now().timestamp_millis();

        let token_err = db
            .admit(admission_request(
                "alice",
                "model-a",
                now,
                Reservation {
                    tokens: 6,
                    usd: 0.0,
                },
                Some(5),
                None,
            ))
            .await
            .expect_err("token reservation over budget");
        assert!(matches!(token_err, AdmitError::Budget(_)));
        let usd_err = db
            .admit(admission_request(
                "alice",
                "model-a",
                now,
                Reservation {
                    tokens: 0,
                    usd: 0.6,
                },
                None,
                Some(0.5),
            ))
            .await
            .expect_err("usd reservation over budget");
        assert!(matches!(usd_err, AdmitError::Budget(_)));

        let conn = SqlConnection::open(tmp.file()).expect("open raw sqlite");
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM usage", [], |row| row.get(0))
            .expect("row count");
        assert_eq!(count, 0);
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

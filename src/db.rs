//! SQLite usage accounting and budget checks.
//! OWNER: control worker. Replace stub internals with a real implementation.

use std::path::Path;

#[derive(Clone)]
pub struct Db {
    _private: (),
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

pub struct BudgetExceeded {
    pub message: String,
}

impl Db {
    pub async fn open(path: &Path) -> anyhow::Result<Db> {
        let _ = path;
        todo!("implement Db::open")
    }

    /// Checks current UTC month usage for a token against optional budgets.
    pub async fn check_monthly_budget(
        &self,
        token_id: &str,
        monthly_token_budget: Option<u64>,
        monthly_usd_budget: Option<f64>,
    ) -> Result<(), BudgetExceeded> {
        let _ = (token_id, monthly_token_budget, monthly_usd_budget);
        todo!("implement Db::check_monthly_budget")
    }

    /// Best-effort insert; must never panic on DB errors (log and continue).
    pub async fn insert_usage(&self, rec: NewUsage) {
        let _ = rec;
        todo!("implement Db::insert_usage")
    }
}

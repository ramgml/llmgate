//! Per-token RPM and concurrency limits.
//! OWNER: control worker.

use crate::config::{LimitsConfig, TokenConfig};

pub struct LimitTracker {
    _private: (),
}

pub struct LimitGuard {
    _private: (),
}

#[derive(Debug)]
pub struct LimitError {
    pub status: axum::http::StatusCode,
    pub message: String,
    pub retry_after: Option<u64>,
}

impl LimitTracker {
    pub fn new(limits: &LimitsConfig) -> Self {
        let _ = limits;
        todo!("implement LimitTracker::new")
    }

    /// Checks RPM and acquires a concurrency permit. The permit is released
    /// when LimitGuard is dropped.
    pub fn check_and_acquire(
        &self,
        token: &TokenConfig,
        limits: &LimitsConfig,
    ) -> Result<LimitGuard, LimitError> {
        let _ = (token, limits);
        todo!("implement LimitTracker::check_and_acquire")
    }
}

//! Per-token RPM and concurrency limits.
//! OWNER: control worker.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::config::{LimitsConfig, TokenConfig};

const RPM_WINDOW: Duration = Duration::from_secs(60);
const CONCURRENCY_RETRY_AFTER_SECS: u64 = 1;

pub struct LimitTracker {
    global: Mutex<GlobalSemaphore>,
    token_semaphores: Mutex<HashMap<String, TokenSemaphore>>,
    rpm_windows: Mutex<HashMap<String, VecDeque<Instant>>>,
}

struct GlobalSemaphore {
    limit: u32,
    semaphore: Arc<Semaphore>,
}

struct TokenSemaphore {
    limit: u32,
    semaphore: Arc<Semaphore>,
}

pub struct LimitGuard {
    _global: OwnedSemaphorePermit,
    _token: Option<OwnedSemaphorePermit>,
}

#[derive(Debug)]
pub struct LimitError {
    pub status: StatusCode,
    pub message: String,
    pub retry_after: Option<u64>,
}

impl LimitTracker {
    pub fn new(limits: &LimitsConfig) -> Self {
        let global_limit = limits.global_max_concurrent;
        LimitTracker {
            global: Mutex::new(GlobalSemaphore {
                limit: global_limit,
                semaphore: Arc::new(Semaphore::new(global_limit as usize)),
            }),
            token_semaphores: Mutex::new(HashMap::new()),
            rpm_windows: Mutex::new(HashMap::new()),
        }
    }

    /// Checks RPM and acquires a concurrency permit. The permit is released
    /// when LimitGuard is dropped.
    pub fn check_and_acquire(
        &self,
        token: &TokenConfig,
        limits: &LimitsConfig,
    ) -> Result<LimitGuard, LimitError> {
        let global_semaphore = self.global_semaphore(limits.global_max_concurrent);
        let global_permit = global_semaphore
            .try_acquire_owned()
            .map_err(|_| LimitError {
                status: StatusCode::TOO_MANY_REQUESTS,
                message: format!(
                    "global concurrency limit exceeded (max {})",
                    limits.global_max_concurrent
                ),
                retry_after: Some(CONCURRENCY_RETRY_AFTER_SECS),
            })?;

        let token_permit = match token.max_concurrent {
            Some(limit) => {
                let semaphore = self.token_semaphore(&token.id, limit);
                match semaphore.try_acquire_owned() {
                    Ok(permit) => Some(permit),
                    Err(_) => {
                        drop(global_permit);
                        return Err(LimitError {
                            status: StatusCode::TOO_MANY_REQUESTS,
                            message: format!(
                                "concurrency limit exceeded for token '{}' (max {})",
                                token.id, limit
                            ),
                            retry_after: Some(CONCURRENCY_RETRY_AFTER_SECS),
                        });
                    }
                }
            }
            None => None,
        };

        if let Some(rpm) = token.rpm
            && let Err(retry_after) = self.check_rpm_at(&token.id, rpm, Instant::now())
        {
            drop(token_permit);
            drop(global_permit);
            return Err(LimitError {
                status: StatusCode::TOO_MANY_REQUESTS,
                message: format!(
                    "rate limit exceeded for token '{}': {} requests per 60 seconds",
                    token.id, rpm
                ),
                retry_after: Some(retry_after),
            });
        }

        Ok(LimitGuard {
            _global: global_permit,
            _token: token_permit,
        })
    }

    fn global_semaphore(&self, limit: u32) -> Arc<Semaphore> {
        let mut state = self.global.lock().unwrap_or_else(|e| e.into_inner());
        if state.limit != limit {
            state.limit = limit;
            state.semaphore = Arc::new(Semaphore::new(limit as usize));
        }
        Arc::clone(&state.semaphore)
    }

    fn token_semaphore(&self, token_id: &str, limit: u32) -> Arc<Semaphore> {
        let mut map = self
            .token_semaphores
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        match map.get(token_id) {
            Some(existing) if existing.limit == limit => Arc::clone(&existing.semaphore),
            _ => {
                let semaphore = Arc::new(Semaphore::new(limit as usize));
                map.insert(
                    token_id.to_string(),
                    TokenSemaphore {
                        limit,
                        semaphore: Arc::clone(&semaphore),
                    },
                );
                semaphore
            }
        }
    }

    /// Checks and records one RPM slot at `now`. Rejected requests are not recorded.
    /// Returns `Err(retry_after_secs)` when the window is full.
    fn check_rpm_at(&self, token_id: &str, rpm: u32, now: Instant) -> Result<(), u64> {
        let mut windows = self.rpm_windows.lock().unwrap_or_else(|e| e.into_inner());
        let deque = windows.entry(token_id.to_string()).or_default();
        while let Some(&oldest) = deque.front() {
            if now.saturating_duration_since(oldest) >= RPM_WINDOW {
                deque.pop_front();
            } else {
                break;
            }
        }
        if rpm == 0 {
            return Err(RPM_WINDOW.as_secs());
        }
        if deque.len() >= rpm as usize {
            let retry_after = deque
                .front()
                .map(|oldest| {
                    let elapsed = now.saturating_duration_since(*oldest);
                    let remaining = RPM_WINDOW.saturating_sub(elapsed);
                    remaining.as_secs_f64().ceil().max(1.0) as u64
                })
                .unwrap_or(1)
                .min(RPM_WINDOW.as_secs());
            return Err(retry_after);
        }
        deque.push_back(now);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token(id: &str, rpm: Option<u32>, max_concurrent: Option<u32>) -> TokenConfig {
        TokenConfig {
            id: id.to_string(),
            name: None,
            token: None,
            token_sha256: None,
            enabled: true,
            expires_at: None,
            allowed_routes: Vec::new(),
            rpm,
            max_concurrent,
            monthly_token_budget: None,
            monthly_usd_budget: None,
            token_hash: None,
        }
    }

    fn limits_with_global(global_max_concurrent: u32) -> LimitsConfig {
        LimitsConfig {
            global_max_concurrent,
            ..LimitsConfig::default()
        }
    }

    #[test]
    fn tracker_and_guard_are_send_sync() {
        fn assert_traits<T: Send + Sync + 'static>() {}
        assert_traits::<LimitTracker>();
        assert_traits::<LimitGuard>();
    }

    #[tokio::test]
    async fn rpm_sliding_window_rejects_and_expires() {
        let limits = limits_with_global(8);
        let tracker = LimitTracker::new(&limits);
        let tok = token("rpm-token", Some(2), None);

        let g1 = tracker
            .check_and_acquire(&tok, &limits)
            .expect("first request within rpm");
        let g2 = tracker
            .check_and_acquire(&tok, &limits)
            .expect("second request within rpm");
        let err = tracker
            .check_and_acquire(&tok, &limits)
            .err()
            .expect("third request exceeds rpm");
        assert_eq!(err.status, StatusCode::TOO_MANY_REQUESTS);
        let retry = err.retry_after.expect("rpm retry_after");
        assert!((1..=60).contains(&retry));
        assert!(err.message.contains("rate limit"));
        // Rejected request must not consume an RPM slot.
        assert_eq!(
            tracker
                .rpm_windows
                .lock()
                .unwrap()
                .get("rpm-token")
                .map(VecDeque::len),
            Some(2)
        );
        drop(g1);
        drop(g2);

        // Deterministic sliding-window checks with a supplied clock instant.
        let tracker2 = LimitTracker::new(&limits);
        let t0 = Instant::now();
        assert!(tracker2.check_rpm_at("window", 2, t0).is_ok());
        assert!(tracker2.check_rpm_at("window", 2, t0).is_ok());
        let retry_after = tracker2
            .check_rpm_at("window", 2, t0 + Duration::from_millis(1_500))
            .expect_err("still full 1.5s later");
        assert_eq!(retry_after, 59);
        assert_eq!(
            tracker2
                .rpm_windows
                .lock()
                .unwrap()
                .get("window")
                .map(VecDeque::len),
            Some(2)
        );
        // At 60s both entries recorded at t0 expire, leaving only the new slot.
        assert!(
            tracker2
                .check_rpm_at("window", 2, t0 + Duration::from_secs(60))
                .is_ok()
        );
        assert_eq!(
            tracker2
                .rpm_windows
                .lock()
                .unwrap()
                .get("window")
                .map(VecDeque::len),
            Some(1)
        );
        // At 61.5s there is room for a second entry; the one at 60s remains.
        assert!(
            tracker2
                .check_rpm_at("window", 2, t0 + Duration::from_millis(61_500))
                .is_ok()
        );
        assert_eq!(
            tracker2
                .rpm_windows
                .lock()
                .unwrap()
                .get("window")
                .map(VecDeque::len),
            Some(2)
        );
    }

    #[tokio::test]
    async fn global_concurrency_released_on_drop() {
        let limits = limits_with_global(1);
        let tracker = LimitTracker::new(&limits);
        let a = token("a", None, None);
        let b = token("b", None, None);

        let guard = tracker
            .check_and_acquire(&a, &limits)
            .expect("first request acquires global permit");
        let err = tracker
            .check_and_acquire(&b, &limits)
            .err()
            .expect("second request rejected by global limit");
        assert_eq!(err.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(err.retry_after, Some(1));
        assert!(err.message.contains("concurrency"));

        drop(guard);
        let _next = tracker
            .check_and_acquire(&b, &limits)
            .expect("permit released on drop");
    }

    #[tokio::test]
    async fn token_concurrency_and_rejection_releases_global_permit() {
        let limits = limits_with_global(2);
        let tracker = LimitTracker::new(&limits);
        let limited = token("limited", None, Some(1));
        let other = token("other", None, None);
        let another = token("another", None, None);

        let guard = tracker
            .check_and_acquire(&limited, &limits)
            .expect("first limited request");

        // This request takes the second global slot, fails the per-token limit,
        // and must release the global permit it acquired.
        let err = tracker
            .check_and_acquire(&limited, &limits)
            .err()
            .expect("per-token concurrency rejected");
        assert_eq!(err.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(err.retry_after, Some(1));
        assert!(err.message.contains("token 'limited'"));

        let other_guard = tracker
            .check_and_acquire(&other, &limits)
            .expect("rejected attempt did not leak global permit");
        let err = tracker
            .check_and_acquire(&another, &limits)
            .err()
            .expect("global limit now full");
        assert_eq!(err.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(err.retry_after, Some(1));

        drop(other_guard);
        drop(guard);

        let _reacquired = tracker
            .check_and_acquire(&limited, &limits)
            .expect("token permit released on drop");
    }

    #[tokio::test]
    async fn concurrency_rejection_does_not_consume_rpm_slot() {
        let limits = limits_with_global(1);
        let tracker = LimitTracker::new(&limits);
        let tok = token("combo", Some(2), None);

        let guard = tracker
            .check_and_acquire(&tok, &limits)
            .expect("first request");
        // Fails global concurrency before recording RPM.
        assert!(tracker.check_and_acquire(&tok, &limits).is_err());
        assert_eq!(
            tracker
                .rpm_windows
                .lock()
                .unwrap()
                .get("combo")
                .map(VecDeque::len),
            Some(1)
        );
        drop(guard);
        // Still one RPM slot left after the concurrency-rejected attempt.
        let _next = tracker
            .check_and_acquire(&tok, &limits)
            .expect("concurrency rejection did not consume rpm");
    }
}

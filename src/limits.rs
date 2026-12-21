//! Per-token RPM and concurrency limits.
//! OWNER: control worker.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::config::{LimitsConfig, TokenConfig};
use axum::http::StatusCode;

const RPM_WINDOW: Duration = Duration::from_secs(60);
const CONCURRENCY_RETRY_AFTER_SECS: u64 = 1;

#[derive(Default)]
struct Counts {
    global_active: u32,
    token_active: HashMap<String, u32>,
}

pub struct LimitTracker {
    counts: Arc<Mutex<Counts>>,
    rpm_windows: Mutex<HashMap<String, VecDeque<Instant>>>,
}

pub struct LimitGuard {
    counts: Arc<Mutex<Counts>>,
    token_id: Option<String>,
}

#[derive(Debug)]
pub struct LimitError {
    pub status: StatusCode,
    pub message: String,
    pub retry_after: Option<u64>,
}

impl LimitTracker {
    pub fn new(limits: &LimitsConfig) -> Self {
        let _ = limits;
        LimitTracker {
            counts: Arc::new(Mutex::new(Counts::default())),
            rpm_windows: Mutex::new(HashMap::new()),
        }
    }

    /// Checks concurrency and RPM, counting the request as active until the
    /// returned guard is dropped. Limits come from the supplied config snapshot,
    /// so lowering a limit applies immediately to new requests while already
    /// active requests remain counted.
    pub fn check_and_acquire(
        &self,
        token: &TokenConfig,
        limits: &LimitsConfig,
    ) -> Result<LimitGuard, LimitError> {
        let mut counts = self.counts.lock().unwrap_or_else(|e| e.into_inner());

        if counts.global_active >= limits.global_max_concurrent {
            return Err(limit_error(
                "global concurrency limit exceeded",
                Some(CONCURRENCY_RETRY_AFTER_SECS),
            ));
        }

        let active_for_token = counts.token_active.get(&token.id).copied().unwrap_or(0);
        if let Some(limit) = token.max_concurrent
            && active_for_token >= limit
        {
            return Err(limit_error(
                "concurrency limit exceeded",
                Some(CONCURRENCY_RETRY_AFTER_SECS),
            ));
        }

        counts.global_active = counts.global_active.saturating_add(1);
        *counts.token_active.entry(token.id.clone()).or_insert(0) += 1;

        if let Some(rpm) = token.rpm
            && let Err(retry_after) = self.check_rpm_at(&token.id, rpm, Instant::now())
        {
            decrement_active(&mut counts, &token.id);
            return Err(limit_error("rate limit exceeded", Some(retry_after)));
        }
        drop(counts);

        Ok(LimitGuard {
            counts: Arc::clone(&self.counts),
            token_id: Some(token.id.clone()),
        })
    }

    /// Checks and records one RPM slot at `now`. Rejected requests are not recorded.
    /// Returns `Err(retry_after_secs)` when the window is full.
    fn check_rpm_at(&self, token_id: &str, rpm: u32, now: Instant) -> Result<(), u64> {
        if rpm == 0 {
            return Err(RPM_WINDOW.as_secs());
        }
        let mut windows = self.rpm_windows.lock().unwrap_or_else(|e| e.into_inner());
        // Drop expired timestamps for every known token so idle tokens do not
        // leave stale entries behind forever.
        windows.retain(|_, deque| {
            while let Some(&oldest) = deque.front() {
                if now.saturating_duration_since(oldest) >= RPM_WINDOW {
                    deque.pop_front();
                } else {
                    break;
                }
            }
            !deque.is_empty()
        });

        let deque = windows.entry(token_id.to_string()).or_default();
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

fn limit_error(message: &str, retry_after: Option<u64>) -> LimitError {
    LimitError {
        status: StatusCode::TOO_MANY_REQUESTS,
        message: message.to_string(),
        retry_after,
    }
}

fn decrement_active(counts: &mut Counts, token_id: &str) {
    counts.global_active = counts.global_active.saturating_sub(1);
    let remove = match counts.token_active.get_mut(token_id) {
        Some(active) => {
            *active = active.saturating_sub(1);
            *active == 0
        }
        None => false,
    };
    if remove {
        counts.token_active.remove(token_id);
    }
}

impl Drop for LimitGuard {
    fn drop(&mut self) {
        let mut counts = self.counts.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(token_id) = &self.token_id {
            decrement_active(&mut counts, token_id);
        } else {
            counts.global_active = counts.global_active.saturating_sub(1);
        }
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

    fn snapshot(tracker: &LimitTracker) -> (u32, HashMap<String, u32>) {
        let counts = tracker.counts.lock().unwrap();
        (counts.global_active, counts.token_active.clone())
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
        assert_eq!(err.message, "rate limit exceeded");
        assert!(!err.message.contains("rpm-token"));
        // Rejected request must not consume an RPM slot or active count.
        assert_eq!(
            tracker
                .rpm_windows
                .lock()
                .unwrap()
                .get("rpm-token")
                .map(VecDeque::len),
            Some(2)
        );
        assert_eq!(
            snapshot(&tracker),
            (2, HashMap::from([("rpm-token".into(), 2)]))
        );
        drop(g1);
        drop(g2);
        assert_eq!(snapshot(&tracker), (0, HashMap::new()));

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
    async fn rpm_rejection_rolls_back_active_counts() {
        let limits = limits_with_global(4);
        let tracker = LimitTracker::new(&limits);
        let tok = token("rpm-rollback", Some(1), None);

        let guard = tracker
            .check_and_acquire(&tok, &limits)
            .expect("first request");
        assert_eq!(
            snapshot(&tracker),
            (1, HashMap::from([("rpm-rollback".into(), 1)]))
        );
        let err = tracker
            .check_and_acquire(&tok, &limits)
            .err()
            .expect("second request exceeds rpm");
        assert_eq!(err.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(err.message, "rate limit exceeded");
        assert_eq!(
            snapshot(&tracker),
            (1, HashMap::from([("rpm-rollback".into(), 1)]))
        );

        drop(guard);
        assert_eq!(snapshot(&tracker), (0, HashMap::new()));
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
        assert_eq!(err.message, "global concurrency limit exceeded");
        assert!(!err.message.contains("'b'"));

        drop(guard);
        let _next = tracker
            .check_and_acquire(&b, &limits)
            .expect("permit released on drop");
        assert_eq!(snapshot(&tracker), (1, HashMap::from([("b".into(), 1)])));
    }

    #[tokio::test]
    async fn lowering_global_limit_applies_to_existing_active_requests() {
        let limits_high = limits_with_global(2);
        let tracker = LimitTracker::new(&limits_high);
        let tok = token("t", None, None);

        let guard = tracker
            .check_and_acquire(&tok, &limits_high)
            .expect("request under old limit");

        let limits_low = limits_with_global(1);
        let err = tracker
            .check_and_acquire(&tok, &limits_low)
            .err()
            .expect("active request still counts after lowering limit");
        assert_eq!(err.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(err.message, "global concurrency limit exceeded");
        assert_eq!(err.retry_after, Some(1));
        assert_eq!(snapshot(&tracker), (1, HashMap::from([("t".into(), 1)])));

        drop(guard);
        let next = tracker
            .check_and_acquire(&tok, &limits_low)
            .expect("new limit allows one request once old one finishes");
        assert_eq!(snapshot(&tracker), (1, HashMap::from([("t".into(), 1)])));
        drop(next);
        assert_eq!(snapshot(&tracker), (0, HashMap::new()));
    }

    #[tokio::test]
    async fn lowering_token_limit_applies_to_existing_active_requests() {
        let limits = limits_with_global(4);
        let tracker = LimitTracker::new(&limits);
        let token_high = token("tok", None, Some(2));
        let token_low = token("tok", None, Some(1));

        let guard = tracker
            .check_and_acquire(&token_high, &limits)
            .expect("request under old token limit");
        let err = tracker
            .check_and_acquire(&token_low, &limits)
            .err()
            .expect("active request counts against lowered token limit");
        assert_eq!(err.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(err.message, "concurrency limit exceeded");
        assert_eq!(err.retry_after, Some(1));
        assert!(!err.message.contains("tok"));

        drop(guard);
        let _next = tracker
            .check_and_acquire(&token_low, &limits)
            .expect("token limit available after drop");
    }

    #[tokio::test]
    async fn token_concurrency_rejection_releases_global_count() {
        let limits = limits_with_global(2);
        let tracker = LimitTracker::new(&limits);
        let limited = token("limited", None, Some(1));
        let other = token("other", None, None);
        let another = token("another", None, None);

        let guard = tracker
            .check_and_acquire(&limited, &limits)
            .expect("first limited request");

        // Fails per-token limit before any counts are incremented, so the
        // global slot remains available for another token.
        let err = tracker
            .check_and_acquire(&limited, &limits)
            .err()
            .expect("per-token concurrency rejected");
        assert_eq!(err.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(err.retry_after, Some(1));
        assert_eq!(err.message, "concurrency limit exceeded");

        let other_guard = tracker
            .check_and_acquire(&other, &limits)
            .expect("rejected attempt did not leak global count");
        let err = tracker
            .check_and_acquire(&another, &limits)
            .err()
            .expect("global limit now full");
        assert_eq!(err.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(err.retry_after, Some(1));
        assert_eq!(err.message, "global concurrency limit exceeded");

        assert_eq!(
            snapshot(&tracker),
            (
                2,
                HashMap::from([("limited".into(), 1), ("other".into(), 1)])
            )
        );

        drop(other_guard);
        drop(guard);
        assert_eq!(snapshot(&tracker), (0, HashMap::new()));

        let _reacquired = tracker
            .check_and_acquire(&limited, &limits)
            .expect("token count released on drop");
    }

    #[tokio::test]
    async fn token_counts_are_removed_when_zero() {
        let limits = limits_with_global(5);
        let tracker = LimitTracker::new(&limits);
        let a = token("a", None, None);
        let b = token("b", None, None);

        let a1 = tracker.check_and_acquire(&a, &limits).expect("a1");
        let a2 = tracker.check_and_acquire(&a, &limits).expect("a2");
        let b1 = tracker.check_and_acquire(&b, &limits).expect("b1");
        assert_eq!(
            snapshot(&tracker),
            (3, HashMap::from([("a".into(), 2), ("b".into(), 1)]))
        );

        drop(a1);
        assert_eq!(
            snapshot(&tracker),
            (2, HashMap::from([("a".into(), 1), ("b".into(), 1)]))
        );
        drop(a2);
        let (global, active) = snapshot(&tracker);
        assert_eq!(global, 1);
        assert!(!active.contains_key("a"));
        assert_eq!(active.get("b"), Some(&1));
        drop(b1);
        assert_eq!(snapshot(&tracker), (0, HashMap::new()));
    }

    #[tokio::test]
    async fn concurrency_rejection_does_not_consume_rpm_slot() {
        let limits = limits_with_global(1);
        let tracker = LimitTracker::new(&limits);
        let tok = token("combo", Some(2), None);

        let guard = tracker
            .check_and_acquire(&tok, &limits)
            .expect("first request");
        // Fails global concurrency before incrementing counts or recording RPM.
        let err = tracker
            .check_and_acquire(&tok, &limits)
            .err()
            .expect("global concurrency rejected");
        assert_eq!(err.message, "global concurrency limit exceeded");
        assert_eq!(
            tracker
                .rpm_windows
                .lock()
                .unwrap()
                .get("combo")
                .map(VecDeque::len),
            Some(1)
        );
        assert_eq!(
            snapshot(&tracker),
            (1, HashMap::from([("combo".into(), 1)]))
        );
        drop(guard);
        // Still one RPM slot left after the concurrency-rejected attempt.
        let next = tracker
            .check_and_acquire(&tok, &limits)
            .expect("concurrency rejection did not consume rpm");
        drop(next);
        assert_eq!(snapshot(&tracker), (0, HashMap::new()));
    }
}

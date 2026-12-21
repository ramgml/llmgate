//! HTTP router and lifecycle (startup, SIGHUP reload, graceful shutdown).
//! OWNER: core worker.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use axum::Router;
use axum::routing::{get, post};

use crate::config::Config;
use crate::db::Db;
use crate::limits::LimitTracker;
use crate::proxy;
use crate::state::AppState;

/// Build the axum router. Exposed for integration tests.
pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/v1/chat/completions", post(proxy::chat_completions))
        .route("/v1/responses", post(proxy::responses))
        .route("/v1/messages", post(proxy::messages))
        .route("/v1/models", get(proxy::list_models))
        .route("/v1/model/info", get(proxy::model_info))
        .route("/healthz", get(proxy::healthz))
        .with_state(state)
}

pub async fn run(config_path: &Path) -> anyhow::Result<()> {
    init_tracing();

    let cfg = Config::load(config_path)?;
    let db_path = PathBuf::from(&cfg.database);
    if let Some(parent) = db_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("creating database directory {}", parent.display()))?;
    }
    let db = Db::open(&db_path).await.context("opening usage database")?;
    let limits = Arc::new(LimitTracker::new(&cfg.limits));
    let connect_timeout_secs = cfg.limits.connect_timeout_secs;
    let http = build_client(connect_timeout_secs)?;

    let listen = cfg.listen.clone();
    let state = AppState::new(cfg, db, limits, http);
    let listener = tokio::net::TcpListener::bind(&listen)
        .await
        .with_context(|| format!("binding {listen}"))?;
    let local_addr = listener.local_addr().ok();
    tracing::info!(?local_addr, "llmgate listening");

    let router = build_router(state.clone());
    let reload_task = spawn_reload_task(config_path.to_path_buf(), state, connect_timeout_secs);

    let result = axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await;
    reload_task.abort();
    result.context("server error")?;
    Ok(())
}

/// Build the upstream reqwest client with no redirect following and the
/// configured connect timeout.
pub fn build_client(connect_timeout_secs: u64) -> anyhow::Result<reqwest::Client> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(connect_timeout_secs))
        .build()
        .context("building upstream HTTP client")
}

/// Apply a validated reloaded config. If the connect timeout changed, rebuild
/// and swap the HTTP client; in-flight requests keep their previous Arc<Client>.
fn apply_reload(state: &AppState, new_cfg: Config, current_connect_timeout: &mut u64) {
    let new_connect_timeout = new_cfg.limits.connect_timeout_secs;
    if new_connect_timeout != *current_connect_timeout {
        match build_client(new_connect_timeout) {
            Ok(client) => {
                state.replace_http(client);
                *current_connect_timeout = new_connect_timeout;
                tracing::info!("rebuilt upstream HTTP client after connect timeout change");
            }
            Err(err) => {
                tracing::error!("failed to rebuild upstream HTTP client: {err:#}");
            }
        }
    }
    state.replace_config(new_cfg);
}

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
}

fn spawn_reload_task(
    config_path: PathBuf,
    state: AppState,
    mut current_connect_timeout: u64,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            let mut hup = match signal(SignalKind::hangup()) {
                Ok(signal) => signal,
                Err(err) => {
                    tracing::warn!("failed to install SIGHUP handler: {err}");
                    return;
                }
            };
            loop {
                if hup.recv().await.is_none() {
                    break;
                }
                match Config::load(&config_path) {
                    Ok(new_cfg) => {
                        apply_reload(&state, new_cfg, &mut current_connect_timeout);
                        tracing::info!("configuration reloaded on SIGHUP");
                    }
                    Err(err) => {
                        tracing::error!("config reload failed, keeping previous config: {err:#}");
                    }
                }
            }
        }
        #[cfg(not(unix))]
        {
            let _ = (config_path, state, current_connect_timeout);
        }
    })
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut signal) => {
                let _ = signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    tracing::info!("shutdown signal received, draining connections");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn minimal_yaml(connect_timeout_secs: u64) -> String {
        format!(
            r#"
version: 1
limits:
  connect_timeout_secs: {connect_timeout_secs}
providers:
  - id: p
    base_url: "http://127.0.0.1:1/v1"
    auth: none
routes:
  - id: r
    match: "m"
    provider: p
    upstream_model: "m"
"#
        )
    }

    fn temp_db_path() -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "llmgate-server-test-{}-{nanos}-{n}.sqlite",
            std::process::id()
        ))
    }

    #[tokio::test]
    async fn reload_swaps_client_only_when_connect_timeout_changes() {
        let old_cfg = Config::parse_with_env(&minimal_yaml(5), |_| None).unwrap();
        let db_path = temp_db_path();
        let db = Db::open(&db_path).await.unwrap();
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                for suffix in ["", "-wal", "-shm"] {
                    let mut p = self.0.as_os_str().to_os_string();
                    p.push(suffix);
                    let _ = std::fs::remove_file(PathBuf::from(p));
                }
            }
        }
        let _cleanup = Cleanup(db_path);
        let limits = Arc::new(LimitTracker::new(&old_cfg.limits));
        let http = build_client(old_cfg.limits.connect_timeout_secs).unwrap();
        let state = AppState::new(old_cfg, db, limits, http);
        let mut current_timeout = 5u64;

        let old_client = state.http();
        let new_cfg = Config::parse_with_env(&minimal_yaml(7), |_| None).unwrap();
        apply_reload(&state, new_cfg, &mut current_timeout);
        assert_eq!(current_timeout, 7);
        assert_eq!(state.config().limits.connect_timeout_secs, 7);
        let new_client = state.http();
        assert!(!Arc::ptr_eq(&old_client, &new_client));

        let same_client_before = state.http();
        let same_cfg = Config::parse_with_env(&minimal_yaml(7), |_| None).unwrap();
        apply_reload(&state, same_cfg, &mut current_timeout);
        assert_eq!(current_timeout, 7);
        assert!(Arc::ptr_eq(&same_client_before, &state.http()));
    }
}

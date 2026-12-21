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
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(cfg.limits.connect_timeout_secs))
        .build()
        .context("building upstream HTTP client")?;

    let listen = cfg.listen.clone();
    let state = AppState::new(cfg, db, limits, http);
    let listener = tokio::net::TcpListener::bind(&listen)
        .await
        .with_context(|| format!("binding {listen}"))?;
    let local_addr = listener.local_addr().ok();
    tracing::info!(?local_addr, "llmgate listening");

    let router = build_router(state.clone());
    let reload_task = spawn_reload_task(config_path.to_path_buf(), state);

    let result = axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await;
    reload_task.abort();
    result.context("server error")?;
    Ok(())
}

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
}

fn spawn_reload_task(config_path: PathBuf, state: AppState) -> tokio::task::JoinHandle<()> {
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
                        state.replace_config(new_cfg);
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
            let _ = (config_path, state);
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

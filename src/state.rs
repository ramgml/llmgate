//! Shared application state.
//! OWNER: lead; edit only if agreed.

use std::sync::{Arc, RwLock};

use crate::config::Config;
use crate::db::Db;
use crate::limits::LimitTracker;

#[derive(Clone)]
pub struct AppState {
    config: Arc<RwLock<Arc<Config>>>,
    pub db: Db,
    pub limits: Arc<LimitTracker>,
    pub http: reqwest::Client,
}

impl AppState {
    pub fn new(cfg: Config, db: Db, limits: Arc<LimitTracker>, http: reqwest::Client) -> Self {
        Self {
            config: Arc::new(RwLock::new(Arc::new(cfg))),
            db,
            limits,
            http,
        }
    }

    pub fn config(&self) -> Arc<Config> {
        self.config.read().expect("config lock poisoned").clone()
    }

    pub fn replace_config(&self, cfg: Config) {
        *self.config.write().expect("config lock poisoned") = Arc::new(cfg);
    }
}

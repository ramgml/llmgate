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
    http: Arc<RwLock<Arc<reqwest::Client>>>,
}

impl AppState {
    pub fn new(cfg: Config, db: Db, limits: Arc<LimitTracker>, http: reqwest::Client) -> Self {
        Self {
            config: Arc::new(RwLock::new(Arc::new(cfg))),
            db,
            limits,
            http: Arc::new(RwLock::new(Arc::new(http))),
        }
    }

    pub fn config(&self) -> Arc<Config> {
        self.config.read().expect("config lock poisoned").clone()
    }

    pub fn replace_config(&self, cfg: Config) {
        *self.config.write().expect("config lock poisoned") = Arc::new(cfg);
    }

    /// Current upstream HTTP client. Cloned cheaply (Arc) so in-flight
    /// requests keep the client they started with across SIGHUP reloads.
    pub fn http(&self) -> Arc<reqwest::Client> {
        self.http.read().expect("http lock poisoned").clone()
    }

    pub fn replace_http(&self, client: reqwest::Client) {
        *self.http.write().expect("http lock poisoned") = Arc::new(client);
    }
}

//! HTTP router and lifecycle (startup, SIGHUP reload, graceful shutdown).
//! OWNER: core worker.

use std::path::Path;

pub async fn run(config_path: &Path) -> anyhow::Result<()> {
    let _ = config_path;
    todo!("implement server::run")
}

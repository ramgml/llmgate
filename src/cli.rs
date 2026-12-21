//! CLI subcommands: usage report and token hashing.
//! OWNER: control worker.

use std::path::Path;

pub async fn cmd_usage(
    config_path: &Path,
    token: Option<&str>,
    month: Option<&str>,
    json: bool,
) -> anyhow::Result<()> {
    let _ = (config_path, token, month, json);
    todo!("implement cmd_usage")
}

pub fn cmd_hash_token() -> anyhow::Result<()> {
    todo!("implement cmd_hash_token")
}

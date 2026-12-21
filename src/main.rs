use std::path::PathBuf;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "llmgate",
    version,
    about = "Lightweight self-hosted LLM gateway"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the proxy server
    Serve {
        #[arg(long, default_value = "/opt/llmgate/config.yaml")]
        config: PathBuf,
    },
    /// Validate a configuration file and resolve secrets
    ValidateConfig {
        #[arg(long, default_value = "/opt/llmgate/config.yaml")]
        config: PathBuf,
    },
    /// Show usage report from the SQLite database
    Usage {
        #[arg(long, default_value = "/opt/llmgate/config.yaml")]
        config: PathBuf,
        /// Filter by token id
        #[arg(long)]
        token: Option<String>,
        /// Month in YYYY-MM (UTC); defaults to current month
        #[arg(long)]
        month: Option<String>,
        /// Print JSON
        #[arg(long)]
        json: bool,
    },
    /// Hash a client token read from stdin (prints sha256 hex)
    HashToken,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::Serve { config } => llmgate::server::run(&config).await,
        Command::ValidateConfig { config } => {
            let cfg = llmgate::config::Config::load(&config)?;
            println!(
                "config ok: {} providers, {} routes, {} tokens, listen {}",
                cfg.providers.len(),
                cfg.routes.len(),
                cfg.tokens.len(),
                cfg.listen
            );
            Ok(())
        }
        Command::Usage {
            config,
            token,
            month,
            json,
        } => llmgate::cli::cmd_usage(&config, token.as_deref(), month.as_deref(), json).await,
        Command::HashToken => llmgate::cli::cmd_hash_token(),
    }
}

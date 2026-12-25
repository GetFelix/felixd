//! `felixd-http`: serves `felixd:http/get` and `felixd:http/fetch` to the
//! felixd agent on this node, over a Unix socket (#455).

use std::os::unix::fs::FileTypeExt;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;
use felixd_http::Http;
use felixd_http::config::Config;

#[derive(Parser)]
#[command(version, about = "Performs the felixd agent's web calls on this node")]
struct Args {
    /// The configuration: ceilings, private and plain targets, credentials.
    #[arg(long)]
    config: PathBuf,
    /// The socket to serve on, as the agent's --executor-service names it.
    #[arg(long)]
    socket: PathBuf,
    /// The agent's user id. Connections from any other user are closed unread.
    #[arg(long)]
    agent_uid: u32,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();
    let args = Args::parse();
    let http = Arc::new(Http::new(Config::read(&args.config)?)?);
    // A socket left by an earlier run is replaced; anything else at the path
    // is left alone.
    if let Ok(meta) = std::fs::symlink_metadata(&args.socket)
        && meta.file_type().is_socket()
    {
        std::fs::remove_file(&args.socket)
            .with_context(|| format!("removing {}", args.socket.display()))?;
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let listener = tokio::net::UnixListener::bind(&args.socket)
            .with_context(|| format!("binding {}", args.socket.display()))?;
        tracing::info!(socket = %args.socket.display(), "serving web calls");
        felixd_service::serve(listener, args.agent_uid, http).await?;
        Ok(())
    })
}

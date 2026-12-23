use anyhow::Result;
use clap::{Parser, Subcommand};
use std::path::PathBuf;
use tg2s3::bootstrap;
use tg2s3::config::Config;
use tg2s3::s3;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "tg2s3",
    about = "S3-compatible object storage backed by Telegram"
)]
struct Cli {
    /// Path to the TOML configuration.
    #[arg(short, long, global = true, default_value = "config.toml")]
    config: PathBuf,
    /// Bind a legacy catalog after verifying its original bot and chat.
    #[arg(long, global = true)]
    adopt_legacy_storage: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    Init,
    Serve,
    #[command(alias = "check")]
    Doctor,
    Inspect,
    Gc {
        #[arg(long)]
        limit: Option<usize>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let mut config = Config::load(&cli.config)?;
    config.adopt_legacy_storage = cli.adopt_legacy_storage;
    if !matches!(cli.command, Command::Inspect) {
        config.require_telegram()?;
    }
    if matches!(cli.command, Command::Serve) {
        config.require_access()?;
    }
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_new(&config.log)?)
        .with_target(false)
        .init();
    match cli.command {
        Command::Serve => serve(config).await,
        Command::Init | Command::Doctor | Command::Inspect => {
            let path = config.db_path.clone();
            let inspection = if matches!(cli.command, Command::Inspect) {
                bootstrap::inspect(&config).await?
            } else {
                bootstrap::prepare(config).await?.inspect().await?
            };
            let stats = inspection.catalog;
            if matches!(cli.command, Command::Init) {
                println!("initialized database: {}", path.display());
            } else if matches!(cli.command, Command::Inspect) {
                println!("database ready");
            }
            println!("SQLite integrity: ok");
            println!("buckets: {}", stats.buckets);
            println!(
                "Telegram upload attempts with unknown outcome: {}",
                stats.unknown_upload_attempts
            );
            println!("pending GC blocks: {}", stats.gc_pending);
            println!("orphaned GC blocks: {}", stats.gc_orphans);
            if let Some(due) = stats.gc_next_attempt {
                println!("earliest pending GC attempt (Unix seconds): {due}");
            }
            println!("upload spool bytes: {}", inspection.spool_bytes);
            Ok(())
        }
        Command::Gc { limit } => gc(config, limit).await,
    }
}

async fn serve(config: Config) -> Result<()> {
    let listen = config.listen;
    let engine = bootstrap::prepare(config).await?;
    let app = s3::router(engine.clone());
    tokio::spawn(engine.run_background_gc());
    let listener = tokio::net::TcpListener::bind(listen).await?;
    tracing::info!(%listen, "S3 endpoint listening");
    axum::serve(listener, app.into_make_service())
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn gc(config: Config, limit: Option<usize>) -> Result<()> {
    let limit = limit.unwrap_or(config.gc_limit);
    let engine = bootstrap::prepare(config).await?;
    let processed = engine.run_gc(limit).await?;
    println!("processed {processed} garbage records");
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let terminate = async {
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler")
                .recv()
                .await;
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

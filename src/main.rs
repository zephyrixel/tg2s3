mod inspect;

use anyhow::{Result, ensure};
use clap::{Parser, Subcommand};
use std::path::PathBuf;
use tg2s3::bootstrap;
use tg2s3::config::{Config, MAX_GC_LIMIT};
use tg2s3::db::Recovery;
use tg2s3::engine::StorageInspection;
use tg2s3::model::{GarbageRecord, MessageLocator};
use tg2s3::s3;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "tg2s3",
    version,
    about = "S3-compatible object storage backed by Telegram"
)]
struct Cli {
    /// Path to the TOML configuration.
    #[arg(short, long, global = true, default_value = "config.toml")]
    config: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Initialize the catalog and verify Telegram access.
    Init,
    /// Start the S3 gateway.
    Serve,
    /// Verify the catalog, Telegram access and cleanup permissions.
    Doctor,
    /// Inspect a stopped catalog without migration, recovery or Telegram access.
    Inspect(inspect::Inspect),
    /// Upgrade and compact a stopped SQLite catalog offline. Requires temporary disk space.
    Compact,
    /// Drain durable local packs or unblock a single failed send.
    Pack {
        #[command(subcommand)]
        action: PackAction,
    },
    /// Collect unreferenced messages or manage the local queue.
    Gc {
        /// Preview due jobs and configured routes offline.
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        limit: Option<usize>,
        #[command(subcommand)]
        action: Option<GcAction>,
    },
}

#[derive(Debug, Subcommand)]
enum PackAction {
    /// Seal and send pending packs. Reports any skipped cooldowns or failures.
    Flush,
    /// Requeue a failed pack offline. See inspect --packs for its block ID.
    Retry {
        #[arg(long)]
        id: i64,
        /// Allow retry when the previous message may already have been sent.
        #[arg(long)]
        accept_duplicate: bool,
    },
}

#[derive(Debug, Subcommand)]
enum GcAction {
    /// Requeue blocked jobs matching both filters, without deleting messages.
    Retry {
        #[arg(long)]
        storage_id: i64,
        #[arg(long)]
        reason: String,
    },
    /// Forget a queued message you have verified was already deleted remotely.
    AckDeleted {
        #[arg(long)]
        storage_id: i64,
        #[arg(long, allow_negative_numbers = true)]
        chat_id: i64,
        #[arg(long)]
        message_id: i64,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let config = Config::load(&cli.config)?;
    tracing_subscriber::fmt()
        // s3s can log entire error responses and signed request details.
        // Use our redacted request log for the protocol boundary.
        .with_env_filter(EnvFilter::try_new(&config.log)?.add_directive("s3s=off".parse()?))
        .with_target(false)
        .with_writer(std::io::stderr)
        .init();
    match cli.command {
        Command::Serve => serve(config).await,
        Command::Compact => {
            let tg2s3::config::Database::Sqlite(path) = &config.database else {
                anyhow::bail!("compact is SQLite-only. Use PostgreSQL maintenance tools");
            };
            let (before, after) = tg2s3::db::Db::compact(path).await?;
            println!("catalog bytes before={before} after={after}");
            Ok(())
        }
        Command::Init | Command::Doctor => {
            let database = config.database.clone();
            let engine = bootstrap::prepare(config).await?;
            let inspection = engine.inspect().await?;
            print_inspection(&inspection);
            if matches!(cli.command, Command::Doctor) {
                engine.check_cleanup()?;
                ensure!(
                    inspection.catalog.version_anomalies == 0,
                    "invalid object versions or delete markers"
                );
                ensure!(
                    inspection.catalog.reference_anomalies == 0,
                    "GC queue and block references disagree"
                );
            } else {
                println!("initialized database: {database}");
            }
            Ok(())
        }
        Command::Pack { action } => {
            match action {
                PackAction::Flush => {
                    bootstrap::prepare(config).await?.flush_packs().await?;
                    println!("all local packs drained");
                }
                PackAction::Retry {
                    id,
                    accept_duplicate,
                } => {
                    Recovery::RetryPack {
                        id,
                        accept_duplicate,
                    }
                    .run(&config.database)
                    .await?;
                    println!("requeued local pack {id}");
                }
            }
            Ok(())
        }
        Command::Inspect(options) => options.run(&config).await,
        Command::Gc {
            action: Some(action),
            dry_run,
            limit,
        } => {
            ensure!(
                !dry_run && limit.is_none(),
                "--dry-run and --limit are for gc without a subcommand"
            );
            let recovery = match action {
                GcAction::Retry { storage_id, reason } => Recovery::Retry { storage_id, reason },
                GcAction::AckDeleted {
                    storage_id,
                    chat_id,
                    message_id,
                } => Recovery::AckDeleted(MessageLocator {
                    storage_id,
                    chat_id,
                    message_id,
                }),
            };
            let count = recovery.run(&config.database).await?;
            println!("local GC records updated: {count}");
            Ok(())
        }
        Command::Gc { limit, dry_run, .. } => gc(config, limit, dry_run).await,
    }
}

fn checked_limit(limit: Option<usize>, config: &Config) -> Result<usize> {
    let limit = limit.unwrap_or(config.gc_limit);
    ensure!(
        (1..=MAX_GC_LIMIT).contains(&limit),
        "limit must be between 1 and {MAX_GC_LIMIT}"
    );
    Ok(limit)
}

fn print_inspection(inspection: &StorageInspection) {
    let stats = &inspection.catalog;
    println!("catalog checks: ok");
    println!("buckets: {}", stats.buckets);
    println!("visible objects: {}", stats.visible_objects);
    println!("historical data versions: {}", stats.historical_objects);
    println!("delete markers: {}", stats.delete_markers);
    println!("blocks shared by object versions: {}", stats.shared_blocks);
    println!("version anomalies: {}", stats.version_anomalies);
    if stats.ambiguous_receipts > 0 {
        println!(
            "completion receipts with uncertain ownership, discarded on upgrade: {}",
            stats.ambiguous_receipts
        );
    }
    println!(
        "Telegram upload attempts with unknown outcome: {}",
        stats.unknown_upload_attempts
    );
    println!("pending GC blocks: {}", stats.gc_pending);
    println!("blocked GC blocks: {}", stats.gc_blocked);
    println!("GC reference anomalies: {}", stats.reference_anomalies);
    if let Some(due) = stats.gc_next_attempt {
        println!("earliest pending GC attempt (Unix seconds): {due}");
    }
    let p = &inspection.packs;
    println!(
        "pending local packs: {} ({} bytes, oldest {}s)",
        p.pending, p.bytes, p.oldest_seconds
    );
    println!(
        "failed packs: {}, unknown pack sends: {}, retired bytes: {}",
        p.failed, p.unknown, p.retired_bytes
    );
}

fn print_job(job: &GarbageRecord, status: &str) {
    println!(
        "block_id={} storage_id={} chat_id={} message_id={} original={} message_date={} attempts={} {}",
        job.block_id,
        job.message.storage_id,
        job.message.chat_id,
        job.message.message_id,
        job.backend,
        job.message_date,
        job.attempts,
        status
    );
}

async fn serve(config: Config) -> Result<()> {
    config.require_access()?;
    let listen = config.listen;
    let engine = bootstrap::prepare(config).await?;
    let app = s3::router(engine.clone());
    let stop = tokio_util::sync::CancellationToken::new();
    let packs = tokio::spawn(engine.clone().run_background_packs(stop.clone()));
    tokio::spawn(engine.run_background_gc());
    let listener = tokio::net::TcpListener::bind(listen).await?;
    tracing::info!(%listen, "S3 endpoint listening");
    axum::serve(listener, app.into_make_service())
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    stop.cancel();
    packs.await?;
    Ok(())
}

async fn gc(config: Config, limit: Option<usize>, dry_run: bool) -> Result<()> {
    let limit = checked_limit(limit, &config)?;
    if dry_run {
        let jobs = bootstrap::preview_gc(&config, limit).await?;
        println!("due GC candidates: {}", jobs.len());
        for (job, action) in jobs {
            print_job(&job, &action);
        }
        return Ok(());
    }
    let report = bootstrap::prepare(config).await?.run_gc(limit).await?;
    println!(
        "completed={} retried={} blocked={} skipped={} expired_uploads={} expired_receipts={} queued={}",
        report.completed,
        report.retried,
        report.blocked,
        report.skipped,
        report.expired_uploads,
        report.expired_receipts,
        report.queued
    );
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

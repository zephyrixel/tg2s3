//! Read-only listings from a stopped catalog.
use super::{checked_limit, print_inspection, print_job};
use anyhow::Result;
use tg2s3::bootstrap;
use tg2s3::config::Config;
use tg2s3::db::{BlockedPage, CatalogSnapshot};

#[derive(Debug, clap::Args)]
pub(super) struct Inspect {
    /// List blocked messages in ascending block ID order.
    #[arg(long, group = "listing")]
    blocked: bool,
    /// List local packs, including failures and unresolved sends.
    #[arg(long, group = "listing")]
    packs: bool,
    /// List unconfirmed Telegram sends and the filenames to check in the chat.
    #[arg(long, group = "listing")]
    attempts: bool,
    #[arg(long, requires = "blocked")]
    storage_id: Option<i64>,
    #[arg(long, requires = "blocked")]
    reason: Option<String>,
    /// Resume after this block ID, or cursor for --attempts.
    #[arg(long, requires = "listing")]
    after: Option<i64>,
    #[arg(long, requires = "listing")]
    limit: Option<usize>,
}

impl Inspect {
    pub async fn run(&self, config: &Config) -> Result<()> {
        let limit = checked_limit(self.limit, config)?;
        let after = self.after.unwrap_or(0);
        let snapshot = CatalogSnapshot::open(&config.db_path).await?;
        if self.attempts {
            for job in snapshot.attempts(after, limit).await? {
                println!(
                    "cursor={} attempt_id={} storage_id={} backend={} chat_id={} bytes={} created_at={} part={} ordinal={} filename={}",
                    job.cursor,
                    job.attempt_id,
                    job.storage_id,
                    job.backend,
                    job.chat_id,
                    job.size,
                    job.created_at,
                    job.part_number,
                    job.ordinal,
                    job.filename()
                );
            }
        } else if self.packs {
            for job in snapshot.packs(after, limit).await? {
                println!(
                    "block_id={} bucket={} storage_id={} backend={} bytes={} entries={} status={} attempts={} retry_at={} reason={} attempt_id={}",
                    job.id,
                    job.bucket,
                    job.storage_id,
                    job.backend,
                    job.size,
                    job.entries,
                    job.status,
                    job.attempts,
                    job.retry_at,
                    job.error.as_deref().unwrap_or("-"),
                    job.attempt_id.as_deref().unwrap_or("-")
                );
            }
        } else if self.blocked {
            let page = BlockedPage {
                storage_id: self.storage_id,
                reason: self.reason.as_deref(),
                after,
                limit,
            };
            for job in snapshot.blocked(page).await? {
                print_job(
                    &job,
                    &format!("reason={}", job.reason.as_deref().unwrap_or("unknown")),
                );
            }
        } else {
            print_inspection(&bootstrap::inspect(config, &snapshot).await?);
        }
        Ok(())
    }
}

use super::{Db, MIGRATOR, lock_database};
use crate::model::MessageLocator;
use anyhow::{Context, Result, ensure};
use sqlx::{ConnectOptions, Connection, sqlite::SqliteConnectOptions};
use std::path::Path;

/// Local operator actions take the writer lock, but never perform startup
/// recovery, contact Telegram or create a new catalog.
pub enum Recovery {
    Retry { storage_id: i64, reason: String },
    AckDeleted(MessageLocator),
    RetryPack { id: i64, accept_duplicate: bool },
}

impl Recovery {
    pub async fn apply(self, path: &Path) -> Result<u64> {
        let path = path.canonicalize().context("open existing catalog")?;
        let _owner = lock_database(&path)?;
        let mut connection = SqliteConnectOptions::new()
            .filename(path)
            .foreign_keys(true)
            .connect()
            .await?;
        // Each action checks ownership and changes the queue in one statement.
        let result = match self {
            Self::Retry { storage_id, reason } => {
                sqlx::query(
                    "UPDATE gc_queue SET state='pending', next_attempt=unixepoch(),
                        last_error=NULL, reason=NULL
                 WHERE state='blocked' AND reason=?2 AND EXISTS (
                     SELECT 1 FROM reclaimable_blocks WHERE id=gc_queue.block_id AND storage_id=?1
                 )",
                )
                .bind(storage_id)
                .bind(reason)
                .execute(&mut connection)
                .await?
            }
            Self::RetryPack {
                id,
                accept_duplicate,
            } => {
                // Keep the old uncertain attempt for audit. A new send will
                // have a distinct attempt ID and filename.
                let result = sqlx::query(
                    "UPDATE local_packs SET status='ready', retry_at=0, attempts=0,
                        last_error=NULL, attempt_id=NULL WHERE block_id=?1
                     AND (status='failed' OR (?2 AND status='unknown'))
                     AND NOT EXISTS(SELECT 1 FROM gc_queue WHERE block_id=?1)",
                )
                .bind(id)
                .bind(accept_duplicate)
                .execute(&mut connection)
                .await?;
                ensure!(
                    result.rows_affected() == 1,
                    "no matching failed pack. An unknown send requires --accept-duplicate and may leave an extra Telegram message"
                );
                result
            }
            Self::AckDeleted(message) => {
                let result = sqlx::query(
                    "DELETE FROM telegram_blocks WHERE id=(
                        SELECT b.id FROM reclaimable_blocks b JOIN gc_queue q ON q.block_id=b.id
                        WHERE b.storage_id=?1 AND b.chat_id=?2 AND b.message_id=?3
                     )",
                )
                .bind(message.storage_id)
                .bind(message.chat_id)
                .bind(message.message_id)
                .execute(&mut connection)
                .await?;
                ensure!(
                    result.rows_affected() == 1,
                    "no unreferenced queued message matches this storage, chat and message ID"
                );
                result
            }
        };
        connection.close().await?;
        Ok(result.rows_affected())
    }
}

impl Db {
    /// Explicit offline maintenance. Avoid the time and temporary disk
    /// space of VACUUM on ordinary opens, including after an upgrade.
    pub async fn compact(path: &Path) -> Result<(i64, i64)> {
        let path = path.canonicalize().context("open existing catalog")?;
        let _owner = lock_database(&path)?;
        let mut connection = SqliteConnectOptions::new()
            .filename(path)
            .foreign_keys(true)
            .connect()
            .await?;
        let catalog: bool = sqlx::query_scalar(
            "SELECT count(*) = 2 FROM sqlite_schema WHERE type='table'
             AND name IN ('objects', 'telegram_blocks')",
        )
        .fetch_one(&mut connection)
        .await?;
        ensure!(catalog, "not a tg2s3 catalog");
        let size = "SELECT page_count * page_size FROM pragma_page_count, pragma_page_size";
        let before = sqlx::query_scalar(size).fetch_one(&mut connection).await?;
        MIGRATOR
            .run(&mut connection)
            .await
            .context("upgrade catalog before compaction")?;
        sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
            .execute(&mut connection)
            .await?;
        sqlx::query("VACUUM")
            .execute(&mut connection)
            .await
            .context("compact SQLite catalog")?;
        let after = sqlx::query_scalar(size).fetch_one(&mut connection).await?;
        connection.close().await?;
        Ok((before, after))
    }
}

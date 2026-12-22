#[path = "db/attempts.rs"]
mod attempts;
#[path = "db/bucket.rs"]
mod bucket;
#[path = "db/gc.rs"]
mod gc;
#[path = "db/multipart.rs"]
mod multipart;
#[path = "db/object.rs"]
mod object;
#[path = "db/read.rs"]
mod read;
#[path = "db/support.rs"]
mod support;
#[cfg(test)]
#[path = "db/tests.rs"]
mod tests;

use anyhow::{Context, Result, bail};
use sqlx::SqlitePool;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use std::fs::{File, OpenOptions};
use std::path::Path;
use std::sync::Arc;
use tokio::sync::Notify;

pub(crate) use attempts::BlockAttempt;
pub(crate) use read::ObjectRead;
use std::time::Duration;

#[derive(sqlx::FromRow)]
pub struct CatalogStats {
    pub buckets: i64,
    pub unknown_upload_attempts: i64,
    pub gc_pending: i64,
    pub gc_orphans: i64,
    pub gc_next_attempt: Option<i64>,
}

#[derive(Clone)]
pub struct Db {
    pub(super) pool: SqlitePool,
    _owner: Arc<File>,
    reads: Arc<read::ReadLeases>,
    gc_ready: Arc<Notify>,
}

impl Db {
    pub async fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let owner = lock_database(path)?;
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .foreign_keys(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .busy_timeout(Duration::from_secs(5));
        let pool = SqlitePoolOptions::new()
            .max_connections(8)
            .connect_with(options)
            .await
            .with_context(|| format!("connect SQLite {}", path.display()))?;
        sqlx::migrate!("./migrations")
            .run(&pool)
            .await
            .context("run SQLite migrations")?;
        // No prior sender survived acquiring the exclusive catalog lock.
        sqlx::query(
            "UPDATE telegram_upload_attempts SET state = 'unknown' WHERE state = 'sending'",
        )
        .execute(&pool)
        .await?;
        let db = Self {
            pool,
            _owner: Arc::new(owner),
            reads: Arc::default(),
            gc_ready: Arc::default(),
        };
        db.recover_interrupted_puts().await?;
        Ok(db)
    }

    pub(crate) async fn bind_storage(
        &self,
        bot_id: i64,
        chat_id: i64,
        adopt_legacy: bool,
    ) -> Result<()> {
        // WAL cannot upgrade a stale read snapshot to a writer. Take the
        // write transaction before the existence/condition lookup.
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        if let Some(binding) = sqlx::query_as::<_, (i64, i64)>(
            "SELECT bot_id, chat_id FROM telegram_storage_binding WHERE singleton = 1",
        )
        .fetch_optional(&mut *tx)
        .await?
        {
            if binding != (bot_id, chat_id) {
                bail!("verified Telegram bot or chat does not match the catalog storage binding");
            }
            return Ok(());
        }
        let foreign: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM telegram_blocks WHERE chat_id != ?1)
                 OR EXISTS(SELECT 1 FROM telegram_upload_attempts WHERE chat_id != ?1)",
        )
        .bind(chat_id)
        .fetch_one(&mut *tx)
        .await?;
        if foreign {
            bail!("legacy catalog contains blocks or upload attempts from another Telegram chat");
        }
        let legacy: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM telegram_blocks)
                 OR EXISTS(SELECT 1 FROM telegram_upload_attempts)",
        )
        .fetch_one(&mut *tx)
        .await?;
        if legacy && !adopt_legacy {
            bail!(
                "legacy catalog has no bot binding; verify the original bot and chat, then use --adopt-legacy-storage once"
            );
        }
        sqlx::query(
            "INSERT INTO telegram_storage_binding(singleton,bot_id,chat_id) VALUES(1,?1,?2)",
        )
        .bind(bot_id)
        .bind(chat_id)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    pub async fn integrity_check(&self) -> Result<String> {
        Ok(sqlx::query_scalar::<_, String>("PRAGMA integrity_check")
            .fetch_one(&self.pool)
            .await?)
    }

    pub(crate) async fn stats(&self) -> Result<CatalogStats> {
        Ok(sqlx::query_as(
            "SELECT (SELECT count(*) FROM buckets) AS buckets,
                    (SELECT count(*) FROM telegram_upload_attempts WHERE state = 'unknown') AS unknown_upload_attempts,
                    (SELECT count(*) FROM gc_queue WHERE state = 'pending') AS gc_pending,
                    (SELECT count(*) FROM gc_queue WHERE state = 'orphan') AS gc_orphans,
                    (SELECT min(next_attempt) FROM gc_queue WHERE state = 'pending') AS gc_next_attempt"
        ).fetch_one(&self.pool).await?)
    }

    /// Cheap readiness probe; unlike `integrity_check` it does not scan the
    /// whole database and is safe to call at probe frequency.
    pub async fn ping(&self) -> Result<()> {
        sqlx::query_scalar::<_, i64>("SELECT 1")
            .fetch_one(&self.pool)
            .await?;
        Ok(())
    }
}

// All tg2s3 commands use the same sidecar for a catalog. It must remain on
// the same local volume and must not be unlinked while an owner is running.
fn lock_database(path: &Path) -> Result<File> {
    let path = match path.canonicalize() {
        Ok(path) => path,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let parent = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            let filename = path.file_name().context("database path has no filename")?;
            parent.canonicalize()?.join(filename)
        }
        Err(error) => return Err(error.into()),
    };
    let mut marker = path.into_os_string();
    marker.push(".tg2s3.lock");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(marker)?;
    file.try_lock()
        .context("another tg2s3 process owns this database or its lock is unavailable")?;
    Ok(file)
}

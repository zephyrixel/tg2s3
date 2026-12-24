#[path = "db/attempts.rs"]
mod attempts;
#[path = "db/bucket.rs"]
mod bucket;
mod expiry;
#[path = "db/gc.rs"]
mod gc;
mod inspection;
#[path = "db/multipart.rs"]
mod multipart;
#[path = "db/object.rs"]
mod object;
mod packs;
#[path = "db/parts.rs"]
mod parts;
mod publication;
#[path = "db/read.rs"]
mod read;
mod recovery;
mod storage;
#[path = "db/support.rs"]
mod support;
#[cfg(test)]
#[path = "db/tests.rs"]
mod tests;

use anyhow::{Context, Result};
use sqlx::SqlitePool;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

pub(crate) use attempts::BlockAttempt;
pub use inspection::{BlockedPage, CatalogSnapshot, PackInfo, PackStats, UnknownAttempt};
pub(crate) use publication::{Part, Put, UploadTarget};
pub(crate) use read::{ObjectRead, ReadPin};
pub use recovery::Recovery;
pub(crate) use storage::StoreUsage;

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

#[derive(sqlx::FromRow)]
pub struct CatalogStats {
    pub buckets: i64,
    pub unknown_upload_attempts: i64,
    pub gc_pending: i64,
    pub gc_blocked: i64,
    pub reference_anomalies: i64,
    pub gc_next_attempt: Option<i64>,
}

#[derive(Clone)]
pub struct Db {
    pub(super) pool: SqlitePool,
    _owner: Arc<File>,
    reads: Arc<read::ReadLeases>,
    uploads: Arc<expiry::UploadLeases>,
    gc_ready: Arc<Notify>,
    bot_limits: Arc<Mutex<HashMap<i64, i64>>>,
    pub(crate) packs: Arc<crate::packing::Packs>,
}

impl Db {
    pub async fn open(path: &Path) -> Result<Self> {
        Self::open_with_packing(path, false).await
    }

    pub(crate) async fn open_with_packing(path: &Path, enabled: bool) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let canonical = catalog_path(path)?;
        let owner = lock_database(&canonical)?;
        let pack_dir = sidecar(&canonical, ".packs");
        let durable = enabled || pack_dir.try_exists()?;
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .foreign_keys(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(if durable {
                SqliteSynchronous::Full
            } else {
                SqliteSynchronous::Normal
            })
            .busy_timeout(Duration::from_secs(5));
        let pool = SqlitePoolOptions::new()
            .max_connections(8)
            .connect_with(options)
            .await
            .with_context(|| format!("connect SQLite {}", path.display()))?;
        MIGRATOR.run(&pool).await.context("run SQLite migrations")?;
        // No prior sender survived acquiring the exclusive catalog lock.
        sqlx::query(
            "UPDATE telegram_upload_attempts SET state = 'unknown' WHERE state = 'sending'",
        )
        .execute(&pool)
        .await?;
        // The catalog lock excludes other writers. Restore active limits once
        // so each temporary upload part can check its bot without SQL.
        let limits = sqlx::query_as(
            "SELECT bot_id, retry_at FROM gc_bot_limits WHERE retry_at > unixepoch()",
        )
        .fetch_all(&pool)
        .await?;
        let db = Self {
            pool,
            _owner: Arc::new(owner),
            reads: Arc::default(),
            uploads: Arc::default(),
            gc_ready: Arc::default(),
            bot_limits: Arc::new(Mutex::new(limits.into_iter().collect())),
            packs: Arc::new(crate::packing::Packs::new(pack_dir)),
        };
        db.recover_interrupted_puts().await?;
        db.recover_interrupted_parts().await?;
        db.packs.recover(&db, enabled).await?;
        Ok(db)
    }

    #[cfg(test)]
    pub(crate) fn pool(&self) -> &SqlitePool {
        &self.pool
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
fn catalog_path(path: &Path) -> Result<PathBuf> {
    Ok(match path.canonicalize() {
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
    })
}

fn lock_database(path: &Path) -> Result<File> {
    let marker = sidecar(path, ".tg2s3.lock");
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

fn sidecar(path: &Path, suffix: &str) -> std::path::PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}

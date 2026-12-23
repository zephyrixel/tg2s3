use super::{CatalogStats, Db, gc::DUE_JOBS, sidecar};
use crate::model::{DocumentKind, GarbageRecord};
use anyhow::{Context, Result, bail};
use sqlx::SqlitePool;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use std::fs::File;
use std::io::ErrorKind;
use std::path::Path;

/// A read-only view retains the shared catalog lock and any private WAL
/// copy until the last query finishes. Opening it never runs migrations.
pub struct CatalogSnapshot {
    pool: SqlitePool,
    _owner: Option<File>,
    _snapshot: Option<tempfile::TempDir>,
}

pub struct BlockedPage<'a> {
    pub storage_id: Option<i64>,
    pub reason: Option<&'a str>,
    pub after: i64,
    pub limit: usize,
}

#[derive(sqlx::FromRow)]
pub struct UnknownAttempt {
    pub cursor: i64,
    pub attempt_id: String,
    pub storage_id: i64,
    pub backend: String,
    pub chat_id: i64,
    pub size: i64,
    pub created_at: i64,
    pub part_number: i32,
    pub ordinal: i64,
    pack: bool,
}

impl UnknownAttempt {
    pub fn filename(&self) -> String {
        let kind = if self.pack {
            DocumentKind::Pack
        } else {
            DocumentKind::Part
        };
        kind.filename(&self.attempt_id)
    }
}

impl CatalogSnapshot {
    pub async fn open(path: &Path) -> Result<Self> {
        let path = path
            .canonicalize()
            .with_context(|| format!("open existing SQLite catalog {}", path.display()))?;
        // A standalone backup may have no marker. Never create one here.
        let owner = optional_sidecar(&path, ".tg2s3.lock")?;
        if let Some(file) = &owner {
            file.try_lock_shared()
                .context("another tg2s3 process owns this database")?;
        }
        // Immutable SQLite opens do not read a pending WAL. A normal WAL
        // reader can write shared memory, so isolate that case in a snapshot.
        // Keep the handle through the copy. SQLite's last connection may
        // finish checkpointing and unlink the WAL during pool shutdown.
        let wal = optional_sidecar(&path, "-wal")?;
        let options = SqliteConnectOptions::new().read_only(true);
        let (options, snapshot) = if let Some(wal) = wal
            && wal.metadata()?.len() > 0
        {
            let snapshot = tempfile::tempdir()?;
            let copy = snapshot.path().join("catalog.sqlite3");
            tokio::fs::copy(&path, &copy).await?;
            let mut log = tokio::fs::File::create(sidecar(&copy, "-wal")).await?;
            tokio::io::copy(&mut tokio::fs::File::from_std(wal), &mut log).await?;
            log.sync_all().await?;
            (options.filename(copy), Some(snapshot))
        } else {
            (options.filename(path).immutable(true), None)
        };
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await?;
        Ok(Self {
            pool,
            _owner: owner,
            _snapshot: snapshot,
        })
    }

    pub async fn stats(&self) -> Result<CatalogStats> {
        check_integrity(&self.pool).await?;
        catalog_stats(&self.pool).await
    }

    /// A cursor is local to this stopped catalog. The attempt ID remains the
    /// durable identifier even after a pack has been explicitly requeued.
    pub async fn attempts(&self, after: i64, limit: usize) -> Result<Vec<UnknownAttempt>> {
        Ok(sqlx::query_as(
            "SELECT rowid AS cursor, attempt_id, storage_id, backend, chat_id, size,
                    created_at, part_number, ordinal, upload_id LIKE 'pack-%' AS pack
             FROM telegram_upload_attempts
             WHERE state='unknown' AND rowid>? ORDER BY rowid LIMIT ?",
        )
        .bind(after)
        .bind(i64::try_from(limit)?)
        .fetch_all(&self.pool)
        .await?)
    }

    pub async fn blocked(&self, page: BlockedPage<'_>) -> Result<Vec<GarbageRecord>> {
        Ok(sqlx::query_as(
            "SELECT q.block_id, b.storage_id, b.chat_id, b.message_id, b.backend,
                    b.message_date, q.attempts, q.reason
             FROM gc_queue q JOIN telegram_blocks b ON b.id = q.block_id
             WHERE q.state = 'blocked' AND q.block_id > ?1
               AND (?2 IS NULL OR b.storage_id = ?2) AND (?3 IS NULL OR q.reason = ?3)
             ORDER BY q.block_id LIMIT ?4",
        )
        .bind(page.after)
        .bind(page.storage_id)
        .bind(page.reason)
        .bind(i64::try_from(page.limit)?)
        .fetch_all(&self.pool)
        .await?)
    }

    pub(crate) async fn due(&self, now: i64, limit: usize) -> Result<Vec<GarbageRecord>> {
        Ok(sqlx::query_as(DUE_JOBS)
            .bind(now)
            .bind(i64::try_from(limit)?)
            .fetch_all(&self.pool)
            .await?)
    }

    pub(crate) async fn bindings(&self) -> Result<Vec<(i64, String, i64)>> {
        Ok(
            sqlx::query_as("SELECT id, name, chat_id FROM telegram_storage_binding")
                .fetch_all(&self.pool)
                .await?,
        )
    }
}

impl Db {
    pub(crate) async fn verify_integrity(&self) -> Result<()> {
        check_integrity(&self.pool).await
    }

    pub(crate) async fn stats(&self) -> Result<CatalogStats> {
        catalog_stats(&self.pool).await
    }
}

fn optional_sidecar(path: &Path, suffix: &str) -> Result<Option<File>> {
    match File::open(sidecar(path, suffix)) {
        Ok(file) => Ok(Some(file)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn check_integrity(pool: &SqlitePool) -> Result<()> {
    let result: String = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_one(pool)
        .await?;
    if result != "ok" {
        bail!("SQLite integrity check failed: {result}");
    }
    if sqlx::query("PRAGMA foreign_key_check")
        .fetch_optional(pool)
        .await?
        .is_some()
    {
        bail!("SQLite foreign key check failed");
    }
    Ok(())
}

async fn catalog_stats(pool: &SqlitePool) -> Result<CatalogStats> {
    // The basic summary also works on a pre-upgrade catalog. Count the
    // symmetric difference between queued and actually unowned blocks.
    Ok(sqlx::query_as(
        "SELECT (SELECT count(*) FROM buckets) AS buckets,
                (SELECT count(*) FROM telegram_upload_attempts WHERE state = 'unknown') AS unknown_upload_attempts,
                (SELECT count(*) FROM gc_queue WHERE state = 'pending') AS gc_pending,
                (SELECT count(*) FROM gc_queue WHERE state IN ('blocked', 'orphan')) AS gc_blocked,
                (SELECT count(*) FROM telegram_blocks b
                 WHERE EXISTS(SELECT 1 FROM gc_queue WHERE block_id = b.id)
                    <> (b.staging_upload_id IS NULL
                        AND NOT EXISTS(SELECT 1 FROM object_blocks WHERE block_id = b.id)
                        AND NOT EXISTS(SELECT 1 FROM multipart_part_blocks WHERE block_id = b.id))
                    OR (b.staging_upload_id IS NOT NULL AND
                        (b.state <> 'staged' OR NOT EXISTS(
                            SELECT 1 FROM multipart_uploads WHERE upload_id = b.staging_upload_id
                        )))) AS reference_anomalies,
                (SELECT min(next_attempt) FROM gc_queue WHERE state = 'pending') AS gc_next_attempt"
    ).fetch_one(pool).await?)
}

#[derive(Default, sqlx::FromRow)]
pub struct PackStats {
    pub pending: i64,
    pub bytes: i64,
    pub oldest_seconds: i64,
    pub failed: i64,
    pub unknown: i64,
    pub retired_bytes: i64,
}

#[derive(sqlx::FromRow)]
pub struct PackInfo {
    pub id: i64,
    pub bucket: String,
    pub storage_id: i64,
    pub backend: String,
    pub size: i64,
    pub entries: i64,
    pub status: String,
    pub retry_at: i64,
    pub attempts: i64,
    pub error: Option<String>,
    pub attempt_id: Option<String>,
}

impl CatalogSnapshot {
    async fn supports_packs(&self) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='local_packs')",
        )
        .fetch_one(&self.pool)
        .await?)
    }

    pub async fn pack_stats(&self) -> Result<PackStats> {
        if !self.supports_packs().await? {
            return Ok(PackStats::default());
        }
        pack_stats(&self.pool).await
    }

    pub async fn packs(&self, after: i64, limit: usize) -> Result<Vec<PackInfo>> {
        if !self.supports_packs().await? {
            return Ok(Vec::new());
        }
        Ok(sqlx::query_as(
            "SELECT b.id, p.bucket, b.storage_id, b.backend, b.size, p.entries,
                p.status,
                max(p.retry_at, coalesce(l.retry_at,0)) AS retry_at, p.attempts,
                p.last_error AS error, p.attempt_id
             FROM local_packs p JOIN telegram_blocks b ON b.id=p.block_id
             LEFT JOIN telegram_storage_binding s ON s.id=b.storage_id
             LEFT JOIN gc_bot_limits l ON l.bot_id=s.bot_id
             WHERE p.block_id>? ORDER BY p.block_id LIMIT ?",
        )
        .bind(after)
        .bind(i64::try_from(limit)?)
        .fetch_all(&self.pool)
        .await?)
    }
}

impl Db {
    pub(crate) async fn pack_blocker(&self) -> Result<Option<(i64, String, Option<String>)>> {
        Ok(sqlx::query_as(
            "SELECT block_id, status, last_error
             FROM local_packs
             ORDER BY status IN ('failed','unknown') DESC, last_error IS NULL, block_id LIMIT 1",
        )
        .fetch_optional(&self.pool)
        .await?)
    }

    pub(crate) async fn pack_stats(&self) -> Result<PackStats> {
        pack_stats(&self.pool).await
    }
}

async fn pack_stats(pool: &SqlitePool) -> Result<PackStats> {
    Ok(sqlx::query_as(
        "SELECT count(*) FILTER (WHERE b.message_id IS NULL) AS pending,
                coalesce(sum(b.size) FILTER (WHERE b.message_id IS NULL),0) AS bytes,
                coalesce(unixepoch()-min(b.created_at) FILTER (WHERE b.message_id IS NULL),0) AS oldest_seconds,
                count(*) FILTER (WHERE p.status='failed') AS failed,
                count(*) FILTER (WHERE p.status='unknown') AS unknown,
                coalesce(sum(b.size) FILTER (WHERE p.status='retired'),0) AS retired_bytes
         FROM local_packs p JOIN telegram_blocks b ON b.id=p.block_id"
    ).fetch_one(pool).await?)
}

use super::{CatalogStats, Db, sidecar};
use anyhow::{Context, Result, bail};
use sqlx::SqlitePool;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use std::fs::File;
use std::io::ErrorKind;
use std::path::Path;

impl Db {
    pub(crate) async fn inspect(path: &Path) -> Result<CatalogStats> {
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
        let snapshot;
        let options = SqliteConnectOptions::new().read_only(true);
        let options = if let Some(wal) = wal
            && wal.metadata()?.len() > 0
        {
            snapshot = tempfile::tempdir()?;
            let copy = snapshot.path().join("catalog.sqlite3");
            tokio::fs::copy(&path, &copy).await?;
            let mut log = tokio::fs::File::create(sidecar(&copy, "-wal")).await?;
            tokio::io::copy(&mut tokio::fs::File::from_std(wal), &mut log).await?;
            options.filename(copy)
        } else {
            options.filename(path).immutable(true)
        };
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await?;
        check_integrity(&pool).await?;
        let stats = catalog_stats(&pool).await?;
        pool.close().await;
        Ok(stats)
    }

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
    Ok(())
}

async fn catalog_stats(pool: &SqlitePool) -> Result<CatalogStats> {
    Ok(sqlx::query_as(
            "SELECT (SELECT count(*) FROM buckets) AS buckets,
                    (SELECT count(*) FROM telegram_upload_attempts WHERE state = 'unknown') AS unknown_upload_attempts,
                    (SELECT count(*) FROM gc_queue WHERE state = 'pending') AS gc_pending,
                    (SELECT count(*) FROM gc_queue WHERE state = 'orphan') AS gc_orphans,
                    (SELECT min(next_attempt) FROM gc_queue WHERE state = 'pending') AS gc_next_attempt"
        ).fetch_one(pool).await?)
}

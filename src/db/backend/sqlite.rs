use super::{Catalog, Lease, Mode};
use crate::db::Db;
use anyhow::{Context, Result, bail, ensure};
use sqlx::any::AnyPoolOptions;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqliteSynchronous};
use sqlx::{AnyPool, ConnectOptions, Connection, Executor};
use std::fs::{File, OpenOptions};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use url::Url;

pub(in crate::db) static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

pub(super) async fn open(path: &Path, mode: Mode) -> Result<Catalog> {
    if mode == Mode::Serve
        && let Some(parent) = path.parent()
    {
        std::fs::create_dir_all(parent)?;
    }
    let path = if mode == Mode::Serve {
        catalog_path(path)?
    } else {
        path.canonicalize()
            .with_context(|| format!("open existing SQLite catalog {}", path.display()))?
    };
    let (owner, snapshot) = if mode == Mode::Inspect {
        read_snapshot(&path).await?
    } else {
        (Some(lock_database(&path)?), None)
    };
    let file = snapshot
        .as_ref()
        .map(|dir| dir.path().join("catalog.sqlite3"));
    let (pool, writer) =
        connect(file.as_deref().unwrap_or(&path), mode, snapshot.is_none()).await?;
    Ok(Catalog {
        pool,
        writer,
        lease: Lease::Sqlite {
            path,
            _owner: owner,
            _snapshot: snapshot,
        },
    })
}

fn sqlite_options(path: &Path) -> SqliteConnectOptions {
    SqliteConnectOptions::new()
        .filename(path)
        .foreign_keys(true)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Full)
}

async fn connect(path: &Path, mode: Mode, immutable: bool) -> Result<(AnyPool, AnyPool)> {
    if mode == Mode::Serve {
        let mut conn = sqlite_options(path)
            .create_if_missing(true)
            .connect()
            .await?;
        MIGRATOR
            .run(&mut conn)
            .await
            .context("run SQLite migrations")?;
        conn.close().await?;
    }
    let path = path.to_str().context("catalog path must be UTF-8")?;
    let mut url = Url::parse("sqlite:///")?;
    url.set_path(&path.replace('%', "%25"));
    url.set_query(Some(match mode {
        Mode::Inspect if immutable => "mode=ro&immutable=true",
        Mode::Inspect => "mode=ro",
        _ => "mode=rw",
    }));
    let writable = mode != Mode::Inspect;
    let options = AnyPoolOptions::new()
        .test_before_acquire(false)
        .after_connect(move |conn, _| {
            Box::pin(async move {
                if writable {
                    conn.execute(
                        "PRAGMA foreign_keys=ON; PRAGMA synchronous=FULL; PRAGMA busy_timeout=5000",
                    )
                    .await?;
                }
                Ok(())
            })
        });
    Ok(super::pools(options, url.as_str(), mode).await?)
}

async fn read_snapshot(path: &Path) -> Result<(Option<CatalogLock>, Option<tempfile::TempDir>)> {
    // A standalone backup may have no marker. Never create one here.
    let owner = optional_sidecar(path, ".tg2s3.lock")?;
    if let Some(file) = &owner {
        file.try_lock_shared()
            .context("another tg2s3 process owns this database")?;
    }
    // Immutable SQLite opens do not read a pending WAL. A normal WAL
    // reader can write shared memory, so isolate that case in a snapshot.
    // Keep the handle through the copy. SQLite's last connection may
    // finish checkpointing and unlink the WAL during pool shutdown.
    let wal = optional_sidecar(path, "-wal")?;
    let snapshot = if let Some(wal) = wal
        && wal.metadata()?.len() > 0
    {
        let snapshot = tempfile::tempdir()?;
        let copy = snapshot.path().join("catalog.sqlite3");
        tokio::fs::copy(path, &copy).await?;
        let mut log = tokio::fs::File::create(sidecar(&copy, "-wal")).await?;
        tokio::io::copy(&mut tokio::fs::File::from_std(wal), &mut log).await?;
        log.sync_all().await?;
        Some(snapshot)
    } else {
        None
    };
    Ok((owner.map(CatalogLock), snapshot))
}

fn optional_sidecar(path: &Path, suffix: &str) -> Result<Option<File>> {
    match File::open(sidecar(path, suffix)) {
        Ok(file) => Ok(Some(file)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub(super) async fn check(pool: &AnyPool) -> Result<()> {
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

pub(super) struct CatalogLock(File);

impl Drop for CatalogLock {
    fn drop(&mut self) {
        // Release at catalog shutdown, even if a duplicate handle is still open.
        let _ = self.0.unlock();
    }
}

fn lock_database(path: &Path) -> Result<CatalogLock> {
    let marker = sidecar(path, ".tg2s3.lock");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(marker)?;
    file.try_lock()
        .context("another tg2s3 process owns this database or its lock is unavailable")?;
    Ok(CatalogLock(file))
}

pub(super) fn sidecar(path: &Path, suffix: &str) -> std::path::PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}

impl Db {
    /// Explicit offline maintenance. Avoid the time and temporary disk
    /// space of VACUUM on ordinary opens, including after an upgrade.
    pub async fn compact(path: &Path) -> Result<(i64, i64)> {
        let path = path.canonicalize().context("open existing catalog")?;
        let _owner = lock_database(&path)?;
        let mut connection = sqlite_options(&path).connect().await?;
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

#[cfg(all(test, unix))]
#[test]
fn lock_ends_with_catalog_even_if_a_descriptor_was_inherited() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("catalog.db");
    let owner = lock_database(&path)?;
    let _duplicate = owner.0.try_clone()?;
    let reader = File::open(sidecar(&path, ".tg2s3.lock"))?;
    assert!(reader.try_lock_shared().is_err());
    drop(owner);
    reader.try_lock_shared()?;
    Ok(())
}

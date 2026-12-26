//! The pools and their catalog lock have the same lifetime. Backend-specific
//! setup stays here, while data operations share numbered SQL parameters.
mod postgres;
pub(super) mod sqlite;

use crate::config::Database;
use anyhow::Result;
use sqlx::any::AnyPoolOptions;
use sqlx::{Any, AnyPool, Transaction};
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Mode {
    Serve,
    Inspect,
    Recover,
}

enum Lease {
    Sqlite {
        path: PathBuf,
        _owner: Option<sqlite::CatalogLock>,
        _snapshot: Option<tempfile::TempDir>,
    },
    Postgres {
        _owner: Box<sqlx::PgConnection>,
    },
}

pub(super) struct Catalog {
    pub pool: AnyPool,
    pub(super) writer: AnyPool,
    lease: Lease,
}

// Transactions sharing the manifest lock must never queue in the general pool.
// A pool of one holds the slot through commit, rollback and cancellation.
// Offline commands are sequential and share a single connection.
async fn pools(options: AnyPoolOptions, url: &str, mode: Mode) -> sqlx::Result<(AnyPool, AnyPool)> {
    let writer = options.clone().max_connections(1).connect_lazy(url)?;
    let general = if mode == Mode::Serve {
        options.max_connections(7).connect(url).await?
    } else {
        writer.clone()
    };
    Ok((general, writer))
}

impl Catalog {
    pub async fn open(database: &Database, mode: Mode) -> Result<Self> {
        sqlx::any::install_default_drivers();
        match database {
            Database::Sqlite(path) => sqlite::open(path, mode).await,
            Database::Postgres(url) => postgres::open(url, mode).await,
        }
    }

    pub fn is_postgres(&self) -> bool {
        matches!(self.lease, Lease::Postgres { .. })
    }

    // SQLite has one writer even for independent statements. PostgreSQL can
    // run those in parallel, outside the manifest transaction lock.
    pub(super) fn autocommit(&self) -> &AnyPool {
        if self.is_postgres() {
            &self.pool
        } else {
            &self.writer
        }
    }

    pub async fn check(&self) -> Result<()> {
        match self.lease {
            Lease::Sqlite { .. } => sqlite::check(&self.pool).await,
            Lease::Postgres { .. } => postgres::check(&self.pool).await,
        }
    }

    pub async fn pack_dir(&self, data_dir: &Path) -> Result<PathBuf> {
        match &self.lease {
            Lease::Sqlite { path, .. } => Ok(sqlite::sidecar(path, ".packs")),
            Lease::Postgres { .. } => {
                std::fs::create_dir_all(data_dir)?;
                let id: String = sqlx::query_scalar("SELECT pack_id FROM catalog_identity")
                    .fetch_one(&self.pool)
                    .await?;
                let id = uuid::Uuid::parse_str(&id)?;
                Ok(data_dir.join(format!("postgres-{id}.packs")))
            }
        }
    }

    // Serialize manifest changes and last-reference decisions. Both backends
    // reserve the writer in the BEGIN round trip, never during Telegram I/O.
    pub(super) async fn write(&self) -> sqlx::Result<Transaction<'static, Any>> {
        self.writer
            .begin_with(if self.is_postgres() {
                "BEGIN ISOLATION LEVEL READ COMMITTED; SELECT pg_advisory_xact_lock(1952920372)"
            } else {
                "BEGIN IMMEDIATE"
            })
            .await
    }

    pub(super) async fn snapshot(&self) -> sqlx::Result<Transaction<'static, Any>> {
        self.pool
            .begin_with(if self.is_postgres() {
                "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"
            } else {
                "BEGIN"
            })
            .await
    }
}

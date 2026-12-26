// Without ANALYZE, SQLite prefers scanning an entire object's parts or
// every open pack. Keep the range index hints out of PostgreSQL statements.
macro_rules! indexed_sql {
    ($db:expr, $from:literal, $index:literal, $rest:literal) => {
        if $db.catalog.is_postgres() {
            concat!($from, $rest)
        } else {
            concat!($from, " INDEXED BY ", $index, $rest)
        }
    };
}

mod attempts;
mod backend;
mod bucket;
mod expiry;
mod gc;
mod inspection;
mod multipart;
mod object;
mod packs;
mod parts;
mod publication;
mod read;
mod recovery;
mod storage;
mod support;
mod tagging;
#[cfg(test)]
mod tests;
mod version;
mod version_listing;

use crate::config::{Config, Database};
use anyhow::Result;
use backend::{Catalog, Mode};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

pub(crate) use attempts::BlockAttempt;
pub use inspection::{BlockedPage, CatalogSnapshot, PackInfo, PackStats, UnknownAttempt};
pub(crate) use publication::{Part, Put, UploadTarget};
pub(crate) use read::{ObjectRead, ReadPin};
pub use recovery::Recovery;
pub(crate) use storage::StoreUsage;

#[derive(sqlx::FromRow)]
pub struct CatalogStats {
    pub buckets: i64,
    pub visible_objects: i64,
    pub historical_objects: i64,
    pub delete_markers: i64,
    pub shared_blocks: i64,
    pub version_anomalies: i64,
    pub ambiguous_receipts: i64,
    pub unknown_upload_attempts: i64,
    pub gc_pending: i64,
    pub gc_blocked: i64,
    pub reference_anomalies: i64,
    pub gc_next_attempt: Option<i64>,
}

#[derive(Clone)]
pub struct Db {
    catalog: Arc<Catalog>,
    pub(crate) owner_id: Arc<str>,
    reads: Arc<read::ReadLeases>,
    uploads: Arc<expiry::UploadLeases>,
    gc_ready: Arc<Notify>,
    bot_limits: Arc<Mutex<HashMap<i64, i64>>>,
    pub(crate) packs: Arc<crate::packing::Packs>,
}

impl Db {
    pub async fn open(path: &Path) -> Result<Self> {
        Self::start(&Database::Sqlite(path.to_owned()), Path::new("."), false).await
    }

    pub async fn connect(config: &Config) -> Result<Self> {
        Self::start(&config.database, &config.data_dir, config.packing_enabled()).await
    }

    async fn start(database: &Database, data_dir: &Path, enabled: bool) -> Result<Self> {
        let catalog = Catalog::open(database, Mode::Serve).await?;
        let owner_id = sqlx::query_scalar::<_, String>("SELECT owner_id FROM catalog_identity")
            .fetch_one(&catalog.pool)
            .await?;
        let pack_dir = catalog.pack_dir(data_dir).await?;
        // No prior sender survived acquiring the exclusive catalog lock.
        sqlx::query(
            "UPDATE telegram_upload_attempts SET state = 'unknown' WHERE state = 'sending'",
        )
        .execute(&catalog.pool)
        .await?;
        // The catalog lock excludes other writers. Restore active limits once
        // so each temporary upload part can check its bot without SQL.
        let limits = sqlx::query_as(
            "SELECT bot_id, retry_at FROM gc_bot_limits WHERE retry_at > unixepoch()",
        )
        .fetch_all(&catalog.pool)
        .await?;
        let db = Self {
            catalog: Arc::new(catalog),
            owner_id: owner_id.into(),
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
    pub(crate) fn pool(&self) -> &sqlx::AnyPool {
        &self.catalog.pool
    }

    /// Cheap readiness probe; unlike `integrity_check` it does not scan the
    /// whole database and is safe to call at probe frequency.
    pub async fn ping(&self) -> Result<()> {
        sqlx::query_scalar::<_, i64>("SELECT 1")
            .fetch_one(&self.catalog.pool)
            .await?;
        Ok(())
    }
}

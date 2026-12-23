use crate::block_store::Stores;
use crate::config::Config;
use crate::db::{CatalogStats, Db};
use crate::limits::TransferLimits;
use crate::request_error::RequestError;
use anyhow::Result;
use bytes::Bytes;
use futures_util::Stream;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, Semaphore};

mod bucket;
mod completion;
mod copy;
mod download;
mod gc;
pub use gc::GcReport;
mod multipart;
mod object;
mod packing;
#[cfg(test)]
mod tests;
mod transfer;

pub const MIN_MULTIPART_PART: i64 = 5 * 1024 * 1024;
pub const MAX_MULTIPART_PARTS: usize = 10_000;

pub type WriteStream = Pin<Box<dyn Stream<Item = Result<Bytes>> + Send + 'static>>;

pub struct UploadInput {
    pub(crate) stream: WriteStream,
    pub(crate) length: Option<i64>,
    pub(crate) checksums: crate::checksum::Checksums,
    pub(crate) copy_permit: Option<crate::limits::AdmissionPermit>,
}

impl UploadInput {
    pub fn new(stream: WriteStream, length: Option<i64>) -> Self {
        Self {
            stream,
            length,
            checksums: Default::default(),
            copy_permit: None,
        }
    }
}

pub struct StorageInspection {
    pub catalog: CatalogStats,
    pub spool_bytes: u64,
    pub packs: crate::db::PackStats,
}

#[derive(Clone)]
pub struct Engine {
    db: Db,
    stores: Arc<Stores>,
    pub(crate) config: Arc<Config>,
    limits: Arc<TransferLimits>,
    upload_slots: Arc<Semaphore>,
    download_slots: Arc<Semaphore>,
    gc_lock: Arc<Mutex<()>>,
}

impl Engine {
    pub(crate) fn new(config: Config, db: Db, stores: Stores, retained_spool_bytes: u64) -> Self {
        let limits = Arc::new(TransferLimits::new(&config, retained_spool_bytes));
        let slots = Arc::new(Semaphore::new(config.upload_concurrency));
        let download_slots = Arc::new(Semaphore::new(config.download_concurrency));
        Self {
            db,
            stores: Arc::new(stores),
            config: Arc::new(config),
            limits,
            upload_slots: slots,
            download_slots,
            gc_lock: Arc::new(Mutex::new(())),
        }
    }

    pub async fn inspect(&self) -> Result<StorageInspection> {
        Ok(StorageInspection {
            catalog: self.db.stats().await?,
            packs: self.db.pack_stats().await?,
            spool_bytes: self.limits.spool.reserved(),
        })
    }

    pub fn check_cleanup(&self) -> Result<()> {
        self.stores.check_cleanup()
    }

    pub(crate) async fn ready(&self) -> Result<()> {
        self.db.ping().await
    }

    pub(crate) async fn require_bucket(&self, bucket: &str) -> Result<()> {
        if !self.db.bucket_exists(bucket).await? {
            anyhow::bail!(RequestError::NoSuchBucket);
        }
        Ok(())
    }
}

pub(crate) fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

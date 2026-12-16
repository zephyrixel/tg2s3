use crate::block_store::SharedBlockStore;
use crate::config::Config;
use crate::db::Db;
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
mod download;
mod gc;
mod multipart;
mod object;
#[cfg(test)]
mod tests;
mod transfer;

pub const MIN_MULTIPART_PART: i64 = 5 * 1024 * 1024;
pub const MAX_MULTIPART_PARTS: usize = 10_000;

pub type WriteStream = Pin<Box<dyn Stream<Item = Result<Bytes>> + Send + 'static>>;

pub struct StorageInspection {
    pub buckets: usize,
    pub integrity: String,
    pub unknown_upload_attempts: i64,
}

#[derive(Clone)]
pub struct Engine {
    db: Db,
    telegram: SharedBlockStore,
    config: Arc<Config>,
    limits: Arc<TransferLimits>,
    upload_slots: Arc<Semaphore>,
    download_slots: Arc<Semaphore>,
    gc_lock: Arc<Mutex<()>>,
}

impl Engine {
    pub(crate) fn new(
        config: Config,
        db: Db,
        telegram: SharedBlockStore,
        retained_spool_bytes: u64,
    ) -> Self {
        let limits = Arc::new(TransferLimits::new(&config, retained_spool_bytes));
        let slots = Arc::new(Semaphore::new(config.upload_concurrency));
        let download_slots = Arc::new(Semaphore::new(config.download_concurrency));
        Self {
            db,
            telegram,
            config: Arc::new(config),
            limits,
            upload_slots: slots,
            download_slots,
            gc_lock: Arc::new(Mutex::new(())),
        }
    }

    pub async fn inspect(&self) -> Result<StorageInspection> {
        Ok(StorageInspection {
            buckets: self.db.list_buckets().await?.len(),
            integrity: self.db.integrity_check().await?,
            unknown_upload_attempts: self.db.unknown_upload_attempts().await?,
        })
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

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

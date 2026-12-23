//! Durable, append-only Telegram documents. A committed prefix is immutable.
//! The catalog owns the files. Temporary Telegram upload sessions never do.
mod files;
mod local;
mod session;
mod worker;
pub(crate) use session::{SEGMENT, Session};
pub(crate) use worker::Worker;

use crate::block_store::Store;
use crate::config::Config;
use crate::model::TelegramBackend;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, Notify, Semaphore};
use uuid::Uuid;

#[derive(Debug, Clone, Copy)]
pub(crate) enum Problem {
    Unknown,
    Refused,
    Limited,
    Expired,
    Temporary,
}

pub(crate) type PackInput = Box<dyn tokio::io::AsyncBufRead + Send + Unpin>;

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub(crate) struct Packs {
    directory: PathBuf,
    // Serialize the local append + catalog handoff with sealing and unlink.
    // No client or Telegram I/O happens while holding this lock.
    pub pending: Mutex<u64>,
    pub worker: Mutex<()>,
    pub changed: Notify,
    pub buffers: Arc<Semaphore>,
}

impl Packs {
    pub fn new(directory: PathBuf) -> Self {
        Self {
            directory,
            pending: Mutex::new(0),
            worker: Mutex::default(),
            changed: Notify::new(),
            buffers: Arc::new(Semaphore::new(32 * 1024 * 1024)),
        }
    }
}

pub(crate) struct Destination {
    pub bucket: String,
    pub lane: String,
    pub storage_id: i64,
    pub chat_id: i64,
    pub backend: TelegramBackend,
    pub target: u64,
}

impl Destination {
    pub fn select(
        config: &Config,
        store: &Store,
        bucket: &str,
        upload: &str,
        number: i32,
        size: u64,
    ) -> Option<Self> {
        if !config.pack_bucket(bucket) {
            return None;
        }
        let config = &config.packing;
        let chunk = (store.chunk_size as u64).min(config.max_pending_bytes);
        if size == 0 || size > chunk {
            return None;
        }
        // Part 1 below the S3 minimum can only be published by itself.
        let (lane, target) = if size <= config.max_file_size
            && (number == 0 || number == 1 && size < crate::engine::MIN_MULTIPART_PART as u64)
        {
            (String::new(), config.target_size.min(chunk))
        } else if number > 0 && size <= chunk / 2 {
            (upload.to_owned(), chunk)
        } else {
            return None;
        };
        Some(Self {
            bucket: bucket.to_owned(),
            lane,
            target,
            storage_id: store.id,
            chat_id: store.chat_id,
            backend: store.client.active_backend(),
        })
    }
}

pub(crate) struct Append {
    pub id: i64,
    pub token: Uuid,
    pub offset: u64,
    pub entries: u32,
}

#[derive(Debug)]
pub(crate) struct Pack {
    pub id: i64,
    pub token: Uuid,
    pub storage_id: i64,
    pub backend: TelegramBackend,
    pub size: u64,
    pub open: bool,
}

//! Durable, append-only Telegram documents. A committed prefix is immutable.
//! The catalog owns the files. Temporary Telegram upload sessions never do.
mod files;
mod local;
mod session;
mod worker;
pub(crate) use crate::transfer::segments::SEGMENT;
pub(crate) use files::AppendFile;
pub(crate) use local::AppendPermit;
use session::Session;
pub(crate) use worker::Worker;

use crate::block_store::Store;
use crate::config::Config;
use crate::model::TelegramBackend;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, Notify};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Debug, Clone, Copy)]
pub(crate) enum Problem {
    Unknown,
    Refused,
    Limited,
    Repair,
    Expired,
    Temporary,
}

impl Problem {
    /// Keep worker events and the stored recovery reason searchable together.
    pub fn reason(self) -> &'static str {
        match self {
            Self::Unknown => "unconfirmed_send",
            Self::Refused => "request_rejected",
            Self::Limited => "rate_limited",
            Self::Repair => "missing_segment",
            Self::Expired => "session_expired",
            Self::Temporary => "temporary_upload",
        }
    }
}

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub(crate) const APPEND_BUFFER: usize = 128 * 1024;

#[derive(Clone, PartialEq)]
enum Writer {
    Upload(String),
    Bucket(String),
}

/// Committed local bytes plus reservations. A writer owns only the suffix
/// beyond the catalog size. The process lock makes reservations ephemeral.
#[derive(Default)]
struct Pending {
    bytes: u64,
    pressure: bool,
    writers: HashMap<i64, (Writer, u64)>,
    previews: HashMap<i64, Preview>,
}

/// A flushed suffix can feed temporary RPCs. Rollback invalidates every
/// session that saw it, including jobs still running in the background.
#[derive(Clone, Default)]
struct Preview {
    end: u64,
    scheduled: bool,
    rollback: CancellationToken,
}

impl Pending {
    fn busy(&self) -> Vec<i64> {
        self.writers.keys().copied().collect()
    }
}

pub(crate) struct Packs {
    directory: PathBuf,
    pending: Arc<Mutex<Pending>>,
    released: Notify,
    pub worker: Mutex<()>,
    pub changed: Notify,
}

impl Packs {
    pub fn new(directory: PathBuf) -> Self {
        Self {
            directory,
            pending: Arc::default(),
            released: Notify::new(),
            worker: Mutex::default(),
            changed: Notify::new(),
        }
    }

    pub async fn preview(&self, id: i64, end: u64) {
        let mut state = self.pending.lock().await;
        let preview = state.previews.entry(id).or_default();
        preview.end = end;
        if !preview.scheduled {
            preview.scheduled = true;
            self.changed.notify_one();
        }
    }

    pub async fn bytes(&self) -> u64 {
        self.pending.lock().await.bytes
    }
}

pub(crate) struct Destination {
    pub bucket: String,
    pub upload: String,
    pub number: i32,
    pub offset: i64,
    pub storage_id: i64,
    pub chat_id: i64,
    pub backend: TelegramBackend,
    pub size: u64,
    pub target: u64,
}

impl Destination {
    pub fn select(
        config: &Config,
        store: &Store,
        bucket: &str,
        upload: &str,
        number: i32,
        offset: i64,
        size: u64,
    ) -> Option<Self> {
        let target = (store.document_size as u64).min(config.packing.max_pending_bytes);
        // A full document has nothing to gain from sharing an append file.
        if !config.pack_bucket(bucket) || size == 0 || size >= target {
            return None;
        }
        Some(Self {
            bucket: bucket.to_owned(),
            upload: upload.to_owned(),
            number,
            offset,
            size,
            target,
            storage_id: store.id,
            chat_id: store.chat_id,
            backend: store.client.active_backend(),
        })
    }

    pub fn buffered_put(&self) -> bool {
        self.number == 0 && self.offset == 0 && self.size <= APPEND_BUFFER as u64
    }

    // Already buffered PUTs can queue on a single bucket tail without
    // waiting for another client to finish transmitting its body.
    fn writer(&self) -> Writer {
        if self.buffered_put() {
            Writer::Bucket(self.bucket.clone())
        } else {
            Writer::Upload(self.upload.clone())
        }
    }

    pub fn lane(&self) -> &str {
        if self.number == 0 { "" } else { &self.upload }
    }
}

pub(crate) struct Append {
    pub id: i64,
    pub token: Uuid,
    pub offset: u64,
    pub size: u64,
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

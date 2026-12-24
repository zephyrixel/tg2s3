use crate::config::{DeleteBackend, TelegramConfig};
use crate::model::{DocumentRef, GarbageRecord, RemoteDocument, TelegramBackend};
use crate::telegram::{ChatCheck, PreparedDocument};
use crate::transfer::SendSchedule;
use anyhow::{Result, anyhow};
use bytes::Bytes;
use futures_util::{Stream, future::BoxFuture};
use std::{collections::HashMap, ops::Range, pin::Pin, sync::Arc};
use tokio::io::AsyncRead;

pub type UploadReader = Pin<Box<dyn AsyncRead + Send + Unpin + 'static>>;
pub type DownloadStream = Pin<Box<dyn Stream<Item = Result<Bytes>> + Send + 'static>>;

/// A send can have a confirmed message ID even if the returned media is unusable.
#[derive(Debug)]
pub struct SentMessage {
    pub message_id: i64,
    pub message_date: i64,
    pub document: Result<StoredDocument>,
}

impl SentMessage {
    pub(crate) fn validate(self, expected: i64) -> Result<RemoteDocument> {
        let document = self.document?;
        if let Some(size) = document.file_size {
            anyhow::ensure!(
                size == expected,
                "Telegram stored chunk with size {size}, expected {expected}"
            );
        }
        Ok(RemoteDocument {
            message_id: self.message_id,
            message_date: self.message_date,
            document_id: document.document_id,
            file_id: document.file_id,
            file_unique_id: document.file_unique_id,
        })
    }
}

#[derive(Debug)]
pub struct StoredDocument {
    pub document_id: Option<i64>,
    pub file_id: String,
    pub file_unique_id: String,
    pub file_size: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BlockReason {
    WindowExpired,
    PermissionDenied,
    IdentityMismatch,
    Unavailable,
    InvalidMessage,
    Rejected,
}

impl BlockReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::WindowExpired => "window_expired",
            Self::PermissionDenied => "permission_denied",
            Self::IdentityMismatch => "identity_mismatch",
            Self::Unavailable => "backend_unavailable",
            Self::InvalidMessage => "invalid_message",
            Self::Rejected => "request_rejected",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeleteError {
    Transient,
    RateLimited(u64),
    Blocked(BlockReason),
    /// A known batch limitation or one bad message. Only these allow splitting.
    Split,
}

pub(crate) type DeleteResult = Result<(), DeleteError>;

pub(crate) type SharedBlockStore = Arc<dyn BlockStore>;

/// Read a half-open byte range of one immutable remote document. A cache
/// can wrap this interface independently of S3 manifests, uploads and GC.
/// The caller already holds one slot. Extra reads may only borrow spare slots.
pub(crate) trait DocumentReader: Send + Sync {
    fn read<'a>(
        &'a self,
        document: DocumentRef<'a>,
        range: Range<i64>,
        slots: Arc<tokio::sync::Semaphore>,
    ) -> BoxFuture<'a, Result<DownloadStream>>;
}

/// Backend contract for byte transfer and garbage collection. Deleting a missing
/// block is success; upload errors are not assumed safe to retry.
pub(crate) trait BlockStore: DocumentReader {
    fn active_backend(&self) -> TelegramBackend;

    fn prepare_stream<'a>(
        &'a self,
        reader: UploadReader,
        size: u64,
        filename: &'a str,
    ) -> BoxFuture<'a, Result<PreparedDocument>>;

    fn save_stream_part(
        &self,
        file_id: i64,
        index: i32,
        total: i32,
        bytes: Vec<u8>,
    ) -> BoxFuture<'_, Result<()>>;

    fn send<'a>(
        &'a self,
        document: PreparedDocument,
        filename: &'a str,
    ) -> BoxFuture<'a, Result<SentMessage>>;

    fn delete_messages<'a>(
        &'a self,
        backend: TelegramBackend,
        chat_id: i64,
        message_ids: &'a [i64],
    ) -> BoxFuture<'a, DeleteResult>;
}

/// Only writes consult the current bucket mapping.
#[derive(Default)]
pub(crate) struct Stores {
    buckets: HashMap<String, i64>,
    by_id: HashMap<i64, Store>,
    pub offline: HashMap<i64, String>,
    pub paced: bool,
    schedules: HashMap<i64, Arc<SendSchedule>>,
}

#[derive(Clone)]
pub(crate) struct Store {
    pub id: i64,
    pub bot_id: i64,
    pub schedule: Option<Arc<SendSchedule>>,
    pub group: bool,
    pub chat_id: i64,
    pub delete_backend: DeleteBackend,
    pub cleanup_issues: HashMap<TelegramBackend, BlockReason>,
    pub chunk_size: usize,
    pub client: SharedBlockStore,
}

impl DocumentReader for Stores {
    fn read<'a>(
        &'a self,
        document: DocumentRef<'a>,
        range: Range<i64>,
        slots: Arc<tokio::sync::Semaphore>,
    ) -> BoxFuture<'a, Result<DownloadStream>> {
        Box::pin(async move {
            self.by_id(document.key.storage_id)?
                .client
                .read(document, range, slots)
                .await
        })
    }
}

impl Stores {
    pub fn insert(
        &mut self,
        name: &str,
        id: i64,
        check: &ChatCheck,
        config: &TelegramConfig,
        client: SharedBlockStore,
        cleanup_issues: HashMap<TelegramBackend, BlockReason>,
    ) {
        self.buckets.insert(name.to_owned(), id);
        self.by_id.insert(
            id,
            Store {
                id,
                bot_id: check.bot_id,
                group: matches!(check.kind.as_str(), "group" | "supergroup"),
                schedule: self
                    .paced
                    .then(|| self.schedules.entry(check.bot_id).or_default().clone()),
                client,
                cleanup_issues,
                delete_backend: config.delete_backend,
                chat_id: config.chat_id,
                chunk_size: config.chunk_size,
            },
        );
    }

    pub fn is_single(&self) -> bool {
        self.by_id.len() == 1
    }

    pub fn for_bucket(&self, bucket: &str) -> Result<&Store> {
        let id = self.buckets.get(bucket).copied().unwrap_or(0);
        self.by_id
            .get(&id)
            .ok_or_else(|| crate::request_error::RequestError::AccessDenied.into())
    }

    pub fn by_id(&self, id: i64) -> Result<&Store> {
        self.by_id
            .get(&id)
            .ok_or_else(|| anyhow!("unknown Telegram storage ID {id}"))
    }

    pub fn deletion_route(
        &self,
        job: &GarbageRecord,
        timestamp: i64,
    ) -> Result<TelegramBackend, BlockReason> {
        let id = job.message.storage_id;
        let Some(store) = self.by_id.get(&id) else {
            return Err(if self.offline.contains_key(&id) {
                BlockReason::Unavailable
            } else {
                BlockReason::IdentityMismatch
            });
        };
        let backend = deletion_route(job, store.chat_id, store.delete_backend, timestamp)?;
        if let Some(reason) = store.cleanup_issues.get(&backend) {
            return Err(*reason);
        }
        Ok(backend)
    }

    pub fn check_cleanup(&self) -> Result<()> {
        if !self.offline.is_empty() {
            anyhow::bail!(
                "restore missing Telegram cleanup settings for {:?}",
                self.offline
            );
        }
        for store in self.by_id.values() {
            if let Some((backend, reason)) = store.cleanup_issues.iter().next() {
                anyhow::bail!(
                    "Telegram storage {} deletion via {backend} is unavailable ({})",
                    store.id,
                    reason.as_str()
                );
            }
        }
        Ok(())
    }
}

/// Local checks are also used by the offline preview. The 48-hour window
/// belongs to the chosen Bot API transport, regardless of the write protocol.
pub(crate) fn deletion_route(
    job: &GarbageRecord,
    chat: i64,
    policy: DeleteBackend,
    timestamp: i64,
) -> Result<TelegramBackend, BlockReason> {
    if job.message.chat_id != chat {
        return Err(BlockReason::IdentityMismatch);
    }
    if job.message.message_id <= 0 || job.message.message_id > i64::from(i32::MAX) {
        return Err(BlockReason::InvalidMessage);
    }
    let backend = policy.resolve(job.backend);
    if backend == TelegramBackend::BotApi
        && job.message_date > 0
        && job.message_date <= timestamp - 48 * 3600
    {
        return Err(BlockReason::WindowExpired);
    }
    Ok(backend)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::MessageLocator;

    #[test]
    fn bot_api_window_depends_on_deletion_transport() {
        let timestamp = 200_000;
        let mut job = GarbageRecord {
            block_id: 1,
            message: MessageLocator {
                storage_id: 0,
                chat_id: -100,
                message_id: 1,
            },
            backend: TelegramBackend::BotApi,
            message_date: timestamp - 48 * 3600,
            attempts: 0,
            reason: None,
        };
        let route = |job: &GarbageRecord, policy| deletion_route(job, -100, policy, timestamp);
        assert_eq!(
            route(&job, DeleteBackend::Original),
            Err(BlockReason::WindowExpired)
        );
        assert_eq!(
            route(&job, DeleteBackend::Grammers),
            Ok(TelegramBackend::Grammers)
        );
        job.backend = TelegramBackend::Grammers;
        assert_eq!(
            route(&job, DeleteBackend::Original),
            Ok(TelegramBackend::Grammers)
        );
        assert_eq!(
            route(&job, DeleteBackend::BotApi),
            Err(BlockReason::WindowExpired)
        );
        job.message_date += 1;
        assert_eq!(
            route(&job, DeleteBackend::BotApi),
            Ok(TelegramBackend::BotApi)
        );
        job.message_date = 0;
        assert_eq!(
            route(&job, DeleteBackend::BotApi),
            Ok(TelegramBackend::BotApi)
        );
    }
}

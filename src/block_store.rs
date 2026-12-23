use crate::config::TelegramConfig;
use crate::model::{BlockRef, TelegramBackend};
use anyhow::{Result, anyhow};
use bytes::Bytes;
use futures_util::{Stream, future::BoxFuture};
use std::{collections::HashMap, pin::Pin, sync::Arc};
use tokio::io::AsyncRead;

pub type UploadReader = Pin<Box<dyn AsyncRead + Send + Unpin + 'static>>;
pub type DownloadStream = Pin<Box<dyn Stream<Item = Result<Bytes>> + Send + 'static>>;

#[derive(Clone, Debug)]
pub struct StoredDocument {
    pub backend: TelegramBackend,
    pub message_id: i64,
    pub document_id: Option<i64>,
    pub file_id: String,
    pub file_unique_id: String,
    pub file_size: i64,
    pub message_date: i64,
}

pub(crate) type SharedBlockStore = Arc<dyn BlockStore>;

/// Backend contract for byte transfer and garbage collection. Deleting a missing
/// block is success; upload errors are not assumed safe to retry.
pub(crate) trait BlockStore: Send + Sync {
    fn active_backend(&self) -> TelegramBackend;
    fn ensure_storage_chat(&self, chat_id: i64) -> Result<()>;

    fn upload_stream<'a>(
        &'a self,
        reader: UploadReader,
        size: u64,
        filename: &'a str,
    ) -> BoxFuture<'a, Result<StoredDocument>>;

    fn download_stream<'a>(
        &'a self,
        block: &'a BlockRef,
        start: i64,
        end: i64,
    ) -> BoxFuture<'a, Result<DownloadStream>>;

    fn delete_message_by_id(
        &self,
        backend: TelegramBackend,
        chat_id: i64,
        message_id: i64,
    ) -> BoxFuture<'_, Result<()>>;

    fn delete_message(&self, block: &BlockRef) -> BoxFuture<'_, Result<()>> {
        self.delete_message_by_id(block.backend, block.chat_id, block.message_id)
    }

    fn delete_messages<'a>(
        &'a self,
        backend: TelegramBackend,
        chat_id: i64,
        message_ids: &'a [i64],
    ) -> BoxFuture<'a, Result<()>>;
}

/// Writes follow the configured bucket. Reads and deletion follow the
/// immutable store ID recorded on each block, even after a routing change.
#[derive(Default)]
pub(crate) struct Stores {
    buckets: HashMap<String, i64>,
    by_id: HashMap<i64, Store>,
}

#[derive(Clone)]
pub(crate) struct Store {
    pub id: i64,
    pub chat_id: i64,
    pub chunk_size: usize,
    pub client: SharedBlockStore,
}

impl Stores {
    pub fn insert(
        &mut self,
        name: &str,
        id: i64,
        config: &TelegramConfig,
        client: SharedBlockStore,
    ) {
        self.buckets.insert(name.to_owned(), id);
        self.by_id.insert(
            id,
            Store {
                id,
                client,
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

    pub fn client(&self, id: i64) -> Result<&SharedBlockStore> {
        self.by_id
            .get(&id)
            .map(|store| &store.client)
            .ok_or_else(|| anyhow!("unknown Telegram storage ID {id}"))
    }
}

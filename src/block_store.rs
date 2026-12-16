use crate::model::{BlockRef, TelegramBackend};
use anyhow::Result;
use bytes::Bytes;
use futures_util::{Stream, future::BoxFuture};
use std::{pin::Pin, sync::Arc};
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

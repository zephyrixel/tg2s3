mod bot_api;
mod download;
mod grammers;
mod session;

use crate::block_store::BlockStore;
use crate::config::Config;
use crate::model::{BlockRef, TelegramBackend};
use anyhow::{Result, anyhow, bail};
use futures_util::future::BoxFuture;
use std::sync::Arc;

pub use bot_api::{BotApiClient, ChatCheck};

pub use crate::block_store::{DownloadStream, StoredDocument, UploadReader};

#[derive(Clone)]
pub struct TelegramClient {
    active_backend: TelegramBackend,
    chat_id: i64,
    bot_api: BotApiClient,
    grammers: Option<Arc<grammers::GrammersClient>>,
}

impl TelegramClient {
    pub fn new(config: &Config) -> Result<Self> {
        Ok(Self {
            active_backend: config.telegram_backend,
            chat_id: config.chat_id,
            bot_api: BotApiClient::new(config)?,
            grammers: None,
        })
    }

    pub async fn connect(config: &Config, enable_grammers: bool) -> Result<Self> {
        let grammers = if enable_grammers {
            Some(Arc::new(grammers::GrammersClient::connect(config).await?))
        } else {
            None
        };
        if config.telegram_backend == TelegramBackend::Grammers && grammers.is_none() {
            bail!("grammers backend was selected but could not be initialized");
        }
        Ok(Self {
            active_backend: config.telegram_backend,
            chat_id: config.chat_id,
            bot_api: BotApiClient::new(config)?,
            grammers,
        })
    }

    pub fn ensure_storage_chat(&self, chat_id: i64) -> Result<()> {
        if chat_id != self.chat_id {
            bail!("block belongs to a different Telegram storage chat");
        }
        Ok(())
    }

    pub fn active_backend(&self) -> TelegramBackend {
        self.active_backend
    }

    pub async fn verify(&self) -> Result<ChatCheck> {
        match self.active_backend {
            TelegramBackend::BotApi => self.bot_api.verify().await,
            TelegramBackend::Grammers => {
                self.grammers
                    .as_ref()
                    .ok_or_else(|| anyhow!("grammers backend is not initialized"))?
                    .verify()
                    .await
            }
        }
    }

    pub async fn upload_stream(
        &self,
        reader: UploadReader,
        size: u64,
        filename: &str,
    ) -> Result<StoredDocument> {
        match self.active_backend {
            TelegramBackend::BotApi => Ok(self
                .bot_api
                .upload_stream(reader, size, filename)
                .await?
                .into()),
            TelegramBackend::Grammers => {
                self.grammers
                    .as_ref()
                    .ok_or_else(|| anyhow!("grammers backend is not initialized"))?
                    .upload_stream(reader, size, filename)
                    .await
            }
        }
    }

    pub async fn download_stream(
        &self,
        block: &BlockRef,
        start: i64,
        end: i64,
    ) -> Result<DownloadStream> {
        self.ensure_storage_chat(block.chat_id)?;
        match block.backend {
            TelegramBackend::BotApi => {
                self.bot_api
                    .download_stream(&block.file_id, block.document_size, start, end)
                    .await
            }
            TelegramBackend::Grammers => {
                self.grammers
                    .as_ref()
                    .ok_or_else(|| anyhow!("grammers backend is not initialized"))?
                    .download_stream(block, start, end)
                    .await
            }
        }
    }

    pub async fn delete_message(&self, block: &BlockRef) -> Result<()> {
        self.delete_message_by_id(block.backend, block.chat_id, block.message_id)
            .await
    }

    pub async fn delete_message_by_id(
        &self,
        backend: TelegramBackend,
        chat_id: i64,
        message_id: i64,
    ) -> Result<()> {
        self.ensure_storage_chat(chat_id)?;
        match backend {
            TelegramBackend::BotApi => self.bot_api.delete_message(message_id).await,
            TelegramBackend::Grammers => {
                self.grammers
                    .as_ref()
                    .ok_or_else(|| anyhow!("grammers backend is not initialized"))?
                    .delete_message(message_id)
                    .await
            }
        }
    }

    /// Batch deletion; both backends skip messages that no longer exist.
    pub async fn delete_messages(
        &self,
        backend: TelegramBackend,
        chat_id: i64,
        message_ids: &[i64],
    ) -> Result<()> {
        self.ensure_storage_chat(chat_id)?;
        match backend {
            TelegramBackend::BotApi => self.bot_api.delete_messages(message_ids).await,
            TelegramBackend::Grammers => {
                self.grammers
                    .as_ref()
                    .ok_or_else(|| anyhow!("grammers backend is not initialized"))?
                    .delete_messages(message_ids)
                    .await
            }
        }
    }
}

impl BlockStore for TelegramClient {
    fn active_backend(&self) -> TelegramBackend {
        self.active_backend
    }

    fn ensure_storage_chat(&self, chat_id: i64) -> Result<()> {
        TelegramClient::ensure_storage_chat(self, chat_id)
    }

    fn upload_stream<'a>(
        &'a self,
        reader: UploadReader,
        size: u64,
        filename: &'a str,
    ) -> BoxFuture<'a, Result<StoredDocument>> {
        Box::pin(TelegramClient::upload_stream(self, reader, size, filename))
    }

    fn download_stream<'a>(
        &'a self,
        block: &'a BlockRef,
        start: i64,
        end: i64,
    ) -> BoxFuture<'a, Result<DownloadStream>> {
        Box::pin(TelegramClient::download_stream(self, block, start, end))
    }

    fn delete_message_by_id(
        &self,
        backend: TelegramBackend,
        chat_id: i64,
        message_id: i64,
    ) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            match TelegramClient::delete_message_by_id(self, backend, chat_id, message_id).await {
                Err(error) if is_missing_message(&error) => Ok(()),
                result => result,
            }
        })
    }

    fn delete_messages<'a>(
        &'a self,
        backend: TelegramBackend,
        chat_id: i64,
        message_ids: &'a [i64],
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(TelegramClient::delete_messages(
            self,
            backend,
            chat_id,
            message_ids,
        ))
    }
}

pub fn is_missing_message(error: &anyhow::Error) -> bool {
    let text = error.to_string().to_ascii_lowercase();
    bot_api::is_missing_message(error)
        || text.contains("message not found")
        || text.contains("message_id_invalid")
}

impl From<bot_api::UploadedDocument> for StoredDocument {
    fn from(document: bot_api::UploadedDocument) -> Self {
        Self {
            backend: TelegramBackend::BotApi,
            message_id: document.message_id,
            document_id: None,
            file_id: document.file_id,
            file_unique_id: document.file_unique_id,
            file_size: document.file_size,
            message_date: document.message_date,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::is_missing_message;

    #[test]
    fn recognizes_missing_grammers_message_ids() {
        let error =
            anyhow::anyhow!("grammers Telegram request failed: RPC error MESSAGE_ID_INVALID");
        assert!(is_missing_message(&error));
        assert!(!is_missing_message(&anyhow::anyhow!(
            "grammers Telegram request failed: RPC error MESSAGE_DELETE_FORBIDDEN"
        )));
    }
}

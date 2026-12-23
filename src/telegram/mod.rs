mod bot_api;
mod download;
mod grammers;
mod session;

use crate::block_store::{BlockReason, BlockStore, DeleteError, DeleteResult};
use crate::config::TelegramConfig;
use crate::model::{BlockRef, TelegramBackend};
use anyhow::{Context, Result, ensure};
use futures_util::future::BoxFuture;

pub use crate::block_store::{DownloadStream, SentMessage, StoredDocument, UploadReader};
pub use bot_api::{BotApiClient, ChatCheck};

/// Protocols share one verified storage identity. Only successfully verified
/// clients can be reached by a transfer or delete request.
pub struct TelegramClient {
    active_backend: TelegramBackend,
    chat_id: i64,
    bot_api: Option<BotApiClient>,
    grammers: Option<grammers::GrammersClient>,
}

impl TelegramClient {
    pub(crate) async fn connect(config: &TelegramConfig) -> Result<(Self, ChatCheck)> {
        let mut client = Self {
            active_backend: config.backend,
            chat_id: config.chat_id,
            bot_api: None,
            grammers: None,
        };
        let check = client.enable(config, config.backend, None).await?;
        ensure!(
            check.can_post,
            "bot needs permission to post in the storage channel"
        );
        Ok((client, check))
    }

    pub(crate) async fn enable(
        &mut self,
        config: &TelegramConfig,
        backend: TelegramBackend,
        expected_bot: Option<i64>,
    ) -> Result<ChatCheck> {
        let check_identity = |check: &ChatCheck| {
            ensure!(
                expected_bot.is_none_or(|bot| bot == check.bot_id),
                "Telegram protocols returned different bot identities"
            );
            Ok::<_, anyhow::Error>(())
        };
        match backend {
            TelegramBackend::BotApi => {
                let client = BotApiClient::new(config)?;
                let check = client.verify().await?;
                check_identity(&check)?;
                self.bot_api = Some(client);
                Ok(check)
            }
            TelegramBackend::Grammers => {
                config.require_grammers()?;
                let client = grammers::GrammersClient::connect(config).await?;
                let check = client.verify().await?;
                check_identity(&check)?;
                self.grammers = Some(client);
                Ok(check)
            }
        }
    }

    fn bot_api(&self) -> Result<&BotApiClient> {
        self.bot_api.as_ref().context("Bot API was not verified")
    }

    fn grammers(&self) -> Result<&grammers::GrammersClient> {
        self.grammers.as_ref().context("grammers was not verified")
    }
}

impl BlockStore for TelegramClient {
    fn active_backend(&self) -> TelegramBackend {
        self.active_backend
    }

    fn ensure_storage_chat(&self, chat_id: i64) -> Result<()> {
        ensure!(
            chat_id == self.chat_id,
            "block belongs to a different Telegram storage chat"
        );
        Ok(())
    }

    fn upload_stream<'a>(
        &'a self,
        reader: UploadReader,
        size: u64,
        filename: &'a str,
    ) -> BoxFuture<'a, Result<SentMessage>> {
        Box::pin(async move {
            match self.active_backend {
                TelegramBackend::BotApi => {
                    self.bot_api()?.upload_stream(reader, size, filename).await
                }
                TelegramBackend::Grammers => {
                    self.grammers()?.upload_stream(reader, size, filename).await
                }
            }
        })
    }

    fn download_stream<'a>(
        &'a self,
        block: &'a BlockRef,
        start: i64,
        end: i64,
    ) -> BoxFuture<'a, Result<DownloadStream>> {
        Box::pin(async move {
            self.ensure_storage_chat(block.chat_id)?;
            match block.backend {
                TelegramBackend::BotApi => {
                    self.bot_api()?
                        .download_stream(&block.file_id, block.document_size, start, end)
                        .await
                }
                TelegramBackend::Grammers => {
                    self.grammers()?.download_stream(block, start, end).await
                }
            }
        })
    }

    fn delete_messages<'a>(
        &'a self,
        backend: TelegramBackend,
        chat_id: i64,
        message_ids: &'a [i64],
    ) -> BoxFuture<'a, DeleteResult> {
        Box::pin(async move {
            if chat_id != self.chat_id {
                return Err(DeleteError::Blocked(BlockReason::IdentityMismatch));
            }
            let unavailable = DeleteError::Blocked(BlockReason::Unavailable);
            match backend {
                TelegramBackend::BotApi => {
                    self.bot_api
                        .as_ref()
                        .ok_or(unavailable)?
                        .delete_messages(message_ids)
                        .await
                }
                TelegramBackend::Grammers => {
                    self.grammers
                        .as_ref()
                        .ok_or(unavailable)?
                        .delete_messages(message_ids)
                        .await
                }
            }
        })
    }
}

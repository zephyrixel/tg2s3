mod bot_api;
mod grammers;
mod session;

use crate::block_store::{BlockReason, BlockStore, DeleteError, DeleteResult, DocumentReader};
use crate::config::TelegramConfig;
use crate::model::{DocumentRef, TelegramBackend};
use anyhow::{Context, Result, ensure};
use futures_util::future::BoxFuture;

pub use crate::block_store::{DownloadStream, SentMessage, StoredDocument, UploadReader};
pub use bot_api::{BotApiClient, ChatCheck};
#[cfg(test)]
pub(crate) use grammers::upload_error;

pub(crate) enum PreparedDocument {
    BotApi(UploadReader, u64),
    Grammers(grammers_client::media::Uploaded),
}

impl PreparedDocument {
    pub fn streamed(id: i64, parts: i32, name: String) -> Self {
        let file = grammers_client::tl::types::InputFileBig { id, parts, name };
        Self::Grammers(grammers_client::media::Uploaded::from_raw(file.into()))
    }
}

/// A definite rejection is the only safe reason to repeat a final send.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Rejection {
    RateLimited(u64),
    Missing(i32),
    Expired,
    Refused,
}

impl std::fmt::Display for Rejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Telegram rejected the upload ({self:?})")
    }
}

impl std::error::Error for Rejection {}

/// Stable details for local recovery. Never persist arbitrary server text.
pub(crate) fn failure_code(error: &anyhow::Error) -> Option<String> {
    if let Some(rpc) = error.downcast_ref::<grammers::RpcStatus>() {
        return Some(rpc.0.clone());
    }
    error
        .downcast_ref::<bot_api::TelegramFailure>()
        .map(|failure| failure.status.as_u16().to_string())
}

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

impl DocumentReader for TelegramClient {
    fn read<'a>(
        &'a self,
        doc: DocumentRef<'a>,
        range: std::ops::Range<i64>,
        slots: std::sync::Arc<tokio::sync::Semaphore>,
    ) -> BoxFuture<'a, Result<DownloadStream>> {
        Box::pin(async move {
            ensure!(
                doc.key.chat_id == self.chat_id,
                "block belongs to a different Telegram storage chat"
            );
            match doc.backend {
                TelegramBackend::BotApi => {
                    self.bot_api()?
                        .download_stream(doc.file_id, doc.size, range.start, range.end - 1)
                        .await
                }
                TelegramBackend::Grammers => {
                    self.grammers()?.download_stream(doc, range, slots).await
                }
            }
        })
    }
}

impl BlockStore for TelegramClient {
    fn active_backend(&self) -> TelegramBackend {
        self.active_backend
    }

    fn prepare_stream<'a>(
        &'a self,
        reader: UploadReader,
        size: u64,
        filename: &'a str,
    ) -> BoxFuture<'a, Result<PreparedDocument>> {
        Box::pin(async move {
            Ok(match self.active_backend {
                TelegramBackend::BotApi => PreparedDocument::BotApi(reader, size),
                TelegramBackend::Grammers => PreparedDocument::Grammers(
                    self.grammers()?
                        .upload_stream(reader, size, filename)
                        .await?,
                ),
            })
        })
    }

    fn save_stream_part(
        &self,
        file_id: i64,
        index: i32,
        total: i32,
        bytes: Vec<u8>,
    ) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            self.grammers()?
                .save_part(file_id, index, total, bytes)
                .await
        })
    }

    fn send<'a>(
        &'a self,
        document: PreparedDocument,
        filename: &'a str,
    ) -> BoxFuture<'a, Result<SentMessage>> {
        Box::pin(async move {
            match document {
                PreparedDocument::BotApi(reader, size) => {
                    self.bot_api()?.upload_stream(reader, size, filename).await
                }
                PreparedDocument::Grammers(uploaded) => self.grammers()?.send(uploaded).await,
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

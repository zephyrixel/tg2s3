use super::{BlockRef, BlockSpec, UploadContext};
use crate::block_store::UploadReader;
use crate::db::BlockAttempt;
use crate::model::TelegramBackend;
use anyhow::{Context, Result, anyhow, bail};

/// A returned message belongs to the sender until the catalog adopts it.
/// Even cancellation during the database write must release that message.
struct UnconfirmedMessage<'a> {
    context: &'a UploadContext,
    attempt: &'a str,
    adopted: bool,
    backend: TelegramBackend,
    message_id: i64,
}

impl Drop for UnconfirmedMessage<'_> {
    fn drop(&mut self) {
        if self.adopted {
            return;
        }
        let attempt = self.attempt.to_owned();
        let telegram = self.context.store.client.clone();
        let db = self.context.db.clone();
        let chat_id = self.context.store.chat_id;
        let backend = self.backend;
        let message_id = self.message_id;
        tokio::spawn(async move {
            if let Err(error) = telegram
                .delete_message_by_id(backend, chat_id, message_id)
                .await
            {
                tracing::warn!(message_id, %error, "failed to delete unconfirmed Telegram message");
            } else if let Err(error) = db.forget_deleted_attempt(&attempt).await {
                tracing::warn!(attempt, %error, "could not record Telegram message deletion");
            }
        });
    }
}

pub(super) async fn upload_one(
    context: UploadContext,
    spec: BlockSpec,
    reader: UploadReader,
) -> Result<BlockRef> {
    let _permit = context
        .upload_slots
        .acquire()
        .await
        .map_err(|_| anyhow!("upload semaphore closed"))?;
    let attempt = context
        .db
        .begin_block_attempt(BlockAttempt {
            upload_id: &spec.upload_id,
            part_number: spec.part_number,
            ordinal: spec.ordinal,
            backend: context.store.client.active_backend(),
            storage_id: context.store.id,
            chat_id: context.store.chat_id,
            size: i64::try_from(spec.size)?,
        })
        .await?;
    let filename = format!("tg2s3-{attempt}.part");
    let document = context
        .store
        .client
        .upload_stream(reader, spec.size, &filename)
        .await
        .context("Telegram upload outcome could not be confirmed")?;
    let mut message = UnconfirmedMessage {
        context: &context,
        attempt: &attempt,
        adopted: false,
        backend: document.backend,
        message_id: document.message_id,
    };
    if document.file_size != 0 && document.file_size != spec.size as i64 {
        bail!(
            "Telegram stored chunk with size {}, expected {}",
            document.file_size,
            spec.size
        );
    }
    let mut block = BlockRef {
        id: 0,
        ordinal: spec.ordinal,
        offset: spec.offset,
        size: spec.size as i64,
        document_size: spec.size as i64,
        document_offset: 0,
        storage_id: context.store.id,
        chat_id: context.store.chat_id,
        message_id: document.message_id,
        backend: document.backend,
        document_id: document.document_id,
        file_id: document.file_id,
        file_unique_id: document.file_unique_id,
        message_date: document.message_date,
    };
    block.id = context.db.confirm_block_attempt(&attempt, &block).await?;
    context.staged.register(block.id);
    message.adopted = true;
    Ok(block)
}

use super::{BlockRef, BlockSpec, UploadContext};
use crate::block_store::{SharedBlockStore, StoredDocument, UploadReader};
use crate::db::{BlockAttempt, Db};
use crate::model::TelegramBackend;
use anyhow::{Result, anyhow, bail};
use tokio::sync::OwnedSemaphorePermit;

struct MessageCleanupGuard {
    telegram: SharedBlockStore,
    backend: TelegramBackend,
    chat_id: i64,
    message_id: i64,
    armed: bool,
}

impl MessageCleanupGuard {
    fn new(telegram: &SharedBlockStore, chat_id: i64, document: &StoredDocument) -> Self {
        Self {
            telegram: telegram.clone(),
            backend: document.backend,
            chat_id,
            message_id: document.message_id,
            armed: true,
        }
    }

    async fn cleanup(mut self) -> bool {
        let result = self
            .telegram
            .delete_message_by_id(self.backend, self.chat_id, self.message_id)
            .await;
        self.armed = false;
        match result {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(message_id = self.message_id, error = %error, "failed to delete Telegram upload message");
                false
            }
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for MessageCleanupGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let telegram = self.telegram.clone();
        let backend = self.backend;
        let chat_id = self.chat_id;
        let message_id = self.message_id;
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            tracing::error!(
                message_id,
                "cannot schedule cleanup for Telegram upload message without a Tokio runtime"
            );
            return;
        };
        handle.spawn(async move {
            if let Err(error) = telegram.delete_message_by_id(backend, chat_id, message_id).await {
                tracing::warn!(message_id, error = %error, "failed to delete Telegram upload message");
            }
        });
    }
}

pub(super) async fn upload_one(
    context: UploadContext,
    spec: BlockSpec,
    reader: UploadReader,
) -> Result<BlockRef> {
    let _permit: OwnedSemaphorePermit = context
        .upload_slots
        .acquire_owned()
        .await
        .map_err(|_| anyhow!("upload semaphore closed"))?;
    let attempt = context
        .db
        .begin_block_attempt(BlockAttempt {
            upload_id: &spec.upload_id,
            part_number: spec.part_number,
            ordinal: spec.ordinal,
            backend: context.telegram.active_backend(),
            chat_id: context.config.chat_id,
            size: i64::try_from(spec.size)?,
        })
        .await?;
    let filename = format!("tg2s3-{attempt}.part");
    let document = match context
        .telegram
        .upload_stream(reader, spec.size, &filename)
        .await
    {
        Ok(document) => document,
        Err(error) => {
            record_failure(&context.db, &attempt, false).await;
            return Err(error.context("Telegram upload outcome could not be confirmed"));
        }
    };
    let message_cleanup =
        MessageCleanupGuard::new(&context.telegram, context.config.chat_id, &document);
    if document.file_size != 0 && document.file_size != spec.size as i64 {
        let remote_absent = message_cleanup.cleanup().await;
        record_failure(&context.db, &attempt, remote_absent).await;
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
        chat_id: context.config.chat_id,
        message_id: document.message_id,
        backend: document.backend,
        document_id: document.document_id,
        file_id: document.file_id,
        file_unique_id: document.file_unique_id,
        message_date: document.message_date,
    };
    block.id = match context.db.confirm_block_attempt(&attempt, &block).await {
        Ok(id) => id,
        Err(error) => {
            let remote_absent = message_cleanup.cleanup().await;
            record_failure(&context.db, &attempt, remote_absent).await;
            return Err(error);
        }
    };
    context.staged.register(block.id);
    message_cleanup.disarm();
    Ok(block)
}

async fn record_failure(db: &Db, attempt: &str, remote_absent: bool) {
    if let Err(error) = db.finish_failed_block_attempt(attempt, remote_absent).await {
        // The original intent is already on disk, so process restart still
        // surfaces it as unknown if this update cannot be written.
        tracing::warn!(attempt, error = %error, "could not record Telegram upload outcome");
    }
}

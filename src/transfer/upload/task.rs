use super::{BlockRef, BlockSpec, UploadContext};
use crate::block_store::{SentMessage, UploadReader};
use crate::db::BlockAttempt;
use crate::model::{DocumentKind, TelegramBackend};
use crate::request_error::RequestError;
use crate::telegram::{PreparedDocument, Rejection};
use crate::transfer::segments::{Sender, StreamUpload};
use anyhow::Result;

pub(super) enum Source {
    Reader(UploadReader),
    Streamed(StreamUpload, Vec<u8>),
}

impl UploadContext {
    pub(super) fn sender(&self) -> Sender<'_> {
        Sender {
            db: &self.db,
            store: &self.store,
            slots: &self.upload_slots,
            window: self.config.max_concurrent_uploads,
        }
    }

    pub(super) async fn check_flood<T>(&self, result: Result<T>) -> Result<T> {
        let Err(error) = result else { return result };
        let Some(Rejection::RateLimited(seconds)) = error.downcast_ref() else {
            return Err(error);
        };
        let wait = self.store.record_flood(&self.db, *seconds).await?;
        Err(error.context(RequestError::SlowDown(Some(wait))))
    }
}

impl Source {
    async fn prepare(
        self,
        context: &UploadContext,
        size: u64,
        filename: &str,
    ) -> Result<PreparedDocument> {
        let sender = context.sender();
        match self {
            Self::Reader(reader) => match context.store.client.active_backend() {
                TelegramBackend::BotApi => Ok(PreparedDocument::BotApi(reader, size)),
                TelegramBackend::Grammers => {
                    StreamUpload::known(&sender, reader, size, filename).await
                }
            },
            Self::Streamed(stream, tail) => {
                stream.finish(&sender, tail).await?;
                Ok(stream.document(size, filename))
            }
        }
    }
}

pub(super) async fn upload_one(
    context: UploadContext,
    spec: BlockSpec,
    source: Source,
) -> Result<BlockRef> {
    let attempt = uuid::Uuid::new_v4().simple().to_string();
    let filename = DocumentKind::Part.filename(&attempt);
    let store = &context.store;
    // Temporary parts cannot create a message. Persist uncertainty only
    // when the final send is about to start.
    let prepared = context
        .check_flood(source.prepare(&context, spec.size, &filename).await)
        .await?;
    let permit = store
        .send_slot(&context.db, &context.send_slots, spec.ordinal)
        .await?;
    context
        .db
        .begin_block_attempt(
            &attempt,
            BlockAttempt {
                upload_id: &spec.upload_id,
                part_number: spec.part_number,
                ordinal: spec.ordinal,
                backend: context.store.client.active_backend(),
                storage_id: context.store.id,
                chat_id: context.store.chat_id,
                size: i64::try_from(spec.size)?,
            },
        )
        .await?;
    let sent = match store.send(prepared, &filename).await {
        Ok(sent) => sent,
        Err(error) if error.is::<Rejection>() => {
            context.db.discard_rejected_attempt(&attempt).await?;
            return context.check_flood(Err(error)).await;
        }
        Err(error) => {
            return Err(error.context(format!(
                "Telegram upload outcome could not be confirmed (attempt_id={attempt} storage_id={} part={} ordinal={})",
                store.id, spec.part_number, spec.ordinal
            )));
        }
    };
    // JoinSet cancels upload tasks when the S3 body goes away. Once the
    // message ID is known, detach only the short catalog handoff so it
    // finishes even then. The last StagedBlocks guard releases unadopted IDs.
    tokio::spawn(async move {
        let _permit = permit;
        let message_id = sent.message_id;
        let date = sent.message_date;
        let result = record_message(&context, &spec, &attempt, sent).await;
        if let Err(error) = &result {
            tracing::warn!(
                attempt_id = attempt,
                message_id,
                error = crate::diagnostic(error),
                "could not adopt Telegram message"
            );
            // Media validation and a rolled-back adoption both leave the
            // attempt intact. Only that attempt can authorize a GC record.
            if let Err(error) = context
                .db
                .reject_block_attempt(&attempt, message_id, date)
                .await
            {
                tracing::error!(
                    attempt_id = attempt,
                    message_id,
                    error = crate::diagnostic(&error),
                    "could not persist Telegram cleanup, inspect the unresolved send"
                );
            }
        }
        result
    })
    .await?
}

async fn record_message(
    context: &UploadContext,
    spec: &BlockSpec,
    attempt: &str,
    sent: SentMessage,
) -> Result<BlockRef> {
    let mut block = BlockRef {
        id: 0,
        ordinal: spec.ordinal,
        offset: spec.offset,
        size: spec.size as i64,
        document_size: spec.size as i64,
        document_offset: 0,
        storage_id: context.store.id,
        chat_id: context.store.chat_id,
        backend: context.store.client.active_backend(),
        location: crate::model::BlockLocation::Telegram(sent.validate(spec.size as i64)?),
    };
    block.id = context.db.confirm_block_attempt(attempt, &block).await?;
    context.staged.register(block.id);
    Ok(block)
}

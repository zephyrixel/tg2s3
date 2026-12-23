use super::{BlockRef, BlockSpec, UploadContext};
use crate::block_store::{SentMessage, UploadReader};
use crate::db::BlockAttempt;
use anyhow::{Result, ensure};

pub(super) async fn upload_one(
    context: UploadContext,
    spec: BlockSpec,
    reader: UploadReader,
) -> Result<BlockRef> {
    let attempt = uuid::Uuid::new_v4().simple().to_string();
    let filename = format!("tg2s3-{attempt}.part");
    let store = &context.store;
    let temporary = if store.client.active_backend() == crate::model::TelegramBackend::Grammers {
        let slot = context.upload_slots.acquire().await?;
        if context.db.bot_cooling(store.bot_id).await? {
            anyhow::bail!(crate::request_error::RequestError::SlowDown);
        }
        Some(slot)
    } else {
        None
    };
    // MTProto temporary parts cannot create a message. Persist uncertainty
    // only when the final send is about to start.
    let prepared = match store
        .client
        .prepare_stream(reader, spec.size, &filename)
        .await
    {
        Ok(prepared) => prepared,
        Err(error) => {
            if store.record_flood(&context.db, &error).await? {
                anyhow::bail!(crate::request_error::RequestError::SlowDown);
            }
            return Err(error);
        }
    };
    drop(temporary);
    let permit = store
        .send_slot(&context.db, &context.upload_slots, spec.ordinal)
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
    let sent = match store.client.send(prepared, &filename).await {
        Ok(sent) => sent,
        Err(error) if error.is::<crate::telegram::Rejection>() => {
            let limited = store.record_flood(&context.db, &error).await?;
            context.db.discard_rejected_attempt(&attempt).await?;
            if limited {
                anyhow::bail!(crate::request_error::RequestError::SlowDown);
            }
            return Err(error);
        }
        Err(error) => return Err(error.context("Telegram upload outcome could not be confirmed")),
    };
    ensure!(
        sent.message_id > 0,
        "Telegram returned no usable message ID"
    );
    // JoinSet cancels upload tasks when the S3 body goes away. Once the
    // message ID is known, detach only the short catalog handoff so it
    // finishes even then. The last StagedBlocks guard releases unadopted IDs.
    tokio::spawn(async move {
        let _permit = permit;
        let message_id = sent.message_id;
        let date = sent.message_date;
        let result = record_message(&context, &spec, &attempt, sent).await;
        if let Err(error) = &result {
            tracing::warn!(attempt, message_id, %error, "could not adopt Telegram message");
            // Media validation and a rolled-back adoption both leave the
            // attempt intact. Only that attempt can authorize a GC record.
            if let Err(error) = context.db.reject_block_attempt(&attempt, message_id, date).await {
                tracing::error!(attempt, message_id, %error, "could not persist Telegram cleanup, inspect the unresolved send");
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

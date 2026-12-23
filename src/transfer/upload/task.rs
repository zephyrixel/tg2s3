use super::{BlockRef, BlockSpec, UploadContext};
use crate::block_store::{SentMessage, UploadReader};
use crate::db::BlockAttempt;
use anyhow::{Context, Result, anyhow, ensure};

pub(super) async fn upload_one(
    context: UploadContext,
    spec: BlockSpec,
    reader: UploadReader,
) -> Result<BlockRef> {
    let permit = context
        .upload_slots
        .clone()
        .acquire_owned()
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
    let sent = context
        .store
        .client
        .upload_stream(reader, spec.size, &filename)
        .await
        .context("Telegram upload outcome could not be confirmed")?;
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
    let document = sent.document?;
    if let Some(size) = document.file_size {
        ensure!(
            size == spec.size as i64,
            "Telegram stored chunk with size {size}, expected {}",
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
        message_id: sent.message_id,
        backend: context.store.client.active_backend(),
        document_id: document.document_id,
        file_id: document.file_id,
        file_unique_id: document.file_unique_id,
        message_date: sent.message_date,
    };
    block.id = context.db.confirm_block_attempt(attempt, &block).await?;
    context.staged.register(block.id);
    Ok(block)
}

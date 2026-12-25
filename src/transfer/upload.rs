mod body;
mod packed;
mod spool;
mod task;
#[cfg(test)]
mod tests;

use super::segments::{SEGMENT, StreamUpload};
use crate::block_store::{Store, UploadReader};
use crate::config::Config;
use crate::db::{Db, UploadTarget};
use crate::engine::UploadInput;
use crate::limits::TransferLimits;
use crate::model::{BlockRef, TelegramBackend};
use crate::packing::Destination;
use anyhow::{Result, anyhow};
use body::UploadBody;
use spool::Spool;
use std::sync::Arc;
use task::Source;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use super::cleanup::StagedBlocks;

pub(crate) use spool::{cleanup_stale_spools, spool_bytes};

#[derive(Clone)]
pub(crate) struct UploadContext {
    db: Db,
    store: Store,
    config: Arc<Config>,
    limits: Arc<TransferLimits>,
    upload_slots: Arc<Semaphore>,
    send_slots: Arc<Semaphore>,
    staged: Arc<StagedBlocks>,
}

impl UploadContext {
    pub(crate) fn new(
        db: &Db,
        upload_id: &str,
        store: &Store,
        config: Arc<Config>,
        limits: Arc<TransferLimits>,
        upload_slots: Arc<Semaphore>,
        send_slots: Arc<Semaphore>,
    ) -> Self {
        Self {
            db: db.clone(),
            store: store.clone(),
            config,
            limits,
            upload_slots,
            send_slots,
            staged: Arc::new(StagedBlocks::new(db, upload_id)),
        }
    }
}

struct BlockSpec {
    upload_id: String,
    part_number: i32,
    ordinal: i64,
    offset: i64,
    size: u64,
}

pub(crate) async fn upload<T: UploadTarget>(
    context: &UploadContext,
    bucket: &str,
    upload_id: &str,
    target: T,
    body: UploadInput,
) -> Result<T::Output> {
    let part_number = target.number();
    let config = &context.config;
    let expected_length = body.length;
    let mut input = UploadBody::new(body, context.limits.clone());
    let mut uploads = InFlight::default();
    let mut ordinal = 0;
    // A small quota can still stream arbitrarily many blocks. Reap a
    // completed upload before starting another file that would exceed it.
    let spool = expected_length.is_none()
        && context.store.client.active_backend() == TelegramBackend::BotApi;
    let concurrency = if spool {
        (config.upload_spool_limit / context.store.document_size as u64)
            .clamp(1, config.max_concurrent_uploads as u64) as usize
    } else {
        config.max_concurrent_uploads
    };

    // A known-length part can wait for pack space before polling its body.
    while expected_length.is_some_and(|length| input.position < length)
        || uploads.during(input.has_data()).await?
    {
        if uploads.tasks.len() == concurrency {
            uploads.reap().await?;
        }
        let offset = input.position;
        let size = block_size(
            context.store.document_size,
            offset,
            expected_length.unwrap_or(config.max_object_size),
        )?;
        let end = offset + size as i64;
        let mut spec = BlockSpec {
            upload_id: upload_id.to_owned(),
            part_number,
            ordinal,
            offset,
            size,
        };
        let mut source: Option<UploadReader> = None;
        if spool {
            let (spool, length) = uploads
                .during(spool_input(context, &mut input, end))
                .await?;
            spec.size = length;
            source = Some(Box::pin(spool));
        } else if expected_length.is_none() {
            let mut stream = StreamUpload::default();
            let result = uploads
                .during(stream.full_segments(&context.sender(), &mut input, size))
                .await;
            let tail = context.check_flood(result).await?;
            spec.size = input.position.abs_diff(offset);
            // A full last segment still belongs to the direct document.
            if spec.size >= SEGMENT || !config.pack_bucket(bucket) {
                uploads.tasks.spawn(task::upload_one(
                    context.clone(),
                    spec,
                    Source::Streamed(stream, tail),
                ));
                ordinal += 1;
                continue;
            }
            source = Some(Box::pin(std::io::Cursor::new(tail)));
        }

        if let Some(dest) = Destination::select(
            config,
            &context.store,
            bucket,
            upload_id,
            part_number,
            offset,
            spec.size,
        ) && (expected_length.is_some() || !input.has_data().await?)
        {
            if dest.buffered_put() && source.is_none() {
                let mut bytes = Vec::with_capacity(dest.size as usize);
                input.write_until(end, &mut bytes).await?;
                input.has_data().await?;
                source = Some(Box::pin(std::io::Cursor::new(bytes)));
            }
            if let Some(permit) = context.db.packs.admit(dest, config).await? {
                return packed::store(context, permit, input, source, uploads, target).await;
            }
        }

        if let Some(reader) = source {
            uploads.tasks.spawn(task::upload_one(
                context.clone(),
                spec,
                Source::Reader(reader),
            ));
        } else {
            uploads.during(input.has_data()).await?;
            let (mut writer, reader) = tokio::io::duplex(super::STREAM_BUFFER_SIZE);
            uploads.tasks.spawn(task::upload_one(
                context.clone(),
                spec,
                Source::Reader(Box::pin(reader)),
            ));
            uploads.during(input.write_until(end, &mut writer)).await?;
        }
        ordinal += 1;
    }
    let part = input.finish(upload_id, part_number, uploads.finish().await?)?;
    let result = context.db.finish_remote(target, part).await?;
    context.staged.adopted();
    Ok(result)
}

async fn spool_input(
    context: &UploadContext,
    input: &mut UploadBody,
    end: i64,
) -> Result<(Spool, u64)> {
    let mut spool = Spool::new(&context.config.data_dir, context.limits.spool.clone()).await?;
    while let Some(bytes) = input.next_until(end).await? {
        spool.write(&bytes).await?;
    }
    let size = spool.rewind().await?;
    Ok((spool, size))
}

#[derive(Default)]
struct InFlight {
    tasks: JoinSet<Result<BlockRef>>,
    blocks: Vec<BlockRef>,
}

impl InFlight {
    async fn finish(mut self) -> Result<Vec<BlockRef>> {
        while !self.tasks.is_empty() {
            self.reap().await?;
        }
        self.blocks.sort_unstable_by_key(|block| block.ordinal);
        Ok(self.blocks)
    }

    async fn reap(&mut self) -> Result<()> {
        let block = self.tasks.join_next().await.expect("in-flight upload")??;
        self.blocks.push(block);
        Ok(())
    }

    /// Report backend failures even when a slow client has stopped writing.
    /// Keep the same input future alive across completions to preserve frames.
    async fn during<T>(&mut self, input: impl Future<Output = Result<T>>) -> Result<T> {
        tokio::pin!(input);
        while !self.tasks.is_empty() {
            tokio::select! {
                biased;
                result = self.reap() => result?,
                result = &mut input => return result,
            }
        }
        input.await
    }
}

fn block_size(document_size: usize, offset: i64, total: i64) -> Result<u64> {
    if document_size == 0 {
        anyhow::bail!("chunk size must be greater than zero");
    }
    let remaining = total
        .checked_sub(offset)
        .ok_or_else(|| anyhow!("object storage layout is invalid"))?;
    if remaining <= 0 {
        anyhow::bail!("object storage layout is invalid");
    }
    Ok((remaining as u64).min(document_size as u64))
}

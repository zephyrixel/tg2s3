mod body;
mod spool;
mod task;
#[cfg(test)]
mod tests;

use crate::block_store::Store;
use crate::config::Config;
use crate::db::Db;
use crate::engine::UploadInput;
use crate::limits::TransferLimits;
use crate::model::{BlockRef, PartRecord};
use crate::packing::{Destination, PackInput};
use anyhow::{Result, anyhow};
use body::UploadBody;
use spool::Spool;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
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
    ) -> Self {
        Self {
            db: db.clone(),
            store: store.clone(),
            config,
            limits,
            upload_slots,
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

pub(crate) async fn upload(
    context: &UploadContext,
    bucket: &str,
    upload_id: &str,
    part_number: i32,
    body: UploadInput,
) -> Result<PartRecord> {
    let config = &context.config;
    let expected_length = body.length;
    let mut input = UploadBody::new(body, &context.limits);
    let destination =
        |size| Destination::select(config, &context.store, bucket, upload_id, part_number, size);
    if let Some(length) = expected_length
        && (length <= BUFFER_LIMIT || length as u64 <= config.max_spool_bytes)
        && let Some(dest) = destination(length as u64)
    {
        let (source, permit) = buffer_part(context, &mut input, length).await?;
        // Drive signatures and checksum trailers through EOF before appending.
        input.has_data().await?;
        let part = input.finish(upload_id, part_number, Vec::new())?;
        return pack_part(context, dest, part, source, permit).await;
    }

    let mut uploads = InFlight::default();
    let mut ordinal = 0;
    // A small quota can still stream arbitrarily many blocks. Reap a
    // completed upload before starting another file that would exceed it.
    let concurrency = match expected_length {
        Some(_) => config.upload_concurrency,
        None => (config.max_spool_bytes / context.store.chunk_size as u64)
            .clamp(1, config.upload_concurrency as u64) as usize,
    };

    while uploads.during(input.has_data()).await? {
        if uploads.tasks.len() == concurrency {
            uploads.reap().await?;
        }
        let offset = input.position;
        let size = block_size(
            context.store.chunk_size,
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
        if expected_length.is_some() {
            let (mut writer, reader) = tokio::io::duplex(super::STREAM_BUFFER_SIZE);
            uploads
                .tasks
                .spawn(task::upload_one(context.clone(), spec, Box::pin(reader)));
            uploads
                .during(async {
                    while let Some(bytes) = input.next_until(end).await? {
                        writer.write_all(&bytes).await?;
                    }
                    Ok(())
                })
                .await?;
        } else {
            let (spool, length) = uploads
                .during(spool_input(context, &mut input, end))
                .await?;
            spec.size = length;
            if ordinal == 0
                && let Some(dest) = destination(spec.size)
                && !input.has_data().await?
            {
                let part = input.finish(upload_id, part_number, Vec::new())?;
                return pack_part(context, dest, part, spool.buffered(), None).await;
            }
            uploads
                .tasks
                .spawn(task::upload_one(context.clone(), spec, Box::pin(spool)));
        }
        ordinal += 1;
    }
    while !uploads.tasks.is_empty() {
        uploads.reap().await?;
    }
    let mut blocks = uploads.blocks;
    blocks.sort_unstable_by_key(|block| block.ordinal);
    let part = input.finish(upload_id, part_number, blocks)?;
    context.db.save_part(&part, None).await?;
    context.staged.adopted();
    Ok(part)
}

async fn spool_input(
    context: &UploadContext,
    input: &mut UploadBody<'_>,
    end: i64,
) -> Result<(Spool, u64)> {
    let mut spool = Spool::new(&context.config.data_dir, context.limits.spool.clone()).await?;
    while let Some(bytes) = input.next_until(end).await? {
        spool.write(&bytes).await?;
    }
    let size = spool.rewind().await?;
    Ok((spool, size))
}

const BUFFER_LIMIT: i64 = 8 * 1024 * 1024;

async fn buffer_part(
    context: &UploadContext,
    input: &mut UploadBody<'_>,
    length: i64,
) -> Result<(PackInput, Option<tokio::sync::OwnedSemaphorePermit>)> {
    if length <= BUFFER_LIMIT
        && let Ok(permit) = context
            .db
            .packs
            .buffers
            .clone()
            .try_acquire_many_owned(length as u32)
    {
        let mut bytes = Vec::with_capacity(length as usize);
        while let Some(frame) = input.next_until(length).await? {
            bytes.extend_from_slice(&frame);
        }
        return Ok((Box::new(std::io::Cursor::new(bytes)), Some(permit)));
    }
    let (spool, _) = spool_input(context, input, length).await?;
    Ok((spool.buffered(), None))
}

async fn pack_part(
    context: &UploadContext,
    dest: Destination,
    part: PartRecord,
    source: PackInput,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
) -> Result<PartRecord> {
    // Once the client body has passed every check, finish the disk/catalog
    // handoff even if the S3 response is cancelled.
    let config = context.config.clone();
    let db = context.db.clone();
    tokio::spawn(async move {
        let _permit = permit;
        db.packs
            .store(&db, dest, &config.packing, part, source)
            .await
    })
    .await?
}

#[derive(Default)]
struct InFlight {
    tasks: JoinSet<Result<BlockRef>>,
    blocks: Vec<BlockRef>,
}

impl InFlight {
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

fn block_size(chunk_size: usize, offset: i64, total: i64) -> Result<u64> {
    if chunk_size == 0 {
        anyhow::bail!("chunk size must be greater than zero");
    }
    let remaining = total
        .checked_sub(offset)
        .ok_or_else(|| anyhow!("object storage layout is invalid"))?;
    if remaining <= 0 {
        anyhow::bail!("object storage layout is invalid");
    }
    Ok((remaining as u64).min(chunk_size as u64))
}

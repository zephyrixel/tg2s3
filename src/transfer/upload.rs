mod body;
mod spool;
mod task;
#[cfg(test)]
mod tests;

use crate::block_store::SharedBlockStore;
use crate::config::Config;
use crate::db::Db;
use crate::engine::WriteStream;
use crate::limits::TransferLimits;
use crate::model::{BlockRef, PartRecord};
use anyhow::{Result, anyhow};
use body::UploadBody;
use spool::Spool;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use super::cleanup::StagedBlocks;

pub(crate) use spool::cleanup_stale_spools;

#[derive(Clone)]
pub(crate) struct UploadContext {
    db: Db,
    telegram: SharedBlockStore,
    config: Arc<Config>,
    limits: Arc<TransferLimits>,
    upload_slots: Arc<Semaphore>,
    staged: Arc<StagedBlocks>,
}

impl UploadContext {
    pub(crate) fn adopted(&self) {
        self.staged.adopted();
    }

    pub(crate) fn new(
        db: &Db,
        upload_id: &str,
        telegram: &SharedBlockStore,
        config: Arc<Config>,
        limits: Arc<TransferLimits>,
        upload_slots: Arc<Semaphore>,
    ) -> Self {
        Self {
            db: db.clone(),
            telegram: telegram.clone(),
            config,
            limits,
            upload_slots,
            staged: Arc::new(StagedBlocks::new(db, upload_id)),
        }
    }
}

#[derive(Clone)]
pub(super) struct BlockSpec {
    pub(super) upload_id: String,
    pub(super) part_number: i32,
    pub(super) ordinal: i64,
    pub(super) offset: i64,
    pub(super) size: u64,
}

pub(crate) async fn upload(
    context: &UploadContext,
    upload_id: &str,
    part_number: i32,
    body: WriteStream,
    expected_length: Option<i64>,
) -> Result<PartRecord> {
    let config = &context.config;
    let mut input = UploadBody::new(body, expected_length, &context.limits);
    let mut tasks = JoinSet::<Result<BlockRef>>::new();
    let mut blocks = Vec::new();
    let mut ordinal = 0;
    // A small quota can still stream arbitrarily many blocks. Reap a
    // completed upload before starting another file that would exceed it.
    let concurrency = match expected_length {
        Some(_) => config.upload_concurrency,
        None => (config.max_spool_bytes / config.chunk_size as u64)
            .clamp(1, config.upload_concurrency as u64) as usize,
    };

    while input.has_data().await? {
        if tasks.len() == concurrency {
            blocks.push(tasks.join_next().await.expect("nonempty upload set")??);
        }
        let offset = input.position;
        let size = block_size(
            config.chunk_size,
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
            tasks.spawn(task::upload_one(context.clone(), spec, Box::pin(reader)));
            while let Some(bytes) = input.next_until(end).await? {
                writer.write_all(&bytes).await?;
            }
        } else {
            let mut spool = Spool::new(&config.data_dir, context.limits.spool.clone()).await?;
            while let Some(bytes) = input.next_until(end).await? {
                spool.write(&bytes).await?;
            }
            spec.size = spool.rewind().await?;
            tasks.spawn(task::upload_one(context.clone(), spec, Box::pin(spool)));
        }
        ordinal += 1;
    }
    while let Some(result) = tasks.join_next().await {
        blocks.push(result??);
    }
    blocks.sort_unstable_by_key(|block| block.ordinal);
    Ok(PartRecord {
        upload_id: upload_id.to_owned(),
        part_number,
        size: input.position,
        etag: input.etag(),
        blocks,
    })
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

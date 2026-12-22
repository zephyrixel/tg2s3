mod body;
mod spool;
mod task;
#[cfg(test)]
mod tests;

use crate::block_store::SharedBlockStore;
use crate::config::Config;
use crate::db::Db;
use crate::engine::UploadInput;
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

pub(crate) use spool::{cleanup_stale_spools, spool_bytes};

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

struct BlockSpec {
    upload_id: String,
    part_number: i32,
    ordinal: i64,
    offset: i64,
    size: u64,
}

pub(crate) async fn upload(
    context: &UploadContext,
    upload_id: &str,
    part_number: i32,
    body: UploadInput,
) -> Result<PartRecord> {
    let config = &context.config;
    let expected_length = body.length;
    let mut input = UploadBody::new(body, &context.limits);
    let mut uploads = InFlight::default();
    let mut ordinal = 0;
    // A small quota can still stream arbitrarily many blocks. Reap a
    // completed upload before starting another file that would exceed it.
    let concurrency = match expected_length {
        Some(_) => config.upload_concurrency,
        None => (config.max_spool_bytes / config.chunk_size as u64)
            .clamp(1, config.upload_concurrency as u64) as usize,
    };

    while uploads.during(input.has_data()).await? {
        if uploads.tasks.len() == concurrency {
            uploads.reap().await?;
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
            let spool = uploads
                .during(async {
                    let mut spool =
                        Spool::new(&config.data_dir, context.limits.spool.clone()).await?;
                    while let Some(bytes) = input.next_until(end).await? {
                        spool.write(&bytes).await?;
                    }
                    spec.size = spool.rewind().await?;
                    Ok(spool)
                })
                .await?;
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
    let size = input.position;
    let (etag, checksum) = input.finish()?;
    Ok(PartRecord {
        upload_id: upload_id.to_owned(),
        part_number,
        size,
        etag,
        checksum,
        blocks,
    })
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

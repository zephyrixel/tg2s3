use crate::block_store::{DocumentReader, DownloadStream};
use crate::db::{ObjectRead, ReadPin};
use crate::limits::{
    AdmissionPermit, DownloadPermit, ReadWindow, TransferDirection, TransferLimits,
};
use crate::model::{BlockLocation, BlockRef, TelegramBackend};
use anyhow::{Context, Result};
use bytes::Bytes;
use futures_util::{Stream, StreamExt, stream};
use std::ops::Range;
use std::sync::Arc;
use tokio::sync::OwnedSemaphorePermit;
use tokio_util::task::AbortOnDropHandle;

struct ActiveBlock {
    ordinal: i64,
    remaining: i64,
    stream: DownloadStream,
    slot: Option<DownloadPermit>,
}

struct Ahead {
    task: AbortOnDropHandle<Result<ActiveBlock>>,
    _buffer: OwnedSemaphorePermit,
}

pub(crate) enum ReadMode {
    Client { _permit: AdmissionPermit },
    Copy,
}

struct Download {
    mode: ReadMode,
    reader: Arc<dyn DocumentReader>,
    range: Range<i64>,
    limits: Arc<TransferLimits>,
    blocks: std::vec::IntoIter<BlockRef>,
    current: Option<ActiveBlock>,
    ahead: Option<Ahead>,
    pin: Arc<ReadPin>,
}

/// Stream only the pinned blocks intersecting the requested range.
pub(crate) fn range_stream(
    reader: Arc<dyn DocumentReader>,
    mut read: ObjectRead,
    mode: ReadMode,
    limits: Arc<TransferLimits>,
) -> impl Stream<Item = Result<Bytes>> + Send + 'static {
    // Older manifests may retain a separate physical span for every S3 part.
    read.blocks
        .dedup_by(|next, previous| previous.append_contiguous(next));
    let state = Download {
        mode,
        reader,
        range: read.range,
        limits,
        blocks: read.blocks.into_iter(),
        current: None,
        ahead: None,
        pin: read.pin,
    };
    stream::try_unfold(state, |mut state| async move {
        if state.current.is_none() {
            state.current = state.next_block().await?;
        }
        while let Some(active) = &mut state.current {
            let Some(chunk) = active.stream.next().await else {
                state.current = state.next_block().await?;
                continue;
            };
            let bytes = chunk.with_context(|| format!("download block {}", active.ordinal))?;
            active.remaining -= bytes.len() as i64;
            if active.remaining <= super::STREAM_BUFFER_SIZE as i64 {
                state.prepare_next();
            }
            state
                .limits
                .bandwidth
                .throttle(TransferDirection::Download, bytes.len(), false)
                .await?;
            return Ok(Some((bytes, state)));
        }
        Ok(None)
    })
}

impl Download {
    async fn next_block(&mut self) -> Result<Option<ActiveBlock>> {
        // A copy may still hold an upload slot. Requeuing behind another
        // copy waiting to upload can deadlock when block sizes differ.
        let slot = self
            .current
            .take()
            .filter(|_| matches!(self.mode, ReadMode::Copy))
            .and_then(|block| block.slot);
        if let Some(ahead) = self.ahead.take() {
            drop(slot);
            return ahead.task.await?.map(Some);
        }
        let Some(block) = self.blocks.next() else {
            return Ok(None);
        };
        let slot = match slot {
            Some(slot) => slot,
            None => self.limits.downloads.acquire().await?,
        };
        self.open(block, slot).await.map(Some)
    }

    fn open(
        &self,
        block: BlockRef,
        slot: DownloadPermit,
    ) -> impl Future<Output = Result<ActiveBlock>> + Send + 'static {
        let reserved = matches!(self.mode, ReadMode::Copy)
            || matches!(block.location, BlockLocation::Local(_))
            || block.backend == TelegramBackend::BotApi;
        open_block(
            self.reader.clone(),
            self.pin.clone(),
            block,
            self.range.clone(),
            self.limits.downloads.window(slot, reserved),
        )
    }

    /// Opening a grammers block also starts its first segment. Both kinds of
    /// read-ahead use the same spare capacity and stop on disconnect.
    fn prepare_next(&mut self) {
        if self.ahead.is_some() || self.blocks.len() == 0 {
            return;
        }
        let Some((slot, buffer)) = self.limits.downloads.try_ahead() else {
            return;
        };
        let block = self.blocks.next().expect("next block exists");
        self.ahead = Some(Ahead {
            task: AbortOnDropHandle::new(tokio::spawn(self.open(block, slot))),
            _buffer: buffer,
        });
    }
}

async fn open_block(
    reader: Arc<dyn DocumentReader>,
    pin: Arc<ReadPin>,
    block: BlockRef,
    range: Range<i64>,
    window: ReadWindow,
) -> Result<ActiveBlock> {
    let start = range.start.max(block.offset) - block.offset;
    let end = range.end.min(block.offset + block.size) - block.offset;
    let physical = block.document_offset + start..block.document_offset + end;
    let slot = window.reservation();
    let stream = match block.location {
        BlockLocation::Local(token) => pin.packs.read(token, physical).await,
        BlockLocation::Telegram(_) => {
            let document = block.document()?;
            reader.read(document, physical, window).await
        }
    }
    .with_context(|| format!("download block {}", block.ordinal))?;
    Ok(ActiveBlock {
        ordinal: block.ordinal,
        remaining: end - start,
        stream,
        slot,
    })
}

use crate::block_store::{DownloadStream, Stores};
use crate::db::ObjectRead;
use crate::limits::{AdmissionPermit, TransferDirection, TransferLimits};
use crate::model::BlockRef;
use bytes::Bytes;
use futures_util::{Stream, StreamExt, stream};
use std::collections::HashSet;
use std::io;
use std::ops::Range;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::task::AbortOnDropHandle;

struct ActiveBlock {
    ordinal: i64,
    remaining: i64,
    stream: DownloadStream,
    slot: OwnedSemaphorePermit,
}

pub(crate) enum ReadMode {
    Client { _permit: AdmissionPermit },
    Copy,
}

struct Download {
    mode: ReadMode,
    stores: Arc<Stores>,
    slots: Arc<Semaphore>,
    range: Range<i64>,
    limits: Arc<TransferLimits>,
    blocks: std::vec::IntoIter<BlockRef>,
    current: Option<ActiveBlock>,
    ahead: Option<AbortOnDropHandle<io::Result<ActiveBlock>>>,
    _pin: Arc<HashSet<i64>>,
}

/// Stream only the pinned blocks intersecting the requested range.
pub(crate) fn range_stream(
    stores: Arc<Stores>,
    slots: Arc<Semaphore>,
    read: ObjectRead,
    mode: ReadMode,
    limits: Arc<TransferLimits>,
) -> impl Stream<Item = io::Result<Bytes>> + Send + 'static {
    let state = Download {
        mode,
        stores,
        slots,
        range: read.range,
        limits,
        blocks: read.blocks.into_iter(),
        current: None,
        ahead: None,
        _pin: read.pin,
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
            let bytes = chunk.map_err(|error| block_error(active.ordinal, error))?;
            active.remaining -= bytes.len() as i64;
            if active.remaining <= super::STREAM_BUFFER_SIZE as i64 {
                state.prepare_next();
            }
            state
                .limits
                .bandwidth
                .throttle(TransferDirection::Download, bytes.len(), false)
                .await
                .map_err(io::Error::other)?;
            return Ok(Some((bytes, state)));
        }
        Ok(None)
    })
}

impl Download {
    async fn next_block(&mut self) -> io::Result<Option<ActiveBlock>> {
        // A copy may still hold an upload slot. Requeuing behind another
        // copy waiting to upload can deadlock when block sizes differ.
        let slot = self
            .current
            .take()
            .filter(|_| matches!(self.mode, ReadMode::Copy))
            .map(|block| block.slot);
        if let Some(ahead) = self.ahead.take() {
            drop(slot);
            return ahead.await.map_err(io::Error::other)?.map(Some);
        }
        let Some(block) = self.blocks.next() else {
            return Ok(None);
        };
        let slot = match slot {
            Some(slot) => slot,
            None => self
                .slots
                .clone()
                .acquire_owned()
                .await
                .map_err(io::Error::other)?,
        };
        open_block(self.stores.clone(), block, self.range.clone(), slot)
            .await
            .map(Some)
    }

    /// Overlap the next backend handshake with the last buffer of the
    /// current block. Never queue ahead of a reader waiting for a slot.
    fn prepare_next(&mut self) {
        if self.ahead.is_some() || self.blocks.len() == 0 {
            return;
        }
        let Ok(slot) = self.slots.clone().try_acquire_owned() else {
            return;
        };
        let block = self.blocks.next().expect("next block exists");
        let open = open_block(self.stores.clone(), block, self.range.clone(), slot);
        self.ahead = Some(AbortOnDropHandle::new(tokio::spawn(open)));
    }
}

async fn open_block(
    stores: Arc<Stores>,
    block: BlockRef,
    range: Range<i64>,
    slot: OwnedSemaphorePermit,
) -> io::Result<ActiveBlock> {
    let start = range.start.max(block.offset) - block.offset;
    let end = range.end.min(block.offset + block.size) - block.offset;
    let stream = stores
        .client(block.storage_id)
        .map_err(io::Error::other)?
        .download_stream(
            &block,
            block.document_offset + start,
            block.document_offset + end - 1,
        )
        .await
        .map_err(|error| block_error(block.ordinal, error))?;
    Ok(ActiveBlock {
        ordinal: block.ordinal,
        remaining: end - start,
        stream,
        slot,
    })
}

fn block_error(ordinal: i64, error: anyhow::Error) -> io::Error {
    io::Error::other(error.context(format!("download block {ordinal}")))
}

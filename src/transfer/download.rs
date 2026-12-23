use crate::block_store::{DownloadStream, Stores};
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
    _slot: OwnedSemaphorePermit,
}

struct Download {
    stores: Arc<Stores>,
    slots: Arc<Semaphore>,
    range: Range<i64>,
    limits: Arc<TransferLimits>,
    blocks: std::vec::IntoIter<BlockRef>,
    current: Option<ActiveBlock>,
    ahead: Option<AbortOnDropHandle<io::Result<ActiveBlock>>>,
    _pin: Arc<HashSet<i64>>,
    _permit: AdmissionPermit,
}

/// Only intersecting blocks are passed in. Each backend stream owns one slot
/// and releases it on EOF, failure, or cancellation by the HTTP client.
pub(crate) fn range_stream(
    stores: Arc<Stores>,
    slots: Arc<Semaphore>,
    blocks: Vec<BlockRef>,
    pin: Arc<HashSet<i64>>,
    range: Range<i64>,
    permit: AdmissionPermit,
    limits: Arc<TransferLimits>,
) -> impl Stream<Item = io::Result<Bytes>> + Send + 'static {
    let state = Download {
        stores,
        slots,
        range,
        limits,
        blocks: blocks.into_iter(),
        current: None,
        ahead: None,
        _pin: pin,
        _permit: permit,
    };
    stream::try_unfold(state, |mut state| async move {
        loop {
            if state.current.is_none() {
                state.current = state.next_block().await?;
            }
            let Some(active) = &mut state.current else {
                return Ok(None);
            };
            let Some(chunk) = active.stream.next().await else {
                state.current = None;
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
    })
}

impl Download {
    async fn next_block(&mut self) -> io::Result<Option<ActiveBlock>> {
        if let Some(ahead) = self.ahead.take() {
            return ahead.await.map_err(io::Error::other)?.map(Some);
        }
        let Some(block) = self.blocks.next() else {
            return Ok(None);
        };
        let slot = self
            .slots
            .clone()
            .acquire_owned()
            .await
            .map_err(io::Error::other)?;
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
        _slot: slot,
    })
}

fn block_error(ordinal: i64, error: anyhow::Error) -> io::Error {
    io::Error::other(error.context(format!("download block {ordinal}")))
}

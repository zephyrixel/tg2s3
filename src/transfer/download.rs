use crate::block_store::{DocumentReader, DownloadStream};
use crate::db::{ObjectRead, ReadPin};
use crate::limits::{AdmissionPermit, TransferDirection, TransferLimits};
use crate::model::{BlockLocation, BlockRef};
use bytes::Bytes;
use futures_util::{Stream, StreamExt, stream};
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
    reader: Arc<dyn DocumentReader>,
    slots: Arc<Semaphore>,
    range: Range<i64>,
    limits: Arc<TransferLimits>,
    blocks: std::vec::IntoIter<BlockRef>,
    current: Option<ActiveBlock>,
    ahead: Option<AbortOnDropHandle<io::Result<ActiveBlock>>>,
    pin: Arc<ReadPin>,
}

/// Stream only the pinned blocks intersecting the requested range.
pub(crate) fn range_stream(
    reader: Arc<dyn DocumentReader>,
    slots: Arc<Semaphore>,
    mut read: ObjectRead,
    mode: ReadMode,
    limits: Arc<TransferLimits>,
) -> impl Stream<Item = io::Result<Bytes>> + Send + 'static {
    // Adjacent multipart spans may now share one physical document. Merge
    // only the read plan, leaving the stored part boundaries untouched.
    read.blocks.dedup_by(|next, previous| {
        if previous.id == next.id
            && previous.document_offset + previous.size == next.document_offset
        {
            previous.size += next.size;
            true
        } else {
            false
        }
    });
    let state = Download {
        mode,
        reader,
        slots,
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
        open_block(
            self.reader.clone(),
            self.pin.clone(),
            block,
            self.range.clone(),
            slot,
        )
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
        let open = open_block(
            self.reader.clone(),
            self.pin.clone(),
            block,
            self.range.clone(),
            slot,
        );
        self.ahead = Some(AbortOnDropHandle::new(tokio::spawn(open)));
    }
}

async fn open_block(
    reader: Arc<dyn DocumentReader>,
    pin: Arc<ReadPin>,
    block: BlockRef,
    range: Range<i64>,
    slot: OwnedSemaphorePermit,
) -> io::Result<ActiveBlock> {
    let start = range.start.max(block.offset) - block.offset;
    let end = range.end.min(block.offset + block.size) - block.offset;
    let physical = block.document_offset + start..block.document_offset + end;
    let stream = match block.location {
        BlockLocation::Local(token) => pin.packs.read(token, physical).await,
        BlockLocation::Telegram(_) => {
            let document = block.document().map_err(io::Error::other)?;
            reader.read(document, physical).await
        }
    }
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

use crate::block_store::{DownloadStream, SharedBlockStore};
use crate::limits::{AdmissionPermit, TransferDirection, TransferLimits};
use crate::model::BlockRef;
use bytes::Bytes;
use futures_util::{Stream, StreamExt, stream};
use std::collections::HashSet;
use std::io;
use std::ops::Range;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

struct ActiveBlock {
    ordinal: i64,
    stream: DownloadStream,
    _slot: OwnedSemaphorePermit,
}

struct Download {
    telegram: SharedBlockStore,
    slots: Arc<Semaphore>,
    range: Range<i64>,
    limits: Arc<TransferLimits>,
    blocks: std::vec::IntoIter<BlockRef>,
    current: Option<ActiveBlock>,
    _pin: Arc<HashSet<i64>>,
    _permit: AdmissionPermit,
}

/// Only intersecting blocks are passed in. Each backend stream owns one slot
/// and releases it on EOF, failure, or cancellation by the HTTP client.
pub(crate) fn range_stream(
    telegram: SharedBlockStore,
    slots: Arc<Semaphore>,
    blocks: Vec<BlockRef>,
    pin: Arc<HashSet<i64>>,
    range: Range<i64>,
    permit: AdmissionPermit,
    limits: Arc<TransferLimits>,
) -> impl Stream<Item = io::Result<Bytes>> + Send + 'static {
    let state = Download {
        telegram,
        slots,
        range,
        limits,
        blocks: blocks.into_iter(),
        current: None,
        _pin: pin,
        _permit: permit,
    };
    stream::try_unfold(state, |mut state| async move {
        loop {
            if let Some(active) = &mut state.current {
                match active.stream.next().await {
                    Some(Ok(bytes)) if bytes.is_empty() => continue,
                    Some(Ok(bytes)) => {
                        state
                            .limits
                            .bandwidth
                            .throttle(TransferDirection::Download, bytes.len(), false)
                            .await
                            .map_err(io::Error::other)?;
                        return Ok(Some((bytes, state)));
                    }
                    Some(Err(error)) => return Err(block_error(active.ordinal, error)),
                    None => state.current = None,
                }
            }
            let Some(block) = state.blocks.next() else {
                return Ok(None);
            };
            let start = state.range.start.max(block.offset) - block.offset;
            let end = state.range.end.min(block.offset + block.size) - block.offset - 1;
            let slot = state
                .slots
                .clone()
                .acquire_owned()
                .await
                .map_err(io::Error::other)?;
            let stream = state
                .telegram
                .download_stream(&block, start, end)
                .await
                .map_err(|error| block_error(block.ordinal, error))?;
            state.current = Some(ActiveBlock {
                ordinal: block.ordinal,
                stream,
                _slot: slot,
            });
        }
    })
}

fn block_error(ordinal: i64, error: anyhow::Error) -> io::Error {
    io::Error::other(error.context(format!("download block {ordinal}")))
}

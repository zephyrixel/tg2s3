//! MTProto streamed uploads. Only a completed final send can create a message.
use crate::block_store::Store;
use crate::db::Db;
use crate::request_error::RequestError;
use crate::telegram::PreparedDocument;
use anyhow::{Result, ensure};
use futures_util::{TryStreamExt, stream::FuturesOrdered};
use tokio::sync::{Semaphore, SemaphorePermit};
use uuid::Uuid;

pub(crate) const SEGMENT: u64 = 512 * 1024;

/// Bytes that definitely precede the last part, even when the size is aligned.
pub(crate) fn prefix_size(size: u64) -> u64 {
    size.saturating_sub(1) / SEGMENT * SEGMENT
}

pub(crate) enum Segment {
    More(Vec<u8>),
    Last(Vec<u8>),
}

pub(crate) trait SegmentReader {
    fn read_segment(&mut self, remaining: u64) -> impl Future<Output = Result<Segment>> + Send;
}

pub(crate) struct Sender<'a> {
    pub db: &'a Db,
    pub store: &'a Store,
    pub slots: &'a Semaphore,
}

impl Sender<'_> {
    pub async fn slot(&self) -> Result<SemaphorePermit<'_>> {
        let slot = self.slots.acquire().await?;
        ensure!(
            !self.db.bot_cooling(self.store.bot_id).await?,
            RequestError::SlowDown
        );
        Ok(slot)
    }
}

pub(crate) struct StreamUpload {
    id: i64,
    next: i32,
}

impl Default for StreamUpload {
    fn default() -> Self {
        Self {
            id: Uuid::new_v4().as_u128() as i64,
            next: 0,
        }
    }
}

impl StreamUpload {
    pub fn offset(&self) -> u64 {
        self.next as u64 * SEGMENT
    }

    /// Upload only proven non-final parts. The last part may itself be full.
    /// A local pack can stage a prefix and resume at the acknowledged cursor.
    pub async fn full_segments(
        &mut self,
        sender: &Sender<'_>,
        reader: &mut impl SegmentReader,
        mut remaining: u64,
    ) -> Result<Vec<u8>> {
        let id = self.id;
        let mut pending = FuturesOrdered::new();
        let mut index = self.next;
        let mut tail = Vec::new();
        while remaining > 0 {
            // Keep polling earlier RPCs even if the client stops writing
            // or we're waiting for a global slot. Advance only in order.
            let read = reader.read_segment(remaining);
            let next = async {
                let part = match read.await? {
                    Segment::More(bytes) => (bytes, Some(sender.slot().await?)),
                    Segment::Last(bytes) => (bytes, None),
                };
                Ok::<_, anyhow::Error>(part)
            };
            tokio::pin!(next);
            let (bytes, slot) = loop {
                tokio::select! {
                    biased;
                    ack = pending.try_next(), if !pending.is_empty() => {
                        ack?;
                        self.next += 1;
                    }
                    data = &mut next, if pending.len() < 4 => break data?,
                }
            };
            let Some(slot) = slot else {
                tail = bytes;
                break;
            };
            pending.push_back(async move {
                let _slot = slot;
                sender
                    .store
                    .client
                    .save_stream_part(id, index, -1, bytes)
                    .await
            });
            index += 1;
            remaining -= SEGMENT;
        }
        while pending.try_next().await?.is_some() {
            self.next += 1;
        }
        Ok(tail)
    }

    /// Final writes and repairs share the same numbering. The cursor is the
    /// index of the real last part, never an extra zero-length terminator.
    pub async fn save(&self, sender: &Sender<'_>, index: i32, bytes: Vec<u8>) -> Result<()> {
        ensure!(
            !bytes.is_empty() && (0..=self.next).contains(&index),
            "invalid streamed file part"
        );
        let total = if index == self.next { index + 1 } else { -1 };
        let _slot = sender.slot().await?;
        sender
            .store
            .client
            .save_stream_part(self.id, index, total, bytes)
            .await
    }

    pub async fn finish(&self, sender: &Sender<'_>, tail: Vec<u8>) -> Result<()> {
        self.save(sender, self.next, tail).await
    }

    pub fn document(&self, size: u64, filename: &str) -> PreparedDocument {
        PreparedDocument::streamed(self.id, size.div_ceil(SEGMENT) as i32, filename.to_owned())
    }
}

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

pub(crate) trait SegmentReader {
    fn read_segment(&mut self, limit: usize) -> impl Future<Output = Result<Vec<u8>>> + Send;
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

    /// Stop at the first short segment. A pack can resume at this cursor
    /// when more bytes arrive. Never hold an RPC slot waiting for a client.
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
            let limit = remaining.min(SEGMENT) as usize;
            let next = async {
                let bytes = reader.read_segment(limit).await?;
                let slot = if bytes.len() == SEGMENT as usize {
                    Some(sender.slot().await?)
                } else {
                    None
                };
                Ok::<_, anyhow::Error>((bytes, slot))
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

    // https://core.telegram.org/api/files#streamed-uploads
    // Exact multiples need an empty final segment excluded from the count.
    pub async fn finish(&self, sender: &Sender<'_>, tail: Vec<u8>) -> Result<()> {
        let total = self.next + i32::from(!tail.is_empty());
        self.save(sender, self.next, total, tail).await
    }

    pub async fn save(
        &self,
        sender: &Sender<'_>,
        index: i32,
        total: i32,
        bytes: Vec<u8>,
    ) -> Result<()> {
        let _slot = sender.slot().await?;
        sender
            .store
            .client
            .save_stream_part(self.id, index, total, bytes)
            .await
    }

    pub fn document(&self, size: u64, filename: &str) -> PreparedDocument {
        PreparedDocument::streamed(self.id, size.div_ceil(SEGMENT) as i32, filename.to_owned())
    }
}

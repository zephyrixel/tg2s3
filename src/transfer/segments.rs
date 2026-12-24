//! MTProto streamed uploads. Only a completed final send can create a message.
use crate::block_store::{PartKind, Store, UploadReader};
use crate::db::Db;
use crate::telegram::PreparedDocument;
use anyhow::{Result, ensure};
use futures_util::{TryStreamExt, stream::FuturesUnordered};
use md5::{Digest, Md5};
use std::collections::BTreeSet;
use tokio::io::AsyncReadExt;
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

// Telegram requires a checksum over the original byte order for small
// known-length documents. Compute it while reading, before parallel dispatch.
struct Known {
    reader: UploadReader,
    digest: Option<Md5>,
}

impl SegmentReader for Known {
    async fn read_segment(&mut self, remaining: u64) -> Result<Segment> {
        let mut bytes = vec![0; remaining.min(SEGMENT) as usize];
        self.reader.read_exact(&mut bytes).await?;
        if let Some(digest) = &mut self.digest {
            digest.update(&bytes);
        }
        Ok(Segment::More(bytes))
    }
}

pub(crate) struct Sender<'a> {
    pub db: &'a Db,
    pub store: &'a Store,
    pub window: usize,
    pub slots: &'a Semaphore,
}

impl Sender<'_> {
    async fn slot(&self) -> Result<SemaphorePermit<'_>> {
        let slot = self.slots.acquire().await?;
        self.store.check_cooldown(self.db)?;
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

    pub async fn known(
        sender: &Sender<'_>,
        reader: UploadReader,
        size: u64,
        filename: &str,
    ) -> Result<PreparedDocument> {
        let mut stream = Self::default();
        let total = size.div_ceil(SEGMENT) as i32;
        let small = size <= 10 * 1024 * 1024;
        let kind = if small {
            PartKind::Small
        } else {
            PartKind::Big(total)
        };
        let mut input = Known {
            reader,
            digest: small.then(Md5::new),
        };
        stream.dispatch(sender, &mut input, size, kind).await?;
        Ok(match input.digest {
            Some(hash) => PreparedDocument::small(
                stream.id,
                total,
                filename.to_owned(),
                format!("{:x}", hash.finalize()),
            ),
            None => stream.document(size, filename),
        })
    }

    /// Upload only proven non-final parts. The last part may itself be full.
    /// A local pack can stage a prefix and resume at the acknowledged cursor.
    pub async fn full_segments(
        &mut self,
        sender: &Sender<'_>,
        reader: &mut impl SegmentReader,
        remaining: u64,
    ) -> Result<Vec<u8>> {
        self.dispatch(sender, reader, remaining, PartKind::Streaming)
            .await
    }

    async fn dispatch(
        &mut self,
        sender: &Sender<'_>,
        reader: &mut impl SegmentReader,
        mut remaining: u64,
        kind: PartKind,
    ) -> Result<Vec<u8>> {
        let id = self.id;
        // A slow earlier part must not hide a later rejection or stall the
        // other sockets. Only the contiguous prefix is safe to resume from.
        let mut pending = FuturesUnordered::new();
        let mut outstanding = BTreeSet::new();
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
                        outstanding.remove(&ack?.expect("nonempty upload queue"));
                        self.next = outstanding.first().copied().unwrap_or(index);
                    }
                    data = &mut next, if pending.len() < sender.window => break data?,
                }
            };
            let Some(slot) = slot else {
                tail = bytes;
                break;
            };
            remaining -= bytes.len() as u64;
            outstanding.insert(index);
            pending.push(async move {
                let _slot = slot;
                sender
                    .store
                    .client
                    .save_part(id, index, kind, bytes)
                    .await?;
                Ok::<_, anyhow::Error>(index)
            });
            index += 1;
        }
        while let Some(ack) = pending.try_next().await? {
            outstanding.remove(&ack);
            self.next = outstanding.first().copied().unwrap_or(index);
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
        let kind = if index == self.next {
            PartKind::Big(index + 1)
        } else {
            PartKind::Streaming
        };
        let _slot = sender.slot().await?;
        sender
            .store
            .client
            .save_part(self.id, index, kind, bytes)
            .await
    }

    pub async fn finish(&self, sender: &Sender<'_>, tail: Vec<u8>) -> Result<()> {
        self.save(sender, self.next, tail).await
    }

    pub fn document(&self, size: u64, filename: &str) -> PreparedDocument {
        PreparedDocument::streamed(self.id, size.div_ceil(SEGMENT) as i32, filename.to_owned())
    }
}

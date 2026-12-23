use crate::checksum::Checksums;
use crate::engine::{UploadInput, WriteStream};
use crate::limits::{AdmissionPermit, TransferDirection, TransferLimits};
use crate::model::{BlockRef, PartRecord};
use crate::request_error::RequestError;
use crate::transfer::segments::{SEGMENT, Segment, SegmentReader};
use anyhow::{Result, anyhow, bail};
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream::Fuse};
use md5::{Digest, Md5};
use std::sync::Arc;
use tokio::io::{AsyncWrite, AsyncWriteExt};

/// The input stream is checked and hashed once, irrespective of how its
/// frames happen to straddle Telegram document boundaries.
pub(super) struct UploadBody {
    source: Fuse<WriteStream>,
    pending: Bytes,
    copy_permit: Option<AdmissionPermit>,
    expected: Option<i64>,
    limits: Arc<TransferLimits>,
    digest: Md5,
    checksums: Checksums,
    pub(super) position: i64,
}

impl UploadBody {
    pub(super) fn new(input: UploadInput, limits: Arc<TransferLimits>) -> Self {
        Self {
            source: input.stream.fuse(),
            expected: input.length,
            checksums: input.checksums,
            limits,
            pending: Bytes::new(),
            copy_permit: input.copy_permit,
            digest: Md5::new(),
            position: 0,
        }
    }

    pub(super) async fn has_data(&mut self) -> Result<bool> {
        if self.pending.is_empty() {
            let mut frames = self
                .source
                .by_ref()
                .try_filter(|frame| std::future::ready(!frame.is_empty()));
            // Telegram reads have their own timeout. Waiting for a download
            // slot or bandwidth during a copy is not client inactivity.
            let frame = if self.copy_permit.is_some() {
                frames.try_next().await?
            } else {
                tokio::time::timeout(self.limits.upload_idle, frames.try_next())
                    .await
                    .map_err(|_| anyhow!(RequestError::RequestTimeout))??
            };
            let Some(frame) = frame else {
                if self.expected.is_some_and(|length| self.position != length) {
                    bail!(RequestError::IncompleteBody);
                }
                return Ok(false);
            };
            let end = self
                .position
                .checked_add(frame.len() as i64)
                .ok_or_else(|| anyhow!(RequestError::EntityTooLarge))?;
            if end > self.limits.max_object_size {
                bail!(RequestError::EntityTooLarge);
            }
            if self.expected.is_some_and(|length| end > length) {
                bail!(RequestError::IncompleteBody);
            }
            self.limits
                .bandwidth
                .throttle(TransferDirection::Upload, frame.len(), true)
                .await?;
            self.digest.update(&frame);
            self.checksums.update(&frame);
            self.pending = frame;
        }
        Ok(true)
    }

    pub(super) async fn next_until(&mut self, end: i64) -> Result<Option<Bytes>> {
        if self.position == end || !self.has_data().await? {
            return Ok(None);
        }
        let len = (end - self.position).min(self.pending.len() as i64);
        self.position += len;
        Ok(Some(self.pending.split_to(len as usize)))
    }

    pub(super) async fn write_until(
        &mut self,
        end: i64,
        writer: &mut (impl AsyncWrite + Unpin),
    ) -> Result<()> {
        while let Some(frame) = self.next_until(end).await? {
            writer.write_all(&frame).await?;
        }
        Ok(())
    }

    pub(super) fn finish(
        self,
        upload_id: &str,
        part_number: i32,
        blocks: Vec<BlockRef>,
    ) -> Result<PartRecord> {
        let digest = self.digest.finalize();
        Ok(PartRecord {
            upload_id: upload_id.to_owned(),
            part_number,
            size: self.position,
            etag: format!("{digest:x}"),
            checksum: self.checksums.verify(&digest)?,
            blocks,
        })
    }
}

impl SegmentReader for UploadBody {
    async fn read_segment(&mut self, remaining: u64) -> Result<Segment> {
        let limit = remaining.min(SEGMENT) as usize;
        let mut bytes = Vec::with_capacity(limit);
        self.write_until(self.position + limit as i64, &mut bytes)
            .await?;
        // Peek without consuming the next frame or holding a Telegram slot.
        // At a document boundary we already know the total, even before EOF.
        if remaining > SEGMENT && bytes.len() == limit && self.has_data().await? {
            Ok(Segment::More(bytes))
        } else {
            Ok(Segment::Last(bytes))
        }
    }
}

use super::{Pack, Preview, SEGMENT};
use crate::telegram::PreparedDocument;
use crate::transfer::segments::{SegmentReader, Sender, StreamUpload};
use anyhow::Result;
use std::io::SeekFrom;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::sync::CancellationToken;

impl SegmentReader for File {
    async fn read_segment(&mut self, limit: usize) -> Result<Vec<u8>> {
        let mut bytes = vec![0; limit];
        self.read_exact(&mut bytes).await?;
        Ok(bytes)
    }
}

/// Temporary progress is disposable. Repairs always read the sealed local file.
#[derive(Default)]
pub(super) struct Session {
    stream: StreamUpload,
    pub rollback: Option<CancellationToken>,
    finalized: bool,
    missing: Option<i32>,
    repairs: Vec<i32>,
}

impl Session {
    pub fn valid(&self) -> bool {
        !self
            .rollback
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
    }

    pub fn ready(&mut self, pack: &mut Pack, preview: Option<&Preview>) -> bool {
        self.rollback = None;
        if !pack.open {
            return true;
        }
        if let Some(preview) = preview
            && preview.end > pack.size
        {
            pack.size = preview.end;
            self.rollback = Some(preview.rollback.clone());
        }
        self.stream.offset() + SEGMENT <= pack.size
    }

    pub fn request_repair(&mut self, index: i32, size: u64) -> bool {
        // Repeated misses or a run of missing segments suggest an expired ID.
        if !self.finalized
            || !(0..size.div_ceil(SEGMENT) as i32).contains(&index)
            || self.repairs.len() >= 4
            || self.repairs.contains(&index)
        {
            return false;
        }
        self.missing = Some(index);
        self.repairs.push(index);
        true
    }

    pub async fn upload(
        &mut self,
        sender: &Sender<'_>,
        mut file: File,
        pack: &Pack,
        filename: &str,
    ) -> Result<Option<PreparedDocument>> {
        if let Some(index) = self.missing {
            let offset = index as u64 * SEGMENT;
            file.seek(SeekFrom::Start(offset)).await?;
            let bytes = file
                .read_segment((pack.size - offset).min(SEGMENT) as usize)
                .await?;
            let total = if bytes.len() == SEGMENT as usize {
                -1
            } else {
                index + 1
            };
            self.stream.save(sender, index, total, bytes).await?;
            self.missing = None;
        } else if !self.finalized {
            let end = if pack.open {
                pack.size / SEGMENT * SEGMENT
            } else {
                pack.size
            };
            let start = self.stream.offset();
            file.seek(SeekFrom::Start(start)).await?;
            let tail = self
                .stream
                .full_segments(sender, &mut file, end - start)
                .await?;
            if pack.open {
                return Ok(None);
            }
            self.stream.finish(sender, tail).await?;
            self.finalized = true;
        }
        Ok(Some(self.stream.document(pack.size, filename)))
    }
}

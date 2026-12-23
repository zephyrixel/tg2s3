use super::{Pack, Preview, SEGMENT};
use crate::telegram::PreparedDocument;
use crate::transfer::segments::{Segment, SegmentReader, Sender, StreamUpload, prefix_size};
use anyhow::Result;
use std::io::SeekFrom;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::sync::CancellationToken;

async fn read_part(file: &mut File, remaining: u64) -> Result<Vec<u8>> {
    let mut bytes = vec![0; remaining.min(SEGMENT) as usize];
    file.read_exact(&mut bytes).await?;
    Ok(bytes)
}

impl SegmentReader for File {
    async fn read_segment(&mut self, remaining: u64) -> Result<Segment> {
        // Only the aligned, non-final prefix is scheduled for pre-upload.
        Ok(Segment::More(read_part(self, remaining).await?))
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
        self.stream.offset() < prefix_size(pack.size)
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
        if !self.finalized {
            let start = self.stream.offset();
            file.seek(SeekFrom::Start(start)).await?;
            self.stream
                .full_segments(sender, &mut file, prefix_size(pack.size) - start)
                .await?;
            if pack.open {
                return Ok(None);
            }
            let tail = read_part(&mut file, pack.size - self.stream.offset()).await?;
            self.stream.finish(sender, tail).await?;
            self.finalized = true;
        } else if let Some(index) = self.missing {
            let offset = index as u64 * SEGMENT;
            file.seek(SeekFrom::Start(offset)).await?;
            let bytes = read_part(&mut file, pack.size - offset).await?;
            self.stream.save(sender, index, bytes).await?;
            self.missing = None;
        }
        Ok(Some(self.stream.document(pack.size, filename)))
    }
}

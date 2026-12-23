use super::{Pack, Worker};
use crate::block_store::Store;
use crate::telegram::PreparedDocument;
use anyhow::Result;
use futures_util::{TryStreamExt, stream};
use std::io::SeekFrom;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use uuid::Uuid;

pub(crate) const SEGMENT: u64 = 512 * 1024;

/// Telegram may discard temporary parts at any time. Only the local prefix
/// is durable. A new session always starts from byte zero with a fresh ID.
pub(crate) struct Session {
    id: i64,
    next: i32,
}

impl Default for Session {
    fn default() -> Self {
        Self {
            id: Uuid::new_v4().as_u128() as i64,
            next: 0,
        }
    }
}

impl Session {
    fn offset(&self) -> u64 {
        self.next as u64 * SEGMENT
    }

    pub fn has_segment(&self, size: u64) -> bool {
        self.offset() + SEGMENT <= size
    }

    pub async fn upload(
        &mut self,
        worker: &Worker,
        store: &Store,
        mut file: File,
        pack: &Pack,
        filename: &str,
    ) -> Result<Option<PreparedDocument>> {
        file.seek(SeekFrom::Start(self.offset())).await?;
        let end = i32::try_from(pack.size / SEGMENT)?;
        let id = self.id;
        // Read the committed prefix in order, then let up to four RPCs
        // overlap. A global slot covers the buffer as well as its RPC.
        stream::try_unfold((&mut file, self.next), |(file, index)| async move {
            if index == end {
                return Ok::<_, anyhow::Error>(None);
            }
            let slot = worker.segment_slot(store).await?;
            let mut bytes = vec![0; SEGMENT as usize];
            file.read_exact(&mut bytes).await?;
            Ok(Some(((index, bytes, slot), (file, index + 1))))
        })
        .try_for_each_concurrent(4, |(index, bytes, slot)| async move {
            let _slot = slot;
            store.client.save_stream_part(id, index, -1, bytes).await
        })
        .await?;
        self.next = end;
        if pack.open {
            return Ok(None);
        }

        // https://core.telegram.org/api/files#streamed-uploads
        // Finalize only after all full segments were acknowledged. An exact
        // multiple needs an empty terminal part, excluded from the count.
        let total = i32::try_from(pack.size.div_ceil(SEGMENT))?;
        let _slot = worker.segment_slot(store).await?;
        let mut tail = vec![0; (pack.size - self.offset()) as usize];
        file.read_exact(&mut tail).await?;
        store.client.save_stream_part(id, end, total, tail).await?;
        Ok(Some(PreparedDocument::streamed(
            id,
            total,
            filename.to_owned(),
        )))
    }
}

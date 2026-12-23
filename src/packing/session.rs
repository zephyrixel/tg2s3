use super::Pack;
use crate::block_store::Store;
use crate::db::Db;
use crate::telegram::PreparedDocument;
use anyhow::Result;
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
        db: &Db,
        store: &Store,
        mut file: File,
        pack: &Pack,
        filename: &str,
    ) -> Result<Option<PreparedDocument>> {
        file.seek(SeekFrom::Start(self.offset())).await?;
        // https://core.telegram.org/api/files#streamed-uploads
        // Only read the snapshot's committed bytes, even during an append.
        let total = i32::try_from(pack.size.div_ceil(SEGMENT))?;
        loop {
            let full = self.has_segment(pack.size);
            if !full && pack.open {
                return Ok(None);
            }
            if db.bot_cooling(store.bot_id).await? {
                anyhow::bail!(crate::request_error::RequestError::SlowDown);
            }
            // An exact multiple requires a final empty part. It does not
            // increment the number of parts in InputFileBig.
            let length = (pack.size - self.offset()).min(SEGMENT);
            let mut bytes = vec![0; length as usize];
            file.read_exact(&mut bytes).await?;
            store
                .client
                .save_stream_part(self.id, self.next, if full { -1 } else { total }, bytes)
                .await?;
            if !full {
                break;
            }
            self.next += 1;
        }
        Ok(Some(PreparedDocument::streamed(
            self.id,
            total,
            filename.to_owned(),
        )))
    }
}

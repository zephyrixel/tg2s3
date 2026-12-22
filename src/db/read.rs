use super::Db;
use super::support::{block_from_row, load_object_blocks_tx, parse_metadata};
use crate::model::{BlockRef, ObjectHead, validate_coverage};
use crate::request_error::RequestError;
use anyhow::{Result, anyhow, ensure};
use futures_util::TryStreamExt;
use sqlx::{Executor, Row, Sqlite};
use std::collections::HashSet;
use std::ops::Range;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::RwLock;

/// Opening a snapshot and registering its lease must appear atomic to GC.
/// Reads may open in parallel. The gate is never held during Telegram I/O.
#[derive(Default)]
pub(super) struct ReadLeases {
    gate: RwLock<()>,
    pins: Mutex<Vec<Weak<HashSet<i64>>>>,
}

impl ReadLeases {
    fn register(&self, ids: &Arc<HashSet<i64>>) {
        let mut pins = self.pins.lock().expect("read leases poisoned");
        pins.retain(|pin| pin.strong_count() != 0);
        pins.push(Arc::downgrade(ids));
    }

    pub(super) async fn active(&self) -> Vec<Arc<HashSet<i64>>> {
        let _selection = self.gate.write().await;
        self.pins
            .lock()
            .expect("read leases poisoned")
            .iter()
            .filter_map(Weak::upgrade)
            .collect()
    }
}

pub(crate) struct ObjectRead {
    pub head: ObjectHead,
    pub range: Range<i64>,
    pub blocks: Vec<BlockRef>,
    pub pin: Arc<HashSet<i64>>,
}

async fn head<'c>(
    connection: impl Executor<'c, Database = Sqlite>,
    bucket: &str,
    key: &str,
) -> Result<ObjectHead> {
    let row = sqlx::query(
        "SELECT id, size, etag, metadata_json, modified_at
         FROM objects WHERE bucket = ?1 AND object_key = ?2",
    )
    .bind(bucket)
    .bind(key)
    .fetch_optional(connection)
    .await?
    .ok_or_else(|| anyhow!(RequestError::NoSuchKey))?;
    let size = row.get("size");
    ensure!(size >= 0, "object storage layout is invalid");
    Ok(ObjectHead {
        id: row.get("id"),
        size,
        etag: row.get("etag"),
        metadata: parse_metadata(row.get("metadata_json"))?,
        modified_at: row.get("modified_at"),
    })
}

impl Db {
    pub(crate) async fn object_head(&self, bucket: &str, key: &str) -> Result<ObjectHead> {
        head(&self.pool, bucket, key).await
    }

    pub(crate) async fn pin_object(
        &self,
        bucket: &str,
        key: &str,
        select: impl FnOnce(&ObjectHead) -> Result<Range<i64>>,
    ) -> Result<ObjectRead> {
        let _opening = self.reads.gate.read().await;
        let mut tx = self.pool.begin().await?;
        let head = head(&mut *tx, bucket, key).await?;
        let range = select(&head)?;
        let blocks = if range == (0..head.size) {
            load_object_blocks_tx(&mut tx, head.id).await?
        } else {
            // Seek to the preceding start offset so a range inside a block
            // includes that block without scanning earlier ones.
            let mut rows = sqlx::query(
                "SELECT b.id, ob.ordinal, ob.byte_offset, ob.size, b.chat_id, b.message_id,
                        b.backend, b.document_id, b.file_id, b.file_unique_id, b.message_date
                 FROM object_blocks ob JOIN telegram_blocks b ON b.id = ob.block_id
                 WHERE ob.object_id = ?1 AND ob.byte_offset >= (
                     SELECT MAX(byte_offset) FROM object_blocks
                     WHERE object_id = ?1 AND byte_offset <= ?2
                 ) AND ob.byte_offset < ?3 ORDER BY ob.byte_offset",
            )
            .bind(head.id)
            .bind(range.start)
            .bind(range.end)
            .fetch(&mut *tx);
            let mut blocks = Vec::new();
            while let Some(row) = rows.try_next().await? {
                blocks.push(block_from_row(row)?);
            }
            blocks
        };
        tx.commit().await?;
        let pin = Arc::new(validate_coverage(&blocks, &range, head.size)?);
        self.reads.register(&pin);
        Ok(ObjectRead {
            head,
            range,
            blocks,
            pin,
        })
    }
}

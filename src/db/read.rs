use super::Db;
use super::support::{block_from_row, load_object_blocks_tx, parse_metadata};
use crate::checksum::Checksum;
use crate::model::{
    BlockRef, ObjectHead, ObjectKey, StoredPart, VersionId, VersionSelector, validate_coverage,
};
use crate::request_error::RequestError;
use anyhow::{Result, ensure};
use futures_util::TryStreamExt;
use sqlx::any::AnyRow;
use sqlx::{Any, Executor, Row};
use std::collections::HashSet;
use std::ops::Range;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use tokio::sync::{Notify, RwLock};

/// Only readers that deferred actual GC work need to wake the worker.
pub(crate) struct ReadPin {
    pub ids: HashSet<i64>,
    wake: OnceLock<Arc<Notify>>,
    local: HashSet<i64>,
    pack_deferred: OnceLock<()>,
    pub(crate) packs: Arc<crate::packing::Packs>,
}

impl ReadPin {
    pub(super) fn defers_pack(&self, block: i64) -> bool {
        if !self.local.contains(&block) {
            return false;
        }
        self.pack_deferred.get_or_init(|| ());
        true
    }

    pub(super) fn defers(&self, block: i64, worker: &Arc<Notify>) -> bool {
        if !self.ids.contains(&block) {
            return false;
        }
        self.wake.get_or_init(|| worker.clone());
        true
    }
}

impl Drop for ReadPin {
    fn drop(&mut self) {
        if self.pack_deferred.get().is_some() {
            self.packs.changed.notify_one();
        }
        if let Some(worker) = self.wake.get() {
            worker.notify_one();
        }
    }
}

/// Opening a snapshot and registering its lease must appear atomic to GC.
/// Reads may open in parallel. The gate is never held during Telegram I/O.
#[derive(Default)]
pub(super) struct ReadLeases {
    gate: RwLock<()>,
    pins: Mutex<Vec<Weak<ReadPin>>>,
}

impl ReadLeases {
    fn register(&self, pin: &Arc<ReadPin>) {
        let mut pins = self.pins.lock().expect("read leases poisoned");
        pins.retain(|pin| pin.strong_count() != 0);
        pins.push(Arc::downgrade(pin));
    }

    pub(super) async fn active(&self) -> Vec<Arc<ReadPin>> {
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
    pub pin: Arc<ReadPin>,
}

fn stored_part(row: &AnyRow) -> Result<StoredPart> {
    Ok(StoredPart {
        number: row.get("part_number"),
        offset: row.get("byte_offset"),
        size: row.get("part_size"),
        etag: row.get("part_etag"),
        checksum: row
            .try_get::<Option<&str>, _>("checksum_json")?
            .map(serde_json::from_str::<Checksum>)
            .transpose()?,
    })
}

pub(super) async fn head<'c>(
    connection: impl Executor<'c, Database = Any>,
    object: ObjectKey<'_>,
    part_number: Option<i32>,
) -> Result<ObjectHead> {
    let predicate = match object.version {
        VersionSelector::Current => "o.noncurrent_since IS NULL",
        VersionSelector::Exact(VersionId::Null) => "o.numbered=0",
        VersionSelector::Exact(VersionId::Numbered(_)) => "o.numbered=1 AND o.generation=$4",
    };
    let sql = format!(
        "SELECT o.id, o.generation, o.numbered, o.is_marker, b.versioning, o.size, o.etag, o.metadata_json, o.modified_at,
                CAST((SELECT count(*) FROM object_tags WHERE object_id=o.id) AS INTEGER) AS tag_count,
                p.part_number, p.byte_offset, p.size AS part_size, p.etag AS part_etag, p.checksum_json
         FROM buckets b LEFT JOIN objects o ON o.bucket_id=b.id AND o.object_key=$2 AND {predicate}
         LEFT JOIN object_parts p ON p.object_id=o.id AND p.part_number=$3
         WHERE b.name=$1"
    );
    let mut query = sqlx::query(&sql)
        .bind(object.bucket)
        .bind(object.key)
        .bind(part_number);
    if let VersionSelector::Exact(VersionId::Numbered(uuid)) = &object.version {
        query = query.bind(uuid.as_bytes().as_slice());
    }
    let row = query
        .fetch_optional(connection)
        .await?
        .ok_or(RequestError::NoSuchBucket)?;
    let explicit = object.version != VersionSelector::Current;
    let id = row.get::<Option<i64>, _>("id").ok_or(if explicit {
        RequestError::NoSuchVersion
    } else {
        RequestError::NoSuchKey
    })?;
    let generation = row.try_get::<&[u8], _>("generation")?;
    let version = VersionId::stored(row.get("numbered"), generation)?;
    if row.get::<i32, _>("is_marker") != 0 {
        return Err(RequestError::DeleteMarker {
            id: version,
            modified_at: row.get("modified_at"),
            explicit,
        }
        .into());
    }
    let version_id =
        (explicit || row.try_get::<Option<&str>, _>("versioning")?.is_some()).then_some(version);
    let size = row.get("size");
    ensure!(size >= 0, "object storage layout is invalid");
    let metadata = parse_metadata(row.get("metadata_json"))?;
    let part = match part_number {
        None => None,
        Some(_) if row.get::<Option<i32>, _>("part_number").is_some() => Some(stored_part(&row)?),
        // Older catalogs retained only the multipart ETag, with no boundaries.
        Some(_) if metadata.part_count.is_none() && row.get::<&str, _>("etag").contains('-') => {
            return Err(RequestError::NotImplemented.into());
        }
        Some(1) if metadata.part_count.is_none() => None,
        Some(_) => return Err(RequestError::InvalidRange(size).into()),
    };
    Ok(ObjectHead {
        tag_count: row.get("tag_count"),
        generation: hex::encode(generation),
        version_id,
        part,
        id,
        size,
        etag: row.get("etag"),
        metadata,
        modified_at: row.get("modified_at"),
    })
}

impl Db {
    pub(crate) async fn object_head(
        &self,
        object: ObjectKey<'_>,
        part: Option<i32>,
    ) -> Result<ObjectHead> {
        head(&self.catalog.pool, object, part).await
    }

    pub(crate) async fn matching_part(
        &self,
        object: i64,
        offset: i64,
        size: i64,
    ) -> Result<Option<StoredPart>> {
        // Without statistics SQLite may instead scan every part of the object.
        let row = sqlx::query(indexed_sql!(
            self,
            "SELECT part_number, byte_offset, size AS part_size, etag AS part_etag, checksum_json
             FROM object_parts",
            "idx_object_part_offsets",
            "
             WHERE object_id = $1 AND byte_offset = $2 AND size = $3"
        ))
        .bind(object)
        .bind(offset)
        .bind(size)
        .fetch_optional(&self.catalog.pool)
        .await?;
        row.as_ref().map(stored_part).transpose()
    }

    pub(crate) async fn object_attributes(
        &self,
        object: ObjectKey<'_>,
        marker: i32,
        limit: usize,
    ) -> Result<(ObjectHead, Vec<StoredPart>)> {
        let mut tx = self.catalog.snapshot().await?;
        let head = head(&mut *tx, object, None).await?;
        let mut parts = Vec::new();
        if head.metadata.part_count.is_some() && limit != 0 {
            let mut rows = sqlx::query(
                "SELECT part_number, byte_offset, size AS part_size, etag AS part_etag, checksum_json
                 FROM object_parts WHERE object_id = $1 AND part_number > $2 ORDER BY part_number LIMIT $3",
            ).bind(head.id).bind(marker).bind(limit as i64).fetch(&mut *tx);
            while let Some(row) = rows.try_next().await? {
                parts.push(stored_part(&row)?);
            }
        }
        tx.commit().await?;
        Ok((head, parts))
    }

    pub(crate) async fn pin_object(
        &self,
        object: ObjectKey<'_>,
        part: Option<i32>,
        select: impl FnOnce(&ObjectHead) -> Result<Range<i64>>,
    ) -> Result<ObjectRead> {
        let _opening = self.reads.gate.read().await;
        let mut tx = self.catalog.snapshot().await?;
        let head = head(&mut *tx, object, part).await?;
        let range = select(&head)?;
        let blocks = if range.is_empty() {
            Vec::new()
        } else if range == (0..head.size) {
            load_object_blocks_tx(&mut tx, head.id).await?
        } else {
            // Seek to the preceding start offset so a range inside a block
            // includes that block without scanning earlier ones.
            let mut rows = sqlx::query(
                "SELECT b.id, ob.ordinal, ob.byte_offset, ob.size, b.chat_id, b.message_id,
                        b.backend, b.document_id, b.file_id, b.file_unique_id, b.message_date,
                        ob.document_offset, b.size AS document_size, b.storage_id, b.local_token
                 FROM object_blocks ob JOIN readable_blocks b ON b.id = ob.block_id
                 WHERE ob.object_id = $1 AND ob.byte_offset >= (
                     SELECT MAX(byte_offset) FROM object_blocks
                     WHERE object_id = $1 AND byte_offset <= $2
                 ) AND ob.byte_offset < $3 ORDER BY ob.byte_offset",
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
        let pin = Arc::new(ReadPin {
            ids: validate_coverage(&blocks, &range, head.size)?,
            wake: OnceLock::new(),
            pack_deferred: OnceLock::new(),
            local: blocks
                .iter()
                .filter(|b| matches!(b.location, crate::model::BlockLocation::Local(_)))
                .map(|b| b.id)
                .collect(),
            packs: self.packs.clone(),
        });
        self.reads.register(&pin);
        Ok(ObjectRead {
            head,
            range,
            blocks,
            pin,
        })
    }
}

use crate::model::{
    BlockRef, ObjectCondition, ObjectMetadata, PartRecord, TelegramBackend, UploadRecord,
    normalize_etag,
};
use crate::request_error::RequestError;
use anyhow::{Context, Result, anyhow, bail};
use futures_util::TryStreamExt;
use sqlx::sqlite::SqliteRow;
use sqlx::{QueryBuilder, Row, Sqlite, Transaction};
use std::collections::{HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

pub(super) fn parse_metadata(value: &str) -> Result<ObjectMetadata> {
    serde_json::from_str(value).context("decode stored metadata")
}

pub(super) fn upload_from_row(row: SqliteRow) -> Result<UploadRecord> {
    Ok(UploadRecord {
        upload_id: row.get("upload_id"),
        bucket: row.get("bucket"),
        key: row.get("object_key"),
        metadata: parse_metadata(&row.get::<String, _>("metadata_json"))?,
        kind: row.get("kind"),
        created_at: row.get("created_at"),
    })
}

pub(super) fn validate_parts_layout(parts: &[PartRecord]) -> Result<i64> {
    let mut total = 0_i64;
    let mut block_ids = HashSet::new();
    for part in parts {
        let mut offset = 0_i64;
        for block in &part.blocks {
            if block.size <= 0 || block.offset != offset || !block_ids.insert(block.id) {
                bail!("object storage layout is invalid");
            }
            offset = offset
                .checked_add(block.size)
                .ok_or_else(|| anyhow!("object storage layout is invalid"))?;
        }
        if offset != part.size {
            bail!("object storage layout is invalid");
        }
        total = total
            .checked_add(offset)
            .ok_or_else(|| anyhow!("object storage layout is invalid"))?;
    }
    Ok(total)
}

pub(super) async fn load_object_blocks_tx(
    tx: &mut Transaction<'_, Sqlite>,
    object_id: i64,
) -> Result<Vec<BlockRef>> {
    let mut rows = sqlx::query(
        "SELECT b.id, ob.ordinal, ob.byte_offset, ob.size, b.chat_id, b.message_id,
                b.backend, b.document_id, b.file_id, b.file_unique_id, b.message_date
         FROM object_blocks ob JOIN telegram_blocks b ON b.id = ob.block_id
         WHERE ob.object_id = ?1 ORDER BY ob.ordinal",
    )
    .bind(object_id)
    .fetch(&mut **tx);
    let mut blocks = Vec::new();
    while let Some(row) = rows.try_next().await? {
        blocks.push(block_from_row(row)?);
    }
    Ok(blocks)
}

pub(super) fn block_from_row(row: SqliteRow) -> Result<BlockRef> {
    let backend = parse_backend(row.get(6))?;
    Ok(BlockRef {
        id: row.get(0),
        ordinal: row.get(1),
        offset: row.get(2),
        size: row.get(3),
        chat_id: row.get(4),
        message_id: row.get(5),
        backend,
        document_id: row.get(7),
        file_id: row.get(8),
        file_unique_id: row.get(9),
        message_date: row.get(10),
    })
}

pub(super) fn parse_backend(value: String) -> Result<TelegramBackend> {
    value
        .parse()
        .map_err(|error| anyhow!("invalid Telegram block backend: {error}"))
}

// Bound SQL statement and bind sizes independently of object size.
pub(super) const ID_BATCH: usize = 512;

pub(super) fn id_query<'a>(sql: &'static str, ids: &[i64]) -> QueryBuilder<'a, Sqlite> {
    let mut query = QueryBuilder::new(sql);
    query.push(" (");
    let mut values = query.separated(", ");
    for &id in ids {
        values.push_bind(id);
    }
    values.push_unseparated(")");
    query
}

/// A release and its durable deletion intent always commit together.
pub(super) async fn release_blocks(tx: &mut Transaction<'_, Sqlite>, ids: &[i64]) -> Result<()> {
    for batch in ids.chunks(ID_BATCH) {
        id_query(
            "UPDATE telegram_blocks SET ref_count = MAX(0, ref_count - 1) WHERE id IN",
            batch,
        )
        .build()
        .execute(&mut **tx)
        .await?;
        id_query(
            "INSERT OR IGNORE INTO gc_queue(block_id, next_attempt)
                  SELECT id, unixepoch() FROM telegram_blocks WHERE ref_count = 0 AND id IN",
            batch,
        )
        .build()
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// Insert the manifest in bounded batches. Offsets and ordinals already
/// describe the final object, regardless of how the parts were uploaded.
pub(super) async fn insert_object_blocks(
    tx: &mut Transaction<'_, Sqlite>,
    object_id: i64,
    blocks: &[BlockRef],
) -> Result<()> {
    for batch in blocks.chunks(160) {
        let mut sql = QueryBuilder::new(
            "INSERT INTO object_blocks(object_id, ordinal, block_id, byte_offset, size) ",
        );
        sql.push_values(batch, |mut row, block| {
            row.push_bind(object_id)
                .push_bind(block.ordinal)
                .push_bind(block.id)
                .push_bind(block.offset)
                .push_bind(block.size);
        });
        sql.build().execute(&mut **tx).await?;
    }
    Ok(())
}

/// Deletes the object at `(bucket, key)` if it exists after checking
/// `condition` against its ETag, decrementing its block references. Returns
/// `None` when no such object exists.
pub(super) async fn remove_existing_object(
    tx: &mut Transaction<'_, Sqlite>,
    bucket: &str,
    key: &str,
    condition: &ObjectCondition,
) -> Result<Option<usize>> {
    let old = sqlx::query("SELECT id, etag FROM objects WHERE bucket = ?1 AND object_key = ?2")
        .bind(bucket)
        .bind(key)
        .fetch_optional(&mut **tx)
        .await?;
    let old_etag = old.as_ref().map(|row| row.get::<String, _>("etag"));
    if !condition.allows(old_etag.as_deref()) {
        bail!(RequestError::PreconditionFailed);
    }
    let Some(row) = old else {
        return Ok(None);
    };
    let object_id: i64 = row.get("id");
    let block_ids =
        sqlx::query_scalar::<_, i64>("SELECT block_id FROM object_blocks WHERE object_id = ?1")
            .bind(object_id)
            .fetch_all(&mut **tx)
            .await?;
    sqlx::query("DELETE FROM objects WHERE id = ?1")
        .bind(object_id)
        .execute(&mut **tx)
        .await?;
    release_blocks(tx, &block_ids).await?;
    Ok(Some(block_ids.len()))
}

// A writer must not resurrect a block after GC has claimed it.
pub(super) async fn ensure_blocks_not_queued(
    tx: &mut Transaction<'_, Sqlite>,
    block_ids: &[i64],
) -> Result<()> {
    // Stay below SQLite's variable limit even with small Telegram chunks.
    for batch in block_ids.chunks(ID_BATCH) {
        let mut query = id_query("SELECT block_id FROM gc_queue WHERE block_id IN", batch);
        if query.build().fetch_optional(&mut **tx).await?.is_some() {
            return Err(anyhow!(RequestError::SlowDown)
                .context("upload block is pending garbage collection"));
        }
    }
    Ok(())
}

/// Verifies that every part in `parts` still matches the persisted upload
/// state. Persisted parts absent from `parts` are allowed: S3 permits
/// completing a multipart upload with a subset of the uploaded parts.
pub(super) async fn verify_parts_tx(
    tx: &mut Transaction<'_, Sqlite>,
    upload_id: &str,
    parts: &[PartRecord],
) -> Result<()> {
    let mut expected = HashMap::with_capacity(parts.len());
    for part in parts {
        if expected.insert(part.part_number, part).is_some() {
            bail!(RequestError::InvalidPart);
        }
    }
    let mut blocks = HashMap::with_capacity(parts.len());
    {
        let mut rows =
            sqlx::query("SELECT part_number, size, etag FROM multipart_parts WHERE upload_id = ?1")
                .bind(upload_id)
                .fetch(&mut **tx);
        while let Some(row) = rows.try_next().await? {
            let number = row.get::<i32, _>("part_number");
            let Some(part) = expected.remove(&number) else {
                continue;
            };
            if row.get::<i64, _>("size") != part.size
                || normalize_etag(row.get("etag")) != normalize_etag(&part.etag)
            {
                bail!(RequestError::InvalidPart);
            }
            blocks.insert(number, part.blocks.iter());
        }
    }
    if !expected.is_empty() {
        bail!(RequestError::InvalidPart);
    }

    // Compare in ordinal order without constructing a second block manifest.
    let mut rows = sqlx::query(
        "SELECT part_number, block_id, byte_offset, size FROM multipart_part_blocks
         WHERE upload_id = ?1 ORDER BY part_number, ordinal",
    )
    .bind(upload_id)
    .fetch(&mut **tx);
    while let Some(row) = rows.try_next().await? {
        let Some(part) = blocks.get_mut(&row.get::<i32, _>("part_number")) else {
            continue;
        };
        let Some(block) = part.next() else {
            bail!(RequestError::InvalidPart);
        };
        if row.get::<i64, _>("block_id") != block.id
            || row.get::<i64, _>("byte_offset") != block.offset
            || row.get::<i64, _>("size") != block.size
        {
            bail!(RequestError::InvalidPart);
        }
    }
    if blocks.values().any(|part| part.len() != 0) {
        bail!(RequestError::InvalidPart);
    }
    Ok(())
}

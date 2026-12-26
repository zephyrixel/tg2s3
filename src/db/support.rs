use crate::model::{
    BlockLocation, BlockRef, ObjectCondition, ObjectMetadata, PartRecord, RemoteDocument,
    TelegramBackend, UploadRecord,
};
use crate::request_error::RequestError;
use anyhow::{Context, Result, anyhow, bail};
use futures_util::TryStreamExt;
use sqlx::any::AnyRow;
use sqlx::{Any, Row, Transaction};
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

pub(super) fn upload_from_row(row: AnyRow) -> Result<UploadRecord> {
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
    for part in parts {
        let mut offset = 0_i64;
        for block in &part.blocks {
            if !block.valid_span() || block.offset != offset {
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
    tx: &mut Transaction<'_, Any>,
    object_id: i64,
) -> Result<Vec<BlockRef>> {
    let mut rows = sqlx::query(
        "SELECT b.id, ob.ordinal, ob.byte_offset, ob.size, b.chat_id, b.message_id,
                b.backend, b.document_id, b.file_id, b.file_unique_id, b.message_date,
                ob.document_offset, b.size AS document_size, b.storage_id, b.local_token
         FROM object_blocks ob JOIN readable_blocks b ON b.id = ob.block_id
         WHERE ob.object_id = $1 ORDER BY ob.byte_offset",
    )
    .bind(object_id)
    .fetch(&mut **tx);
    let mut blocks = Vec::new();
    while let Some(row) = rows.try_next().await? {
        blocks.push(block_from_row(row)?);
    }
    Ok(blocks)
}

pub(super) fn block_from_row(row: AnyRow) -> Result<BlockRef> {
    let backend = parse_backend(row.get(6))?;
    Ok(BlockRef {
        id: row.get(0),
        ordinal: row.get(1),
        offset: row.get(2),
        size: row.get(3),
        storage_id: row.get("storage_id"),
        chat_id: row.get(4),
        backend,
        location: match row.try_get::<Option<&str>, _>("local_token")? {
            Some(token) => BlockLocation::Local(token.parse()?),
            None => {
                let document_id: Option<i64> = row.get(7);
                let mut file_unique_id: String = row.get(9);
                if file_unique_id.is_empty()
                    && let Some(id) = document_id
                {
                    file_unique_id = id.to_string();
                }
                BlockLocation::Telegram(RemoteDocument {
                    message_id: row.try_get("message_id")?,
                    document_id,
                    file_id: row.try_get("file_id")?,
                    file_unique_id,
                    message_date: row.try_get("message_date")?,
                })
            }
        },
        document_offset: row.get("document_offset"),
        document_size: row.get("document_size"),
    })
}

pub(super) fn parse_backend(value: String) -> Result<TelegramBackend> {
    value
        .parse()
        .map_err(|error| anyhow!("invalid Telegram block backend: {error}"))
}

// Bound SQL statement and bind sizes independently of object size.
pub(super) const ID_BATCH: usize = 512;

/// Both drivers bind $N. Keep a constant statement shape for full batches.
pub(super) fn values_sql(prefix: &str, rows: usize, width: usize) -> String {
    use std::fmt::Write;
    let mut sql = String::with_capacity(prefix.len() + rows * width * 6);
    sql.push_str(prefix);
    sql.push_str(" VALUES ");
    for i in 0..rows {
        if i != 0 {
            sql.push(',');
        }
        sql.push('(');
        for j in 1..=width {
            if j != 1 {
                sql.push(',');
            }
            write!(sql, "${}", i * width + j).unwrap();
        }
        sql.push(')');
    }
    sql
}

/// Only for staged sends without a manifest. Linked spans use SQL triggers.
pub(super) async fn queue_unattached(tx: &mut Transaction<'_, Any>, ids: &[i64]) -> Result<()> {
    for batch in ids.chunks(ID_BATCH) {
        sqlx::query(
            "INSERT INTO gc_queue(block_id, next_attempt, state)
             SELECT id, unixepoch(), CASE WHEN message_id IS NULL THEN 'local' ELSE 'pending' END
             FROM unowned_blocks WHERE id IN (SELECT value FROM json_each($1)) ON CONFLICT(block_id) DO NOTHING",
        )
        .bind(serde_json::to_string(batch)?)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// Insert the manifest in bounded batches. Offsets and ordinals already
/// describe the final object, regardless of how the parts were uploaded.
pub(super) async fn insert_object_blocks(
    tx: &mut Transaction<'_, Any>,
    object_id: i64,
    blocks: &[BlockRef],
) -> Result<()> {
    for batch in blocks.chunks(160) {
        let sql = super::support::values_sql(
            "INSERT INTO object_blocks(object_id, ordinal, block_id, byte_offset, size, document_offset)",
            batch.len(),
            6,
        );
        let mut query = sqlx::query(&sql);
        for block in batch {
            query = query
                .bind(object_id)
                .bind(block.ordinal)
                .bind(block.id)
                .bind(block.offset)
                .bind(block.size)
                .bind(block.document_offset);
        }
        query.execute(&mut **tx).await?;
    }
    Ok(())
}

/// Cascades release spans. Callers only need to know whether to wake GC.
pub(super) async fn remove_existing_object(
    tx: &mut Transaction<'_, Any>,
    bucket: &str,
    key: &str,
    condition: &ObjectCondition,
) -> Result<bool> {
    if condition.is_unconditional() {
        let removed = sqlx::query("DELETE FROM objects WHERE bucket = $1 AND object_key = $2")
            .bind(bucket)
            .bind(key)
            .execute(&mut **tx)
            .await?;
        return Ok(removed.rows_affected() != 0);
    }
    let old = sqlx::query("SELECT id, etag FROM objects WHERE bucket = $1 AND object_key = $2")
        .bind(bucket)
        .bind(key)
        .fetch_optional(&mut **tx)
        .await?;
    let old_etag = old.as_ref().map(|row| row.get::<String, _>("etag"));
    if !condition.allows(old_etag.as_deref()) {
        bail!(RequestError::PreconditionFailed);
    }
    let Some(row) = old else {
        return Ok(false);
    };
    let object_id: i64 = row.get("id");
    sqlx::query("DELETE FROM objects WHERE id = $1")
        .bind(object_id)
        .execute(&mut **tx)
        .await?;
    Ok(true)
}

// A writer must not resurrect a block after GC has claimed it.
pub(super) async fn ensure_blocks_not_queued(
    tx: &mut Transaction<'_, Any>,
    block_ids: &[i64],
) -> Result<()> {
    // Stay below SQLite's variable limit even with small Telegram chunks.
    for batch in block_ids.chunks(ID_BATCH) {
        if sqlx::query(
            "SELECT block_id FROM gc_queue WHERE block_id IN (SELECT value FROM json_each($1))",
        )
        .bind(serde_json::to_string(batch)?)
        .fetch_optional(&mut **tx)
        .await?
        .is_some()
        {
            return Err(anyhow!(RequestError::SlowDown(None))
                .context("upload block is pending garbage collection"));
        }
    }
    Ok(())
}

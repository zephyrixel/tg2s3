use super::Db;
use super::support::{ID_BATCH, block_from_row, ensure_blocks_not_queued, now, release_blocks};
use crate::model::{BlockRef, PartRecord, normalize_etag};
use crate::request_error::RequestError;
use anyhow::{Result, bail};
use futures_util::TryStreamExt;
use sqlx::{QueryBuilder, Row, Sqlite, Transaction};
use std::collections::HashSet;

impl Db {
    pub async fn replace_part(
        &self,
        upload_id: &str,
        part_number: i32,
        size: i64,
        etag: &str,
        block_ids: &[BlockRef],
    ) -> Result<()> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM multipart_uploads WHERE upload_id = ?1)",
        )
        .bind(upload_id)
        .fetch_one(&mut *tx)
        .await?;
        if !exists {
            bail!(RequestError::NoSuchUpload);
        }
        let queued_ids = block_ids.iter().map(|block| block.id).collect::<Vec<_>>();
        ensure_blocks_not_queued(&mut tx, &queued_ids).await?;
        let mut new_block_ids = HashSet::with_capacity(block_ids.len());
        if block_ids
            .iter()
            .any(|block| !new_block_ids.insert(block.id))
        {
            bail!(RequestError::InvalidPart);
        }
        let mut removed = sqlx::query_scalar::<_, i64>(
            "SELECT block_id FROM multipart_part_blocks WHERE upload_id = ?1 AND part_number = ?2",
        )
        .bind(upload_id)
        .bind(part_number)
        .fetch_all(&mut *tx)
        .await?;
        removed.retain(|id| !new_block_ids.contains(id));
        sqlx::query("DELETE FROM multipart_parts WHERE upload_id = ?1 AND part_number = ?2")
            .bind(upload_id)
            .bind(part_number)
            .execute(&mut *tx)
            .await?;
        release_blocks(&mut tx, &removed).await?;
        sqlx::query(
            "INSERT INTO multipart_parts(upload_id, part_number, size, etag, modified_at)
             VALUES(?1, ?2, ?3, ?4, ?5)",
        )
        .bind(upload_id)
        .bind(part_number)
        .bind(size)
        .bind(etag)
        .bind(now())
        .execute(&mut *tx)
        .await?;
        let mut ordinal = 0_i64;
        for batch in block_ids.chunks(150) {
            let mut query = QueryBuilder::new(
                "INSERT INTO multipart_part_blocks(upload_id, part_number, ordinal, block_id, byte_offset, size) ",
            );
            query.push_values(batch, |mut row, block| {
                row.push_bind(upload_id)
                    .push_bind(part_number)
                    .push_bind(ordinal)
                    .push_bind(block.id)
                    .push_bind(block.offset)
                    .push_bind(block.size);
                ordinal += 1;
            });
            query.build().execute(&mut *tx).await?;
        }
        sqlx::query(
            "UPDATE telegram_blocks SET staging_upload_id = NULL
                     WHERE id IN (SELECT block_id FROM multipart_part_blocks
                                  WHERE upload_id = ?1 AND part_number = ?2)",
        )
        .bind(upload_id)
        .bind(part_number)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        self.released(removed.len());
        Ok(())
    }

    pub async fn get_parts(
        &self,
        upload_id: &str,
        include_internal: bool,
    ) -> Result<Vec<PartRecord>> {
        let mut parts = self.part_metadata(upload_id, include_internal).await?;
        self.load_part_blocks(upload_id, &mut parts).await?;
        Ok(parts)
    }

    pub(crate) async fn part_metadata(
        &self,
        upload_id: &str,
        include_internal: bool,
    ) -> Result<Vec<PartRecord>> {
        let mut rows = sqlx::query(
            "SELECT part_number, size, etag FROM multipart_parts
             WHERE upload_id = ?1 AND part_number >= ?2 ORDER BY part_number",
        )
        .bind(upload_id)
        .bind(i32::from(!include_internal))
        .fetch(&self.pool);
        let mut parts = Vec::new();
        while let Some(row) = rows.try_next().await? {
            parts.push(PartRecord {
                upload_id: upload_id.to_owned(),
                part_number: row.get("part_number"),
                size: row.get("size"),
                etag: row.get("etag"),
                blocks: Vec::new(),
            });
        }
        Ok(parts)
    }

    /// Fetch only the validated selection. A part may have been replaced
    /// since the metadata read, so stop at the first inconsistent block.
    pub(crate) async fn load_part_blocks(
        &self,
        upload_id: &str,
        parts: &mut [PartRecord],
    ) -> Result<()> {
        let mut rows = sqlx::query(
            "SELECT b.id, pb.ordinal, pb.byte_offset, pb.size, b.chat_id, b.message_id,
                    b.backend, b.document_id, b.file_id, b.file_unique_id, b.message_date,
                    pb.part_number
             FROM multipart_part_blocks pb JOIN telegram_blocks b ON b.id = pb.block_id
             WHERE pb.upload_id = ?1 AND pb.part_number IN (SELECT value FROM json_each(?2))
             ORDER BY pb.part_number, pb.ordinal",
        )
        .bind(upload_id)
        .bind(part_numbers(parts)?)
        .fetch(&self.pool);
        for part in parts {
            let mut remaining = part.size;
            while remaining > 0 {
                let row = rows.try_next().await?.ok_or(RequestError::InvalidPart)?;
                if row.get::<i32, _>("part_number") != part.part_number {
                    bail!(RequestError::InvalidPart);
                }
                let block = block_from_row(row)?;
                if block.size <= 0 || block.size > remaining {
                    bail!(RequestError::InvalidPart);
                }
                remaining -= block.size;
                part.blocks.push(block);
            }
        }
        if rows.try_next().await?.is_some() {
            bail!(RequestError::InvalidPart);
        }
        Ok(())
    }
}

// One bound JSON array keeps the selection below SQLite's variable limit.
fn part_numbers(parts: &[PartRecord]) -> Result<String> {
    let numbers: Vec<_> = parts.iter().map(|part| part.part_number).collect();
    Ok(serde_json::to_string(&numbers)?)
}

/// Compare the ordered selection against the current transaction without
/// building a second manifest. Returns whether other parts need releasing.
pub(super) async fn verify_parts_tx(
    tx: &mut Transaction<'_, Sqlite>,
    upload_id: &str,
    parts: &[PartRecord],
) -> Result<bool> {
    let mut selected = parts.iter().peekable();
    let mut has_unused = false;
    {
        let mut rows = sqlx::query(
            "SELECT part_number, size, etag FROM multipart_parts
             WHERE upload_id = ?1 ORDER BY part_number",
        )
        .bind(upload_id)
        .fetch(&mut **tx);
        while let Some(row) = rows.try_next().await? {
            let number: i32 = row.get("part_number");
            let Some(part) = selected.next_if(|part| part.part_number == number) else {
                has_unused = true;
                continue;
            };
            if row.get::<i64, _>("size") != part.size
                || normalize_etag(row.get("etag")) != normalize_etag(&part.etag)
            {
                bail!(RequestError::InvalidPart);
            }
        }
    }
    if selected.next().is_some() {
        bail!(RequestError::InvalidPart);
    }

    let mut rows = sqlx::query(
        "SELECT part_number, block_id, byte_offset, size FROM multipart_part_blocks
         WHERE upload_id = ?1 AND part_number IN (SELECT value FROM json_each(?2))
         ORDER BY part_number, ordinal",
    )
    .bind(upload_id)
    .bind(part_numbers(parts)?)
    .fetch(&mut **tx);
    for part in parts {
        for block in &part.blocks {
            let row = rows.try_next().await?.ok_or(RequestError::InvalidPart)?;
            if row.get::<i32, _>("part_number") != part.part_number
                || row.get::<i64, _>("block_id") != block.id
                || row.get::<i64, _>("byte_offset") != block.offset
                || row.get::<i64, _>("size") != block.size
            {
                bail!(RequestError::InvalidPart);
            }
        }
    }
    if rows.try_next().await?.is_some() {
        bail!(RequestError::InvalidPart);
    }
    Ok(has_unused)
}

/// Walk the upload index once, keeping at most one batch of unused IDs.
pub(super) async fn release_unused_blocks(
    tx: &mut Transaction<'_, Sqlite>,
    upload: &str,
    object: i64,
) -> Result<usize> {
    let mut cursor = (-1_i32, -1_i64);
    let mut released = 0;
    loop {
        let batch = sqlx::query_as::<_, (i32, i64, i64)>(
            "SELECT part_number, ordinal, block_id FROM multipart_part_blocks pb
             WHERE upload_id = ?1 AND (part_number, ordinal) > (?2, ?3)
               AND NOT EXISTS(SELECT 1 FROM object_blocks
                              WHERE object_id = ?4 AND block_id = pb.block_id)
             ORDER BY part_number, ordinal LIMIT ?5",
        )
        .bind(upload)
        .bind(cursor.0)
        .bind(cursor.1)
        .bind(object)
        .bind(ID_BATCH as i64)
        .fetch_all(&mut **tx)
        .await?;
        if let Some(&(part, ordinal, _)) = batch.last() {
            cursor = (part, ordinal);
        }
        let ids = batch.into_iter().map(|(_, _, id)| id).collect::<Vec<_>>();
        release_blocks(tx, &ids).await?;
        released += ids.len();
        if ids.len() < ID_BATCH {
            return Ok(released);
        }
    }
}

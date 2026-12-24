use super::Db;
use super::support::{block_from_row, ensure_blocks_not_queued, now};
use crate::checksum::Checksum;
use crate::model::{PartRecord, normalize_etag};
use crate::request_error::RequestError;
use anyhow::{Result, bail};
use futures_util::TryStreamExt;
use sqlx::types::Json;
use sqlx::{QueryBuilder, Row, Sqlite, Transaction};

impl Db {
    #[cfg(test)]
    pub async fn replace_part(
        &self,
        upload_id: &str,
        part_number: i32,
        size: i64,
        etag: &str,
        block_ids: &[crate::model::BlockRef],
    ) -> Result<()> {
        self.save_part(
            &PartRecord {
                upload_id: upload_id.to_owned(),
                part_number,
                size,
                etag: etag.to_owned(),
                checksum: None,
                blocks: block_ids.to_vec(),
            },
            None,
        )
        .await
    }

    pub(crate) async fn save_part(
        &self,
        part: &PartRecord,
        source: Option<(i64, &str)>,
    ) -> Result<()> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let released = Self::save_part_tx(&mut tx, part, source).await?;
        tx.commit().await?;
        self.released(released);
        Ok(())
    }

    pub(super) async fn save_part_tx(
        tx: &mut Transaction<'_, Sqlite>,
        part: &PartRecord,
        source: Option<(i64, &str)>,
    ) -> Result<bool> {
        let PartRecord {
            upload_id,
            part_number,
            blocks,
            ..
        } = part;
        if let Some((id, generation)) = source {
            let current: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM objects WHERE id = ?1 AND generation = unhex(?2))",
            )
            .bind(id)
            .bind(generation)
            .fetch_one(&mut **tx)
            .await?;
            if !current {
                bail!(RequestError::PreconditionFailed);
            }
        }
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM multipart_uploads WHERE upload_id = ?1)",
        )
        .bind(upload_id)
        .fetch_one(&mut **tx)
        .await?;
        if !exists {
            bail!(RequestError::NoSuchUpload);
        }
        let queued_ids = blocks.iter().map(|block| block.id).collect::<Vec<_>>();
        ensure_blocks_not_queued(tx, &queued_ids).await?;
        let removed =
            sqlx::query("DELETE FROM multipart_parts WHERE upload_id = ?1 AND part_number = ?2")
                .bind(upload_id)
                .bind(part_number)
                .execute(&mut **tx)
                .await?;
        let part_id: i64 = sqlx::query_scalar(
            "INSERT INTO multipart_parts(upload_id, part_number, size, etag, modified_at, checksum_json)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6) RETURNING id",
        )
        .bind(upload_id)
        .bind(part_number)
        .bind(part.size)
        .bind(&part.etag)
        .bind(now())
        .bind(part.checksum.as_ref().map(Json))
        .fetch_one(&mut **tx)
        .await?;
        let mut ordinal = 0_i64;
        for batch in blocks.chunks(160) {
            let mut query = QueryBuilder::new(
                "INSERT INTO multipart_part_blocks(part_id, ordinal, block_id, byte_offset, size, document_offset) ",
            );
            query.push_values(batch, |mut row, block| {
                row.push_bind(part_id)
                    .push_bind(ordinal)
                    .push_bind(block.id)
                    .push_bind(block.offset)
                    .push_bind(block.size)
                    .push_bind(block.document_offset);
                ordinal += 1;
            });
            query.build().execute(&mut **tx).await?;
        }
        Ok(removed.rows_affected() != 0)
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
            "SELECT part_number, size, etag, checksum_json FROM multipart_parts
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
                checksum: row
                    .try_get::<Option<Json<Checksum>>, _>("checksum_json")?
                    .map(|c| c.0),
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
                    p.part_number, pb.document_offset, b.size AS document_size, b.storage_id, b.local_token
             FROM multipart_parts p JOIN multipart_part_blocks pb ON pb.part_id = p.id
             JOIN readable_blocks b ON b.id = pb.block_id
             WHERE p.upload_id = ?1 AND p.part_number IN (SELECT value FROM json_each(?2))
             ORDER BY p.part_number, pb.ordinal",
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
            "SELECT part_number, size, etag, checksum_json FROM multipart_parts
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
                || row
                    .try_get::<Option<Json<Checksum>>, _>("checksum_json")?
                    .map(|c| c.0)
                    != part.checksum
            {
                bail!(RequestError::InvalidPart);
            }
        }
    }
    if selected.next().is_some() {
        bail!(RequestError::InvalidPart);
    }

    let mut rows = sqlx::query(
        "SELECT p.part_number, pb.block_id, pb.byte_offset, pb.size, pb.document_offset
         FROM multipart_parts p JOIN multipart_part_blocks pb ON pb.part_id = p.id
         WHERE p.upload_id = ?1 AND p.part_number IN (SELECT value FROM json_each(?2))
         ORDER BY p.part_number, pb.ordinal",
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
                || row.get::<i64, _>("document_offset") != block.document_offset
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

pub(super) async fn record_object_parts(
    tx: &mut Transaction<'_, Sqlite>,
    object: i64,
    parts: &[PartRecord],
) -> Result<()> {
    let mut offset = 0_i64;
    for batch in parts.chunks(160) {
        let mut insert = QueryBuilder::new(
            "INSERT INTO object_parts(object_id, part_number, byte_offset, size, etag, checksum_json) ",
        );
        insert.push_values(batch, |mut row, part| {
            row.push_bind(object)
                .push_bind(part.part_number)
                .push_bind(offset)
                .push_bind(part.size)
                .push_bind(&part.etag)
                .push_bind(part.checksum.as_ref().map(Json));
            offset += part.size;
        });
        insert.build().execute(&mut **tx).await?;
    }
    Ok(())
}

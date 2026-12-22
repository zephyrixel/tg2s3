use crate::model::{
    MultipartCompletion, ObjectCondition, ObjectRecord, PartListing, PartRecord, UploadListing,
    UploadRecord, key_successor,
};
use crate::request_error::RequestError;
use anyhow::{Result, bail};
use sqlx::Row;
use uuid::Uuid;

use super::Db;
use super::parts::{release_unused_blocks, verify_parts_tx};
use super::support::{
    ensure_blocks_not_queued, insert_object_blocks, now, release_blocks, remove_existing_object,
    upload_from_row, validate_parts_layout,
};

impl Db {
    pub async fn create_upload(&self, upload: &UploadRecord) -> Result<()> {
        let result = sqlx::query(
            "INSERT INTO multipart_uploads
             (upload_id, bucket, object_key, metadata_json, kind, created_at)
             SELECT ?1, ?2, ?3, ?4, ?5, ?6
             WHERE EXISTS(SELECT 1 FROM buckets WHERE name = ?2)",
        )
        .bind(&upload.upload_id)
        .bind(&upload.bucket)
        .bind(&upload.key)
        .bind(serde_json::to_string(&upload.metadata)?)
        .bind(&upload.kind)
        .bind(upload.created_at)
        .execute(&self.pool)
        .await?;
        if result.rows_affected() != 1 {
            bail!(RequestError::NoSuchBucket);
        }
        Ok(())
    }

    pub async fn get_upload(&self, upload_id: &str) -> Result<Option<UploadRecord>> {
        let row = sqlx::query(
            "SELECT upload_id, bucket, object_key, metadata_json, kind, created_at
             FROM multipart_uploads WHERE upload_id = ?1",
        )
        .bind(upload_id)
        .fetch_optional(&self.pool)
        .await?;
        row.map(upload_from_row).transpose()
    }

    pub(crate) async fn part_page(
        &self,
        bucket: &str,
        key: &str,
        upload: &str,
        marker: i32,
        limit: usize,
    ) -> Result<Vec<PartListing>> {
        // A left join preserves an existing empty upload, while a missing
        // upload still yields no rows. No block data is read for listing.
        let rows = sqlx::query(
            "SELECT p.part_number, p.size, p.etag, COALESCE(p.modified_at, u.created_at) AS modified_at
             FROM multipart_uploads u LEFT JOIN multipart_parts p
               ON p.upload_id = u.upload_id AND p.part_number > ?4
             WHERE u.upload_id = ?1 AND u.bucket = ?2 AND u.object_key = ?3
               AND u.kind = 'multipart'
             ORDER BY p.part_number LIMIT ?5",
        )
        .bind(upload).bind(bucket).bind(key).bind(marker).bind(i64::try_from(limit.max(1))?)
        .fetch_all(&self.pool).await?;
        if rows.is_empty() {
            bail!(RequestError::NoSuchUpload);
        }
        Ok(rows
            .into_iter()
            .filter_map(|row| {
                let number: Option<i32> = row.get("part_number");
                number.map(|number| PartListing {
                    number,
                    size: row.get("size"),
                    etag: row.get("etag"),
                    modified_at: row.get("modified_at"),
                })
            })
            .collect())
    }

    pub(crate) async fn scan_multipart_uploads(
        &self,
        bucket: &str,
        prefix: &str,
        lower: &str,
        inclusive: bool,
        after_upload: Option<(i64, &str)>,
        limit: usize,
    ) -> Result<Vec<UploadListing>> {
        let upper = key_successor(prefix);
        let rows = sqlx::query(
            "SELECT object_key, upload_id, created_at FROM multipart_uploads
             WHERE bucket = ?1 AND kind = 'multipart'
               AND object_key >= ?2 AND (?3 IS NULL OR object_key < ?3)
               AND object_key >= ?4
               AND (object_key > ?4 OR ?5 OR (created_at, upload_id) > (?6, ?7))
             ORDER BY object_key, created_at, upload_id LIMIT ?8",
        )
        .bind(bucket)
        .bind(prefix)
        .bind(upper)
        .bind(lower)
        .bind(inclusive)
        .bind(after_upload.map(|(created_at, _)| created_at))
        .bind(after_upload.map(|(_, id)| id))
        .bind(i64::try_from(limit)?)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|row| UploadListing {
                key: row.get("object_key"),
                upload_id: row.get("upload_id"),
                created_at: row.get("created_at"),
            })
            .collect())
    }

    pub async fn commit_upload(
        &self,
        upload_id: &str,
        size: i64,
        etag: &str,
        parts: Vec<PartRecord>,
        condition: &ObjectCondition,
    ) -> Result<Option<ObjectRecord>> {
        self.publish_upload(upload_id, size, etag, parts, condition, None)
            .await
    }

    pub(crate) async fn publish_upload(
        &self,
        upload_id: &str,
        size: i64,
        etag: &str,
        parts: Vec<PartRecord>,
        condition: &ObjectCondition,
        completion_fingerprint: Option<&str>,
    ) -> Result<Option<ObjectRecord>> {
        if validate_parts_layout(&parts)? != size {
            bail!("object storage layout is invalid");
        }
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let upload = sqlx::query(
            "SELECT upload_id, bucket, object_key, metadata_json, kind, created_at
             FROM multipart_uploads WHERE upload_id = ?1",
        )
        .bind(upload_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(upload) = upload else {
            tx.rollback().await?;
            return Ok(None);
        };
        let has_unused = verify_parts_tx(&mut tx, upload_id, &parts).await?;
        let block_ids = parts
            .iter()
            .flat_map(|part| part.blocks.iter().map(|block| block.id))
            .collect::<Vec<_>>();
        ensure_blocks_not_queued(&mut tx, &block_ids).await?;
        let bucket: String = upload.get("bucket");
        let key: String = upload.get("object_key");
        let metadata_json: String = upload.get("metadata_json");
        let metadata = serde_json::from_str(&metadata_json)?;
        let generation = Uuid::new_v4().simple().to_string();
        let created_at: i64 = upload.get("created_at");
        let released = remove_existing_object(&mut tx, &bucket, &key, condition)
            .await?
            .unwrap_or_default();
        let modified_at = now();
        let object_row = sqlx::query(
            "INSERT INTO objects
             (bucket, object_key, size, etag, metadata_json, created_at, modified_at, generation)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             RETURNING id",
        )
        .bind(&bucket)
        .bind(&key)
        .bind(size)
        .bind(etag)
        .bind(metadata_json)
        .bind(created_at)
        .bind(modified_at)
        .bind(&generation)
        .fetch_one(&mut *tx)
        .await?;
        let object_id: i64 = object_row.get("id");
        let mut offset = 0_i64;
        let mut blocks = Vec::with_capacity(block_ids.len());
        for mut block in parts.into_iter().flat_map(|part| part.blocks) {
            block.ordinal = blocks.len() as i64;
            block.offset = offset;
            offset += block.size;
            blocks.push(block);
        }
        insert_object_blocks(&mut tx, object_id, &blocks).await?;
        sqlx::query(
            "UPDATE telegram_blocks SET ref_count = MAX(1, ref_count), state = 'committed'
                     WHERE id IN (SELECT block_id FROM object_blocks WHERE object_id = ?1)",
        )
        .bind(object_id)
        .execute(&mut *tx)
        .await?;

        // Completing a subset of the uploaded parts releases the rest.
        let unused = if has_unused {
            release_unused_blocks(&mut tx, upload_id, object_id).await?
        } else {
            0
        };
        if let Some(fingerprint) = completion_fingerprint {
            sqlx::query(
                "INSERT INTO multipart_receipts
                 (upload_id,bucket,object_key,fingerprint,etag,completed_at)
                 VALUES(?1,?2,?3,?4,?5,?6)",
            )
            .bind(upload_id)
            .bind(&bucket)
            .bind(&key)
            .bind(fingerprint)
            .bind(etag)
            .bind(modified_at)
            .execute(&mut *tx)
            .await?;
        }
        sqlx::query("DELETE FROM multipart_uploads WHERE upload_id = ?1")
            .bind(upload_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        let object = ObjectRecord {
            id: object_id,
            generation,
            bucket,
            key,
            size,
            etag: etag.to_string(),
            metadata,
            created_at,
            modified_at,
            blocks,
        };
        self.released(released + unused);
        Ok(Some(object))
    }

    pub(crate) async fn multipart_receipt(
        &self,
        upload_id: &str,
        bucket: &str,
        key: &str,
        fingerprint: &str,
    ) -> Result<Option<MultipartCompletion>> {
        let etag = sqlx::query_scalar::<_, String>(
            "SELECT etag FROM multipart_receipts
             WHERE upload_id = ?1 AND bucket = ?2 AND object_key = ?3 AND fingerprint = ?4",
        )
        .bind(upload_id)
        .bind(bucket)
        .bind(key)
        .bind(fingerprint)
        .fetch_optional(&self.pool)
        .await?;
        Ok(etag.map(|etag| MultipartCompletion {
            bucket: bucket.to_string(),
            key: key.to_string(),
            etag,
        }))
    }

    /// The exclusive catalog lock means no PUT from a previous process can
    /// still be running. Resumable multipart uploads keep their normal TTL.
    pub(super) async fn recover_interrupted_puts(&self) -> Result<()> {
        let ids = sqlx::query_scalar::<_, String>(
            "SELECT upload_id FROM multipart_uploads WHERE kind = 'put'",
        )
        .fetch_all(&self.pool)
        .await?;
        for id in &ids {
            self.abort_upload(id).await?;
        }
        if !ids.is_empty() {
            tracing::info!(count = ids.len(), "recovered interrupted PUTs");
        }
        Ok(())
    }

    pub async fn abort_upload(&self, upload_id: &str) -> Result<bool> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let ids = sqlx::query_scalar::<_, i64>(
            "SELECT block_id FROM multipart_part_blocks WHERE upload_id = ?1
             UNION SELECT id FROM telegram_blocks WHERE staging_upload_id = ?1 AND state = 'staged'",
        ).bind(upload_id).fetch_all(&mut *tx).await?;
        let removed = sqlx::query("DELETE FROM multipart_uploads WHERE upload_id = ?1")
            .bind(upload_id)
            .execute(&mut *tx)
            .await?
            .rows_affected();
        release_blocks(&mut tx, &ids).await?;
        tx.commit().await?;
        self.released(ids.len());
        Ok(removed != 0)
    }
}

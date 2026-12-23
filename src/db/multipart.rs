use crate::checksum::{Algorithm, Checksum, ChecksumSpec};
use crate::model::{
    MultipartCompletion, ObjectCondition, ObjectRecord, PartListing, PartRecord, UploadListing,
    UploadRecord, key_successor,
};
use crate::request_error::RequestError;
use anyhow::{Result, bail};
use sqlx::Row;
use sqlx::types::Json;
use uuid::Uuid;

use super::Db;
use super::parts::{record_object_parts, verify_parts_tx};
use super::support::{
    insert_object_blocks, now, queue_unattached, remove_existing_object, upload_from_row,
    validate_parts_layout,
};

impl Db {
    pub async fn create_upload(&self, upload: &UploadRecord) -> Result<()> {
        self.create_upload_with_ttl(upload, crate::config::DEFAULT_MULTIPART_TTL_HOURS)
            .await
    }

    pub(crate) async fn create_upload_with_ttl(
        &self,
        upload: &UploadRecord,
        ttl_hours: u32,
    ) -> Result<()> {
        let result = sqlx::query(
            "INSERT INTO multipart_uploads
             (upload_id, bucket, object_key, metadata_json, kind, created_at, expires_at)
             SELECT ?1, ?2, ?3, ?4, ?5, ?6, CASE WHEN ?5 = 'multipart' THEN ?6 + ?7 END
             WHERE EXISTS(SELECT 1 FROM buckets WHERE name = ?2)",
        )
        .bind(&upload.upload_id)
        .bind(&upload.bucket)
        .bind(&upload.key)
        .bind(serde_json::to_string(&upload.metadata)?)
        .bind(&upload.kind)
        .bind(upload.created_at)
        .bind(i64::from(ttl_hours) * 3600)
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

    /// An initiation directive wins. Otherwise reuse an existing sibling's
    /// algorithm, excluding the part being replaced and pre-migration rows.
    pub(crate) async fn part_algorithm(
        &self,
        bucket: &str,
        key: &str,
        upload: &str,
        number: i32,
    ) -> Result<Option<Algorithm>> {
        let spec = sqlx::query_scalar::<_, Option<Json<ChecksumSpec>>>(
            "SELECT coalesce(json_extract(u.metadata_json, '$.checksum_spec'), (
                 SELECT json_extract(p.checksum_json, '$.spec') FROM multipart_parts p
                 WHERE p.upload_id = u.upload_id AND p.part_number <> ?4
                   AND p.checksum_json IS NOT NULL ORDER BY p.part_number LIMIT 1
             )) FROM multipart_uploads u
             WHERE u.upload_id = ?1 AND u.bucket = ?2 AND u.object_key = ?3 AND u.kind = 'multipart'",
        )
        .bind(upload)
        .bind(bucket)
        .bind(key)
        .bind(number)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(RequestError::NoSuchUpload)?;
        Ok(spec.map(|Json(s)| s.algorithm))
    }

    pub(crate) async fn part_page(
        &self,
        bucket: &str,
        key: &str,
        upload: &str,
        marker: i32,
        limit: usize,
    ) -> Result<(Option<ChecksumSpec>, Vec<PartListing>)> {
        // A left join preserves an existing empty upload, while a missing
        // upload still yields no rows. No block data is read for listing.
        let rows = sqlx::query(
            "SELECT p.part_number, p.size, p.etag, p.checksum_json,
                    json_extract(u.metadata_json, '$.checksum_spec') AS spec,
                    COALESCE(p.modified_at, u.created_at) AS modified_at
             FROM multipart_uploads u LEFT JOIN multipart_parts p
               ON p.upload_id = u.upload_id AND p.part_number > ?4
             WHERE u.upload_id = ?1 AND u.bucket = ?2 AND u.object_key = ?3
               AND u.kind = 'multipart'
             ORDER BY p.part_number LIMIT ?5",
        )
        .bind(upload)
        .bind(bucket)
        .bind(key)
        .bind(marker)
        .bind(i64::try_from(limit.max(1))?)
        .fetch_all(&self.pool)
        .await?;
        let spec = rows
            .first()
            .ok_or(RequestError::NoSuchUpload)?
            .try_get::<Option<Json<ChecksumSpec>>, _>("spec")?
            .map(|s| s.0);
        let mut parts = Vec::with_capacity(rows.len());
        for row in rows {
            if let Some(number) = row.get::<Option<i32>, _>("part_number") {
                parts.push(PartListing {
                    number,
                    size: row.get("size"),
                    etag: row.get("etag"),
                    modified_at: row.get("modified_at"),
                    checksum: row
                        .try_get::<Option<Json<Checksum>>, _>("checksum_json")?
                        .map(|c| c.0),
                });
            }
        }
        Ok((spec, parts))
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
        completion: Option<(&str, Option<Checksum>)>,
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
        let bucket: String = upload.get("bucket");
        let key: String = upload.get("object_key");
        let mut metadata = super::support::parse_metadata(upload.get("metadata_json"))?;
        metadata.checksum_spec = None;
        if let Some((_, checksum)) = &completion {
            metadata.part_count = Some(parts.len());
            metadata.checksum = checksum.clone();
        } else {
            metadata.checksum = parts.first().and_then(|part| part.checksum.clone());
        }
        let generation = Uuid::new_v4().simple().to_string();
        let created_at: i64 = upload.get("created_at");
        let released = remove_existing_object(&mut tx, &bucket, &key, condition).await?;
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
        .bind(serde_json::to_string(&metadata)?)
        .bind(created_at)
        .bind(modified_at)
        .bind(&generation)
        .fetch_one(&mut *tx)
        .await?;
        let object_id: i64 = object_row.get("id");
        if completion.is_some() {
            record_object_parts(&mut tx, object_id, &parts).await?;
        }
        let mut offset = 0_i64;
        let mut blocks = Vec::with_capacity(parts.iter().map(|part| part.blocks.len()).sum());
        for mut block in parts.into_iter().flat_map(|part| part.blocks) {
            block.ordinal = blocks.len() as i64;
            block.offset = offset;
            offset += block.size;
            blocks.push(block);
        }
        insert_object_blocks(&mut tx, object_id, &blocks).await?;
        if let Some((fingerprint, ref checksum)) = completion {
            sqlx::query(
                "INSERT INTO multipart_receipts
                 (upload_id,bucket,object_key,fingerprint,etag,completed_at,checksum_json)
                 VALUES(?1,?2,?3,?4,?5,?6,?7)",
            )
            .bind(upload_id)
            .bind(&bucket)
            .bind(&key)
            .bind(fingerprint)
            .bind(etag)
            .bind(modified_at)
            .bind(checksum.as_ref().map(Json))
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
        self.released(released || has_unused);
        if completion.is_some() {
            self.packs.changed.notify_one();
        }
        Ok(Some(object))
    }

    pub(crate) async fn multipart_receipt(
        &self,
        upload_id: &str,
        bucket: &str,
        key: &str,
        fingerprint: &str,
    ) -> Result<Option<MultipartCompletion>> {
        let receipt = sqlx::query_as::<_, (String, Option<Json<Checksum>>)>(
            "SELECT etag, checksum_json FROM multipart_receipts
             WHERE upload_id = ?1 AND bucket = ?2 AND object_key = ?3 AND fingerprint = ?4",
        )
        .bind(upload_id)
        .bind(bucket)
        .bind(key)
        .bind(fingerprint)
        .fetch_optional(&self.pool)
        .await?;
        Ok(receipt.map(|(etag, checksum)| MultipartCompletion {
            checksum: checksum.map(|c| c.0),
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
        self.remove_upload(upload_id, None).await
    }

    pub(super) async fn remove_upload(
        &self,
        upload_id: &str,
        expired_by: Option<i64>,
    ) -> Result<bool> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let removed = sqlx::query(
            "DELETE FROM multipart_uploads WHERE upload_id = ?1
             AND (?2 IS NULL OR (kind = 'multipart' AND expires_at <= ?2))",
        )
        .bind(upload_id)
        .bind(expired_by)
        .execute(&mut *tx)
        .await?;
        if removed.rows_affected() == 0 {
            return Ok(false);
        }
        let ids = sqlx::query_scalar::<_, i64>(
            "UPDATE telegram_blocks SET staging_upload_id = NULL
             WHERE staging_upload_id = ?1 AND state = 'staged' RETURNING id",
        )
        .bind(upload_id)
        .fetch_all(&mut *tx)
        .await?;
        queue_unattached(&mut tx, &ids).await?;
        tx.commit().await?;
        self.released(true);
        Ok(true)
    }
}

use crate::checksum::{Checksum, ChecksumSpec};
use crate::model::{
    MultipartCompletion, ObjectCondition, ObjectRecord, PartListing, PartRecord, UploadListing,
    UploadRecord, VersionId, key_successor,
};
use crate::request_error::RequestError;
use anyhow::{Result, bail};
use sqlx::Row;

use super::Db;
use super::parts::verify_parts_tx;
use super::support::{queue_unattached, validate_parts_layout};

pub(crate) struct UploadSpec {
    pub target_storage_id: Option<i64>,
    pub checksum: Option<ChecksumSpec>,
}

impl Db {
    pub async fn create_upload(&self, upload: &UploadRecord) -> Result<()> {
        self.create_upload_with_ttl(upload, crate::config::DEFAULT_MULTIPART_TTL_HOURS, None)
            .await
    }

    pub(crate) async fn create_upload_with_ttl(
        &self,
        upload: &UploadRecord,
        ttl_hours: u32,
        target_storage_id: Option<i64>,
    ) -> Result<()> {
        let mut tx = self.catalog.write().await?;
        // Reserve the initiation and the interval after it. Unversioned
        // writes in that interval replace a single null row, so they can
        // share its order without updating the counter on every PUT.
        let (id, order) = sqlx::query_as::<_, (i64, i64)>(
            "UPDATE buckets SET last_order=last_order-2 WHERE name=$1 RETURNING id,last_order+1",
        )
        .bind(&upload.bucket)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(RequestError::NoSuchBucket)?;
        let multipart = upload.kind == "multipart";
        sqlx::query(
            "INSERT INTO multipart_uploads
             (upload_id,bucket_id,object_key,metadata_json,kind,created_at,expires_at,target_storage_id,sort_order)
             VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)",
        )
        .bind(&upload.upload_id)
        .bind(id)
        .bind(&upload.key)
        .bind(serde_json::to_string(&upload.metadata)?)
        .bind(&upload.kind)
        .bind(upload.created_at)
        .bind(multipart.then(|| upload.created_at + i64::from(ttl_hours) * 3600))
        .bind(target_storage_id)
        .bind(multipart.then_some(order))
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Resolve the upload and checksum policy together. An expired upload
    /// may have lost its store before GC, so never accept more parts for it.
    pub(crate) async fn upload_spec(
        &self,
        bucket: &str,
        key: &str,
        upload: &str,
        replacing: Option<i32>,
    ) -> Result<UploadSpec> {
        let (found, target_storage_id, spec) = sqlx::query_as::<_, (i32, Option<i64>, Option<String>)>(
            "SELECT CAST(u.upload_id IS NOT NULL AS INTEGER), u.target_storage_id,
                    coalesce(json_extract(u.metadata_json, '$.checksum_spec'),
                    CASE WHEN $4 IS NOT NULL THEN (
                        SELECT json_extract(p.checksum_json, '$.spec') FROM multipart_parts p
                        WHERE p.upload_id = u.upload_id AND p.part_number <> $4
                          AND p.checksum_json IS NOT NULL ORDER BY p.part_number LIMIT 1
                    ) END)
             FROM buckets b LEFT JOIN multipart_uploads u
               ON u.bucket_id = b.id AND u.upload_id = $1 AND u.object_key = $3 AND u.kind = 'multipart'
              AND ($4 IS NULL OR u.expires_at IS NULL OR u.expires_at > unixepoch())
             WHERE b.name = $2",
        )
        .bind(upload)
        .bind(bucket)
        .bind(key)
        .bind(replacing)
        .fetch_optional(&self.catalog.pool)
        .await?
        .ok_or(RequestError::NoSuchBucket)?;
        if found == 0 {
            bail!(RequestError::NoSuchUpload);
        }
        Ok(UploadSpec {
            target_storage_id,
            checksum: spec.as_deref().map(serde_json::from_str).transpose()?,
        })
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
               ON p.upload_id = u.upload_id AND p.part_number > $4
             WHERE u.upload_id = $1 AND u.bucket_id = (SELECT id FROM buckets WHERE name=$2) AND u.object_key = $3
               AND u.kind = 'multipart'
             ORDER BY p.part_number LIMIT $5",
        )
        .bind(upload)
        .bind(bucket)
        .bind(key)
        .bind(marker)
        .bind(i64::try_from(limit.max(1))?)
        .fetch_all(&self.catalog.pool)
        .await?;
        let spec = rows
            .first()
            .ok_or(RequestError::NoSuchUpload)?
            .try_get::<Option<&str>, _>("spec")?
            .map(serde_json::from_str::<ChecksumSpec>)
            .transpose()?;
        let mut parts = Vec::with_capacity(rows.len());
        for row in rows {
            if let Some(number) = row.get::<Option<i32>, _>("part_number") {
                parts.push(PartListing {
                    number,
                    size: row.get("size"),
                    etag: row.get("etag"),
                    modified_at: row.get("modified_at"),
                    checksum: row
                        .try_get::<Option<&str>, _>("checksum_json")?
                        .map(serde_json::from_str::<Checksum>)
                        .transpose()?,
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
        // Bind a real upper bound so a narrow or empty prefix stops at
        // its successor. A marker inside one key seeks by its full cursor.
        let mut sql = String::from(
            "SELECT object_key, upload_id, created_at FROM multipart_uploads
             WHERE kind='multipart' AND bucket_id = (SELECT id FROM buckets WHERE name=$1)",
        );
        let cursor = if prefix > lower || inclusive {
            sql.push_str(" AND object_key >= $2");
            None
        } else if let Some(cursor) = after_upload {
            sql.push_str(" AND (object_key, created_at, upload_id) > ($2, $3, $4)");
            Some(cursor)
        } else {
            sql.push_str(" AND object_key > $2");
            None
        };
        let upper = key_successor(prefix);
        let mut next = if cursor.is_some() { 5 } else { 3 };
        if upper.is_some() {
            sql.push_str(&format!(" AND object_key < ${next}"));
            next += 1;
        }
        sql.push_str(&format!(
            " ORDER BY object_key, created_at, upload_id LIMIT ${next}"
        ));
        let mut query = sqlx::query(&sql).bind(bucket).bind(prefix.max(lower));
        if let Some((time, id)) = cursor {
            query = query.bind(time).bind(id);
        }
        if let Some(upper) = upper {
            query = query.bind(upper);
        }
        let rows = query
            .bind(i64::try_from(limit)?)
            .fetch_all(&self.catalog.pool)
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
        completion: Option<(&[u8], Option<Checksum>)>,
    ) -> Result<Option<ObjectRecord>> {
        if validate_parts_layout(&parts)? != size {
            bail!("object storage layout is invalid");
        }
        let mut tx = self.catalog.write().await?;
        let upload = super::publication::Pending::claim(&mut tx, upload_id, None).await?;
        let Some(upload) = upload else {
            return Ok(None);
        };
        let has_unused = verify_parts_tx(&mut tx, upload_id, &parts).await?;
        let (object, released) =
            super::publication::publish(&mut tx, upload, size, etag, parts, condition, completion)
                .await?;
        // The new manifest now owns all selected source spans.
        sqlx::query("DELETE FROM multipart_uploads WHERE upload_id=$1")
            .bind(upload_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        self.released(released || has_unused);
        Ok(Some(object))
    }

    pub(crate) async fn multipart_receipt(
        &self,
        upload_id: &str,
        bucket: &str,
        key: &str,
        fingerprint: &[u8],
    ) -> Result<Option<MultipartCompletion>> {
        let receipt = sqlx::query_as::<_, (String, Option<String>, Option<String>)>(
            "SELECT etag, checksum_json, version_id FROM multipart_receipts
             WHERE upload_id = $1 AND bucket_id=(SELECT id FROM buckets WHERE name=$2) AND object_key = $3 AND fingerprint = $4
               AND completed_at > unixepoch() - $5",
        )
        .bind(upload_id)
        .bind(bucket)
        .bind(key)
        .bind(fingerprint)
        .bind(super::expiry::RECEIPT_TTL)
        .fetch_optional(&self.catalog.pool)
        .await?;
        receipt
            .map(|(etag, checksum, version)| {
                Ok(MultipartCompletion {
                    version_id: version.as_deref().map(VersionId::parse).transpose()?,
                    checksum: checksum.as_deref().map(serde_json::from_str).transpose()?,
                    bucket: bucket.to_string(),
                    key: key.to_string(),
                    etag,
                })
            })
            .transpose()
    }

    /// The exclusive catalog lock means no PUT from a previous process can
    /// still be running. Resumable multipart uploads keep their normal TTL.
    pub(super) async fn recover_interrupted_puts(&self) -> Result<()> {
        let ids = sqlx::query_scalar::<_, String>(
            "SELECT upload_id FROM multipart_uploads WHERE kind = 'put'",
        )
        .fetch_all(&self.catalog.pool)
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
        let mut tx = self.catalog.write().await?;
        let removed = sqlx::query(
            "DELETE FROM multipart_uploads WHERE upload_id = $1
             AND ($2 IS NULL OR (kind = 'multipart' AND expires_at <= $2))",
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
             WHERE staging_upload_id = $1 AND state = 'staged' RETURNING id",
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

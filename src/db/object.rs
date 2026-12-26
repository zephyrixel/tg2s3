use super::bucket::Bucket;
use super::version::{NewVersion, check_condition};
use crate::model::{
    ListingRecord, ObjectCondition, ObjectHead, ObjectRecord, UploadMetadata, VersionId,
    VersionSelector, key_successor,
};
use crate::request_error::RequestError;
use anyhow::Result;
use sqlx::Row;

use super::Db;
use super::support::{load_object_blocks_tx, now, parse_metadata};

impl Db {
    /// Fail conditional writes before reading their bodies. The writer
    /// repeats this check in the publishing transaction.
    pub(crate) async fn check_write(
        &self,
        bucket: &str,
        key: &str,
        condition: &ObjectCondition,
    ) -> Result<()> {
        if condition.is_unconditional() {
            return Ok(());
        }
        let etag = sqlx::query_scalar::<_, Option<String>>(
            "SELECT o.etag FROM buckets b LEFT JOIN objects o
             ON o.bucket_id=b.id AND o.object_key=$2 AND o.noncurrent_since IS NULL WHERE b.name=$1",
        )
        .bind(bucket)
        .bind(key)
        .fetch_optional(&self.catalog.pool)
        .await?
        .ok_or(RequestError::NoSuchBucket)?;
        check_condition(condition, etag.as_deref())
    }

    pub async fn get_object(&self, bucket: &str, key: &str) -> Result<Option<ObjectRecord>> {
        let mut tx = self.catalog.snapshot().await?;
        let row = sqlx::query(
            "SELECT o.id, generation, size, etag, metadata_json, o.created_at, modified_at, numbered, versioning
             FROM objects o JOIN buckets b ON b.id=o.bucket_id
             WHERE b.name=$1 AND object_key=$2 AND noncurrent_since IS NULL AND is_marker=0",
        )
        .bind(bucket)
        .bind(key)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let id: i64 = row.get("id");
        let blocks = load_object_blocks_tx(&mut tx, id).await?;
        tx.commit().await?;
        Ok(Some(ObjectRecord {
            id,
            generation: hex::encode(row.try_get::<&[u8], _>("generation")?),
            version_id: if row.get::<Option<String>, _>("versioning").is_some() {
                Some(VersionId::stored(
                    row.get("numbered"),
                    row.try_get("generation")?,
                )?)
            } else {
                None
            },
            bucket: bucket.to_string(),
            key: key.to_string(),
            size: row.get("size"),
            etag: row.get("etag"),
            metadata: parse_metadata(&row.get::<String, _>("metadata_json"))?,
            created_at: row.get("created_at"),
            modified_at: row.get("modified_at"),
            blocks,
        }))
    }

    /// Lists keys under `prefix` starting from the `lower` bound (`>=` when
    /// `lower_inclusive`, `>` otherwise). Plain range comparisons keep the
    /// query on the `visible_keys` index. The prefix constraint is the
    /// half-open range `[prefix, key_successor(prefix))`.
    pub async fn list_objects(
        &self,
        bucket: &str,
        prefix: &str,
        lower: &str,
        lower_inclusive: bool,
        limit: usize,
    ) -> Result<Vec<ListingRecord>> {
        let (lower, lower_inclusive) = if lower < prefix {
            (prefix, true)
        } else {
            (lower, lower_inclusive)
        };
        let upper = if prefix.is_empty() {
            None
        } else {
            key_successor(prefix)
        };
        let comparison = if lower_inclusive { ">=" } else { ">" };
        let mut sql = format!(
            "SELECT object_key, size, etag, modified_at
             FROM objects
             WHERE bucket_id=(SELECT id FROM buckets WHERE name=$1)
               AND noncurrent_since IS NULL AND is_marker=0 AND object_key {comparison} $2"
        );
        if upper.is_some() {
            sql.push_str(" AND object_key < $3 ORDER BY object_key LIMIT $4");
        } else {
            sql.push_str(" ORDER BY object_key LIMIT $3");
        }
        // One bounded page per SQLite worker message avoids converting
        // every cell through SQLx Any. Keep ORDER BY and LIMIT on the index.
        if !self.catalog.is_postgres() {
            let page = format!(
                "SELECT json_group_array(json_array(object_key,size,etag,modified_at)) FROM ({sql})"
            );
            let mut query = sqlx::query_scalar::<_, String>(&page)
                .bind(bucket)
                .bind(lower);
            if let Some(upper) = upper {
                query = query.bind(upper);
            }
            let json = query
                .bind(limit as i64)
                .fetch_one(&self.catalog.pool)
                .await?;
            return Ok(serde_json::from_str(&json)?);
        }
        let mut query = sqlx::query_as(&sql).bind(bucket).bind(lower);
        if let Some(upper) = &upper {
            query = query.bind(upper);
        }
        Ok(query
            .bind(limit as i64)
            .fetch_all(&self.catalog.pool)
            .await?)
    }

    pub(crate) async fn has_foreign_blocks(&self, object_id: i64, storage_id: i64) -> Result<bool> {
        Ok(sqlx::query_scalar::<_, i32>(
            "SELECT CAST(EXISTS(SELECT 1 FROM object_blocks ob
             JOIN telegram_blocks b ON b.id = ob.block_id
             WHERE ob.object_id = $1 AND b.storage_id <> $2) AS INTEGER)",
        )
        .bind(object_id)
        .bind(storage_id)
        .fetch_one(&self.catalog.pool)
        .await?
            != 0)
    }

    pub(crate) async fn copy_object(
        &self,
        source: &ObjectHead,
        selector: VersionSelector,
        bucket: &str,
        key: &str,
        mut metadata: UploadMetadata,
        condition: &ObjectCondition,
    ) -> Result<ObjectHead> {
        let mut tx = self.catalog.write().await?;
        let bucket = Bucket::load(&mut tx, bucket).await?;
        // A numbered source is immutable. A null source can be replaced
        // between selection and publication, even reusing a SQLite row ID.
        let same_null: i32 = sqlx::query_scalar(
            "SELECT CAST(bucket_id=$1 AND object_key=$2 AND numbered=0 AS INTEGER)
             FROM objects WHERE id=$3 AND generation=$4 AND ($5 OR noncurrent_since IS NULL)",
        )
        .bind(bucket.id)
        .bind(key)
        .bind(source.id)
        .bind(hex::decode(&source.generation)?)
        .bind(selector != VersionSelector::Current)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(RequestError::PreconditionFailed)?;
        metadata.object.part_count = source.metadata.part_count;
        metadata.object.checksum = source.metadata.checksum.clone();
        let published = bucket
            .publish(
                &mut tx,
                NewVersion {
                    key,
                    created_at: now(),
                    size: source.size,
                    etag: Some(&source.etag),
                    metadata: &metadata,
                    condition,
                    upload_order: None,
                    reuse_null: (same_null != 0).then_some(source.id),
                },
            )
            .await?;
        let object_id = published.id;
        if object_id != source.id {
            sqlx::query(
                "INSERT INTO object_blocks
                     (object_id, ordinal, block_id, byte_offset, size, document_offset)
                 SELECT $1, ordinal, block_id, byte_offset, size, document_offset
                 FROM object_blocks WHERE object_id = $2",
            )
            .bind(object_id)
            .bind(source.id)
            .execute(&mut *tx)
            .await?;
            if source.metadata.part_count.is_some() {
                sqlx::query(
                    "INSERT INTO object_parts
                         (object_id, part_number, byte_offset, size, etag, checksum_json)
                     SELECT $1, part_number, byte_offset, size, etag, checksum_json
                     FROM object_parts WHERE object_id = $2",
                )
                .bind(object_id)
                .bind(source.id)
                .execute(&mut *tx)
                .await?;
            }
        }
        tx.commit().await?;
        self.released(published.released);
        Ok(ObjectHead {
            tag_count: metadata.tags.len() as i32,
            id: object_id,
            generation: published.generation,
            version_id: published.version_id,
            metadata: metadata.object,
            modified_at: published.modified_at,
            ..source.clone()
        })
    }
}

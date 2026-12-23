use crate::model::{
    ListingRecord, ObjectCondition, ObjectHead, ObjectMetadata, ObjectRecord, key_successor,
};
use crate::request_error::RequestError;
use anyhow::Result;
use sqlx::Row;
use uuid::Uuid;

use super::Db;
use super::support::{load_object_blocks_tx, now, parse_metadata, remove_existing_object};

impl Db {
    pub(crate) async fn etag(&self, bucket: &str, key: &str) -> Result<Option<String>> {
        Ok(
            sqlx::query_scalar("SELECT etag FROM objects WHERE bucket = ?1 AND object_key = ?2")
                .bind(bucket)
                .bind(key)
                .fetch_optional(&self.pool)
                .await?,
        )
    }

    pub async fn get_object(&self, bucket: &str, key: &str) -> Result<Option<ObjectRecord>> {
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query(
            "SELECT id, generation, size, etag, metadata_json, created_at, modified_at
             FROM objects WHERE bucket = ?1 AND object_key = ?2",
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
            generation: row.try_get("generation")?,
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
    /// query on the `(bucket, object_key)` index; the prefix constraint is the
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
             WHERE bucket = ?1 AND object_key {comparison} ?2"
        );
        if upper.is_some() {
            sql.push_str(" AND object_key < ?3 ORDER BY object_key LIMIT ?4");
        } else {
            sql.push_str(" ORDER BY object_key LIMIT ?3");
        }
        let mut query = sqlx::query(&sql).bind(bucket).bind(lower);
        if let Some(upper) = &upper {
            query = query.bind(upper);
        }
        let rows = query.bind(limit as i64).fetch_all(&self.pool).await?;
        Ok(rows
            .into_iter()
            .map(|row| ListingRecord {
                key: row.get("object_key"),
                size: row.get("size"),
                etag: row.get("etag"),
                modified_at: row.get("modified_at"),
            })
            .collect())
    }

    pub async fn delete_object(
        &self,
        bucket: &str,
        key: &str,
        condition: &ObjectCondition,
    ) -> Result<Option<usize>> {
        let mut tx = self.begin_bucket_write(bucket).await?;
        let Some(released) = remove_existing_object(&mut tx, bucket, key, condition).await? else {
            tx.rollback().await?;
            return Ok(None);
        };
        tx.commit().await?;
        self.released(released);
        Ok(Some(released))
    }

    pub(crate) async fn has_foreign_blocks(&self, object_id: i64, storage_id: i64) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM object_blocks ob
             JOIN telegram_blocks b ON b.id = ob.block_id
             WHERE ob.object_id = ?1 AND b.storage_id <> ?2)",
        )
        .bind(object_id)
        .bind(storage_id)
        .fetch_one(&self.pool)
        .await?)
    }

    pub(crate) async fn copy_object(
        &self,
        source: &ObjectHead,
        bucket: &str,
        key: &str,
        metadata: &ObjectMetadata,
        condition: &ObjectCondition,
    ) -> Result<ObjectHead> {
        let mut tx = self.begin_bucket_write(bucket).await?;
        // The generation distinguishes an overwritten source even if SQLite
        // reused its row ID. Keep both manifests entirely inside SQLite.
        let same_key: bool = sqlx::query_scalar(
            "SELECT bucket = ?1 AND object_key = ?2 FROM objects WHERE id = ?3 AND generation = ?4",
        )
        .bind(bucket)
        .bind(key)
        .bind(source.id)
        .bind(&source.generation)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(RequestError::PreconditionFailed)?;
        let mut metadata = metadata.clone();
        metadata.part_count = source.metadata.part_count;
        metadata.checksum = source.metadata.checksum.clone();
        let timestamp = now();
        let generation = Uuid::new_v4().simple().to_string();
        if same_key {
            if !condition.allows(Some(&source.etag)) {
                anyhow::bail!(RequestError::PreconditionFailed);
            }
            sqlx::query(
                "UPDATE objects SET metadata_json = ?1, modified_at = ?2, generation = ?3
                 WHERE id = ?4",
            )
            .bind(serde_json::to_string(&metadata)?)
            .bind(timestamp)
            .bind(&generation)
            .bind(source.id)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            return Ok(ObjectHead {
                metadata,
                modified_at: timestamp,
                generation,
                ..source.clone()
            });
        }
        let released = remove_existing_object(&mut tx, bucket, key, condition)
            .await?
            .unwrap_or_default();
        let object_row = sqlx::query(
            "INSERT INTO objects
             (bucket, object_key, size, etag, metadata_json, created_at, modified_at, generation)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?6, ?7)
             RETURNING id",
        )
        .bind(bucket)
        .bind(key)
        .bind(source.size)
        .bind(&source.etag)
        .bind(serde_json::to_string(&metadata)?)
        .bind(timestamp)
        .bind(&generation)
        .fetch_one(&mut *tx)
        .await?;
        let object_id: i64 = object_row.get("id");
        sqlx::query(
            "INSERT INTO object_blocks(object_id, ordinal, block_id, byte_offset, size, document_offset)
             SELECT ?1, ordinal, block_id, byte_offset, size, document_offset FROM object_blocks WHERE object_id = ?2",
        )
        .bind(object_id)
        .bind(source.id)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO object_parts(object_id, part_number, byte_offset, size, etag, checksum_json)
             SELECT ?1, part_number, byte_offset, size, etag, checksum_json FROM object_parts WHERE object_id = ?2",
        )
        .bind(object_id)
        .bind(source.id)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        self.released(released);
        Ok(ObjectHead {
            id: object_id,
            generation,
            metadata,
            modified_at: timestamp,
            ..source.clone()
        })
    }
}

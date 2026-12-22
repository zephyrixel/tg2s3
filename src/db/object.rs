use crate::model::{ListingRecord, ObjectCondition, ObjectMetadata, ObjectRecord, key_successor};
use crate::request_error::RequestError;
use anyhow::Result;
use sqlx::Row;
use uuid::Uuid;

use super::Db;
use super::support::{
    ensure_blocks_not_queued, insert_object_blocks, load_object_blocks_tx, now, parse_metadata,
    remove_existing_object,
};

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
        // WAL cannot upgrade a stale read snapshot to a writer. Take the
        // write transaction before the existence/condition lookup.
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let Some(released) = remove_existing_object(&mut tx, bucket, key, condition).await? else {
            tx.rollback().await?;
            return Ok(None);
        };
        tx.commit().await?;
        self.released(released);
        Ok(Some(released))
    }

    pub async fn copy_object(
        &self,
        source: &ObjectRecord,
        bucket: &str,
        key: &str,
        metadata: &ObjectMetadata,
        condition: &ObjectCondition,
    ) -> Result<ObjectRecord> {
        let mut tx = self.pool.begin().await?;
        let source_lock = sqlx::query(
            "UPDATE objects SET modified_at = modified_at
             WHERE id = ?1 AND bucket = ?2 AND object_key = ?3 AND generation = ?4",
        )
        .bind(source.id)
        .bind(&source.bucket)
        .bind(&source.key)
        .bind(&source.generation)
        .execute(&mut *tx)
        .await?;
        if source_lock.rows_affected() != 1 {
            return Err(anyhow::anyhow!(RequestError::PreconditionFailed)
                .context("copy source version changed"));
        }
        let source_block_ids = source
            .blocks
            .iter()
            .map(|block| block.id)
            .collect::<Vec<_>>();
        ensure_blocks_not_queued(&mut tx, &source_block_ids).await?;
        let released = remove_existing_object(&mut tx, bucket, key, condition)
            .await?
            .unwrap_or_default();
        let timestamp = now();
        let generation = Uuid::new_v4().simple().to_string();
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
        .bind(serde_json::to_string(metadata)?)
        .bind(timestamp)
        .bind(&generation)
        .fetch_one(&mut *tx)
        .await?;
        let object_id: i64 = object_row.get("id");
        insert_object_blocks(&mut tx, object_id, &source.blocks).await?;
        sqlx::query(
            "UPDATE telegram_blocks SET ref_count = ref_count + 1, state = 'committed'
                     WHERE id IN (SELECT block_id FROM object_blocks WHERE object_id = ?1)",
        )
        .bind(object_id)
        .execute(&mut *tx)
        .await?;
        // A metadata-only copy onto itself may just have queued these IDs.
        sqlx::query(
            "DELETE FROM gc_queue WHERE block_id IN (
                     SELECT block_id FROM object_blocks WHERE object_id = ?1)",
        )
        .bind(object_id)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        self.released(released);
        let object = ObjectRecord {
            id: object_id,
            generation,
            bucket: bucket.to_string(),
            key: key.to_string(),
            size: source.size,
            etag: source.etag.clone(),
            metadata: metadata.clone(),
            created_at: timestamp,
            modified_at: timestamp,
            blocks: source.blocks.clone(),
        };
        Ok(object)
    }
}

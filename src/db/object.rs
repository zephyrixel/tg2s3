use crate::model::{ListingRecord, ObjectCondition, ObjectMetadata, ObjectRecord, key_successor};
use crate::request_error::RequestError;
use anyhow::Result;
use sqlx::Row;
use std::collections::HashSet;
use std::sync::Arc;
use uuid::Uuid;

use super::Db;
use super::support::{
    ensure_blocks_not_queued, load_object_blocks_tx, now, parse_metadata, remove_existing_object,
};

pub(crate) struct ObjectRead {
    pub(crate) object: ObjectRecord,
    pub(crate) pin: Arc<HashSet<i64>>,
}

impl Db {
    pub(crate) async fn pin_object(&self, bucket: &str, key: &str) -> Result<Option<ObjectRead>> {
        // GC selects candidates under this same gate. If a writer removes
        // this name while we read its snapshot, GC must see the pin first.
        let mut pins = self.read_pins.lock().await;
        let Some(object) = self.get_object(bucket, key).await? else {
            return Ok(None);
        };
        let pin = Arc::new(object.blocks.iter().map(|block| block.id).collect());
        pins.retain(|pin| pin.strong_count() != 0);
        pins.push(Arc::downgrade(&pin));
        Ok(Some(ObjectRead { object, pin }))
    }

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
    ) -> Result<Option<Vec<crate::model::BlockRef>>> {
        // WAL cannot upgrade a stale read snapshot to a writer. Take the
        // write transaction before the existence/condition lookup.
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let Some((_, old_blocks)) = remove_existing_object(&mut tx, bucket, key, condition).await?
        else {
            tx.rollback().await?;
            return Ok(None);
        };
        tx.commit().await?;
        Ok(Some(old_blocks))
    }

    pub async fn copy_object(
        &self,
        source: &ObjectRecord,
        bucket: &str,
        key: &str,
        metadata: &ObjectMetadata,
        condition: &ObjectCondition,
    ) -> Result<(ObjectRecord, Vec<crate::model::BlockRef>)> {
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
        let old_blocks = remove_existing_object(&mut tx, bucket, key, condition)
            .await?
            .map(|(_, blocks)| blocks)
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
        for block in &source.blocks {
            sqlx::query(
                "UPDATE telegram_blocks SET ref_count = ref_count + 1, state = 'committed'
                 WHERE id = ?1",
            )
            .bind(block.id)
            .execute(&mut *tx)
            .await?;
            sqlx::query("DELETE FROM gc_queue WHERE block_id = ?1")
                .bind(block.id)
                .execute(&mut *tx)
                .await?;
            sqlx::query(
                "INSERT INTO object_blocks
                 (object_id, ordinal, block_id, byte_offset, size)
                 VALUES(?1, ?2, ?3, ?4, ?5)",
            )
            .bind(object_id)
            .bind(block.ordinal)
            .bind(block.id)
            .bind(block.offset)
            .bind(block.size)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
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
        Ok((object, old_blocks))
    }
}

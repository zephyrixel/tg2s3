use crate::model::GarbageRecord;
use anyhow::Result;
use futures_util::TryStreamExt;
use sqlx::Row;
use sqlx::sqlite::SqliteRow;

use super::Db;
use super::support::{ID_BATCH, id_query, parse_backend, queue_unattached};

impl Db {
    pub(crate) async fn gc_notified(&self) {
        self.gc_ready.notified().await;
    }

    pub(crate) fn wake_gc(&self) {
        self.gc_ready.notify_one();
    }

    pub(super) fn released(&self, count: usize) {
        if count != 0 {
            self.wake_gc();
        }
    }

    pub async fn gc_candidates(&self, timestamp: i64, limit: usize) -> Result<Vec<GarbageRecord>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        // Skip busy blocks as rows arrive instead of materializing the union
        // of every live reader or allocating one row per pinned ID.
        let mut rows = sqlx::query(
            "SELECT q.block_id, b.storage_id, b.chat_id, b.message_id, b.backend, b.document_id,
                    b.file_id, b.file_unique_id, b.message_date,
                    q.attempts, q.next_attempt, q.last_error
             FROM gc_queue q JOIN telegram_blocks b ON b.id = q.block_id
             WHERE q.state = 'pending' AND b.ref_count = 0 AND q.next_attempt <= ?1
               AND NOT EXISTS(SELECT 1 FROM object_blocks WHERE block_id = b.id)
               AND NOT EXISTS(SELECT 1 FROM multipart_part_blocks WHERE block_id = b.id)
             ORDER BY q.next_attempt, q.block_id",
        )
        .bind(timestamp)
        .fetch(&self.pool);
        let mut candidates = Vec::new();
        let mut row = rows.try_next().await?;
        if row.is_none() {
            return Ok(candidates);
        }
        // The first row fixes the SQLite snapshot. Readers that start later
        // cannot see these unreferenced blocks. Only wait for readers already
        // opening a snapshot to register, then let new reads proceed.
        let pins = self.reads.active().await;
        while let Some(candidate) = row {
            let id: i64 = candidate.get("block_id");
            if !pins.iter().any(|pin| pin.contains(&id)) {
                candidates.push(garbage_from_row(candidate)?);
                if candidates.len() == limit {
                    break;
                }
            }
            row = rows.try_next().await?;
        }
        Ok(candidates)
    }

    pub async fn gc_success(&self, block_id: i64) -> Result<()> {
        self.gc_success_batch(&[block_id]).await
    }

    pub(crate) async fn gc_success_batch(&self, ids: &[i64]) -> Result<()> {
        for batch in ids.chunks(ID_BATCH) {
            id_query(
                "DELETE FROM telegram_blocks WHERE ref_count = 0
                 AND NOT EXISTS(SELECT 1 FROM object_blocks WHERE block_id = telegram_blocks.id)
                 AND NOT EXISTS(SELECT 1 FROM multipart_part_blocks WHERE block_id = telegram_blocks.id)
                 AND id IN", batch,
            ).build().execute(&self.pool).await?;
        }
        Ok(())
    }

    pub async fn gc_failure(&self, block_id: i64, error: &str, next_attempt: i64) -> Result<()> {
        sqlx::query(
            "UPDATE gc_queue SET attempts = attempts + 1, last_error = ?2, next_attempt = ?3
             WHERE block_id = ?1",
        )
        .bind(block_id)
        .bind(error)
        .bind(next_attempt)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn gc_orphan(&self, block_id: i64, error: &str) -> Result<()> {
        sqlx::query("UPDATE gc_queue SET state = 'orphan', last_error = ?2 WHERE block_id = ?1")
            .bind(block_id)
            .bind(error)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub(crate) async fn expire_uploads(&self, before: i64, limit: usize) -> Result<usize> {
        sqlx::query(
            "DELETE FROM multipart_receipts WHERE upload_id IN (
            SELECT upload_id FROM multipart_receipts WHERE completed_at < ?1
            ORDER BY completed_at LIMIT ?2)",
        )
        .bind(before)
        .bind(limit as i64)
        .execute(&self.pool)
        .await?;
        let ids = sqlx::query(
            "SELECT upload_id FROM multipart_uploads WHERE created_at < ?1
            ORDER BY created_at LIMIT ?2",
        )
        .bind(before)
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await?;
        let mut count = 0;
        for row in ids {
            if self.abort_upload(row.get("upload_id")).await? {
                count += 1;
            }
        }
        Ok(count)
    }

    /// Only blocks still belonging to this failed transfer may be released.
    /// Adoption clears staging_upload_id in the same transaction as save_part.
    pub(crate) async fn release_staged(&self, upload_id: &str, ids: &[i64]) -> Result<()> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let mut released = 0;
        for batch in ids.chunks(ID_BATCH) {
            let owned = id_query(
                "SELECT id FROM telegram_blocks WHERE state = 'staged' AND id IN",
                batch,
            )
            .push(" AND staging_upload_id = ")
            .push_bind(upload_id)
            .build_query_scalar::<i64>()
            .fetch_all(&mut *tx)
            .await?;
            queue_unattached(&mut tx, &owned).await?;
            released += owned.len();
        }
        tx.commit().await?;
        self.released(released);
        Ok(())
    }

    /// Only called under the exclusive startup lock. The upload may resume,
    /// but no sender can still adopt its unattached, confirmed blocks.
    pub(super) async fn recover_interrupted_parts(&self) -> Result<()> {
        loop {
            let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
            let ids = sqlx::query_scalar::<_, i64>(
                "UPDATE telegram_blocks SET staging_upload_id = NULL WHERE id IN (
                     SELECT b.id FROM telegram_blocks b
                     WHERE b.staging_upload_id IS NOT NULL AND b.state = 'staged'
                       AND NOT EXISTS(SELECT 1 FROM multipart_part_blocks WHERE block_id = b.id)
                       AND NOT EXISTS(SELECT 1 FROM object_blocks WHERE block_id = b.id)
                     LIMIT ?1
                 ) RETURNING id",
            )
            .bind(ID_BATCH as i64)
            .fetch_all(&mut *tx)
            .await?;
            queue_unattached(&mut tx, &ids).await?;
            tx.commit().await?;
            if ids.len() < ID_BATCH {
                return Ok(());
            }
        }
    }

    /// Discover and release stale IDs in a single transaction. A live upload
    /// or a published reference excludes a block even when it is very old.
    pub(crate) async fn queue_stale_blocks(&self, before: i64, limit: usize) -> Result<usize> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let ids = sqlx::query_scalar::<_, i64>(
            "SELECT b.id FROM telegram_blocks b
             WHERE b.state = 'staged' AND b.created_at < ?1
               AND NOT EXISTS(SELECT 1 FROM multipart_uploads WHERE upload_id = b.staging_upload_id)
               AND NOT EXISTS(SELECT 1 FROM multipart_part_blocks WHERE block_id = b.id)
               AND NOT EXISTS(SELECT 1 FROM object_blocks WHERE block_id = b.id)
               AND NOT EXISTS(SELECT 1 FROM gc_queue WHERE block_id = b.id)
             ORDER BY b.created_at, b.id LIMIT ?2",
        )
        .bind(before)
        .bind(i64::try_from(limit)?)
        .fetch_all(&mut *tx)
        .await?;
        queue_unattached(&mut tx, &ids).await?;
        tx.commit().await?;
        self.released(ids.len());
        Ok(ids.len())
    }
}

fn garbage_from_row(row: SqliteRow) -> Result<GarbageRecord> {
    let backend = parse_backend(row.get("backend"))?;
    Ok(GarbageRecord {
        block_id: row.get("block_id"),
        storage_id: row.get("storage_id"),
        chat_id: row.get("chat_id"),
        message_id: row.get("message_id"),
        backend,
        document_id: row.get("document_id"),
        file_id: row.get("file_id"),
        file_unique_id: row.get("file_unique_id"),
        message_date: row.get("message_date"),
        attempts: row.get("attempts"),
        next_attempt: row.get("next_attempt"),
        last_error: row.get("last_error"),
    })
}

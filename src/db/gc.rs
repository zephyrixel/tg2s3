use crate::model::GarbageRecord;
use anyhow::Result;

use super::Db;
use super::support::{ID_BATCH, queue_unattached};

const UPSERT_LIMIT: &str = "INSERT INTO gc_bot_limits(bot_id, retry_at) VALUES($1, $2)
                 ON CONFLICT(bot_id) DO UPDATE SET retry_at = CASE WHEN gc_bot_limits.retry_at > excluded.retry_at THEN gc_bot_limits.retry_at ELSE excluded.retry_at END
                 RETURNING retry_at";

#[derive(sqlx::FromRow)]
struct DueJob {
    next_attempt: i64,
    #[sqlx(flatten)]
    job: GarbageRecord,
}

pub(super) const DUE_JOBS: &str =
    "SELECT q.next_attempt, q.block_id, b.storage_id, b.chat_id, b.message_id, b.backend,
            b.message_date, q.attempts, q.reason
     FROM gc_queue q JOIN reclaimable_blocks b ON b.id = q.block_id
     LEFT JOIN telegram_storage_binding s ON s.id = b.storage_id
     LEFT JOIN gc_bot_limits l ON l.bot_id = s.bot_id
     WHERE q.state = 'pending' AND q.next_attempt <= $1 AND coalesce(l.retry_at, 0) <= $1
       AND (q.next_attempt, q.block_id) > ($3, $4)
     ORDER BY q.next_attempt, q.block_id LIMIT $2";

impl Db {
    pub(crate) fn bot_retry_after(&self, bot: i64) -> Option<u64> {
        let now = crate::engine::now();
        let until = *self.bot_limits.lock().unwrap().get(&bot)?;
        (until > now).then(|| (until - now) as u64)
    }

    fn extend_limit(&self, bot: i64, retry_at: i64) {
        // Publish immediately, even if a canceled writer cannot persist it.
        let mut limits = self.bot_limits.lock().unwrap();
        let until = limits.entry(bot).or_default();
        *until = (*until).max(retry_at);
    }

    pub(crate) async fn pause_bot(&self, bot: i64, retry_at: i64) -> Result<i64> {
        self.extend_limit(bot, retry_at);
        let until = sqlx::query_scalar(UPSERT_LIMIT)
            .bind(bot)
            .bind(retry_at)
            .fetch_one(self.catalog.autocommit())
            .await?;
        self.packs.changed.notify_one();
        self.wake_gc();
        Ok(until)
    }

    pub(crate) async fn gc_notified(&self) {
        self.gc_ready.notified().await;
    }

    pub(crate) fn wake_gc(&self) {
        self.gc_ready.notify_one();
    }

    pub(super) fn released(&self, released: bool) {
        if released {
            self.packs.changed.notify_one();
            self.wake_gc();
        }
    }

    pub async fn gc_candidates(&self, timestamp: i64, limit: usize) -> Result<Vec<GarbageRecord>> {
        Ok(self.select_gc(timestamp, limit).await?.0)
    }

    pub(crate) async fn select_gc(
        &self,
        timestamp: i64,
        limit: usize,
    ) -> Result<(Vec<GarbageRecord>, usize)> {
        if limit == 0 {
            return Ok((Vec::new(), 0));
        }
        // Keep the same snapshot across pages: a later snapshot could include
        // newly released blocks whose readers are absent from our pin set.
        let mut tx = self.catalog.snapshot().await?;
        let page = |time: i64, id: i64, count: usize| {
            sqlx::query_as::<_, DueJob>(DUE_JOBS)
                .bind(timestamp)
                .bind(count as i64)
                .bind(time)
                .bind(id)
        };
        let mut batch = limit.min(ID_BATCH);
        let mut rows = page(i64::MIN, i64::MIN, batch).fetch_all(&mut *tx).await?;
        // The first SELECT fixes the snapshot. Wait for reads already opening
        // a snapshot to finish registering their pins before checking it.
        let pins = if rows.is_empty() {
            Vec::new()
        } else {
            self.reads.active().await
        };
        let mut skipped = 0;
        let mut candidates = Vec::new();
        'pages: while let Some(last) = rows.last() {
            let cursor = (last.next_attempt, last.job.block_id);
            let done = rows.len() < batch;
            for row in rows {
                if pins
                    .iter()
                    .any(|pin| pin.defers(row.job.block_id, &self.gc_ready))
                {
                    skipped += 1;
                } else {
                    candidates.push(row.job);
                    if candidates.len() == limit {
                        break 'pages;
                    }
                }
            }
            if done {
                break;
            }
            // Even a one-job GC must make progress past a run of busy blocks.
            batch = (limit - candidates.len()).clamp(64, ID_BATCH);
            rows = page(cursor.0, cursor.1, batch).fetch_all(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok((candidates, skipped))
    }

    pub async fn gc_success(&self, block_id: i64) -> Result<()> {
        self.gc_success_batch(&[block_id]).await
    }

    pub(crate) async fn gc_success_batch(&self, ids: &[i64]) -> Result<()> {
        for batch in ids.chunks(ID_BATCH) {
            sqlx::query(
                "DELETE FROM telegram_blocks WHERE id IN (
                     SELECT b.id FROM reclaimable_blocks b JOIN gc_queue q ON q.block_id = b.id
                     WHERE q.state = 'pending' AND b.id IN (SELECT value FROM json_each($1)))",
            )
            .bind(serde_json::to_string(batch)?)
            .execute(self.catalog.autocommit())
            .await?;
        }
        Ok(())
    }

    pub(crate) async fn gc_block(&self, ids: &[i64], reason: &str) -> Result<()> {
        sqlx::query(
            "UPDATE gc_queue SET state = 'blocked', reason = $1, last_error = NULL
             WHERE state = 'pending' AND block_id IN (SELECT value FROM json_each($2))",
        )
        .bind(reason)
        .bind(serde_json::to_string(ids)?)
        .execute(self.catalog.autocommit())
        .await?;
        Ok(())
    }

    pub(crate) async fn gc_retry(
        &self,
        ids: &[i64],
        now: i64,
        flood: Option<(i64, i64)>,
    ) -> Result<()> {
        let mut tx = self.catalog.write().await?;
        if let Some((bot, retry_at)) = flood {
            self.extend_limit(bot, retry_at);
            sqlx::query(UPSERT_LIMIT)
                .bind(bot)
                .bind(retry_at)
                .execute(&mut *tx)
                .await?;
        }
        // Each job keeps its own backoff even in a mixed batch.
        sqlx::query(
            "UPDATE gc_queue SET attempts = attempts + 1, reason = $1, last_error = NULL,
               next_attempt = coalesce($2, $3 + CASE WHEN attempts >= 7 THEN 3600 ELSE 30 << attempts END)
             WHERE state = 'pending' AND block_id IN (SELECT value FROM json_each($4))",
        )
        .bind(if flood.is_some() {
            "rate_limited"
        } else {
            "transient"
        })
        .bind(flood.map(|(_, retry_at)| retry_at))
        .bind(now)
        .bind(serde_json::to_string(ids)?)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn next_gc_retry(&self, now: i64) -> Result<Option<i64>> {
        // Ignore already due rows (e.g. a pinned download) to avoid a busy loop.
        Ok(sqlx::query_scalar(
            "SELECT min(due) FROM (
               SELECT min(next_attempt) AS due FROM gc_queue WHERE state = 'pending' AND next_attempt > $1
               UNION ALL SELECT min(retry_at) FROM gc_bot_limits WHERE retry_at > $1
             ) AS deadlines",
        ).bind(now).fetch_one(&self.catalog.pool).await?)
    }

    /// Only blocks still belonging to this failed transfer may be released.
    /// The transaction publishing a part or PUT clears staging_upload_id.
    pub(crate) async fn release_staged(&self, upload_id: &str, ids: &[i64]) -> Result<()> {
        let mut tx = self.catalog.write().await?;
        let mut released = 0;
        for batch in ids.chunks(ID_BATCH) {
            let owned = sqlx::query_scalar::<_, i64>(
                "UPDATE telegram_blocks SET staging_upload_id = NULL WHERE state = 'staged' AND id IN
                    (SELECT value FROM json_each($1)) AND staging_upload_id = $2 RETURNING id",
            ).bind(serde_json::to_string(batch)?).bind(upload_id)
            .fetch_all(&mut *tx)
            .await?;
            queue_unattached(&mut tx, &owned).await?;
            released += owned.len();
        }
        tx.commit().await?;
        self.released(released != 0);
        Ok(())
    }

    /// Only called under the exclusive startup lock. The upload may resume,
    /// but no sender can still adopt its unattached, confirmed blocks.
    pub(super) async fn recover_interrupted_parts(&self) -> Result<()> {
        loop {
            let mut tx = self.catalog.write().await?;
            let ids = sqlx::query_scalar::<_, i64>(
                "UPDATE telegram_blocks SET staging_upload_id = NULL WHERE id IN (
                     SELECT b.id FROM telegram_blocks b
                     WHERE b.staging_upload_id IS NOT NULL AND b.state = 'staged'
                       AND NOT EXISTS(SELECT 1 FROM multipart_part_blocks WHERE block_id = b.id)
                       AND NOT EXISTS(SELECT 1 FROM object_blocks WHERE block_id = b.id)
                     LIMIT $1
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
        let mut tx = self.catalog.write().await?;
        let ids = sqlx::query_scalar::<_, i64>(
            "UPDATE telegram_blocks SET staging_upload_id = NULL WHERE id IN (
             SELECT b.id FROM telegram_blocks b
             WHERE b.state = 'staged' AND b.created_at < $1
               AND NOT EXISTS(SELECT 1 FROM multipart_uploads WHERE upload_id = b.staging_upload_id)
               AND NOT EXISTS(SELECT 1 FROM multipart_part_blocks WHERE block_id = b.id)
               AND NOT EXISTS(SELECT 1 FROM object_blocks WHERE block_id = b.id)
               AND NOT EXISTS(SELECT 1 FROM gc_queue WHERE block_id = b.id)
             ORDER BY b.created_at, b.id LIMIT $2) RETURNING id",
        )
        .bind(before)
        .bind(i64::try_from(limit)?)
        .fetch_all(&mut *tx)
        .await?;
        queue_unattached(&mut tx, &ids).await?;
        tx.commit().await?;
        self.released(!ids.is_empty());
        Ok(ids.len())
    }
}

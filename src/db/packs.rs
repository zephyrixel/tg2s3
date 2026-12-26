//! Local packs use the same staging, manifest and last-reference rules as
//! ordinary documents. Only placement and the append cursor are pack-specific.
mod append;
mod dispatch;

use super::Db;
use anyhow::{Context, Result};
use uuid::Uuid;

impl Db {
    pub(crate) async fn pack_bytes(&self) -> Result<u64> {
        let bytes = sqlx::query_scalar::<_, i64>(
            "SELECT CAST(coalesce(sum(b.size),0) AS BIGINT) FROM local_packs p JOIN telegram_blocks b ON b.id=p.block_id"
        ).fetch_one(&self.catalog.pool).await?;
        Ok(u64::try_from(bytes)?)
    }

    pub(crate) async fn local_prefixes(&self) -> Result<Vec<(Uuid, u64)>> {
        sqlx::query_as::<_, (Option<String>, i64)>(
            "SELECT local_token, size FROM readable_blocks WHERE message_id IS NULL",
        )
        .fetch_all(&self.catalog.pool)
        .await?
        .into_iter()
        .map(|(token, size)| {
            Ok((
                token.context("local block without a pack file")?.parse()?,
                u64::try_from(size)?,
            ))
        })
        .collect()
    }

    /// The query fixes the placement before we wait for readers opening a
    /// snapshot. New remote reads never keep a local file alive.
    pub(crate) async fn disposable_packs(&self) -> Result<Vec<(i64, Uuid, u64)>> {
        let rows = sqlx::query_as::<_, (i64, String, i64)>(
            "SELECT p.block_id, p.token, b.size FROM local_packs p
             JOIN telegram_blocks b ON b.id=p.block_id
             WHERE p.status='retired' AND b.message_id IS NOT NULL
             UNION ALL
             SELECT p.block_id, p.token, b.size FROM gc_queue q
             JOIN local_packs p ON p.block_id=q.block_id JOIN unowned_blocks b ON b.id=p.block_id
             WHERE q.state='local' AND b.message_id IS NULL",
        )
        .fetch_all(&self.catalog.pool)
        .await?;
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let pins = self.reads.active().await;
        rows.into_iter()
            .filter(|(id, _, _)| !pins.iter().any(|pin| pin.defers_pack(*id)))
            .map(|(id, token, size)| Ok((id, token.parse()?, u64::try_from(size)?)))
            .collect()
    }

    pub(crate) async fn forget_pack(&self, id: i64) -> Result<()> {
        let mut tx = self.catalog.write().await?;
        sqlx::query("DELETE FROM local_packs WHERE block_id=$1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM telegram_blocks WHERE id=$1 AND message_id IS NULL")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        self.wake_gc();
        Ok(())
    }

    pub(crate) async fn committed_size(&self, id: i64) -> Result<u64> {
        let size = sqlx::query_scalar::<_, i64>("SELECT size FROM telegram_blocks WHERE id=$1")
            .bind(id)
            .fetch_one(&self.catalog.pool)
            .await?;
        Ok(u64::try_from(size)?)
    }

    pub(crate) async fn seal_packs(&self, through_ms: i64, busy: &[i64]) -> Result<()> {
        sqlx::query(indexed_sql!(
            self,
            "UPDATE local_packs",
            "idx_pack_deadline",
            " SET status='ready'
             WHERE status='open' AND deadline_ms<=$1
             AND block_id NOT IN (SELECT value FROM json_each($2))"
        ))
        .bind(through_ms)
        .bind(serde_json::to_string(busy)?)
        .execute(self.catalog.autocommit())
        .await?;
        Ok(())
    }

    /// Free the largest idle document first. Leave other uploads open while a
    /// sealed document is already waiting to make space.
    pub(crate) async fn relieve_pressure(&self, busy: &[i64]) -> Result<()> {
        sqlx::query(
            "UPDATE local_packs SET status='ready' WHERE block_id=(
                SELECT p.block_id FROM local_packs p JOIN telegram_blocks b ON b.id=p.block_id
                WHERE p.status='open' AND p.entries>0
                  AND p.block_id NOT IN (SELECT value FROM json_each($1))
                  AND NOT EXISTS (SELECT 1 FROM gc_queue WHERE block_id=p.block_id)
                  AND NOT EXISTS (
                      SELECT 1 FROM local_packs r WHERE r.status='ready' AND r.retry_at<=unixepoch()
                        AND NOT EXISTS (SELECT 1 FROM gc_queue WHERE block_id=r.block_id)
                  )
                ORDER BY p.lane='' DESC, b.size DESC LIMIT 1
             )",
        )
        .bind(serde_json::to_string(busy)?)
        .execute(self.catalog.autocommit())
        .await?;
        Ok(())
    }
}

//! Local packs use the same staging, manifest and last-reference rules as
//! ordinary documents. Only placement and the append cursor are pack-specific.
mod dispatch;

use super::Db;
use crate::model::{BlockLocation, BlockRef, PartRecord};
use crate::packing::{Append, Destination, now_ms};
use crate::request_error::RequestError;
use anyhow::{Context, Result, ensure};
use uuid::Uuid;

impl Db {
    pub(crate) async fn pack_bytes(&self) -> Result<u64> {
        let bytes = sqlx::query_scalar::<_, i64>(
            "SELECT coalesce(sum(b.size),0) FROM local_packs p JOIN telegram_blocks b ON b.id=p.block_id"
        ).fetch_one(&self.pool).await?;
        Ok(u64::try_from(bytes)?)
    }

    pub(crate) async fn local_prefixes(&self) -> Result<Vec<(Uuid, u64)>> {
        sqlx::query_as::<_, (Option<String>, i64)>(
            "SELECT local_token, size FROM readable_blocks WHERE message_id IS NULL",
        )
        .fetch_all(&self.pool)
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
        .fetch_all(&self.pool)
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
        let mut tx = self.pool.begin().await?;
        sqlx::query("DELETE FROM local_packs WHERE block_id=?")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM telegram_blocks WHERE id=? AND message_id IS NULL")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        self.wake_gc();
        Ok(())
    }

    pub(crate) async fn committed_size(&self, id: i64) -> Result<u64> {
        let size = sqlx::query_scalar::<_, i64>("SELECT size FROM telegram_blocks WHERE id=?")
            .bind(id)
            .fetch_one(&self.pool)
            .await?;
        Ok(u64::try_from(size)?)
    }

    pub(crate) async fn append_position(
        &self,
        dest: &Destination,
        part: &PartRecord,
        deadline: i64,
    ) -> Result<Append> {
        let row = sqlx::query_as::<_, (i64, String, i64, u32, bool)>(
            "SELECT b.id, p.token, b.size, p.entries,
                    b.storage_id=?3 AND b.backend=?4 AND p.deadline_ms>?5
                    AND NOT EXISTS (SELECT 1 FROM gc_queue WHERE block_id=b.id)
             FROM local_packs p JOIN telegram_blocks b ON b.id=p.block_id
             WHERE p.bucket=?1 AND p.lane=?2 AND p.status='open'",
        )
        .bind(&dest.bucket)
        .bind(&dest.lane)
        .bind(dest.storage_id)
        .bind(dest.backend.as_str())
        .bind(now_ms())
        .fetch_optional(&self.pool)
        .await?;
        if let Some((id, token, length, entries, available)) = row {
            let offset = u64::try_from(length)?;
            if available && offset + part.size as u64 <= dest.target {
                return Ok(Append {
                    id,
                    token: token.parse()?,
                    offset,
                    entries,
                });
            }
            sqlx::query("UPDATE local_packs SET status='ready' WHERE block_id=? AND status='open'")
                .bind(id)
                .execute(&self.pool)
                .await?;
            self.packs.changed.notify_one();
        }

        // Reserve the filename before creating it. A crash before the first
        // span is handled by ordinary staged-block recovery.
        let token = Uuid::new_v4();
        let mut tx = self.pool.begin().await?;
        let id = sqlx::query_scalar(
            "INSERT INTO telegram_blocks(storage_id,chat_id,backend,size,created_at,staging_upload_id)
             VALUES(?,?,?,0,unixepoch(),?) RETURNING id"
        ).bind(dest.storage_id).bind(dest.chat_id).bind(dest.backend.as_str())
            .bind(&part.upload_id).fetch_one(&mut *tx).await?;
        sqlx::query(
            "INSERT INTO local_packs(block_id,token,bucket,lane,entries,deadline_ms,status)
             VALUES(?,?,?,?,0,?,'open')",
        )
        .bind(id)
        .bind(token.to_string())
        .bind(&dest.bucket)
        .bind(&dest.lane)
        .bind(deadline)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Append {
            id,
            token,
            offset: 0,
            entries: 0,
        })
    }

    pub(crate) async fn attach_span(
        &self,
        append: &Append,
        dest: &Destination,
        part: &mut PartRecord,
        seal: bool,
    ) -> Result<()> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let size = append.offset as i64 + part.size;
        let status = if seal { "ready" } else { "open" };
        let result = sqlx::query(
            "UPDATE local_packs SET entries=entries+1, status=? WHERE block_id=? AND status='open'",
        )
        .bind(status)
        .bind(append.id)
        .execute(&mut *tx)
        .await?;
        ensure!(result.rows_affected() == 1, RequestError::NoSuchUpload);
        sqlx::query("UPDATE telegram_blocks SET size=? WHERE id=?")
            .bind(size)
            .bind(append.id)
            .execute(&mut *tx)
            .await?;
        part.blocks.push(BlockRef {
            id: append.id,
            ordinal: 0,
            offset: 0,
            size: part.size,
            document_size: size,
            document_offset: append.offset as i64,
            storage_id: dest.storage_id,
            backend: dest.backend,
            chat_id: dest.chat_id,
            location: BlockLocation::Local(append.token),
        });
        // The previous last owner can disappear while the append is syncing.
        // The append lock excludes local cleanup until this span takes over.
        if append.offset != 0 {
            sqlx::query("DELETE FROM gc_queue WHERE block_id=? AND state='local'")
                .bind(append.id)
                .execute(&mut *tx)
                .await?;
        }
        let released = Self::save_part_tx(&mut tx, part, None).await?;
        tx.commit().await?;
        self.released(released);
        Ok(())
    }

    pub(crate) async fn seal_packs(&self, through_ms: i64) -> Result<()> {
        sqlx::query("UPDATE local_packs SET status='ready' WHERE status='open' AND deadline_ms<=?")
            .bind(through_ms)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}

use super::super::{Db, support::parse_backend};
use crate::model::RemoteDocument;
use crate::packing::{Pack, Problem};
use anyhow::{Result, ensure};
use futures_util::{Stream, TryStreamExt};

impl Db {
    pub(crate) fn due_packs(&self, previews: Vec<i64>) -> impl Stream<Item = Result<Pack>> + '_ {
        sqlx::query_as::<_, (i64, String, i64, String, i64, bool)>(
            "SELECT p.block_id, p.token, b.storage_id, b.backend, b.size, p.status='open'
             FROM local_packs p JOIN telegram_blocks b ON b.id=p.block_id
             JOIN telegram_storage_binding s ON s.id=b.storage_id
             LEFT JOIN gc_bot_limits l ON l.bot_id=s.bot_id
             WHERE ((p.status='ready' AND p.entries>0)
                 OR (p.status='open' AND b.backend='grammers'
                     AND (b.size>?1 OR p.block_id IN (SELECT value FROM json_each(?2)))))
               AND p.retry_at<=unixepoch() AND coalesce(l.retry_at,0)<=unixepoch()
               AND NOT EXISTS(SELECT 1 FROM gc_queue q WHERE q.block_id=p.block_id)
             ORDER BY p.block_id",
        )
        .bind(crate::packing::SEGMENT as i64)
        .bind(sqlx::types::Json(previews))
        .fetch(&self.pool)
        .map_err(anyhow::Error::from)
        .and_then(|(id, token, storage_id, backend, size, open)| async move {
            Ok(Pack {
                id,
                token: token.parse()?,
                storage_id,
                backend: parse_backend(backend)?,
                size: u64::try_from(size)?,
                open,
            })
        })
    }

    // Overdue tails that survived sealing are busy. Their writers wake
    // the scheduler on release, so only arm timers for future deadlines.
    pub(crate) async fn next_pack_check(&self, since_ms: i64) -> Result<Option<i64>> {
        Ok(sqlx::query_scalar(
            "SELECT min(due) FROM (
                SELECT min(deadline_ms) AS due FROM local_packs WHERE status='open' AND deadline_ms>?2
                UNION ALL SELECT min(retry_at)*1000 FROM local_packs WHERE status IN ('open','ready') AND retry_at>?1
                UNION ALL SELECT min(retry_at)*1000 FROM gc_bot_limits WHERE retry_at>?1
             )"
        ).bind(since_ms/1000).bind(since_ms).fetch_one(&self.pool).await?)
    }

    /// Persist uncertainty before the first RPC that can create a message.
    /// Even a crash mid-send must require explicit recovery.
    pub(crate) async fn begin_pack_send(&self, id: i64, attempt: &str) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let result = sqlx::query(
            "UPDATE local_packs SET status='unknown', last_error='unconfirmed_send', attempt_id=?2 WHERE block_id=?1 AND status='ready'
             AND NOT EXISTS(SELECT 1 FROM gc_queue WHERE block_id=?1)"
        ).bind(id).bind(attempt).execute(&mut *tx).await?;
        if result.rows_affected() == 0 {
            return Ok(false);
        }
        sqlx::query(
            "INSERT INTO telegram_upload_attempts
             (attempt_id, upload_id, part_number, ordinal, backend, chat_id, size, created_at, state, storage_id)
             SELECT ?2, 'pack-' || p.token, 0, 0, b.backend, b.chat_id, b.size, unixepoch(), 'unknown', b.storage_id
             FROM local_packs p JOIN telegram_blocks b ON b.id=p.block_id WHERE p.block_id=?1"
        ).bind(id).bind(attempt).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(true)
    }

    pub(crate) async fn confirm_pack(
        &self,
        id: i64,
        attempt: &str,
        doc: &RemoteDocument,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let retired = sqlx::query(
            "UPDATE local_packs SET status='retired', attempt_id=NULL, last_error=NULL
             WHERE block_id=? AND status='unknown' AND attempt_id=?",
        )
        .bind(id)
        .bind(attempt)
        .execute(&mut *tx)
        .await?;
        ensure!(
            retired.rows_affected() == 1,
            "pack acknowledgment mismatched its attempt"
        );
        sqlx::query(
            "UPDATE telegram_blocks SET message_id=?, message_date=?, document_id=?, file_id=?, file_unique_id=? WHERE id=?"
        ).bind(doc.message_id).bind(doc.message_date).bind(doc.document_id)
            .bind(&doc.file_id).bind(&doc.file_unique_id).bind(id).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM telegram_upload_attempts WHERE attempt_id=?")
            .bind(attempt)
            .execute(&mut *tx)
            .await?;
        // The final reference may have gone away during the network call.
        sqlx::query("UPDATE gc_queue SET state='pending' WHERE block_id=? AND state='local'")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn pack_problem(
        &self,
        id: i64,
        problem: Problem,
        rpc: Option<&str>,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        if !matches!(problem, Problem::Unknown) {
            sqlx::query(
                "DELETE FROM telegram_upload_attempts WHERE attempt_id=(
                             SELECT attempt_id FROM local_packs WHERE block_id=?)",
            )
            .bind(id)
            .execute(&mut *tx)
            .await?;
        }
        let (state, reason) = match problem {
            Problem::Unknown => ("unknown", "unconfirmed_send"),
            Problem::Refused => ("failed", "request_rejected"),
            Problem::Limited => ("ready", "rate_limited"),
            Problem::Repair => ("ready", "missing_segment"),
            Problem::Expired => ("ready", "session_expired"),
            Problem::Temporary => ("ready", "temporary_upload"),
        };
        sqlx::query(
            "UPDATE local_packs SET
                status=CASE WHEN ?2='ready' AND status='open' THEN 'open'
                            WHEN ?3='session_expired' AND attempts>=3 THEN 'failed' ELSE ?2 END,
                attempt_id=CASE WHEN ?2='unknown' THEN attempt_id END,
                attempts=attempts+(?3 NOT IN ('missing_segment','rate_limited')),
                last_error=?3 || coalesce('/' || ?4, ''),
                retry_at=unixepoch()+CASE ?3 WHEN 'missing_segment' THEN 0 WHEN 'rate_limited' THEN 1
                                            ELSE min(300, 1 << min(attempts,9)) END
             WHERE block_id=?1 AND status IN ('open','ready','unknown')"
        ).bind(id).bind(state).bind(reason).bind(rpc).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }
}

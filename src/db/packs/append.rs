use super::Db;
use crate::config::PackingConfig;
use crate::db::UploadTarget;
use crate::model::{BlockLocation, BlockRef, PartRecord};
use crate::packing::{Append, Destination, now_ms};
use crate::request_error::RequestError;
use anyhow::{Result, ensure};
use uuid::Uuid;

impl Db {
    /// Only split a part to fill its own upload's tail. A new object can
    /// borrow idle space if its first write fits without an extra read.
    pub(crate) async fn plan_append(
        &self,
        dest: &Destination,
        busy: &[i64],
    ) -> Result<Vec<Append>> {
        let mut plan = Vec::with_capacity(2);
        let mut remaining = dest.size;
        loop {
            let row = sqlx::query_as::<_, (i64, String, i64, i32, i32)>(
                "SELECT p.block_id, p.token, b.size, CAST(p.lane<>'' AS INTEGER),
                        CAST(b.size < $3 AND (p.lane <> '' OR b.size <= $4)
                        AND p.deadline_ms > $5 AND b.storage_id=$6 AND b.backend=$7
                        AND NOT EXISTS (SELECT 1 FROM gc_queue WHERE block_id=p.block_id) AS INTEGER) AS fits
                 FROM local_packs p JOIN telegram_blocks b ON b.id=p.block_id
                 WHERE p.bucket_id=(SELECT bucket_id FROM multipart_uploads WHERE upload_id=$1) AND p.lane IN ('',$2) AND p.status='open'
                   AND p.block_id NOT IN (SELECT value FROM json_each($8))
                 ORDER BY p.lane<>'' DESC, fits DESC, b.size DESC, p.block_id LIMIT 1",
            )
            .bind(&dest.upload)
            .bind(dest.lane())
            .bind(dest.target as i64)
            .bind((dest.target - dest.size) as i64)
            .bind(now_ms())
            .bind(dest.storage_id)
            .bind(dest.backend.as_str())
            .bind(serde_json::to_string(busy)?)
            .fetch_optional(&self.catalog.pool)
            .await?;
            let Some((id, token, length, owned, fits)) = row else {
                break;
            };
            if fits != 0 {
                let offset = u64::try_from(length)?;
                let size = remaining.min(dest.target - offset);
                plan.push(Append {
                    id,
                    token: token.parse()?,
                    offset,
                    size,
                });
                remaining -= size;
                break;
            }
            sqlx::query(
                "UPDATE local_packs SET status='ready' WHERE block_id=$1 AND status='open'",
            )
            .bind(id)
            .execute(self.catalog.autocommit())
            .await?;
            self.packs.changed.notify_one();
            if owned == 0 {
                break;
            }
        }

        if remaining > 0 {
            plan.push(self.stage_pack(dest, remaining).await?);
        }
        Ok(plan)
    }

    // A new document is reserved in memory until publication. The old tail
    // keeps its lane until that same transaction fills and seals it.
    async fn stage_pack(&self, dest: &Destination, size: u64) -> Result<Append> {
        let token = Uuid::new_v4();
        let mut tx = self.catalog.write().await?;
        let id = sqlx::query_scalar(
            "INSERT INTO telegram_blocks(storage_id,chat_id,backend,size,created_at,staging_upload_id)
             VALUES($1,$2,$3,0,unixepoch(),$4) RETURNING id"
        ).bind(dest.storage_id).bind(dest.chat_id).bind(dest.backend.as_str())
            .bind(&dest.upload).fetch_one(&mut *tx).await?;
        let pack = sqlx::query(
            "INSERT INTO local_packs(block_id,token,bucket_id,lane,entries,deadline_ms,status)
             SELECT $1,$2,bucket_id,'',0,0,'open' FROM multipart_uploads WHERE upload_id=$3",
        )
        .bind(id)
        .bind(token.to_string())
        .bind(&dest.upload)
        .execute(&mut *tx)
        .await?;
        ensure!(pack.rows_affected() == 1, RequestError::NoSuchUpload);
        tx.commit().await?;
        Ok(Append {
            id,
            token,
            offset: 0,
            size,
        })
    }

    pub(crate) async fn attach_spans<T: UploadTarget>(
        &self,
        plan: &[Append],
        dest: &Destination,
        mut part: PartRecord,
        config: &PackingConfig,
        target: T,
    ) -> Result<T::Output> {
        let mut tx = self.catalog.write().await?;
        let now = now_ms();
        let idle = now + config.idle_secs as i64 * 1000;
        let expires = now + config.max_age_secs as i64 * 1000;
        let mut offset = dest.offset;
        for append in plan {
            let size = (append.offset + append.size) as i64;
            let result = sqlx::query(
                "UPDATE local_packs SET entries=entries+1, lane=$2,
                        expires_ms=coalesce(expires_ms,$3),
                        deadline_ms=CASE WHEN $4 < coalesce(expires_ms,$3) THEN $4 ELSE coalesce(expires_ms,$3) END,
                        status=CASE WHEN $5 OR expires_ms<=$6 THEN 'ready' ELSE 'open' END
                 WHERE block_id=$1 AND status='open'",
            )
            .bind(append.id)
            .bind(dest.lane())
            .bind(expires)
            .bind(idle)
            .bind(size == dest.target as i64)
            .bind(now)
            .execute(&mut *tx)
            .await?;
            ensure!(result.rows_affected() == 1, RequestError::SlowDown(None));
            sqlx::query("UPDATE telegram_blocks SET size=$1 WHERE id=$2")
                .bind(size)
                .bind(append.id)
                .execute(&mut *tx)
                .await?;
            part.blocks.push(BlockRef {
                id: append.id,
                ordinal: part.blocks.len() as i64,
                offset,
                size: append.size as i64,
                document_size: size,
                document_offset: append.offset as i64,
                storage_id: dest.storage_id,
                backend: dest.backend,
                chat_id: dest.chat_id,
                location: BlockLocation::Local(append.token),
            });
            // The previous last owner can disappear while the append is syncing.
            // The reservation excludes local cleanup until this span takes over.
            if append.offset != 0 {
                sqlx::query("DELETE FROM gc_queue WHERE block_id=$1 AND state='local'")
                    .bind(append.id)
                    .execute(&mut *tx)
                    .await?;
            }
            offset += append.size as i64;
        }
        self.finish_upload(target, part, tx).await
    }
}

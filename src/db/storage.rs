use super::Db;
use crate::model::TelegramBackend;
use anyhow::{Result, ensure};
use std::collections::HashMap;

#[derive(Default)]
pub(crate) struct StoreUsage {
    pub id: i64,
    pub has_attempts: bool,
    pub has_uploads: bool,
    pub reads: Vec<TelegramBackend>,
    pub cleanup: Vec<TelegramBackend>,
}

impl Db {
    /// A store must remain bound even if all that survives is an unknown send.
    /// A protocol used only by queued blocks need not block reads on startup.
    pub(crate) async fn required_stores(&self) -> Result<HashMap<String, StoreUsage>> {
        let rows = sqlx::query_as::<_, (i64, String, String, i32, i32, i32, i32)>(
            "WITH protocols(backend) AS (VALUES ('bot_api'), ('grammers')),
             active AS (SELECT DISTINCT target_storage_id FROM multipart_uploads
                        WHERE target_storage_id IS NOT NULL
                          AND (expires_at IS NULL OR expires_at > unixepoch()))
             SELECT s.id, s.name, p.backend,
               CAST(a.target_storage_id IS NOT NULL AS INTEGER),
               CAST(EXISTS(SELECT 1 FROM telegram_upload_attempts WHERE storage_id = s.id) AS INTEGER),
               CAST(EXISTS(SELECT 1 FROM telegram_blocks b
                      WHERE b.storage_id = s.id AND b.backend = p.backend
                        AND NOT EXISTS(SELECT 1 FROM gc_queue q JOIN reclaimable_blocks r
                                       ON r.id = q.block_id WHERE q.block_id = b.id)) AS INTEGER),
               CAST(EXISTS(SELECT 1 FROM telegram_blocks b
                      WHERE b.storage_id = s.id AND b.backend = p.backend) AS INTEGER)
             FROM (SELECT id, name FROM telegram_storage_binding UNION SELECT 0, '') s
             CROSS JOIN protocols p
             LEFT JOIN active a ON a.target_storage_id=s.id
             WHERE a.target_storage_id IS NOT NULL
                OR EXISTS(SELECT 1 FROM telegram_blocks WHERE storage_id = s.id)
                OR EXISTS(SELECT 1 FROM telegram_upload_attempts WHERE storage_id = s.id)",
        )
        .fetch_all(&self.catalog.pool)
        .await?;
        let mut stores = HashMap::<String, StoreUsage>::new();
        for (id, name, protocol, has_uploads, has_attempts, reads, stored) in rows {
            let usage = stores.entry(name).or_insert_with(|| StoreUsage {
                id,
                has_attempts: has_attempts != 0,
                has_uploads: has_uploads != 0,
                ..StoreUsage::default()
            });
            let backend = super::support::parse_backend(protocol)?;
            if reads != 0 {
                usage.reads.push(backend);
            }
            if stored != 0 {
                usage.cleanup.push(backend);
            }
        }
        Ok(stores)
    }

    /// Validate all verified identities before committing any new bindings.
    pub(crate) async fn bind_stores(&self, stores: &[(&str, i64, i64)]) -> Result<Vec<i64>> {
        let mut tx = self.catalog.write().await?;
        let mut ids = Vec::with_capacity(stores.len());
        for &(name, bot_id, chat_id) in stores {
            if let Some((id, bot, chat)) = sqlx::query_as::<_, (i64, i64, i64)>(
                "SELECT id, bot_id, chat_id FROM telegram_storage_binding WHERE name = $1",
            )
            .bind(name)
            .fetch_optional(&mut *tx)
            .await?
            {
                ensure!(
                    (bot, chat) == (bot_id, chat_id),
                    "verified Telegram bot or chat does not match the catalog storage binding for {name:?}"
                );
                ids.push(id);
                continue;
            }
            if name.is_empty() {
                let unbound: i32 = sqlx::query_scalar(
                    "SELECT CAST(EXISTS(SELECT 1 FROM telegram_blocks WHERE storage_id = 0)
                         OR EXISTS(SELECT 1 FROM telegram_upload_attempts WHERE storage_id = 0) AS INTEGER)",
                )
                .fetch_one(&mut *tx)
                .await?;
                ensure!(
                    unbound == 0,
                    "catalog contains Telegram data without a storage binding"
                );
            }
            let id = sqlx::query_scalar(
                "INSERT INTO telegram_storage_binding(id, name, bot_id, chat_id)
                    VALUES(coalesce($1, (SELECT coalesce(max(id), 0) + 1 FROM telegram_storage_binding)), $2, $3, $4) RETURNING id",
            )
            .bind(name.is_empty().then_some(0_i64))
            .bind(name)
            .bind(bot_id)
            .bind(chat_id)
            .fetch_one(&mut *tx)
            .await?;
            ids.push(id);
        }
        tx.commit().await?;
        Ok(ids)
    }
}

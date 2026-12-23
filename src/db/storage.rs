use super::Db;
use crate::model::TelegramBackend;
use anyhow::{Result, ensure};
use std::collections::HashMap;

#[derive(Default)]
pub(crate) struct StoreUsage {
    pub id: i64,
    pub has_attempts: bool,
    pub reads: Vec<TelegramBackend>,
    pub cleanup: Vec<TelegramBackend>,
}

impl Db {
    /// A store must remain bound even if all that survives is an unknown send.
    /// A protocol used only by queued blocks need not block reads on startup.
    pub(crate) async fn required_stores(&self) -> Result<HashMap<String, StoreUsage>> {
        let rows = sqlx::query_as::<_, (i64, String, String, bool, bool, bool)>(
            "WITH protocols(backend) AS (VALUES ('bot_api'), ('grammers'))
             SELECT s.id, s.name, p.backend,
               EXISTS(SELECT 1 FROM telegram_upload_attempts WHERE storage_id = s.id),
               EXISTS(SELECT 1 FROM telegram_blocks b
                      WHERE b.storage_id = s.id AND b.backend = p.backend
                        AND NOT EXISTS(SELECT 1 FROM gc_queue q JOIN reclaimable_blocks r
                                       ON r.id = q.block_id WHERE q.block_id = b.id)),
               EXISTS(SELECT 1 FROM telegram_blocks b
                      WHERE b.storage_id = s.id AND b.backend = p.backend)
             FROM (SELECT id, name FROM telegram_storage_binding UNION SELECT 0, '') s
             CROSS JOIN protocols p
             WHERE EXISTS(SELECT 1 FROM telegram_blocks WHERE storage_id = s.id)
                OR EXISTS(SELECT 1 FROM telegram_upload_attempts WHERE storage_id = s.id)",
        )
        .fetch_all(&self.pool)
        .await?;
        let mut stores = HashMap::<String, StoreUsage>::new();
        for (id, name, protocol, has_attempts, reads, stored) in rows {
            let usage = stores.entry(name).or_insert_with(|| StoreUsage {
                id,
                has_attempts,
                ..StoreUsage::default()
            });
            let backend = super::support::parse_backend(protocol)?;
            if reads {
                usage.reads.push(backend);
            }
            if stored {
                usage.cleanup.push(backend);
            }
        }
        Ok(stores)
    }

    /// Validate all verified identities before committing any new bindings.
    pub(crate) async fn bind_stores(
        &self,
        stores: &[(&str, i64, i64)],
        adopt_legacy: bool,
    ) -> Result<Vec<i64>> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let mut ids = Vec::with_capacity(stores.len());
        for &(name, bot_id, chat_id) in stores {
            if let Some((id, bot, chat)) = sqlx::query_as::<_, (i64, i64, i64)>(
                "SELECT id, bot_id, chat_id FROM telegram_storage_binding WHERE name = ?1",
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
                let previous: Vec<i64> = sqlx::query_scalar(
                    "SELECT chat_id FROM telegram_blocks WHERE storage_id = 0
                     UNION SELECT chat_id FROM telegram_upload_attempts WHERE storage_id = 0",
                )
                .fetch_all(&mut *tx)
                .await?;
                ensure!(
                    previous.iter().all(|id| *id == chat_id),
                    "legacy catalog contains blocks or upload attempts from another Telegram chat"
                );
                ensure!(
                    previous.is_empty() || adopt_legacy,
                    "legacy catalog has no bot binding, verify the original bot and chat, then use --adopt-legacy-storage once"
                );
            }
            let id = sqlx::query_scalar(
                "INSERT INTO telegram_storage_binding(id, name, bot_id, chat_id)
                    VALUES(?1, ?2, ?3, ?4) RETURNING id",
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

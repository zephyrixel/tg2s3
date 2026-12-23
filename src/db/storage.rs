use super::Db;
use anyhow::{Result, ensure};

impl Db {
    /// Resolve storage requirements before connecting clients. An old block
    /// must never be served or collected via a fallback bot.
    pub(crate) async fn required_stores(&self) -> Result<Vec<(String, bool)>> {
        Ok(sqlx::query_as(
            "SELECT s.name, EXISTS(
                SELECT 1 FROM telegram_blocks WHERE storage_id = s.id AND backend = 'grammers'
             ) FROM (
                 SELECT id, name FROM telegram_storage_binding UNION SELECT 0, ''
             ) s
             WHERE EXISTS(SELECT 1 FROM telegram_blocks WHERE storage_id = s.id)
                OR EXISTS(SELECT 1 FROM telegram_upload_attempts WHERE storage_id = s.id)",
        )
        .fetch_all(&self.pool)
        .await?)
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

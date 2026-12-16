use super::Db;
use super::support::now;
use crate::model::{BlockRef, TelegramBackend};
use crate::request_error::RequestError;
use anyhow::{Result, anyhow, bail};
use sqlx::SqliteConnection;
use uuid::Uuid;

pub(crate) struct BlockAttempt<'a> {
    pub upload_id: &'a str,
    pub part_number: i32,
    pub ordinal: i64,
    pub backend: TelegramBackend,
    pub chat_id: i64,
    pub size: i64,
}

impl Db {
    pub(crate) async fn begin_block_attempt(&self, block: BlockAttempt<'_>) -> Result<String> {
        let id = Uuid::new_v4().simple().to_string();
        let result = sqlx::query(
            "INSERT INTO telegram_upload_attempts
             (attempt_id, upload_id, part_number, ordinal, backend, chat_id, size, created_at, state)
             SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'sending'
             WHERE EXISTS(SELECT 1 FROM multipart_uploads WHERE upload_id = ?2)",
        )
        .bind(&id)
        .bind(block.upload_id)
        .bind(block.part_number)
        .bind(block.ordinal)
        .bind(block.backend.as_str())
        .bind(block.chat_id)
        .bind(block.size)
        .bind(now())
        .execute(&self.pool)
        .await?;
        if result.rows_affected() != 1 {
            bail!(RequestError::NoSuchUpload);
        }
        Ok(id)
    }

    pub(crate) async fn confirm_block_attempt(&self, id: &str, block: &BlockRef) -> Result<i64> {
        let mut tx = self.pool.begin().await?;
        // Adoption and removal of the uncertainty record commit together.
        let owner = sqlx::query_scalar::<_, String>(
            "DELETE FROM telegram_upload_attempts WHERE attempt_id = ?1
              AND state = 'sending' AND backend = ?2 AND chat_id = ?3 AND size = ?4
             RETURNING upload_id",
        )
        .bind(id)
        .bind(block.backend.as_str())
        .bind(block.chat_id)
        .bind(block.size)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| {
            anyhow!("Telegram block acknowledgment does not match its upload attempt")
        })?;
        let block_id = insert_staged_block(&mut tx, block, Some(&owner)).await?;
        tx.commit().await?;
        Ok(block_id)
    }

    pub(crate) async fn finish_failed_block_attempt(
        &self,
        id: &str,
        remote_absent: bool,
    ) -> Result<()> {
        if remote_absent {
            sqlx::query("DELETE FROM telegram_upload_attempts WHERE attempt_id = ?1")
                .bind(id)
                .execute(&self.pool)
                .await?;
        } else {
            sqlx::query(
                "UPDATE telegram_upload_attempts SET state = 'unknown' WHERE attempt_id = ?1",
            )
            .bind(id)
            .execute(&self.pool)
            .await?;
        }
        Ok(())
    }

    pub async fn unknown_upload_attempts(&self) -> Result<i64> {
        Ok(sqlx::query_scalar(
            "SELECT count(*) FROM telegram_upload_attempts WHERE state = 'unknown'",
        )
        .fetch_one(&self.pool)
        .await?)
    }

    pub async fn add_staged_block(&self, block: &BlockRef) -> Result<i64> {
        let mut connection = self.pool.acquire().await?;
        insert_staged_block(&mut connection, block, None).await
    }
}

async fn insert_staged_block(
    connection: &mut SqliteConnection,
    block: &BlockRef,
    owner: Option<&str>,
) -> Result<i64> {
    Ok(sqlx::query_scalar(
        "INSERT INTO telegram_blocks
         (chat_id, message_id, backend, document_id, file_id, file_unique_id, size, message_date,
          ref_count, state, created_at, staging_upload_id)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1, 'staged', ?9, ?10) RETURNING id",
    )
    .bind(block.chat_id)
    .bind(block.message_id)
    .bind(block.backend.as_str())
    .bind(block.document_id)
    .bind(&block.file_id)
    .bind(&block.file_unique_id)
    .bind(block.size)
    .bind(block.message_date)
    .bind(now())
    .bind(owner)
    .fetch_one(connection)
    .await?)
}

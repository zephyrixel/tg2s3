use super::Db;
use super::support::{now, queue_unattached};
use crate::model::{BlockRef, TelegramBackend};
use crate::request_error::RequestError;
use anyhow::{Result, anyhow, bail};
use sqlx::AnyConnection;

pub(crate) struct BlockAttempt<'a> {
    pub upload_id: &'a str,
    pub part_number: i32,
    pub ordinal: i64,
    pub backend: TelegramBackend,
    pub storage_id: i64,
    pub chat_id: i64,
    pub size: i64,
}

impl Db {
    pub(crate) async fn begin_block_attempt(
        &self,
        id: &str,
        block: BlockAttempt<'_>,
    ) -> Result<()> {
        // Persist uncertainty before the final send. An aborted future may
        // never run cleanup, including when cancellation races this INSERT.
        let result = sqlx::query(
            "INSERT INTO telegram_upload_attempts
             (attempt_id, upload_id, part_number, ordinal, backend, chat_id, size, created_at, state, storage_id)
             SELECT $1, $2, $3, $4, $5, $6, $7, $8, 'unknown', $9
             WHERE EXISTS(SELECT 1 FROM multipart_uploads WHERE upload_id = $2)",
        )
        .bind(id)
        .bind(block.upload_id)
        .bind(block.part_number)
        .bind(block.ordinal)
        .bind(block.backend.as_str())
        .bind(block.chat_id)
        .bind(block.size)
        .bind(now())
        .bind(block.storage_id)
        .execute(self.catalog.autocommit())
        .await?;
        if result.rows_affected() != 1 {
            bail!(RequestError::NoSuchUpload);
        }
        Ok(())
    }

    pub(crate) async fn discard_rejected_attempt(&self, id: &str) -> Result<()> {
        sqlx::query("DELETE FROM telegram_upload_attempts WHERE attempt_id=$1")
            .bind(id)
            .execute(self.catalog.autocommit())
            .await?;
        Ok(())
    }

    pub(crate) async fn confirm_block_attempt(&self, id: &str, block: &BlockRef) -> Result<i64> {
        let mut tx = self.catalog.write().await?;
        // Adoption and removal of the uncertainty record commit together.
        let owner = sqlx::query_scalar::<_, String>(
            "DELETE FROM telegram_upload_attempts WHERE attempt_id = $1
              AND backend = $2 AND chat_id = $3 AND size = $4 AND storage_id = $5
             RETURNING upload_id",
        )
        .bind(id)
        .bind(block.backend.as_str())
        .bind(block.chat_id)
        .bind(block.size)
        .bind(block.storage_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| {
            anyhow!("Telegram block acknowledgment does not match its upload attempt")
        })?;
        // An explicit Abort or Complete may have won while Telegram was sending.
        let live: i32 = sqlx::query_scalar(
            "SELECT CAST(EXISTS(SELECT 1 FROM multipart_uploads WHERE upload_id = $1) AS INTEGER)",
        )
        .bind(&owner)
        .fetch_one(&mut *tx)
        .await?;
        let block_id = insert_staged_block(&mut tx, block, (live != 0).then_some(&owner)).await?;
        if live == 0 {
            queue_unattached(&mut tx, &[block_id]).await?;
            tx.commit().await?;
            self.wake_gc();
            bail!(RequestError::NoSuchUpload);
        }
        tx.commit().await?;
        Ok(block_id)
    }

    /// A confirmed send with no usable document can only be a GC target.
    /// Keep its message locator and never publish a read span for it.
    pub(crate) async fn reject_block_attempt(
        &self,
        id: &str,
        message_id: i64,
        date: i64,
    ) -> Result<()> {
        let mut tx = self.catalog.write().await?;
        let Some(block_id) = sqlx::query_scalar(
            "INSERT INTO telegram_blocks
             (storage_id, chat_id, backend, message_id, message_date, file_id, size, created_at)
             SELECT storage_id, chat_id, backend, $2, $3, '', size, unixepoch()
             FROM telegram_upload_attempts WHERE attempt_id = $1 RETURNING id",
        )
        .bind(id)
        .bind(message_id)
        .bind(date)
        .fetch_optional(&mut *tx)
        .await?
        else {
            // An abort that won the race already queued the confirmed send.
            return Ok(());
        };
        queue_unattached(&mut tx, &[block_id]).await?;
        sqlx::query(
            "UPDATE local_packs SET status='failed', last_error='invalid_document',
             attempts=attempts+1, attempt_id=NULL WHERE attempt_id=$1",
        )
        .bind(id)
        .execute(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM telegram_upload_attempts WHERE attempt_id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        self.wake_gc();
        Ok(())
    }

    pub async fn unknown_upload_attempts(&self) -> Result<i64> {
        Ok(sqlx::query_scalar(
            "SELECT count(*) FROM telegram_upload_attempts WHERE state = 'unknown'",
        )
        .fetch_one(&self.catalog.pool)
        .await?)
    }

    pub async fn add_staged_block(&self, block: &BlockRef) -> Result<i64> {
        let mut connection = self.catalog.autocommit().acquire().await?;
        insert_staged_block(&mut connection, block, None).await
    }
}

async fn insert_staged_block(
    connection: &mut AnyConnection,
    block: &BlockRef,
    owner: Option<&str>,
) -> Result<i64> {
    let document = block.remote()?;
    Ok(sqlx::query_scalar(
        "INSERT INTO telegram_blocks
         (chat_id, message_id, backend, document_id, file_id, file_unique_id, size, message_date,
          state, created_at, staging_upload_id, storage_id)
         VALUES($1, $2, $3, $4, $5, $6, $7, $8, 'staged', $9, $10, $11) RETURNING id",
    )
    .bind(block.chat_id)
    .bind(document.message_id)
    .bind(block.backend.as_str())
    .bind(document.document_id)
    .bind(&document.file_id)
    .bind(document.stored_unique_id())
    .bind(block.size)
    .bind(document.message_date)
    .bind(now())
    .bind(owner)
    .bind(block.storage_id)
    .fetch_one(connection)
    .await?)
}

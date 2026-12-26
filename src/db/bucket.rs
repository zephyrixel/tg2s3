use crate::model::{BucketRecord, CorsConfiguration};
use crate::request_error::RequestError;
use anyhow::{Context, Result, bail};
use sqlx::{Any, Row, Transaction};

use super::Db;
use super::support::now;

// PostgreSQL can race a single-statement upload reservation against the
// bucket deletion transaction. The foreign key makes exactly one side win.
pub(super) fn bucket_conflict(error: sqlx::Error, conflict: RequestError) -> anyhow::Error {
    if error
        .as_database_error()
        .is_some_and(|e| e.is_foreign_key_violation())
    {
        conflict.into()
    } else {
        error.into()
    }
}

impl Db {
    pub async fn create_bucket(&self, name: &str) -> Result<bool> {
        let result = sqlx::query(
            "INSERT INTO buckets(name, created_at) VALUES($1, $2) ON CONFLICT(name) DO NOTHING",
        )
        .bind(name)
        .bind(now())
        .execute(&self.catalog.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn bucket_exists(&self, name: &str) -> Result<bool> {
        let exists = sqlx::query_scalar::<_, i64>(
            "SELECT CAST(EXISTS(SELECT 1 FROM buckets WHERE name = $1) AS INTEGER)",
        )
        .bind(name)
        .fetch_one(&self.catalog.pool)
        .await?;
        Ok(exists != 0)
    }

    /// Check membership after taking the writer lock so a concurrent bucket
    /// deletion cannot leave an object or configuration behind.
    pub(super) async fn begin_bucket_write(&self, bucket: &str) -> Result<Transaction<'_, Any>> {
        let mut tx = self.catalog.write().await?;
        let exists: i32 = sqlx::query_scalar(
            "SELECT CAST(EXISTS(SELECT 1 FROM buckets WHERE name = $1) AS INTEGER)",
        )
        .bind(bucket)
        .fetch_one(&mut *tx)
        .await?;
        if exists == 0 {
            bail!(RequestError::NoSuchBucket);
        }
        Ok(tx)
    }

    pub async fn list_buckets(&self, scope: Option<&str>) -> Result<Vec<BucketRecord>> {
        let query = match scope {
            Some(name) => {
                sqlx::query_as("SELECT name, created_at FROM buckets WHERE name = $1").bind(name)
            }
            None => sqlx::query_as("SELECT name, created_at FROM buckets ORDER BY name"),
        };
        Ok(query.fetch_all(&self.catalog.pool).await?)
    }

    pub async fn delete_bucket(&self, name: &str) -> Result<()> {
        let mut tx = self.begin_bucket_write(name).await?;
        let occupied = sqlx::query_scalar::<_, i64>(
            "SELECT CAST(EXISTS(SELECT 1 FROM objects WHERE bucket = $1)
             OR EXISTS(SELECT 1 FROM multipart_uploads WHERE bucket = $1) AS INTEGER)",
        )
        .bind(name)
        .fetch_one(&mut *tx)
        .await?;
        if occupied != 0 {
            bail!(RequestError::BucketNotEmpty);
        }
        sqlx::query("DELETE FROM bucket_cors WHERE bucket = $1")
            .bind(name)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM buckets WHERE name = $1")
            .bind(name)
            .execute(&mut *tx)
            .await
            .map_err(|err| bucket_conflict(err, RequestError::BucketNotEmpty))?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn get_bucket_cors(&self, bucket: &str) -> Result<Option<CorsConfiguration>> {
        let row = sqlx::query("SELECT configuration_json FROM bucket_cors WHERE bucket = $1")
            .bind(bucket)
            .fetch_optional(&self.catalog.pool)
            .await?;
        row.map(|row| {
            serde_json::from_str(&row.get::<String, _>("configuration_json"))
                .context("decode stored bucket CORS configuration")
        })
        .transpose()
    }

    pub async fn set_bucket_cors(
        &self,
        bucket: &str,
        configuration: Option<&CorsConfiguration>,
    ) -> Result<()> {
        let mut tx = self.begin_bucket_write(bucket).await?;
        if let Some(cors) = configuration {
            sqlx::query(
                "INSERT INTO bucket_cors(bucket, configuration_json, created_at, updated_at)
                 VALUES($1, $2, $3, $3)
                 ON CONFLICT(bucket) DO UPDATE SET
                   configuration_json = excluded.configuration_json,
                   updated_at = excluded.updated_at",
            )
            .bind(bucket)
            .bind(serde_json::to_string(cors)?)
            .bind(now())
            .execute(&mut *tx)
            .await?;
        } else {
            sqlx::query("DELETE FROM bucket_cors WHERE bucket = $1")
                .bind(bucket)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }
}

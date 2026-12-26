use crate::model::{BucketRecord, CorsConfiguration, PublicAccessBlock, Versioning, key_successor};
use crate::request_error::RequestError;
use anyhow::{Context, Result, ensure};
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

#[derive(Clone, Copy)]
pub(super) struct Bucket {
    pub id: i64,
    pub versioning: Versioning,
    pub last_order: i64,
}

impl Bucket {
    pub async fn load(tx: &mut Transaction<'_, Any>, name: &str) -> Result<Self> {
        let (id, status, last_order) = sqlx::query_as::<_, (i64, Option<String>, i64)>(
            "SELECT id, versioning, last_order FROM buckets WHERE name=$1",
        )
        .bind(name)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(RequestError::NoSuchBucket)?;
        Ok(Self {
            id,
            last_order,
            versioning: Versioning::from_status(status.as_deref())?,
        })
    }

    /// Ascending (key, sort_order) scans return newer versions first.
    pub async fn reserve_orders(self, tx: &mut Transaction<'_, Any>, count: usize) -> Result<i64> {
        Ok(sqlx::query_scalar(
            "UPDATE buckets SET last_order=last_order-$2 WHERE id=$1 RETURNING last_order",
        )
        .bind(self.id)
        .bind(count as i64)
        .fetch_one(&mut **tx)
        .await?)
    }
}

impl Db {
    pub(crate) async fn versioning(&self, name: &str) -> Result<Versioning> {
        let status =
            sqlx::query_scalar::<_, Option<String>>("SELECT versioning FROM buckets WHERE name=$1")
                .bind(name)
                .fetch_optional(&self.catalog.pool)
                .await?
                .ok_or(RequestError::NoSuchBucket)?;
        Versioning::from_status(status.as_deref())
    }

    pub(crate) async fn set_versioning(&self, name: &str, state: Versioning) -> Result<()> {
        let status = state.status().ok_or(RequestError::MalformedXML)?;
        let mut tx = self.catalog.write().await?;
        let result = sqlx::query("UPDATE buckets SET versioning=$1 WHERE name=$2")
            .bind(status)
            .bind(name)
            .execute(&mut *tx)
            .await?;
        ensure!(result.rows_affected() == 1, RequestError::NoSuchBucket);
        tx.commit().await?;
        Ok(())
    }

    pub async fn create_bucket(&self, name: &str) -> Result<bool> {
        let result = sqlx::query(
            "INSERT INTO buckets(name, created_at) VALUES($1, $2) ON CONFLICT(name) DO NOTHING",
        )
        .bind(name)
        .bind(now())
        .execute(self.catalog.autocommit())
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

    pub(crate) async fn list_buckets(
        &self,
        scope: Option<&str>,
        anonymous: bool,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> Result<Vec<BucketRecord>> {
        if let Some(name) = scope {
            if !name.starts_with(prefix) || name <= after {
                return Ok(Vec::new());
            }
            return Ok(
                sqlx::query_as("SELECT name, created_at FROM buckets WHERE name=$1")
                    .bind(name)
                    .fetch_all(&self.catalog.pool)
                    .await?,
            );
        }
        let (comparison, lower) = if after < prefix {
            (">=", prefix)
        } else {
            (">", after)
        };
        let upper = key_successor(prefix);
        let end = if upper.is_some() {
            " AND name < $3"
        } else {
            ""
        };
        let filter = if anonymous {
            " AND NOT EXISTS (SELECT 1 FROM bucket_public_access p
                              WHERE p.bucket_id=buckets.id AND p.restrict_public_buckets=1)"
        } else {
            ""
        };
        let sql = format!(
            "SELECT name, created_at FROM buckets WHERE name {comparison} $1{end}{filter} ORDER BY name LIMIT $2"
        );
        let mut query = sqlx::query_as(&sql).bind(lower).bind(limit as i64);
        if let Some(upper) = upper {
            query = query.bind(upper);
        }
        Ok(query.fetch_all(&self.catalog.pool).await?)
    }

    pub async fn delete_bucket(&self, name: &str) -> Result<()> {
        self.delete_bucket_as(name, true).await
    }

    pub(crate) async fn delete_bucket_as(&self, name: &str, admin: bool) -> Result<()> {
        let mut tx = self.catalog.write().await?;
        let bucket = Bucket::load(&mut tx, name).await?;
        // A scoped key must not reset admin-only controls by recreating the bucket.
        if !admin {
            ensure!(
                bucket.versioning == Versioning::Unversioned,
                RequestError::AccessDenied
            );
            let block = sqlx::query("SELECT 1 FROM bucket_public_access WHERE bucket_id=$1")
                .bind(bucket.id)
                .fetch_optional(&mut *tx)
                .await?;
            ensure!(block.is_none(), RequestError::AccessDenied);
        }
        // Live versions and uploads restrict deletion. CORS and receipts
        // cascade, while old local packs lose their append destination.
        sqlx::query("DELETE FROM buckets WHERE id=$1")
            .bind(bucket.id)
            .execute(&mut *tx)
            .await
            .map_err(|err| bucket_conflict(err, RequestError::BucketNotEmpty))?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn public_access_block(
        &self,
        bucket: &str,
    ) -> Result<Option<PublicAccessBlock>> {
        let row = sqlx::query(
            "SELECT block_public_acls, ignore_public_acls, block_public_policy, restrict_public_buckets
             FROM bucket_public_access WHERE bucket_id=(SELECT id FROM buckets WHERE name=$1)",
        )
        .bind(bucket)
        .fetch_optional(&self.catalog.pool)
        .await?;
        Ok(row.map(|row| PublicAccessBlock {
            block_public_acls: row.get::<i32, _>("block_public_acls") != 0,
            ignore_public_acls: row.get::<i32, _>("ignore_public_acls") != 0,
            block_public_policy: row.get::<i32, _>("block_public_policy") != 0,
            restrict_public_buckets: row.get::<i32, _>("restrict_public_buckets") != 0,
        }))
    }

    pub(crate) async fn set_public_access_block(
        &self,
        bucket: &str,
        block: Option<PublicAccessBlock>,
    ) -> Result<()> {
        let mut tx = self.catalog.write().await?;
        let bucket = Bucket::load(&mut tx, bucket).await?;
        if let Some(block) = block {
            sqlx::query(
                "INSERT INTO bucket_public_access
                 (bucket_id, block_public_acls, ignore_public_acls, block_public_policy, restrict_public_buckets)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT(bucket_id) DO UPDATE SET
                   block_public_acls=excluded.block_public_acls,
                   ignore_public_acls=excluded.ignore_public_acls,
                   block_public_policy=excluded.block_public_policy,
                   restrict_public_buckets=excluded.restrict_public_buckets",
            )
            .bind(bucket.id)
            .bind(i32::from(block.block_public_acls))
            .bind(i32::from(block.ignore_public_acls))
            .bind(i32::from(block.block_public_policy))
            .bind(i32::from(block.restrict_public_buckets))
            .execute(&mut *tx)
            .await?;
        } else {
            sqlx::query("DELETE FROM bucket_public_access WHERE bucket_id=$1")
                .bind(bucket.id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn get_bucket_cors(&self, bucket: &str) -> Result<Option<CorsConfiguration>> {
        let row = sqlx::query("SELECT configuration_json FROM bucket_cors WHERE bucket_id=(SELECT id FROM buckets WHERE name=$1)")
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
        let mut tx = self.catalog.write().await?;
        let bucket = Bucket::load(&mut tx, bucket).await?;
        if let Some(cors) = configuration {
            sqlx::query(
                "INSERT INTO bucket_cors(bucket_id, configuration_json, created_at, updated_at)
                 VALUES($1, $2, $3, $3)
                 ON CONFLICT(bucket_id) DO UPDATE SET
                   configuration_json = excluded.configuration_json,
                   updated_at = excluded.updated_at",
            )
            .bind(bucket.id)
            .bind(serde_json::to_string(cors)?)
            .bind(now())
            .execute(&mut *tx)
            .await?;
        } else {
            sqlx::query("DELETE FROM bucket_cors WHERE bucket_id = $1")
                .bind(bucket.id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }
}

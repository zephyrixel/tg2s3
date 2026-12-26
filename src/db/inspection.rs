use super::backend::{Catalog, Mode};
use super::{CatalogStats, Db, gc::DUE_JOBS};
use crate::config::Database;
use crate::model::{DocumentKind, GarbageRecord};
use anyhow::Result;
use sqlx::AnyPool;
use std::path::Path;

/// Read-only inspection never runs migrations or recovery.
pub struct CatalogSnapshot {
    catalog: Catalog,
    versioned_schema: bool,
}

pub struct BlockedPage<'a> {
    pub storage_id: Option<i64>,
    pub reason: Option<&'a str>,
    pub after: i64,
    pub limit: usize,
}

#[derive(sqlx::FromRow)]
pub struct UnknownAttempt {
    pub cursor: i64,
    pub attempt_id: String,
    pub storage_id: i64,
    pub backend: String,
    pub chat_id: i64,
    pub size: i64,
    pub created_at: i64,
    pub part_number: i32,
    pub ordinal: i64,
    pack: i32,
}

impl UnknownAttempt {
    pub fn filename(&self) -> String {
        let kind = if self.pack != 0 {
            DocumentKind::Pack
        } else {
            DocumentKind::Part
        };
        kind.filename(&self.attempt_id)
    }
}

impl CatalogSnapshot {
    pub async fn connect(database: &Database) -> Result<Self> {
        let catalog = Catalog::open(database, Mode::Inspect).await?;
        // Keep offline inspection usable before the catalog is upgraded.
        let versioned_schema = sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM _sqlx_migrations WHERE version=20261226020000 AND success",
        )
        .fetch_one(&catalog.pool)
        .await?
            > 0;
        Ok(Self {
            catalog,
            versioned_schema,
        })
    }

    pub async fn open(path: &Path) -> Result<Self> {
        Self::connect(&Database::Sqlite(path.to_owned())).await
    }

    pub async fn stats(&self) -> Result<CatalogStats> {
        self.catalog.check().await?;
        catalog_stats(&self.catalog.pool, self.versioned_schema).await
    }

    /// A cursor is local to this stopped catalog. The attempt ID remains the
    /// durable identifier even after a pack has been explicitly requeued.
    pub async fn attempts(&self, after: i64, limit: usize) -> Result<Vec<UnknownAttempt>> {
        Ok(sqlx::query_as(
            "SELECT rowid AS cursor, attempt_id, storage_id, backend, chat_id, size,
                    created_at, part_number, ordinal, CAST(upload_id LIKE 'pack-%' AS INTEGER) AS pack
             FROM telegram_upload_attempts
             WHERE state='unknown' AND rowid>$1 ORDER BY rowid LIMIT $2",
        )
        .bind(after)
        .bind(i64::try_from(limit)?)
        .fetch_all(&self.catalog.pool)
        .await?)
    }

    pub async fn blocked(&self, page: BlockedPage<'_>) -> Result<Vec<GarbageRecord>> {
        Ok(sqlx::query_as(
            "SELECT q.block_id, b.storage_id, b.chat_id, b.message_id, b.backend,
                    b.message_date, q.attempts, q.reason
             FROM gc_queue q JOIN telegram_blocks b ON b.id = q.block_id
             WHERE q.state = 'blocked' AND q.block_id > $1
               AND ($2 IS NULL OR b.storage_id = $2) AND ($3 IS NULL OR q.reason = $3)
             ORDER BY q.block_id LIMIT $4",
        )
        .bind(page.after)
        .bind(page.storage_id)
        .bind(page.reason)
        .bind(i64::try_from(page.limit)?)
        .fetch_all(&self.catalog.pool)
        .await?)
    }

    pub(crate) async fn due(&self, now: i64, limit: usize) -> Result<Vec<GarbageRecord>> {
        Ok(sqlx::query_as(DUE_JOBS)
            .bind(now)
            .bind(i64::try_from(limit)?)
            .bind(i64::MIN)
            .bind(i64::MIN)
            .fetch_all(&self.catalog.pool)
            .await?)
    }

    pub(crate) async fn bindings(&self) -> Result<Vec<(i64, String, i64)>> {
        Ok(
            sqlx::query_as("SELECT id, name, chat_id FROM telegram_storage_binding")
                .fetch_all(&self.catalog.pool)
                .await?,
        )
    }
}

impl Db {
    pub(crate) async fn verify_integrity(&self) -> Result<()> {
        self.catalog.check().await
    }

    pub(crate) async fn stats(&self) -> Result<CatalogStats> {
        catalog_stats(&self.catalog.pool, true).await
    }
}

async fn catalog_stats(pool: &AnyPool, versioned: bool) -> Result<CatalogStats> {
    // Full scans belong to explicit inspection, never to /readyz.
    let versions = if versioned {
        "SELECT count(*) FILTER (WHERE is_marker=0 AND noncurrent_since IS NULL) AS visible_objects,
                count(*) FILTER (WHERE is_marker=0 AND noncurrent_since IS NOT NULL) AS historical_objects,
                count(*) FILTER (WHERE is_marker=1) AS delete_markers,
                (SELECT count(*) FROM (
                    SELECT bucket_id, object_key FROM objects
                    GROUP BY bucket_id, object_key
                    HAVING count(*) FILTER (WHERE noncurrent_since IS NULL) <> 1
                        OR min(sort_order) <> min(sort_order) FILTER (WHERE noncurrent_since IS NULL)
                        OR count(*) FILTER (WHERE numbered=0) > 1
                ) invalid_keys) + (SELECT count(*) FROM objects o JOIN buckets b ON b.id=o.bucket_id
                    WHERE (b.versioning IS NULL AND (o.numbered=1 OR o.is_marker=1))
                       OR (o.is_marker=1 AND (
                           EXISTS (SELECT 1 FROM object_blocks WHERE object_id=o.id)
                           OR EXISTS (SELECT 1 FROM object_parts WHERE object_id=o.id)
                       ))
                ) AS version_anomalies, 0 AS ambiguous_receipts FROM objects"
    } else {
        "SELECT count(*) AS visible_objects, 0 AS historical_objects,
                0 AS delete_markers, 0 AS version_anomalies,
                (SELECT count(*) FROM multipart_receipts r LEFT JOIN buckets b ON b.name=r.bucket
                 WHERE r.completed_at>unixepoch()-604800 AND (b.name IS NULL OR r.completed_at<=b.created_at))
                    AS ambiguous_receipts FROM objects"
    };
    Ok(sqlx::query_as(&format!(
        "SELECT versions.*,
                (SELECT count(*) FROM buckets) AS buckets,
                (SELECT count(*) FROM (
                    SELECT block_id FROM object_blocks GROUP BY block_id
                    HAVING min(object_id) <> max(object_id)
                ) shared) AS shared_blocks,
                (SELECT count(*) FROM telegram_upload_attempts WHERE state = 'unknown') AS unknown_upload_attempts,
                (SELECT count(*) FROM gc_queue WHERE state = 'pending') AS gc_pending,
                (SELECT count(*) FROM gc_queue WHERE state = 'blocked') AS gc_blocked,
                (SELECT count(*) FROM telegram_blocks b
                 WHERE EXISTS(SELECT 1 FROM gc_queue WHERE block_id = b.id)
                    <> (b.staging_upload_id IS NULL
                        AND NOT EXISTS(SELECT 1 FROM object_blocks WHERE block_id = b.id)
                        AND NOT EXISTS(SELECT 1 FROM multipart_part_blocks WHERE block_id = b.id))
                    OR (b.staging_upload_id IS NOT NULL AND
                        (b.state <> 'staged' OR NOT EXISTS(
                            SELECT 1 FROM multipart_uploads WHERE upload_id = b.staging_upload_id
                        )))) AS reference_anomalies,
                (SELECT min(next_attempt) FROM gc_queue WHERE state = 'pending') AS gc_next_attempt
         FROM ({versions}) versions"
    )).fetch_one(pool).await?)
}

#[derive(sqlx::FromRow)]
pub struct PackStats {
    pub pending: i64,
    pub bytes: i64,
    pub oldest_seconds: i64,
    pub failed: i64,
    pub unknown: i64,
    pub retired_bytes: i64,
}

#[derive(sqlx::FromRow)]
pub struct PackInfo {
    pub id: i64,
    pub bucket: String,
    pub storage_id: i64,
    pub backend: String,
    pub size: i64,
    pub entries: i64,
    pub status: String,
    pub retry_at: i64,
    pub attempts: i64,
    pub error: Option<String>,
    pub attempt_id: Option<String>,
}

impl CatalogSnapshot {
    pub async fn pack_stats(&self) -> Result<PackStats> {
        pack_stats(&self.catalog.pool).await
    }

    pub async fn packs(&self, after: i64, limit: usize) -> Result<Vec<PackInfo>> {
        let owner = if self.versioned_schema {
            "coalesce((SELECT name FROM buckets WHERE id=p.bucket_id), '')"
        } else {
            "p.bucket"
        };
        Ok(sqlx::query_as(&format!(
            "SELECT b.id, {owner} AS bucket, b.storage_id, b.backend, b.size, p.entries,
                p.status,
                CASE WHEN l.retry_at > p.retry_at THEN l.retry_at ELSE p.retry_at END AS retry_at, p.attempts,
                p.last_error AS error, p.attempt_id
             FROM local_packs p JOIN telegram_blocks b ON b.id=p.block_id
             LEFT JOIN telegram_storage_binding s ON s.id=b.storage_id
             LEFT JOIN gc_bot_limits l ON l.bot_id=s.bot_id
             WHERE p.block_id>$1 ORDER BY p.block_id LIMIT $2",
        ))
        .bind(after)
        .bind(i64::try_from(limit)?)
        .fetch_all(&self.catalog.pool)
        .await?)
    }
}

impl Db {
    pub(crate) async fn pack_blocker(&self) -> Result<Option<(i64, String, Option<String>)>> {
        Ok(sqlx::query_as(
            "SELECT block_id, status, last_error
             FROM local_packs
             ORDER BY status IN ('failed','unknown') DESC, last_error IS NULL, block_id LIMIT 1",
        )
        .fetch_optional(&self.catalog.pool)
        .await?)
    }

    pub(crate) async fn pack_stats(&self) -> Result<PackStats> {
        pack_stats(&self.catalog.pool).await
    }
}

async fn pack_stats(pool: &AnyPool) -> Result<PackStats> {
    Ok(sqlx::query_as(
        "SELECT count(*) FILTER (WHERE b.message_id IS NULL) AS pending,
                CAST(coalesce(sum(b.size) FILTER (WHERE b.message_id IS NULL),0) AS BIGINT) AS bytes,
                coalesce(unixepoch()-min(b.created_at) FILTER (WHERE b.message_id IS NULL),0) AS oldest_seconds,
                count(*) FILTER (WHERE p.status='failed') AS failed,
                count(*) FILTER (WHERE p.status='unknown') AS unknown,
                CAST(coalesce(sum(b.size) FILTER (WHERE p.status='retired'),0) AS BIGINT) AS retired_bytes
         FROM local_packs p JOIN telegram_blocks b ON b.id=p.block_id"
    ).fetch_one(pool).await?)
}

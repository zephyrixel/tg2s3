//! Version selection and publication share the caller's catalog transaction.
//! A marker owns no manifest. Only removing a row can release its block spans.
mod batch;

use super::Db;
use super::bucket::Bucket;
use super::support::now;
use super::tagging::TagOwner;
use crate::model::{
    DeleteTarget, Deleted, ObjectCondition, UploadMetadata, VersionId, VersionSelector, Versioning,
};
use crate::request_error::RequestError;
use anyhow::{Result, bail, ensure};
use sqlx::{Any, Transaction};
use uuid::Uuid;

pub(super) struct NewVersion<'a> {
    pub key: &'a str,
    pub created_at: i64,
    pub size: i64,
    pub etag: Option<&'a str>,
    pub metadata: &'a UploadMetadata,
    pub condition: &'a ObjectCondition,
    pub upload_order: Option<i64>,
    // A self-copy replacing the same null row must keep its source spans.
    pub reuse_null: Option<i64>,
}

pub(super) struct Published {
    pub id: i64,
    pub generation: String,
    pub version_id: Option<VersionId>,
    pub modified_at: i64,
    pub released: bool,
}

pub(super) fn check_condition(condition: &ObjectCondition, etag: Option<&str>) -> Result<()> {
    if condition.if_match.is_some() && etag.is_none() {
        bail!(RequestError::NoSuchKey);
    }
    ensure!(condition.allows(etag), RequestError::PreconditionFailed);
    Ok(())
}

impl Bucket {
    async fn remove_null(self, tx: &mut Transaction<'_, Any>, key: &str) -> Result<bool> {
        Ok(
            sqlx::query("DELETE FROM objects WHERE bucket_id=$1 AND object_key=$2 AND numbered=0")
                .bind(self.id)
                .bind(key)
                .execute(&mut **tx)
                .await?
                .rows_affected()
                != 0,
        )
    }

    pub(super) async fn publish(
        self,
        tx: &mut Transaction<'_, Any>,
        write: NewVersion<'_>,
    ) -> Result<Published> {
        let numbered = self.versioning == Versioning::Enabled;
        let initiated = write.upload_order.filter(|_| numbered);
        let mut late = false;
        if !write.condition.is_unconditional() || initiated.is_some() {
            let current = sqlx::query_as::<_, (Option<String>, i64)>(
                "SELECT etag, sort_order FROM objects
                 WHERE bucket_id=$1 AND object_key=$2 AND noncurrent_since IS NULL",
            )
            .bind(self.id)
            .bind(write.key)
            .fetch_optional(&mut **tx)
            .await?;
            let etag = current.as_ref().and_then(|c| c.0.as_deref());
            if write.etag.is_none() {
                // A conditional delete sees a marker as a failed precondition.
                ensure!(
                    write.condition.allows(etag),
                    RequestError::PreconditionFailed
                );
            } else {
                check_condition(write.condition, etag)?;
            }
            // The newest initiation wins even if an older upload finishes last.
            late = current.is_some_and(|(_, order)| initiated.is_some_and(|start| start > order));
        }
        let order = match (self.versioning, initiated) {
            (Versioning::Unversioned, _) => self.last_order,
            (_, Some(start)) => start,
            _ => self.reserve_orders(tx, 1).await?,
        };
        let modified_at = now();
        let reuse = write.reuse_null.filter(|_| !numbered);
        // When suspended even a historical null version is replaced.
        let released = !numbered && reuse.is_none() && self.remove_null(tx, write.key).await?;
        if self.versioning != Versioning::Unversioned && !late {
            sqlx::query(
                "UPDATE objects SET noncurrent_since=$3
                         WHERE bucket_id=$1 AND object_key=$2 AND noncurrent_since IS NULL",
            )
            .bind(self.id)
            .bind(write.key)
            .bind(modified_at)
            .execute(&mut **tx)
            .await?;
        }
        let generation = Uuid::new_v4();
        let version_id = match self.versioning {
            Versioning::Unversioned => None,
            Versioning::Suspended => Some(VersionId::Null),
            Versioning::Enabled => Some(VersionId::Numbered(generation)),
        };
        let metadata = serde_json::to_string(&write.metadata.object)?;
        let id = if let Some(id) = reuse {
            sqlx::query(
                "UPDATE objects SET metadata_json=$2, created_at=$3, modified_at=$3,
                         generation=$4, sort_order=$5, noncurrent_since=NULL WHERE id=$1",
            )
            .bind(id)
            .bind(metadata)
            .bind(modified_at)
            .bind(generation.as_bytes().as_slice())
            .bind(order)
            .execute(&mut **tx)
            .await?;
            id
        } else {
            sqlx::query_scalar(
                "INSERT INTO objects(bucket_id,object_key,size,etag,metadata_json,created_at,
                 modified_at,generation,numbered,is_marker,sort_order,noncurrent_since)
                 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) RETURNING id",
            )
            .bind(self.id)
            .bind(write.key)
            .bind(write.size)
            .bind(write.etag)
            .bind(metadata)
            .bind(write.created_at)
            .bind(modified_at)
            .bind(generation.as_bytes().as_slice())
            .bind(i32::from(numbered))
            .bind(i32::from(write.etag.is_none()))
            .bind(order)
            .bind(late.then_some(modified_at))
            .fetch_one(&mut **tx)
            .await?
        };
        if reuse.is_some() {
            TagOwner::Object(id).clear(tx).await?;
        }
        TagOwner::Object(id)
            .insert(tx, &write.metadata.tags)
            .await?;
        Ok(Published {
            id,
            generation: generation.simple().to_string(),
            version_id,
            modified_at,
            released,
        })
    }

    async fn delete(self, tx: &mut Transaction<'_, Any>, target: &DeleteTarget) -> Result<Deleted> {
        let version = match target.version {
            VersionSelector::Current if self.versioning != Versioning::Unversioned => {
                let marker = self
                    .publish(
                        tx,
                        NewVersion {
                            key: &target.key,
                            created_at: now(),
                            size: 0,
                            etag: None,
                            metadata: &UploadMetadata::default(),
                            condition: &target.condition,
                            upload_order: None,
                            reuse_null: None,
                        },
                    )
                    .await?;
                return Ok(Deleted {
                    version: marker.version_id,
                    marker: true,
                    removed: marker.released,
                });
            }
            VersionSelector::Current => VersionId::Null,
            VersionSelector::Exact(id) => id,
        };
        let key = &target.key;
        let mut result = Deleted {
            version: match target.version {
                VersionSelector::Current => None,
                VersionSelector::Exact(id) => Some(id),
            },
            ..Default::default()
        };
        if self.versioning == Versioning::Unversioned
            && version == VersionId::Null
            && target.condition.is_unconditional()
        {
            result.removed = self.remove_null(tx, key).await?;
            return Ok(result);
        }
        let Some(row) = find_version(tx, self.id, key, version).await? else {
            ensure!(
                target.condition.allows(None),
                RequestError::PreconditionFailed
            );
            return Ok(result);
        };
        ensure!(
            target.condition.allows(row.etag.as_deref()),
            RequestError::PreconditionFailed
        );
        sqlx::query("DELETE FROM objects WHERE id=$1")
            .bind(row.id)
            .execute(&mut **tx)
            .await?;
        if row.noncurrent_since.is_none() && self.versioning != Versioning::Unversioned {
            sqlx::query(
                "UPDATE objects SET noncurrent_since=NULL WHERE id=(
                    SELECT id FROM objects WHERE bucket_id=$1 AND object_key=$2
                    ORDER BY sort_order LIMIT 1
                )",
            )
            .bind(self.id)
            .bind(key)
            .execute(&mut **tx)
            .await?;
        }
        result.marker = row.etag.is_none();
        result.removed = true;
        Ok(result)
    }
}

#[derive(sqlx::FromRow)]
pub(super) struct Selected {
    id: i64,
    etag: Option<String>,
    noncurrent_since: Option<i64>,
    pub sort_order: i64,
}

pub(super) async fn find_version(
    tx: &mut Transaction<'_, Any>,
    bucket_id: i64,
    key: &str,
    id: VersionId,
) -> Result<Option<Selected>> {
    let query = match &id {
        VersionId::Null => sqlx::query_as(
            "SELECT id,etag,noncurrent_since,sort_order FROM objects
            WHERE bucket_id=$1 AND object_key=$2 AND numbered=0",
        )
        .bind(bucket_id)
        .bind(key),
        VersionId::Numbered(uuid) => sqlx::query_as(
            "SELECT id,etag,noncurrent_since,sort_order FROM objects
             WHERE bucket_id=$1 AND object_key=$2 AND numbered=1 AND generation=$3",
        )
        .bind(bucket_id)
        .bind(key)
        .bind(uuid.as_bytes().as_slice()),
    };
    Ok(query.fetch_optional(&mut **tx).await?)
}

impl Db {
    /// A batch observes its own preceding deletes. Per-item conditions fail
    /// before mutation; a storage failure rolls back the entire transaction.
    pub(crate) async fn delete_targets(
        &self,
        bucket: &str,
        targets: &[DeleteTarget],
    ) -> Result<Vec<Result<Deleted, RequestError>>> {
        let mut tx = self.catalog.write().await?;
        let bucket = Bucket::load(&mut tx, bucket).await?;
        let mut results = Vec::with_capacity(targets.len());
        if targets.len() > 1
            && targets.iter().all(|target| {
                target.version == VersionSelector::Current && target.condition.is_unconditional()
            })
        {
            results.extend(
                bucket
                    .delete_batch(&mut tx, targets)
                    .await?
                    .into_iter()
                    .map(Ok),
            );
        } else {
            for target in targets {
                let result = match bucket.delete(&mut tx, target).await {
                    Ok(deleted) => Ok(deleted),
                    Err(err) => match err.downcast_ref::<RequestError>() {
                        Some(RequestError::PreconditionFailed) => {
                            Err(RequestError::PreconditionFailed)
                        }
                        _ => return Err(err),
                    },
                };
                results.push(result);
            }
        }
        tx.commit().await?;
        self.released(results.iter().flatten().any(|d| d.removed));
        Ok(results)
    }

    pub(crate) async fn delete_target(
        &self,
        bucket: &str,
        target: DeleteTarget,
    ) -> Result<Deleted> {
        Ok(self
            .delete_targets(bucket, &[target])
            .await?
            .pop()
            .expect("single delete")?)
    }

    pub async fn delete_object(
        &self,
        bucket: &str,
        key: &str,
        condition: &ObjectCondition,
    ) -> Result<bool> {
        let deleted = self
            .delete_target(
                bucket,
                DeleteTarget {
                    key: key.to_owned(),
                    version: VersionSelector::Current,
                    condition: condition.clone(),
                },
            )
            .await?;
        Ok(deleted.removed || deleted.marker)
    }
}

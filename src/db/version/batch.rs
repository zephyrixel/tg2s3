//! Unconditional current-key deletes need no per-item reads. Keep input order
//! for version IDs and duplicate keys, even across statement boundaries.
use super::{Bucket, DeleteTarget, Deleted, VersionId, Versioning, now};
use anyhow::Result;
use sqlx::{Any, Transaction};
use std::collections::{HashMap, HashSet};
use std::fmt::Write;
use uuid::Uuid;

// Four parameters per marker plus the shared bucket, timestamp and state.
const BATCH: usize = 200;

impl Bucket {
    // Drop the null row where appropriate and demote the previous head.
    // RETURNING keeps the per-item result correct for missing or repeated keys.
    async fn retire_current(
        self,
        tx: &mut Transaction<'_, Any>,
        targets: &[DeleteTarget],
        timestamp: i64,
    ) -> Result<HashSet<String>> {
        let numbered = self.versioning == Versioning::Enabled;
        let markers = self.versioning != Versioning::Unversioned;
        let mut removed = HashSet::new();
        for chunk in targets.chunks(BATCH) {
            let mut keys = String::from("$2");
            for i in 1..chunk.len() {
                write!(keys, ",${}", i + 2)?;
            }
            if !numbered {
                // A suspended bucket can have a historical null version.
                let sql = format!(
                    "DELETE FROM objects WHERE bucket_id=$1 AND numbered=0
                                   AND object_key IN ({keys}) RETURNING object_key"
                );
                let mut query = sqlx::query_scalar::<_, String>(&sql).bind(self.id);
                for target in chunk {
                    query = query.bind(&target.key);
                }
                removed.extend(query.fetch_all(&mut **tx).await?);
            }
            if markers {
                let sql = format!(
                    "UPDATE objects SET noncurrent_since=${}
                    WHERE bucket_id=$1 AND noncurrent_since IS NULL AND object_key IN ({keys})",
                    chunk.len() + 2
                );
                let mut query = sqlx::query(&sql).bind(self.id);
                for target in chunk {
                    query = query.bind(&target.key);
                }
                query.bind(timestamp).execute(&mut **tx).await?;
            }
        }
        Ok(removed)
    }

    pub(super) async fn delete_batch(
        self,
        tx: &mut Transaction<'_, Any>,
        targets: &[DeleteTarget],
    ) -> Result<Vec<Deleted>> {
        let timestamp = now();
        let mut removed = self.retire_current(tx, targets, timestamp).await?;
        let numbered = self.versioning == Versioning::Enabled;
        if self.versioning == Versioning::Unversioned {
            return Ok(targets
                .iter()
                .map(|t| Deleted {
                    removed: removed.remove(&t.key),
                    ..Default::default()
                })
                .collect());
        }

        let mut order = self.reserve_orders(tx, targets.len()).await? + targets.len() as i64;
        let mut latest = HashMap::with_capacity(targets.len());
        let mut results = Vec::with_capacity(targets.len());
        let mut rows = Vec::with_capacity(targets.len());
        for target in targets {
            order -= 1;
            let generation = Uuid::new_v4();
            let previous = latest.insert(&target.key, order);
            rows.push((&target.key, generation, order));
            results.push(Deleted {
                version: Some(if numbered {
                    VersionId::Numbered(generation)
                } else {
                    VersionId::Null
                }),
                marker: true,
                removed: !numbered && (previous.is_some() || removed.contains(&target.key)),
            });
        }
        // Only the last null marker survives. Numbered markers all survive
        // and every earlier occurrence becomes historical in this same write.
        if !numbered {
            rows.retain(|(key, _, order)| latest[key] == *order);
        }
        for chunk in rows.chunks(BATCH) {
            let mut sql = String::from(
                "INSERT INTO objects(bucket_id,object_key,size,etag,
                metadata_json,created_at,modified_at,generation,numbered,is_marker,sort_order,
                noncurrent_since) VALUES ",
            );
            for i in 0..chunk.len() {
                if i != 0 {
                    sql.push(',');
                }
                let n = i * 4 + 4;
                write!(
                    sql,
                    "($1,${n},0,NULL,'{{}}',$2,$2,${},$3,1,${},${})",
                    n + 1,
                    n + 2,
                    n + 3
                )?;
            }
            let mut query = sqlx::query(&sql)
                .bind(self.id)
                .bind(timestamp)
                .bind(i32::from(numbered));
            for (key, id, order) in chunk {
                query = query
                    .bind(*key)
                    .bind(id.as_bytes().as_slice())
                    .bind(*order)
                    .bind((latest[key] != *order).then_some(timestamp));
            }
            query.execute(&mut **tx).await?;
        }
        Ok(results)
    }
}

//! One snapshot covers both marker resolution and the ordered index scan.
use super::{Db, bucket::Bucket, version::find_version};
use crate::model::{
    VersionEntry, VersionId, VersionPage, VersionQuery, common_prefix, key_successor,
};
use crate::request_error::RequestError;
use anyhow::Result;

#[derive(sqlx::FromRow)]
struct Row {
    object_key: String,
    sort_order: i64,
    generation: Vec<u8>,
    numbered: i32,
    noncurrent_since: Option<i64>,
    modified_at: i64,
    size: i64,
    etag: Option<String>,
}

impl Db {
    pub(crate) async fn list_versions(
        &self,
        bucket: &str,
        query: VersionQuery<'_>,
    ) -> Result<VersionPage> {
        let mut tx = self.catalog.snapshot().await?;
        let bucket = Bucket::load(&mut tx, bucket).await?;
        // The lower bound is exclusive. A key on its own skips every version.
        let marker = query.key_marker.unwrap_or_default();
        let order = match query.version_marker {
            Some(id) => {
                find_version(&mut tx, bucket.id, marker, id)
                    .await?
                    .ok_or(RequestError::InvalidArgument)?
                    .sort_order
            }
            None => i64::MAX,
        };
        let mut lower = if marker < query.prefix {
            (query.prefix.to_owned(), i64::MIN)
        } else {
            (marker.to_owned(), order)
        };
        let upper = key_successor(query.prefix);
        let mut sql = String::from(
            "SELECT object_key,sort_order,generation,numbered,noncurrent_since,modified_at,size,etag
             FROM objects WHERE bucket_id=$1 AND (object_key,sort_order)>($2,$3)",
        );
        sql.push_str(if upper.is_some() {
            " AND object_key<$4 ORDER BY object_key,sort_order LIMIT $5"
        } else {
            " ORDER BY object_key,sort_order LIMIT $4"
        });

        let mut entries = Vec::new();
        let needed = query.limit + usize::from(query.limit > 0);
        'page: while entries.len() < needed {
            let count = needed - entries.len();
            let mut scan = sqlx::query_as::<_, Row>(&sql)
                .bind(bucket.id)
                .bind(&lower.0)
                .bind(lower.1);
            if let Some(end) = &upper {
                scan = scan.bind(end);
            }
            let rows = scan.bind(count as i64).fetch_all(&mut *tx).await?;
            let done = rows.len() < count;
            for row in rows {
                let key = row.object_key;
                if (key.as_str(), row.sort_order) <= (lower.0.as_str(), lower.1) {
                    continue; // already folded into the preceding directory
                }
                if let Some(dir) = common_prefix(&key, query.prefix, query.delimiter) {
                    let next = key_successor(&dir);
                    if dir.as_str() > marker {
                        entries.push(VersionEntry::Prefix(dir));
                    }
                    let Some(next) = next else { break 'page };
                    lower = (next, i64::MIN);
                } else {
                    lower.0.clone_from(&key);
                    lower.1 = row.sort_order;
                    entries.push(VersionEntry::Object {
                        key,
                        version: VersionId::stored(row.numbered, &row.generation)?,
                        latest: row.noncurrent_since.is_none(),
                        modified_at: row.modified_at,
                        size: row.size,
                        etag: row.etag,
                    });
                }
            }
            if done {
                break;
            }
        }
        tx.commit().await?;
        let truncated = entries.len() > query.limit;
        entries.truncate(query.limit);
        Ok(VersionPage { entries, truncated })
    }
}

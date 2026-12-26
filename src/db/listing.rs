//! Common key order, directory folding and lookahead for the three S3 listings.
mod query;

use super::{Db, bucket::Bucket, version::find_version};
use crate::model::{
    ListEntry, ListPage, ListingRecord, MultipartSearch, UploadListing, VersionEntry, VersionId,
    VersionPage, VersionQuery, common_prefix, key_successor,
};
use crate::request_error::RequestError;
use anyhow::Result;
use sqlx::{
    AnyConnection, FromRow,
    any::{AnyArguments, AnyRow},
};

#[derive(Clone, Copy)]
enum Source {
    Objects,
    Versions,
    Uploads,
}

#[derive(Clone, Copy)]
enum Cursor<'a> {
    At(&'a str),
    After(&'a str),
    Version(&'a str, i64),
    Upload(&'a str, i64, &'a str),
}

impl<'a> Cursor<'a> {
    fn key(self) -> &'a str {
        match self {
            Self::At(k) | Self::After(k) | Self::Version(k, _) | Self::Upload(k, _, _) => k,
        }
    }
}

trait Record: for<'r> FromRow<'r, AnyRow> + Unpin + Send {
    const SOURCE: Source;
    fn cursor(&self) -> Cursor<'_>;

    async fn fetch(
        conn: &mut AnyConnection,
        sql: &str,
        args: AnyArguments<'_>,
        _postgres: bool,
    ) -> Result<Vec<Self>> {
        Ok(sqlx::query_as_with(sql, args).fetch_all(conn).await?)
    }
}

impl Record for ListingRecord {
    const SOURCE: Source = Source::Objects;

    async fn fetch(
        conn: &mut AnyConnection,
        sql: &str,
        args: AnyArguments<'_>,
        postgres: bool,
    ) -> Result<Vec<Self>> {
        if postgres {
            return Ok(sqlx::query_as_with(sql, args).fetch_all(conn).await?);
        }
        // Preserve the one-message SQLite fast path for an ordinary page.
        let sql = format!(
            "SELECT json_group_array(json_array(object_key,size,etag,modified_at)) FROM ({sql})"
        );
        let json: String = sqlx::query_scalar_with(&sql, args).fetch_one(conn).await?;
        Ok(serde_json::from_str(&json)?)
    }
    fn cursor(&self) -> Cursor<'_> {
        Cursor::After(&self.key)
    }
}

impl Record for UploadListing {
    const SOURCE: Source = Source::Uploads;
    fn cursor(&self) -> Cursor<'_> {
        Cursor::Upload(&self.key, self.created_at, &self.upload_id)
    }
}

#[derive(sqlx::FromRow)]
struct Version {
    object_key: String,
    sort_order: i64,
    generation: Vec<u8>,
    numbered: i32,
    noncurrent_since: Option<i64>,
    modified_at: i64,
    size: i64,
    etag: Option<String>,
}

impl Record for Version {
    const SOURCE: Source = Source::Versions;
    fn cursor(&self) -> Cursor<'_> {
        Cursor::Version(&self.object_key, self.sort_order)
    }
}

struct Scan<'a> {
    prefix: &'a str,
    delimiter: &'a str,
    upper: Option<String>,
    jump: Option<String>,
}

impl<'a> Scan<'a> {
    fn new(prefix: &'a str, delimiter: &'a str) -> Self {
        Self {
            prefix,
            delimiter,
            upper: key_successor(prefix),
            jump: None,
        }
    }

    async fn fetch<T: Record>(
        &self,
        conn: &mut AnyConnection,
        postgres: bool,
        bucket: i64,
        after: Cursor<'_>,
        count: usize,
    ) -> Result<Vec<T>> {
        let (sql, args) = self.query(T::SOURCE, bucket, postgres, after, count)?;
        T::fetch(conn, &sql, args, postgres).await
    }

    async fn page<T: Record>(
        mut self,
        conn: &mut AnyConnection,
        postgres: bool,
        bucket: i64,
        marker: Cursor<'_>,
        limit: usize,
    ) -> Result<ListPage<T>> {
        let first = if marker.key() < self.prefix {
            Cursor::At(self.prefix)
        } else {
            marker
        };
        let mut entries: Vec<ListEntry<T>> = Vec::new();
        let mut skip = None::<String>;
        'page: while limit > 0 && entries.len() <= limit {
            let after = match (&skip, entries.last()) {
                (Some(next), _) => Cursor::At(next),
                (_, Some(ListEntry::Value(row))) => row.cursor(),
                _ => first,
            };
            let count = limit + 1 - entries.len();
            let rows = self
                .fetch::<T>(conn, postgres, bucket, after, count)
                .await?;
            let done = rows.len() < count;
            let before = entries.len();
            for row in rows {
                let key = row.cursor().key();
                if skip.as_deref().is_some_and(|next| key < next) {
                    continue;
                }
                if let Some(dir) = common_prefix(key, self.prefix, self.delimiter) {
                    skip = key_successor(&dir);
                    if dir.as_str() > marker.key() {
                        entries.push(ListEntry::Prefix(dir));
                    }
                    if skip.is_none() {
                        break 'page;
                    }
                } else {
                    skip = None;
                    entries.push(ListEntry::Value(row));
                }
            }
            if done {
                break;
            }
            // Only pay for per-entry seeks when most rows folded away.
            if (entries.len() - before) * 2 < count {
                self.jump = key_successor(self.delimiter);
            }
        }
        let truncated = entries.len() > limit;
        entries.truncate(limit);
        Ok(ListPage { entries, truncated })
    }
}

async fn bucket_id(conn: &mut AnyConnection, bucket: &str) -> Result<Option<i64>> {
    Ok(sqlx::query_scalar("SELECT id FROM buckets WHERE name=$1")
        .bind(bucket)
        .fetch_optional(conn)
        .await?)
}

impl Db {
    /// One raw range of visible keys. The inclusive lower bound is useful
    /// when continuing from the lexicographic successor of a directory.
    pub async fn list_objects(
        &self,
        bucket: &str,
        prefix: &str,
        lower: &str,
        lower_inclusive: bool,
        limit: usize,
    ) -> Result<Vec<ListingRecord>> {
        let mut conn = self.catalog.pool.acquire().await?;
        let Some(id) = bucket_id(&mut conn, bucket).await? else {
            return Ok(Vec::new());
        };
        let after = if lower_inclusive || lower < prefix {
            Cursor::At(prefix.max(lower))
        } else {
            Cursor::After(lower)
        };
        Scan::new(prefix, "")
            .fetch(&mut conn, self.catalog.is_postgres(), id, after, limit)
            .await
    }

    async fn key_page<T: Record>(
        &self,
        bucket: &str,
        scan: Scan<'_>,
        marker: Cursor<'_>,
        limit: usize,
    ) -> Result<ListPage<T>> {
        let mut conn = self.catalog.pool.acquire().await?;
        let id = bucket_id(&mut conn, bucket)
            .await?
            .ok_or(RequestError::NoSuchBucket)?;
        scan.page(&mut conn, self.catalog.is_postgres(), id, marker, limit)
            .await
    }

    pub(crate) async fn object_page(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: &str,
        marker: &str,
        limit: usize,
    ) -> Result<ListPage<ListingRecord>> {
        self.key_page(
            bucket,
            Scan::new(prefix, delimiter),
            Cursor::After(marker),
            limit,
        )
        .await
    }

    pub(crate) async fn list_uploads(
        &self,
        bucket: &str,
        q: MultipartSearch<'_>,
        after: Option<(i64, &str)>,
    ) -> Result<ListPage<UploadListing>> {
        let marker = match after {
            Some((time, id)) => Cursor::Upload(q.marker, time, id),
            None => Cursor::After(q.marker),
        };
        self.key_page(bucket, Scan::new(q.prefix, q.delimiter), marker, q.limit)
            .await
    }

    pub(crate) async fn list_versions(
        &self,
        bucket: &str,
        q: VersionQuery<'_>,
    ) -> Result<VersionPage> {
        // Keep marker resolution and every page of the scan in one snapshot.
        let mut tx = self.catalog.snapshot().await?;
        let bucket = Bucket::load(&mut tx, bucket).await?;
        let key = q.key_marker.unwrap_or_default();
        let marker = match q.version_marker {
            Some(id) => {
                let row = find_version(&mut tx, bucket.id, key, id)
                    .await?
                    .ok_or(RequestError::InvalidArgument)?;
                Cursor::Version(key, row.sort_order)
            }
            None => Cursor::After(key),
        };
        let page = Scan::new(q.prefix, q.delimiter)
            .page::<Version>(
                &mut tx,
                self.catalog.is_postgres(),
                bucket.id,
                marker,
                q.limit,
            )
            .await?;
        tx.commit().await?;
        let entries = page
            .entries
            .into_iter()
            .map(|entry| {
                Ok(match entry {
                    ListEntry::Prefix(dir) => VersionEntry::Prefix(dir),
                    ListEntry::Value(row) => VersionEntry::Object {
                        key: row.object_key,
                        version: VersionId::stored(row.numbered, &row.generation)?,
                        latest: row.noncurrent_since.is_none(),
                        modified_at: row.modified_at,
                        size: row.size,
                        etag: row.etag,
                    },
                })
            })
            .collect::<Result<_>>()?;
        Ok(VersionPage {
            entries,
            truncated: page.truncated,
        })
    }
}

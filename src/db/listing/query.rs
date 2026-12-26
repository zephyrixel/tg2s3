//! Ordinary pages are a single index range. For dense directories the
//! recursive term performs one index seek per visible entry on the server.
use super::{Cursor, Scan, Source};
use anyhow::Result;
use sqlx::Arguments;
use sqlx::any::AnyArguments;

impl Source {
    fn select(self) -> &'static str {
        match self {
            Self::Objects => {
                "SELECT id,object_key,size,etag,modified_at FROM objects
                WHERE bucket_id=$1 AND noncurrent_since IS NULL AND is_marker=0"
            }
            Self::Versions => {
                "SELECT id,object_key,sort_order,generation,numbered,noncurrent_since,
                modified_at,size,etag FROM objects WHERE bucket_id=$1"
            }
            Self::Uploads => {
                "SELECT object_key,created_at,upload_id FROM multipart_uploads
                WHERE bucket_id=$1 AND kind='multipart'"
            }
        }
    }

    fn order(self) -> &'static str {
        match self {
            Self::Objects => "object_key",
            Self::Versions => "object_key,sort_order",
            Self::Uploads => "object_key,created_at,upload_id",
        }
    }
}

impl Scan<'_> {
    pub(super) fn query<'a>(
        &'a self,
        source: Source,
        bucket: i64,
        postgres: bool,
        after: Cursor<'a>,
        count: usize,
    ) -> Result<(String, AnyArguments<'a>)> {
        let mut args = AnyArguments::default();
        args.add(bucket).map_err(anyhow::Error::from_boxed)?;
        let mut select = source.select().to_owned();
        if let Some(end) = &self.upper {
            args.add(end.as_str()).map_err(anyhow::Error::from_boxed)?;
            select.push_str(" AND object_key<$2");
        }
        let lower = after.bind(&mut args)?;
        args.add(count as i64).map_err(anyhow::Error::from_boxed)?;
        let limit = args.len();
        let order = source.order();
        let first = format!("{select} AND {lower} ORDER BY {order}");
        let Some(successor) = self.jump.as_deref() else {
            return Ok((format!("{first} LIMIT ${limit}"), args));
        };

        // In a matching key the delimiter begins after the requested prefix.
        // Its successor skips that entire directory, including all versions.
        let start = self.prefix.chars().count() + 1;
        let find = if postgres { "strpos" } else { "instr" };
        args.add(self.delimiter)
            .map_err(anyhow::Error::from_boxed)?;
        let pos = format!("{find}(substr(w.object_key,{start}),${})", args.len());
        args.add(successor).map_err(anyhow::Error::from_boxed)?;
        let key = format!(
            "CASE WHEN {pos}>0 THEN substr(w.object_key,1,{start}-2+{pos})||${}
                           ELSE w.object_key END",
            args.len()
        );
        let (id, next) = match source {
            Source::Objects => (
                "id",
                format!("object_key >= {key} AND object_key<>w.object_key"),
            ),
            Source::Versions => (
                "id",
                format!(
                    "({order}) > ({key},CASE WHEN {pos}>0
                        THEN -9223372036854775808 ELSE w.sort_order END)"
                ),
            ),
            Source::Uploads => (
                "upload_id",
                format!(
                    "({order}) > ({key},CASE WHEN {pos}>0
                        THEN -9223372036854775808 ELSE w.created_at END,w.upload_id)"
                ),
            ),
        };
        // Both the seed and every seek use the same upper bound and visibility
        // predicate. Never materialize all objects in the bucket.
        let sql = format!(
            "WITH RECURSIVE candidates AS NOT MATERIALIZED ({select}),
            walk AS (
                SELECT first_row.*,1 AS step FROM ({first} LIMIT 1) first_row
                UNION ALL
                SELECT n.*,w.step+1 FROM walk w JOIN candidates n ON n.{id}=(
                    SELECT {id} FROM candidates WHERE {next} ORDER BY {order} LIMIT 1
                ) WHERE w.step<${limit}
            ) SELECT * FROM walk ORDER BY step"
        );
        Ok((sql, args))
    }
}

impl<'a> Cursor<'a> {
    fn bind(self, args: &mut AnyArguments<'a>) -> Result<String> {
        args.add(self.key()).map_err(anyhow::Error::from_boxed)?;
        let n = args.len();
        Ok(match self {
            Cursor::At(_) => format!("object_key>=${n}"),
            Cursor::After(_) => format!("object_key>${n}"),
            Cursor::Version(_, order) => {
                args.add(order).map_err(anyhow::Error::from_boxed)?;
                format!("(object_key,sort_order)>(${n},${})", n + 1)
            }
            Cursor::Upload(_, time, id) => {
                args.add(time).map_err(anyhow::Error::from_boxed)?;
                args.add(id).map_err(anyhow::Error::from_boxed)?;
                format!(
                    "(object_key,created_at,upload_id)>(${n},${},${})",
                    n + 1,
                    n + 2
                )
            }
        })
    }
}

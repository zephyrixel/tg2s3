//! Mutable tags belong to a bucket or a specific data version. Resolve the
//! target and access its tags in the same snapshot or writer transaction.
use super::{Db, bucket::Bucket, read};
use crate::model::{ObjectHead, ObjectKey, Tags, VersionId};
use anyhow::Result;
use sqlx::{Any, Transaction};
use std::fmt::Write;

pub(super) enum TagOwner {
    Bucket(i64),
    Object(i64),
}

impl TagOwner {
    fn table(&self) -> (&'static str, &'static str, i64) {
        match *self {
            Self::Bucket(id) => ("bucket_tags", "bucket_id", id),
            Self::Object(id) => ("object_tags", "object_id", id),
        }
    }

    async fn load(&self, tx: &mut Transaction<'_, Any>) -> Result<Tags> {
        let (table, column, id) = self.table();
        let rows = sqlx::query_as(&format!("SELECT key, value FROM {table} WHERE {column}=$1"))
            .bind(id)
            .fetch_all(&mut **tx)
            .await?;
        Ok(rows.into_iter().collect())
    }

    pub(super) async fn clear(&self, tx: &mut Transaction<'_, Any>) -> Result<()> {
        let (table, column, id) = self.table();
        sqlx::query(&format!("DELETE FROM {table} WHERE {column}=$1"))
            .bind(id)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    pub(super) async fn insert(&self, tx: &mut Transaction<'_, Any>, tags: &Tags) -> Result<()> {
        if tags.is_empty() {
            return Ok(());
        }
        let (table, column, id) = self.table();
        // One bounded INSERT for the whole set on both backends.
        let mut sql = format!("INSERT INTO {table} ({column},key,value) VALUES ($1,$2,$3)");
        for n in 1..tags.len() {
            write!(sql, ",($1,${},${})", 2 * n + 2, 2 * n + 3)?;
        }
        let mut query = sqlx::query(&sql).bind(id);
        for (key, value) in tags {
            query = query.bind(key).bind(value);
        }
        query.execute(&mut **tx).await?;
        Ok(())
    }

    async fn replace(&self, tx: &mut Transaction<'_, Any>, tags: &Tags) -> Result<()> {
        self.clear(tx).await?;
        self.insert(tx, tags).await
    }
}

impl Db {
    pub(crate) async fn bucket_tags(&self, bucket: &str) -> Result<Tags> {
        let mut tx = self.catalog.snapshot().await?;
        let bucket = Bucket::load(&mut tx, bucket).await?;
        let tags = TagOwner::Bucket(bucket.id).load(&mut tx).await?;
        tx.commit().await?;
        Ok(tags)
    }

    pub(crate) async fn set_bucket_tags(&self, bucket: &str, tags: &Tags) -> Result<()> {
        let mut tx = self.catalog.write().await?;
        let bucket = Bucket::load(&mut tx, bucket).await?;
        TagOwner::Bucket(bucket.id).replace(&mut tx, tags).await?;
        tx.commit().await?;
        Ok(())
    }

    // COPY must observe the source tags and metadata from the same version.
    pub(crate) async fn tagged_object(&self, object: ObjectKey<'_>) -> Result<(ObjectHead, Tags)> {
        let mut tx = self.catalog.snapshot().await?;
        let head = read::head(&mut *tx, object, None).await?;
        let tags = if head.tag_count == 0 {
            Tags::new()
        } else {
            TagOwner::Object(head.id).load(&mut tx).await?
        };
        tx.commit().await?;
        Ok((head, tags))
    }

    pub(crate) async fn set_object_tags(
        &self,
        object: ObjectKey<'_>,
        tags: &Tags,
    ) -> Result<Option<VersionId>> {
        let mut tx = self.catalog.write().await?;
        let head = read::head(&mut *tx, object, None).await?;
        TagOwner::Object(head.id).replace(&mut tx, tags).await?;
        tx.commit().await?;
        Ok(head.version_id)
    }
}

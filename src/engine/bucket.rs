use super::Engine;
use crate::model::{
    BucketRecord, CorsConfiguration, ListingRecord, VersionPage, VersionQuery, Versioning,
};
use anyhow::Result;

impl Engine {
    pub(crate) fn region(&self) -> &str {
        self.config.auth.region.as_str()
    }

    pub(crate) fn bucket_location(&self) -> &str {
        if self.region() == "us-east-1" {
            ""
        } else {
            self.region()
        }
    }

    pub(crate) fn owner_id(&self) -> &str {
        &self.db.owner_id
    }

    pub(crate) async fn list_buckets(
        &self,
        scope: Option<&str>,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> Result<Vec<BucketRecord>> {
        self.db.list_buckets(scope, prefix, after, limit).await
    }

    pub(crate) async fn create_bucket(&self, bucket: &str) -> Result<()> {
        self.stores.for_bucket(bucket)?;
        self.db.create_bucket(bucket).await?;
        Ok(())
    }

    pub(crate) async fn delete_bucket(&self, bucket: &str, admin: bool) -> Result<()> {
        self.db.delete_bucket_as(bucket, admin).await
    }

    pub(crate) async fn versioning(&self, bucket: &str) -> Result<Versioning> {
        self.db.versioning(bucket).await
    }

    pub(crate) async fn set_versioning(&self, bucket: &str, state: Versioning) -> Result<()> {
        self.db.set_versioning(bucket, state).await
    }

    pub(crate) async fn cors_override(&self, bucket: &str) -> Result<Option<CorsConfiguration>> {
        self.db.get_bucket_cors(bucket).await
    }

    pub(crate) async fn set_cors(
        &self,
        bucket: &str,
        cors: Option<&CorsConfiguration>,
    ) -> Result<()> {
        self.db.set_bucket_cors(bucket, cors).await
    }

    pub(crate) async fn list_versions(
        &self,
        bucket: &str,
        query: VersionQuery<'_>,
    ) -> Result<VersionPage> {
        self.db.list_versions(bucket, query).await
    }

    pub(crate) async fn scan_objects(
        &self,
        bucket: &str,
        prefix: &str,
        lower: &str,
        inclusive: bool,
        limit: usize,
    ) -> Result<Vec<ListingRecord>> {
        self.db
            .list_objects(bucket, prefix, lower, inclusive, limit)
            .await
    }
}

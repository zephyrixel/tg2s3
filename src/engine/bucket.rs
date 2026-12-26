use super::Engine;
use crate::model::{
    BucketRecord, CorsConfiguration, ListPage, ListingRecord, PublicAccessBlock, VersionPage,
    VersionQuery, Versioning,
};
use crate::request_error::RequestError;
use anyhow::{Result, ensure};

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
        self.db
            .list_buckets(scope, self.config.allow_anonymous, prefix, after, limit)
            .await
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

    pub(crate) async fn require_public_access(&self, bucket: &str) -> Result<()> {
        let block = self.db.public_access_block(bucket).await?;
        ensure!(
            !block.is_some_and(|p| p.restrict_public_buckets),
            RequestError::AccessDenied
        );
        Ok(())
    }

    pub(crate) async fn public_access_block(&self, bucket: &str) -> Result<PublicAccessBlock> {
        self.require_bucket(bucket).await?;
        self.db
            .public_access_block(bucket)
            .await?
            .ok_or_else(|| RequestError::NoSuchPublicAccessBlockConfiguration.into())
    }

    pub(crate) async fn set_public_access_block(
        &self,
        bucket: &str,
        block: Option<PublicAccessBlock>,
    ) -> Result<()> {
        self.db.set_public_access_block(bucket, block).await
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

    pub(crate) async fn list_objects(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: &str,
        marker: &str,
        limit: usize,
    ) -> Result<ListPage<ListingRecord>> {
        self.db
            .object_page(bucket, prefix, delimiter, marker, limit)
            .await
    }
}

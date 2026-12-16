use super::Engine;
use crate::model::{BucketRecord, CorsConfiguration, ListingRecord};
use crate::request_error::RequestError;
use anyhow::{Result, bail};

impl Engine {
    pub(crate) fn bucket_location(&self) -> &str {
        if self.config.region == "us-east-1" {
            ""
        } else {
            &self.config.region
        }
    }

    pub(crate) async fn list_buckets(&self) -> Result<Vec<BucketRecord>> {
        self.db.list_buckets().await
    }

    pub(crate) async fn create_bucket(&self, bucket: &str) -> Result<()> {
        self.db.create_bucket(bucket).await?;
        Ok(())
    }

    pub(crate) async fn delete_bucket(&self, bucket: &str) -> Result<()> {
        match self.db.delete_bucket(bucket).await? {
            None => bail!(RequestError::NoSuchBucket),
            Some(false) => bail!(RequestError::BucketNotEmpty),
            Some(true) => Ok(()),
        }
    }

    pub(crate) async fn cors_override(&self, bucket: &str) -> Result<Option<CorsConfiguration>> {
        self.db.get_bucket_cors(bucket).await
    }

    pub(crate) async fn set_cors(
        &self,
        bucket: &str,
        cors: Option<&CorsConfiguration>,
    ) -> Result<()> {
        self.require_bucket(bucket).await?;
        match cors {
            Some(cors) => self.db.set_bucket_cors(bucket, cors).await?,
            None => self.db.delete_bucket_cors(bucket).await?,
        };
        Ok(())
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

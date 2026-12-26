use super::Engine;
use crate::model::{ObjectHead, ObjectKey, Tags, VersionId};
use anyhow::Result;

impl Engine {
    pub(crate) async fn bucket_tags(&self, bucket: &str) -> Result<Tags> {
        self.db.bucket_tags(bucket).await
    }

    pub(crate) async fn set_bucket_tags(&self, bucket: &str, tags: &Tags) -> Result<()> {
        self.db.set_bucket_tags(bucket, tags).await
    }

    pub(crate) async fn tagged_object(&self, object: ObjectKey<'_>) -> Result<(ObjectHead, Tags)> {
        self.db.tagged_object(object).await
    }

    pub(crate) async fn set_object_tags(
        &self,
        object: ObjectKey<'_>,
        tags: &Tags,
    ) -> Result<Option<VersionId>> {
        self.db.set_object_tags(object, tags).await
    }
}

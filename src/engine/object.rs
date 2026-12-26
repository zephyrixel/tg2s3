use super::Engine;
use crate::db::{Db, Put};
use crate::engine::UploadInput;
use crate::limits::check_size;
use crate::model::{DeleteTarget, Deleted, ObjectCondition, ObjectMetadata, ObjectRecord};
use crate::request_error::RequestError;
use anyhow::Result;
use uuid::Uuid;

// An ordinary PUT cannot be resumed. If its future is cancelled, release
// the internal upload too; already-published names are never touched.
struct PendingPut {
    db: Db,
    id: Option<String>,
}

impl Drop for PendingPut {
    fn drop(&mut self) {
        if let Some(id) = self.id.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let db = self.db.clone();
            runtime.spawn(async move {
                if let Err(error) = db.abort_upload(&id).await {
                    tracing::error!(
                        upload_id = id,
                        error = crate::diagnostic(&error),
                        "failed to abort cancelled PUT"
                    );
                }
            });
        }
    }
}

impl Engine {
    pub async fn put_object(
        &self,
        bucket: &str,
        key: &str,
        mut body: UploadInput,
        metadata: ObjectMetadata,
        condition: ObjectCondition,
    ) -> Result<ObjectRecord> {
        body.checksums.prepare(None)?;
        check_size(body.length, self.config.max_object_size)?;
        self.db.check_write(bucket, key, &condition).await?;
        let _permit = self.limits.admission.acquire().await?;
        self.put_admitted(bucket, key, body, metadata, &condition)
            .await
    }

    pub(super) async fn put_admitted(
        &self,
        bucket: &str,
        key: &str,
        body: UploadInput,
        metadata: ObjectMetadata,
        condition: &ObjectCondition,
    ) -> Result<ObjectRecord> {
        let destination = self.stores.for_bucket(bucket)?;
        let upload_id = format!("put-{}", Uuid::new_v4());
        let mut pending = PendingPut {
            db: self.db.clone(),
            id: Some(upload_id.clone()),
        };
        self.db.reserve_put(&upload_id, bucket, key).await?;
        let target = Put {
            metadata,
            condition: condition.clone(),
        };
        let result = self
            .store_upload(destination, bucket, &upload_id, target, body)
            .await;
        if result.is_err()
            && let Err(error) = self.db.abort_upload(&upload_id).await
        {
            tracing::error!(
                upload_id,
                error = crate::diagnostic(&error),
                "failed to abort failed PUT"
            );
        }
        pending.id = None;
        result
    }

    pub async fn get_object(&self, bucket: &str, key: &str) -> Result<ObjectRecord> {
        self.require_bucket(bucket).await?;
        let object = self
            .db
            .get_object(bucket, key)
            .await?
            .ok_or(RequestError::NoSuchKey)?;
        validate_object_layout(&object)?;
        Ok(object)
    }

    pub(crate) async fn delete_target(
        &self,
        bucket: &str,
        target: DeleteTarget,
    ) -> Result<Deleted> {
        self.db.delete_target(bucket, target).await
    }

    pub(crate) async fn delete_targets(
        &self,
        bucket: &str,
        targets: &[DeleteTarget],
    ) -> Result<Vec<Result<Deleted, RequestError>>> {
        self.db.delete_targets(bucket, targets).await
    }

    pub async fn delete_object(
        &self,
        bucket: &str,
        key: &str,
        condition: &ObjectCondition,
    ) -> Result<bool> {
        self.db.delete_object(bucket, key, condition).await
    }
}

pub(super) fn validate_object_layout(object: &ObjectRecord) -> Result<()> {
    crate::model::validate_coverage(&object.blocks, &(0..object.size), object.size).map(drop)
}

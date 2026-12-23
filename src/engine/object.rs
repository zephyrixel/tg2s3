use super::{Engine, now};
use crate::db::Db;
use crate::engine::UploadInput;
use crate::limits::check_size;
use crate::model::{ObjectCondition, ObjectMetadata, ObjectRecord, UploadRecord};
use crate::request_error::RequestError;
use anyhow::{Result, anyhow, bail};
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
        self.require_bucket(bucket).await?;
        body.checksums.prepare(None)?;
        check_size(body.length, self.config.max_object_size)?;
        if !condition.allows(self.db.etag(bucket, key).await?.as_deref()) {
            bail!(RequestError::PreconditionFailed);
        }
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
        let upload_id = format!("put-{}", Uuid::new_v4());
        let mut pending = PendingPut {
            db: self.db.clone(),
            id: Some(upload_id.clone()),
        };
        self.db
            .create_upload(&UploadRecord {
                upload_id: upload_id.clone(),
                bucket: bucket.to_string(),
                key: key.to_string(),
                metadata,
                kind: "put".to_string(),
                created_at: now(),
            })
            .await?;
        let result = async {
            let part = self.store_part(bucket, &upload_id, 0, body).await?;
            let etag = part.etag.clone();
            self.db
                .commit_upload(&upload_id, part.size, &etag, vec![part], condition)
                .await?
                .ok_or_else(|| anyhow!("upload disappeared"))
        }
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
            .ok_or_else(|| anyhow!(RequestError::NoSuchKey))?;
        validate_object_layout(&object)?;
        Ok(object)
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

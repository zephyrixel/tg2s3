use super::Engine;
use crate::db::UploadTarget;
use crate::engine::UploadInput;
use anyhow::Result;

impl Engine {
    pub(super) async fn store_upload<T: UploadTarget>(
        &self,
        bucket: &str,
        upload_id: &str,
        target: T,
        body: UploadInput,
    ) -> Result<T::Output> {
        let context = crate::transfer::UploadContext::new(
            &self.db,
            upload_id,
            self.stores.for_bucket(bucket)?,
            self.config.clone(),
            self.limits.clone(),
            self.upload_slots.clone(),
            self.send_slots.clone(),
        );
        crate::transfer::upload(&context, bucket, upload_id, target, body).await
    }
}

use super::Engine;
use crate::block_store::Store;
use crate::db::UploadTarget;
use crate::engine::UploadInput;
use anyhow::Result;

impl Engine {
    pub(super) async fn store_upload<T: UploadTarget>(
        &self,
        destination: &Store,
        bucket: &str,
        upload_id: &str,
        target: T,
        body: UploadInput,
    ) -> Result<T::Output> {
        let context = crate::transfer::UploadContext::new(
            &self.db,
            upload_id,
            destination,
            self.config.clone(),
            self.limits.clone(),
            self.upload_slots.clone(),
            self.send_slots.clone(),
        );
        crate::transfer::upload(&context, bucket, upload_id, target, body).await
    }
}

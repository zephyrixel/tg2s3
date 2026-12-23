use super::Engine;
use crate::engine::UploadInput;
use crate::model::PartRecord;
use anyhow::Result;

impl Engine {
    pub(super) async fn store_part(
        &self,
        bucket: &str,
        upload_id: &str,
        part_number: i32,
        body: UploadInput,
    ) -> Result<PartRecord> {
        let context = crate::transfer::UploadContext::new(
            &self.db,
            upload_id,
            self.stores.for_bucket(bucket)?,
            self.config.clone(),
            self.limits.clone(),
            self.upload_slots.clone(),
        );
        let part = crate::transfer::upload(&context, upload_id, part_number, body).await?;
        self.db.save_part(&part, None).await?;
        context.adopted();
        Ok(part)
    }
}

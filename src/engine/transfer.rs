use super::Engine;
use crate::engine::WriteStream;
use crate::model::PartRecord;
use anyhow::Result;

impl Engine {
    pub(super) async fn store_part(
        &self,
        upload_id: &str,
        part_number: i32,
        body: WriteStream,
        expected_length: Option<i64>,
    ) -> Result<PartRecord> {
        let context = crate::transfer::UploadContext::new(
            &self.db,
            upload_id,
            &self.telegram,
            self.config.clone(),
            self.limits.clone(),
            self.upload_slots.clone(),
        );
        let part = crate::transfer::upload(&context, upload_id, part_number, body, expected_length)
            .await?;
        self.db
            .replace_part(upload_id, part_number, part.size, &part.etag, &part.blocks)
            .await?;
        context.adopted();
        Ok(part)
    }
}

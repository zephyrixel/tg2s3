use super::Engine;
use crate::db::ObjectRead;
use crate::limits::AdmissionPermit;
use anyhow::{Result, anyhow};
use bytes::Bytes;
use futures_util::Stream;

impl Engine {
    pub(crate) async fn open_read(&self, bucket: &str, key: &str) -> Result<ObjectRead> {
        self.require_bucket(bucket).await?;
        let read = self
            .db
            .pin_object(bucket, key)
            .await?
            .ok_or_else(|| anyhow!("NoSuchKey"))?;
        super::object::validate_object_layout(&read.object)?;
        Ok(read)
    }

    pub(crate) fn range_stream(
        &self,
        read: ObjectRead,
        start: i64,
        end: i64,
        admission_permit: Option<AdmissionPermit>,
    ) -> impl Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
        crate::transfer::range_stream(
            self.telegram.clone(),
            self.download_slots.clone(),
            read.object.blocks,
            read.pin,
            (start, end),
            admission_permit,
            self.limits.clone(),
        )
    }
}

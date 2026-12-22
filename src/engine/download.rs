use super::Engine;
use crate::db::ObjectRead;
use crate::limits::AdmissionPermit;
use crate::model::ObjectHead;
use anyhow::Result;
use bytes::Bytes;
use futures_util::Stream;
use std::ops::Range;

pub(crate) struct OpenRead {
    pub snapshot: ObjectRead,
    permit: AdmissionPermit,
}

impl Engine {
    pub(crate) async fn head_object(&self, bucket: &str, key: &str) -> Result<ObjectHead> {
        self.require_bucket(bucket).await?;
        self.db.object_head(bucket, key).await
    }

    pub(crate) async fn open_read(
        &self,
        bucket: &str,
        key: &str,
        select: impl FnOnce(&ObjectHead) -> Result<Range<i64>>,
    ) -> Result<OpenRead> {
        self.require_bucket(bucket).await?;
        let permit = self.limits.admission.acquire().await?;
        let snapshot = self.db.pin_object(bucket, key, select).await?;
        Ok(OpenRead { snapshot, permit })
    }

    pub(crate) fn range_stream(
        &self,
        read: OpenRead,
    ) -> impl Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
        let ObjectRead {
            blocks, pin, range, ..
        } = read.snapshot;
        crate::transfer::range_stream(
            self.telegram.clone(),
            self.download_slots.clone(),
            blocks,
            pin,
            range,
            read.permit,
            self.limits.clone(),
        )
    }
}

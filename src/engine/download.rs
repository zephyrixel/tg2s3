use super::Engine;
use crate::db::ObjectRead;
use crate::limits::AdmissionPermit;
use crate::model::{ObjectHead, StoredPart};
use anyhow::Result;
use bytes::Bytes;
use futures_util::Stream;
use std::ops::Range;

pub(crate) struct OpenRead {
    pub snapshot: ObjectRead,
    permit: AdmissionPermit,
}

impl Engine {
    pub(crate) async fn head_object(
        &self,
        bucket: &str,
        key: &str,
        part: Option<i32>,
    ) -> Result<ObjectHead> {
        self.require_bucket(bucket).await?;
        self.db.object_head(bucket, key, part).await
    }

    pub(crate) async fn object_attributes(
        &self,
        bucket: &str,
        key: &str,
        marker: i32,
        limit: usize,
    ) -> Result<(ObjectHead, Vec<StoredPart>)> {
        self.require_bucket(bucket).await?;
        self.db.object_attributes(bucket, key, marker, limit).await
    }

    pub(crate) async fn open_read(
        &self,
        bucket: &str,
        key: &str,
        part: Option<i32>,
        select: impl FnOnce(&ObjectHead) -> Result<Range<i64>>,
    ) -> Result<OpenRead> {
        self.require_bucket(bucket).await?;
        let permit = self.limits.admission.acquire().await?;
        let snapshot = self.db.pin_object(bucket, key, part, select).await?;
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

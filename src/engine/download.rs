use super::{Engine, UploadInput};
use crate::db::ObjectRead;
use crate::limits::AdmissionPermit;
use crate::model::{ObjectHead, StoredPart};
use crate::transfer::ReadMode;
use anyhow::Result;
use bytes::Bytes;
use futures_util::{Stream, TryStreamExt};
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
        self.stream_read(
            read.snapshot,
            ReadMode::Client {
                _permit: read.permit,
            },
        )
    }

    // A copy is one transfer. The upload owns its permit until Telegram
    // acknowledges the last send, even if the source reached EOF earlier.
    pub(super) fn copy_input(&self, read: OpenRead) -> UploadInput {
        let range = &read.snapshot.range;
        let size = range.end - range.start;
        let stream = self
            .stream_read(read.snapshot, ReadMode::Copy)
            .map_err(anyhow::Error::from);
        UploadInput {
            copy_permit: Some(read.permit),
            ..UploadInput::new(Box::pin(stream), Some(size))
        }
    }

    fn stream_read(
        &self,
        snapshot: ObjectRead,
        mode: ReadMode,
    ) -> impl Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
        crate::transfer::range_stream(
            self.stores.clone(),
            self.download_slots.clone(),
            snapshot,
            mode,
            self.limits.clone(),
        )
    }
}

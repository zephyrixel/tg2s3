use super::Engine;
use crate::db::ObjectRead;
use crate::limits::AdmissionPermit;
use crate::model::ObjectRecord;
use crate::request_error::RequestError;
use anyhow::{Result, anyhow};
use bytes::Bytes;
use futures_util::Stream;

pub(crate) struct OpenRead {
    snapshot: ObjectRead,
    permit: Option<AdmissionPermit>,
}

impl OpenRead {
    pub(crate) fn object(&self) -> &ObjectRecord {
        &self.snapshot.object
    }
}

impl Engine {
    pub(crate) async fn open_read(
        &self,
        bucket: &str,
        key: &str,
        downloads_body: bool,
    ) -> Result<OpenRead> {
        self.require_bucket(bucket).await?;
        let permit = if downloads_body {
            Some(self.limits.admission.acquire().await?)
        } else {
            None
        };
        let read = self
            .db
            .pin_object(bucket, key)
            .await?
            .ok_or_else(|| anyhow!(RequestError::NoSuchKey))?;
        super::object::validate_object_layout(&read.object)?;
        Ok(OpenRead {
            snapshot: read,
            permit,
        })
    }

    pub(crate) fn range_stream(
        &self,
        read: OpenRead,
        start: i64,
        end: i64,
    ) -> impl Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
        crate::transfer::range_stream(
            self.telegram.clone(),
            self.download_slots.clone(),
            read.snapshot.object.blocks,
            read.snapshot.pin,
            (start, end),
            read.permit,
            self.limits.clone(),
        )
    }
}

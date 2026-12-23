use super::{Engine, MAX_MULTIPART_PARTS, UploadInput};
use crate::checksum::{Algorithm, ChecksumSpec};
use crate::limits::check_size;
use crate::model::{
    MultipartPage, MultipartSearch, ObjectMetadata, PartListing, PartRecord, UploadRecord,
    common_prefix, key_successor,
};
use crate::request_error::RequestError;
use anyhow::{Result, ensure};
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

impl Engine {
    pub async fn create_multipart(
        &self,
        bucket: &str,
        key: &str,
        metadata: ObjectMetadata,
    ) -> Result<String> {
        self.require_bucket(bucket).await?;
        let initiated = SystemTime::now().duration_since(UNIX_EPOCH)?;
        let created_at = i64::try_from(initiated.as_secs())?;
        // A client may continue from an upload that completed or was aborted
        // after the previous page. The opaque ID carries its original sort key.
        let upload_id = format!(
            "m-{created_at:016x}-{:08x}-{}",
            initiated.subsec_nanos(),
            Uuid::new_v4().simple()
        );
        self.db
            .create_upload_with_ttl(
                &UploadRecord {
                    upload_id: upload_id.clone(),
                    bucket: bucket.to_string(),
                    key: key.to_string(),
                    metadata,
                    kind: "multipart".to_string(),
                    created_at,
                },
                self.config.multipart_ttl_hours,
            )
            .await?;
        Ok(upload_id)
    }

    pub async fn upload_part(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        part_number: i32,
        mut body: UploadInput,
    ) -> Result<PartRecord> {
        let _lease = self.db.pin_upload(upload_id)?;
        let algorithm = self
            .part_algorithm(bucket, key, upload_id, part_number)
            .await?;
        body.checksums.prepare(algorithm)?;
        check_size(body.length, self.config.max_object_size)?;
        let _permit = self.limits.admission.acquire().await?;
        self.store_part(bucket, upload_id, part_number, body).await
    }

    pub(crate) async fn list_parts(
        &self,
        bucket: &str,
        key: &str,
        upload: &str,
        marker: i32,
        limit: usize,
    ) -> Result<(Option<ChecksumSpec>, Vec<PartListing>)> {
        self.require_bucket(bucket).await?;
        let (spec, mut parts) = self
            .db
            .part_page(bucket, key, upload, marker, limit.saturating_add(1))
            .await?;
        if limit == 0 {
            parts.clear();
        }
        Ok((spec, parts))
    }

    pub(crate) async fn list_uploads(
        &self,
        bucket: &str,
        request: MultipartSearch<'_>,
    ) -> Result<MultipartPage> {
        self.require_bucket(bucket).await?;
        let mut page = MultipartPage {
            uploads: Vec::new(),
            common_prefixes: Vec::new(),
            next: None,
        };
        if request.limit == 0 {
            return Ok(page);
        }
        let mut lower = request.marker.to_string();
        let mut after = if let Some(id) = request.upload_id_marker {
            let timestamp = if let Some(timestamp) = upload_id_timestamp(id) {
                Some(timestamp)
            } else {
                // Older IDs do not encode a timestamp; resolve a live legacy
                // marker from the catalog. A removed legacy ID is key-only.
                self.db
                    .get_upload(id)
                    .await?
                    .filter(|upload| {
                        upload.kind == "multipart"
                            && upload.bucket == bucket
                            && upload.key == request.marker
                    })
                    .map(|upload| upload.created_at)
            };
            timestamp.map(|timestamp| (timestamp, id.to_owned()))
        } else {
            None
        };
        let mut inclusive = false;
        let mut last = None;
        const BATCH: usize = 128;
        'fetch: loop {
            let rows = self
                .db
                .scan_multipart_uploads(
                    bucket,
                    request.prefix,
                    &lower,
                    inclusive,
                    after
                        .as_ref()
                        .map(|(timestamp, id)| (*timestamp, id.as_str())),
                    BATCH,
                )
                .await?;
            let count = rows.len();
            for upload in rows {
                // The previous row may have jumped beyond an entire prefix
                // within this batch. Do not re-emit it on the next iteration.
                if upload.key < lower
                    || (upload.key == lower
                        && !inclusive
                        && after.as_ref().is_none_or(|(ts, id)| {
                            (upload.created_at, upload.upload_id.as_str()) <= (*ts, id.as_str())
                        }))
                {
                    continue;
                }
                if let Some(prefix) = common_prefix(&upload.key, request.prefix, request.delimiter)
                {
                    if prefix.as_str() > request.marker {
                        if page.uploads.len() + page.common_prefixes.len() == request.limit {
                            page.next = last;
                            break 'fetch;
                        }
                        last = Some((prefix.clone(), None));
                        page.common_prefixes.push(prefix.clone());
                    }
                    let Some(successor) = key_successor(&prefix) else {
                        break 'fetch;
                    };
                    lower = successor;
                    inclusive = true;
                    after = None;
                } else {
                    if page.uploads.len() + page.common_prefixes.len() == request.limit {
                        page.next = last;
                        break 'fetch;
                    }
                    lower = upload.key.clone();
                    after = Some((upload.created_at, upload.upload_id.clone()));
                    inclusive = false;
                    last = Some((upload.key.clone(), Some(upload.upload_id.clone())));
                    page.uploads.push(upload);
                }
            }
            if count < BATCH {
                break;
            }
        }
        Ok(page)
    }

    pub(super) async fn part_algorithm(
        &self,
        bucket: &str,
        key: &str,
        upload: &str,
        number: i32,
    ) -> Result<Option<Algorithm>> {
        ensure!(
            (1..=MAX_MULTIPART_PARTS as i32).contains(&number),
            RequestError::InvalidArgument
        );
        self.require_bucket(bucket).await?;
        self.db.part_algorithm(bucket, key, upload, number).await
    }

    pub(super) async fn require_upload(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> Result<Option<ChecksumSpec>> {
        self.require_bucket(bucket).await?;
        let upload = self
            .db
            .get_upload(upload_id)
            .await?
            .filter(|u| u.kind == "multipart" && u.bucket == bucket && u.key == key)
            .ok_or(RequestError::NoSuchUpload)?;
        Ok(upload.metadata.checksum_spec)
    }

    pub async fn abort_multipart(&self, bucket: &str, key: &str, upload_id: &str) -> Result<bool> {
        self.require_upload(bucket, key, upload_id).await?;
        self.db.abort_upload(upload_id).await
    }
}

fn upload_id_timestamp(id: &str) -> Option<i64> {
    let (seconds, tail) = id.strip_prefix("m-")?.split_once('-')?;
    let (nanos, nonce) = tail.split_once('-')?;
    if seconds.len() != 16
        || nanos.len() != 8
        || nonce.len() != 32
        || !nanos
            .bytes()
            .chain(nonce.bytes())
            .all(|c| c.is_ascii_hexdigit())
    {
        return None;
    }
    i64::from_str_radix(seconds, 16).ok()
}

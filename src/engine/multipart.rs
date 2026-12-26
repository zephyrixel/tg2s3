use super::{Engine, MAX_MULTIPART_PARTS, UploadInput};
use crate::block_store::Store;
use crate::checksum::{Algorithm, ChecksumSpec};
use crate::limits::check_size;
use crate::model::{
    ListEntry, MultipartPage, MultipartSearch, PartListing, PartRecord, UploadMetadata,
    UploadRecord,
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
        metadata: UploadMetadata,
    ) -> Result<String> {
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
                Some(self.stores.for_bucket(bucket)?.id),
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
        let (destination, algorithm) = self
            .part_destination(bucket, key, upload_id, part_number)
            .await?;
        body.checksums.prepare(algorithm)?;
        check_size(body.length, self.config.max_object_size)?;
        let _permit = self.limits.admission.acquire().await?;
        self.store_upload(
            destination,
            bucket,
            upload_id,
            crate::db::Part(part_number),
            body,
        )
        .await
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
        let after = match request.upload_id_marker {
            Some(id) if request.limit > 0 => Some((
                upload_id_timestamp(id).ok_or(RequestError::InvalidArgument)?,
                id,
            )),
            _ => None,
        };
        let page = self.db.list_uploads(bucket, request, after).await?;
        let mut result = MultipartPage {
            uploads: Vec::new(),
            common_prefixes: Vec::new(),
            next: None,
        };
        if page.truncated
            && let Some(last) = page.entries.last()
        {
            result.next = Some(match last {
                ListEntry::Prefix(dir) => (dir.clone(), None),
                ListEntry::Value(u) => (u.key.clone(), Some(u.upload_id.clone())),
            });
        }
        for entry in page.entries {
            match entry {
                ListEntry::Prefix(dir) => result.common_prefixes.push(dir),
                ListEntry::Value(u) => result.uploads.push(u),
            }
        }
        Ok(result)
    }

    pub(super) async fn part_destination(
        &self,
        bucket: &str,
        key: &str,
        upload: &str,
        number: i32,
    ) -> Result<(&Store, Option<Algorithm>)> {
        ensure!(
            (1..=MAX_MULTIPART_PARTS as i32).contains(&number),
            RequestError::InvalidArgument
        );
        let spec = self
            .db
            .upload_spec(bucket, key, upload, Some(number))
            .await?;
        // Old uploads with conflicting placements may still complete or abort.
        // Never guess a destination for additional bytes.
        let id = spec.target_storage_id.ok_or(RequestError::InvalidRequest)?;
        Ok((self.stores.by_id(id)?, spec.checksum.map(|c| c.algorithm)))
    }

    pub async fn abort_multipart(&self, bucket: &str, key: &str, upload_id: &str) -> Result<bool> {
        self.db.upload_spec(bucket, key, upload_id, None).await?;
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

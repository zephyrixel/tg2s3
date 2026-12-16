use super::{Engine, MAX_MULTIPART_PARTS, MIN_MULTIPART_PART, now};
use crate::engine::WriteStream;
use crate::limits::check_size;
use crate::model::{
    MultipartCompletion, MultipartPage, MultipartSearch, ObjectCondition, ObjectMetadata,
    PartListing, PartRecord, UploadRecord, common_prefix, key_successor, normalize_etag,
};
use crate::request_error::RequestError;
use anyhow::{Result, anyhow, bail};
use md5::{Digest, Md5};
use sha2::Sha256;
use std::collections::HashMap;
use uuid::Uuid;

impl Engine {
    pub async fn create_multipart(
        &self,
        bucket: &str,
        key: &str,
        metadata: ObjectMetadata,
    ) -> Result<String> {
        self.require_bucket(bucket).await?;
        let upload_id = Uuid::new_v4().to_string();
        self.db
            .create_upload(&UploadRecord {
                upload_id: upload_id.clone(),
                bucket: bucket.to_string(),
                key: key.to_string(),
                metadata,
                kind: "multipart".to_string(),
                created_at: now(),
            })
            .await?;
        Ok(upload_id)
    }

    pub async fn upload_part(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        part_number: i32,
        body: WriteStream,
        expected_length: Option<i64>,
    ) -> Result<PartRecord> {
        if !(1..=10_000).contains(&part_number) {
            return Err(anyhow::anyhow!(RequestError::InvalidArgument)
                .context("part number must be between 1 and 10,000"));
        }
        self.require_upload(bucket, key, upload_id).await?;
        check_size(expected_length, self.config.max_object_size)?;
        let _permit = self.limits.admission.acquire().await?;
        let (part, size) = self
            .upload_stream(upload_id, part_number, body, expected_length)
            .await?;
        let released_blocks = match self
            .db
            .replace_part(upload_id, part_number, size, &part.etag, &part.blocks)
            .await
        {
            Ok(released_blocks) => released_blocks,
            Err(error) => {
                crate::transfer::cleanup_block_refs(&self.db, &self.telegram, part.blocks.clone())
                    .await;
                return Err(error);
            }
        };
        self.reclaim_blocks(released_blocks);
        Ok(PartRecord {
            upload_id: upload_id.to_string(),
            part_number,
            size,
            etag: part.etag,
            blocks: part.blocks,
        })
    }

    pub async fn complete_multipart(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        requested: &[(i32, String)],
        condition: &ObjectCondition,
    ) -> Result<MultipartCompletion> {
        self.require_bucket(bucket).await?;
        if requested.is_empty() || requested.len() > MAX_MULTIPART_PARTS {
            bail!(RequestError::InvalidPart);
        }
        if requested.windows(2).any(|pair| pair[0].0 >= pair[1].0) {
            bail!(RequestError::InvalidPartOrder);
        }
        let fingerprint = hex::encode(Sha256::digest(serde_json::to_vec(&(
            requested,
            &condition.if_match,
            &condition.if_none_match,
        ))?));
        if let Some(receipt) = self
            .db
            .multipart_receipt(upload_id, bucket, key, &fingerprint)
            .await?
        {
            return Ok(receipt);
        }

        let result = self
            .complete_live_upload(bucket, key, upload_id, requested, condition, &fingerprint)
            .await;
        match result {
            Ok(receipt) => Ok(receipt),
            Err(error) => {
                // Another identical completion may have consumed the upload
                // between our metadata/part reads and the publication commit.
                match self
                    .db
                    .multipart_receipt(upload_id, bucket, key, &fingerprint)
                    .await?
                {
                    Some(receipt) => Ok(receipt),
                    None => Err(error),
                }
            }
        }
    }

    async fn complete_live_upload(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        requested: &[(i32, String)],
        condition: &ObjectCondition,
        fingerprint: &str,
    ) -> Result<MultipartCompletion> {
        self.require_upload(bucket, key, upload_id).await?;
        let stored = self.db.get_parts(upload_id, false).await?;
        // S3 allows completing with a subset of the uploaded parts; unused
        // parts are released by the commit transaction.
        let mut stored_by_number: HashMap<i32, PartRecord> = stored
            .into_iter()
            .map(|part| (part.part_number, part))
            .collect();
        let mut ordered = Vec::with_capacity(requested.len());
        let mut total_size = 0_i64;
        let mut composite = Md5::new();
        for (index, (part_number, requested_etag)) in requested.iter().enumerate() {
            let part = stored_by_number
                .remove(part_number)
                .ok_or_else(|| anyhow!(RequestError::InvalidPart))?;
            if normalize_etag(&part.etag) != normalize_etag(requested_etag) {
                bail!(RequestError::InvalidPart);
            }
            if index + 1 != requested.len() && part.size < MIN_MULTIPART_PART {
                bail!(RequestError::EntityTooSmall);
            }
            let digest = hex::decode(normalize_etag(&part.etag))
                .map_err(|_| anyhow!(RequestError::InvalidPart))?;
            if digest.len() != 16 {
                bail!(RequestError::InvalidPart);
            }
            composite.update(digest);
            total_size = total_size
                .checked_add(part.size)
                .ok_or_else(|| anyhow!("multipart object is too large"))?;
            if total_size > self.config.max_object_size {
                bail!(RequestError::EntityTooLarge);
            }
            ordered.push(part);
        }
        let etag = format!("{:x}-{}", composite.finalize(), requested.len());
        let (object, released_blocks) = self
            .db
            .publish_upload(
                upload_id,
                total_size,
                &etag,
                &ordered,
                condition,
                Some(fingerprint),
            )
            .await?
            .ok_or_else(|| anyhow!(RequestError::NoSuchUpload))?;
        self.reclaim_blocks(released_blocks);
        Ok(MultipartCompletion {
            bucket: object.bucket,
            key: object.key,
            etag: object.etag,
        })
    }

    pub(crate) async fn list_parts(
        &self,
        bucket: &str,
        key: &str,
        upload: &str,
        marker: i32,
        limit: usize,
    ) -> Result<Vec<PartListing>> {
        let mut parts = self
            .db
            .part_page(bucket, key, upload, marker, limit.saturating_add(1))
            .await?;
        if limit == 0 {
            parts.clear();
        }
        Ok(parts)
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
        let mut after_id = request.upload_id_marker.map(str::to_owned);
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
                    after_id.as_deref(),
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
                        && after_id.as_ref().is_none_or(|id| upload.upload_id <= *id))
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
                    after_id = None;
                } else {
                    if page.uploads.len() + page.common_prefixes.len() == request.limit {
                        page.next = last;
                        break 'fetch;
                    }
                    lower = upload.key.clone();
                    after_id = Some(upload.upload_id.clone());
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

    async fn require_upload(&self, bucket: &str, key: &str, upload_id: &str) -> Result<()> {
        self.require_bucket(bucket).await?;
        if self.db.get_upload(upload_id).await?.is_some_and(|upload| {
            upload.kind == "multipart" && upload.bucket == bucket && upload.key == key
        }) {
            Ok(())
        } else {
            bail!(RequestError::NoSuchUpload)
        }
    }

    pub async fn abort_multipart(&self, bucket: &str, key: &str, upload_id: &str) -> Result<bool> {
        self.require_upload(bucket, key, upload_id).await?;
        let released_blocks = self.db.abort_upload_with_blocks(upload_id).await?;
        let Some(released_blocks) = released_blocks else {
            return Ok(false);
        };
        self.reclaim_blocks(released_blocks);
        Ok(true)
    }
}

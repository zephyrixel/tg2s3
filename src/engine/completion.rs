use super::{Engine, MAX_MULTIPART_PARTS, MIN_MULTIPART_PART};
use crate::checksum::{Checksum, ChecksumSpec, Kind};
use crate::model::{CompletionRequest, MultipartCompletion, ObjectCondition, PartRecord};
use crate::request_error::RequestError;
use anyhow::{Result, anyhow, bail};
use md5::{Digest, Md5};
use sha2::Sha256;

impl CompletionRequest {
    fn has_checksums(&self) -> bool {
        self.checksum.is_some()
            || self.kind.is_some()
            || self.parts.iter().any(|part| part.checksum.is_some())
    }
}

impl Engine {
    pub async fn complete_multipart(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        request: &CompletionRequest,
        condition: &ObjectCondition,
    ) -> Result<MultipartCompletion> {
        self.require_bucket(bucket).await?;
        let requested = &request.parts;
        if requested.is_empty() || requested.len() > MAX_MULTIPART_PARTS {
            bail!(RequestError::InvalidPart);
        }
        if requested
            .windows(2)
            .any(|pair| pair[0].number >= pair[1].number)
        {
            bail!(RequestError::InvalidPartOrder);
        }
        let header = |tag: &s3s::dto::ETagCondition| tag.to_http_header();
        let if_match = condition.if_match.as_ref().map(header).transpose()?;
        let if_none_match = condition.if_none_match.as_ref().map(header).transpose()?;
        let fingerprint = Sha256::digest(serde_json::to_vec(&(
            request,
            if_match.as_ref().map(|v| v.as_bytes()),
            if_none_match.as_ref().map(|v| v.as_bytes()),
        ))?);
        let result = self
            .complete_live_upload(bucket, key, upload_id, request, condition, &fingerprint)
            .await;
        match result {
            Ok(receipt) => Ok(receipt),
            Err(error) => {
                // Only a replay or concurrent completion needs a receipt lookup.
                // The normal success path already has the result.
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
        request: &CompletionRequest,
        condition: &ObjectCondition,
        fingerprint: &[u8],
    ) -> Result<MultipartCompletion> {
        let _lease = self.db.pin_upload(upload_id)?;
        let spec = self
            .db
            .upload_spec(bucket, key, upload_id, None)
            .await?
            .checksum;
        let requested = &request.parts;
        // Both lists are in ascending part-number order. A single pass
        // selects the requested subset before any blocks are loaded.
        let mut stored = self.db.part_metadata(upload_id, false).await?.into_iter();
        let mut ordered = Vec::with_capacity(requested.len());
        let mut total_size = 0_i64;
        let mut composite = Md5::new();
        for (index, item) in requested.iter().enumerate() {
            let part = stored
                .find(|part| part.part_number == item.number)
                .ok_or_else(|| anyhow!(RequestError::InvalidPart))?;
            if part.etag != item.etag {
                bail!(RequestError::InvalidPart);
            }
            if let Some((algorithm, value)) = &item.checksum
                && !part
                    .checksum
                    .as_ref()
                    .is_some_and(|c| c.spec.algorithm == *algorithm && c.value == *value)
            {
                bail!(RequestError::InvalidPart);
            }
            if index + 1 != requested.len() && part.size < MIN_MULTIPART_PART {
                bail!(RequestError::EntityTooSmall);
            }
            let mut digest = [0; 16];
            hex::decode_to_slice(&part.etag, &mut digest)
                .map_err(|_| anyhow!(RequestError::InvalidPart))?;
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
        if request.size.is_some_and(|size| size != total_size) {
            bail!(RequestError::InvalidRequest);
        }
        let checksum = completion_checksum(spec, request, &ordered)?;
        self.db.load_part_blocks(upload_id, &mut ordered).await?;
        let object = self
            .db
            .publish_upload(
                upload_id,
                total_size,
                &etag,
                ordered,
                condition,
                Some((fingerprint, checksum)),
            )
            .await?
            .ok_or_else(|| anyhow!(RequestError::NoSuchUpload))?;
        Ok(MultipartCompletion {
            version_id: object.version_id,
            checksum: object.metadata.checksum,
            bucket: object.bucket,
            key: object.key,
            etag: object.etag,
        })
    }
}

fn completion_checksum(
    spec: Option<ChecksumSpec>,
    request: &CompletionRequest,
    parts: &[PartRecord],
) -> Result<Option<Checksum>> {
    let explicit = spec.is_some() || request.has_checksums();
    let spec = match spec {
        Some(spec) => spec,
        None => {
            let first = parts[0]
                .checksum
                .as_ref()
                .ok_or(RequestError::InvalidPart)?;
            ChecksumSpec::multipart(first.spec.algorithm, request.kind)?
        }
    };
    if (explicit || spec.kind == Kind::Composite)
        && parts
            .iter()
            .enumerate()
            .any(|(i, p)| p.part_number != i as i32 + 1)
    {
        bail!(RequestError::InvalidPartOrder);
    }
    if request.kind.is_some_and(|kind| kind != spec.kind) {
        bail!(RequestError::BadDigest);
    }
    let checksum = spec.combine(parts.iter().map(|p| (p.size, p.checksum.as_ref())))?;
    if let Some((algorithm, expected)) = &request.checksum {
        let raw = checksum
            .value
            .split_once('-')
            .map_or(checksum.value.as_str(), |(value, _)| value);
        if spec.algorithm != *algorithm || (checksum.value != *expected && raw != expected) {
            bail!(RequestError::BadDigest);
        }
    }
    Ok(Some(checksum))
}

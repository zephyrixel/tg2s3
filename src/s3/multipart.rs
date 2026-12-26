use super::list::{ListEncoding, page_limit};
use super::{
    Engine, Reply, RequestError, S3Request, S3Response, body, headers, metadata, timestamp,
};
use crate::checksum::Algorithm;
use crate::model::{
    CompletionRequest, MultipartSearch, ObjectCondition, RequestedPart, UploadMetadata,
};
use anyhow::{Result, bail, ensure};
use s3s::dto::*;

pub(super) async fn create(
    engine: &Engine,
    req: S3Request<CreateMultipartUploadInput>,
) -> Reply<CreateMultipartUploadOutput> {
    let spec = headers::multipart_spec(&req.headers)?;
    let i = req.input;
    let metadata = UploadMetadata {
        object: metadata!(i),
        tags: super::tagging::from_header(i.tagging.as_deref())?,
        checksum_spec: spec,
    };
    let upload_id = engine.create_multipart(&i.bucket, &i.key, metadata).await?;
    Ok(S3Response::new(CreateMultipartUploadOutput {
        bucket: Some(i.bucket),
        key: Some(i.key),
        upload_id: Some(upload_id),
        checksum_algorithm: spec.map(|s| ChecksumAlgorithm::from_static(s.algorithm.name())),
        checksum_type: spec.map(|s| ChecksumType::from_static(s.kind.name())),
        ..Default::default()
    }))
}

pub(super) async fn upload(
    engine: &Engine,
    req: S3Request<UploadPartInput>,
) -> Reply<UploadPartOutput> {
    let i = req.input;
    let input = body::upload_input(&req.headers, i.body, i.content_length, req.trailing_headers)?;
    let part = engine
        .upload_part(&i.bucket, &i.key, &i.upload_id, i.part_number, input)
        .await?;
    let mut output = UploadPartOutput {
        e_tag: Some(ETag::Strong(part.etag)),
        ..Default::default()
    };
    headers::set_checksum!(output, part.checksum);
    Ok(S3Response::new(output))
}

pub(super) async fn abort(
    engine: &Engine,
    req: S3Request<AbortMultipartUploadInput>,
) -> Reply<AbortMultipartUploadOutput> {
    let i = req.input;
    ensure!(
        engine
            .abort_multipart(&i.bucket, &i.key, &i.upload_id)
            .await?,
        RequestError::NoSuchUpload
    );
    Ok(S3Response::new(AbortMultipartUploadOutput::default()))
}

fn requested_part(p: CompletedPart) -> Result<RequestedPart> {
    if p.checksum_md5.is_some()
        || p.checksum_sha512.is_some()
        || p.checksum_xxhash128.is_some()
        || p.checksum_xxhash3.is_some()
        || p.checksum_xxhash64.is_some()
    {
        bail!(RequestError::NotImplemented);
    }
    let mut checksums = [
        (Algorithm::Crc32, p.checksum_crc32),
        (Algorithm::Crc32c, p.checksum_crc32c),
        (Algorithm::Crc64nvme, p.checksum_crc64nvme),
        (Algorithm::Sha1, p.checksum_sha1),
        (Algorithm::Sha256, p.checksum_sha256),
    ]
    .into_iter()
    .filter_map(|(algorithm, value)| value.map(|v| (algorithm, v)));
    let checksum = checksums.next();
    ensure!(checksums.next().is_none(), RequestError::InvalidRequest);
    Ok(RequestedPart {
        number: p.part_number.ok_or(RequestError::InvalidPart)?,
        etag: p
            .e_tag
            .and_then(ETag::into_strong)
            .ok_or(RequestError::InvalidPart)?,
        checksum,
    })
}

pub(super) async fn complete(
    engine: &Engine,
    req: S3Request<CompleteMultipartUploadInput>,
) -> Reply<CompleteMultipartUploadOutput> {
    let i = req.input;
    let parts = i
        .multipart_upload
        .and_then(|u| u.parts)
        .ok_or(RequestError::MalformedXML)?;
    let request = CompletionRequest {
        parts: parts
            .into_iter()
            .map(requested_part)
            .collect::<Result<_>>()?,
        checksum: body::checksum_value(&req.headers)?,
        kind: headers::checksum_kind(&req.headers)?,
        size: i.mpu_object_size,
    };
    let object = engine
        .complete_multipart(
            &i.bucket,
            &i.key,
            &i.upload_id,
            &request,
            &ObjectCondition {
                if_match: i.if_match,
                if_none_match: i.if_none_match,
            },
        )
        .await?;
    let mut output = CompleteMultipartUploadOutput {
        version_id: object.version_id.map(|id| id.to_string()),
        checksum_type: object
            .checksum
            .as_ref()
            .map(|c| ChecksumType::from_static(c.spec.kind.name())),
        location: Some(format!("/{}/{}", object.bucket, object.key)),
        bucket: Some(object.bucket),
        key: Some(object.key),
        e_tag: Some(ETag::Strong(object.etag)),
        ..Default::default()
    };
    headers::set_checksum!(output, object.checksum);
    Ok(S3Response::new(output))
}

pub(super) async fn list_parts(
    engine: &Engine,
    req: S3Request<ListPartsInput>,
) -> Reply<ListPartsOutput> {
    let i = req.input;
    let marker = i.part_number_marker.unwrap_or_default();
    ensure!(marker >= 0, RequestError::InvalidArgument);
    let limit = page_limit(i.max_parts)?;
    let (spec, mut parts) = engine
        .list_parts(&i.bucket, &i.key, &i.upload_id, marker, limit)
        .await?;
    let truncated = parts.len() > limit;
    parts.truncate(limit);
    Ok(S3Response::new(ListPartsOutput {
        checksum_algorithm: spec.map(|s| ChecksumAlgorithm::from_static(s.algorithm.name())),
        checksum_type: spec.map(|s| ChecksumType::from_static(s.kind.name())),
        bucket: Some(i.bucket),
        key: Some(i.key),
        upload_id: Some(i.upload_id),
        part_number_marker: Some(marker),
        next_part_number_marker: parts.last().filter(|_| truncated).map(|p| p.number),
        max_parts: Some(limit as i32),
        is_truncated: Some(truncated),
        parts: Some(
            parts
                .into_iter()
                .map(|p| {
                    let mut part = Part {
                        part_number: Some(p.number),
                        e_tag: Some(ETag::Strong(p.etag)),
                        size: Some(p.size),
                        last_modified: Some(timestamp(p.modified_at)),
                        ..Default::default()
                    };
                    headers::set_checksum!(part, p.checksum);
                    part
                })
                .collect(),
        ),
        ..Default::default()
    }))
}

pub(super) async fn list_uploads(
    engine: &Engine,
    req: S3Request<ListMultipartUploadsInput>,
) -> Reply<ListMultipartUploadsOutput> {
    let i = req.input;
    let prefix = i.prefix.unwrap_or_default();
    let delimiter = i.delimiter.unwrap_or_default();
    let marker = i.key_marker.unwrap_or_default();
    let upload_id = i
        .upload_id_marker
        .filter(|id| !marker.is_empty() && !id.is_empty());
    let limit = page_limit(i.max_uploads)?;
    let encoding = ListEncoding::new(i.encoding_type.as_ref())?;
    let page = engine
        .list_uploads(
            &i.bucket,
            MultipartSearch {
                prefix: &prefix,
                delimiter: &delimiter,
                marker: &marker,
                upload_id_marker: upload_id.as_deref(),
                limit,
            },
        )
        .await?;
    let (next_key_marker, next_upload_id_marker) = match page.next {
        Some((key, id)) => (Some(encoding.encode(key)), id),
        None => (None, None),
    };
    Ok(S3Response::new(ListMultipartUploadsOutput {
        bucket: Some(i.bucket),
        prefix: Some(encoding.encode(prefix)),
        delimiter: (!delimiter.is_empty()).then(|| encoding.encode(delimiter)),
        encoding_type: i.encoding_type,
        key_marker: Some(encoding.encode(marker)),
        upload_id_marker: upload_id,
        is_truncated: Some(next_key_marker.is_some()),
        next_key_marker,
        next_upload_id_marker,
        max_uploads: Some(limit as i32),
        common_prefixes: Some(
            page.common_prefixes
                .into_iter()
                .map(|prefix| CommonPrefix {
                    prefix: Some(encoding.encode(prefix)),
                })
                .collect(),
        ),
        uploads: Some(
            page.uploads
                .into_iter()
                .map(|u| MultipartUpload {
                    key: Some(encoding.encode(u.key)),
                    upload_id: Some(u.upload_id),
                    initiated: Some(timestamp(u.created_at)),
                    ..Default::default()
                })
                .collect(),
        ),
        ..Default::default()
    }))
}

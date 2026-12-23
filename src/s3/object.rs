use super::headers::single;
use super::xml::{CopyObjectResult, CopyPartResult, xml_response};
use super::{check_copy_source_conditions, format_time, metadata_from_headers, quoted};
use crate::engine::Engine;
use crate::model::ObjectCondition;
use crate::request_error::RequestError;
use anyhow::{Result, bail, ensure};
use axum::http::HeaderMap;
use axum::response::Response;

pub(super) async fn copy_object(
    engine: &Engine,
    bucket: &str,
    key: &str,
    (source_bucket, source_key): (String, String),
    headers: &HeaderMap,
    condition: &ObjectCondition,
) -> Result<Response> {
    let source_object = engine
        .head_object(&source_bucket, &source_key, None)
        .await?;
    check_copy_source_conditions(&source_object.etag, source_object.modified_at, headers)?;
    if let Some(name) = single(headers, "x-amz-checksum-algorithm")?
        && !source_object
            .metadata
            .checksum
            .as_ref()
            .is_some_and(|c| c.spec.algorithm.name() == name)
    {
        bail!(RequestError::NotImplemented);
    }
    let metadata = match single(headers, "x-amz-metadata-directive")? {
        Some("REPLACE") => metadata_from_headers(headers),
        Some("COPY") | None => source_object.metadata.clone(),
        _ => bail!(RequestError::InvalidArgument),
    };
    let object = engine
        .copy_object(
            (&source_bucket, &source_key, &source_object),
            bucket,
            key,
            metadata,
            condition,
        )
        .await?;
    xml_response(CopyObjectResult {
        checksum: object.metadata.checksum.map(Into::into),
        etag: quoted(&object.etag),
        last_modified: format_time(object.modified_at),
    })
}

pub(super) async fn copy_part(
    engine: &Engine,
    bucket: &str,
    key: &str,
    upload: &str,
    number: i32,
    (source_bucket, source_key): (String, String),
    headers: &HeaderMap,
) -> Result<Response> {
    let requested = single(headers, "x-amz-copy-source-range")?;
    let part = engine
        .copy_part(
            bucket,
            key,
            upload,
            number,
            (&source_bucket, &source_key),
            |head| {
                check_copy_source_conditions(&head.etag, head.modified_at, headers)?;
                if let Some(value) = requested {
                    let (start, end) = value
                        .strip_prefix("bytes=")
                        .and_then(|v| v.split_once('-'))
                        .ok_or(RequestError::InvalidRange(head.size))?;
                    let start = start
                        .parse::<i64>()
                        .map_err(|_| RequestError::InvalidRange(head.size))?;
                    let end = end
                        .parse::<i64>()
                        .map_err(|_| RequestError::InvalidRange(head.size))?;
                    ensure!(
                        start >= 0 && start <= end && end < head.size,
                        RequestError::InvalidRange(head.size)
                    );
                    return Ok(start..end + 1);
                }
                Ok(0..head.size)
            },
        )
        .await?;
    xml_response(CopyPartResult {
        etag: quoted(&part.etag),
        last_modified: format_time(time::OffsetDateTime::now_utc().unix_timestamp()),
        checksum: part.checksum.map(Into::into),
    })
}

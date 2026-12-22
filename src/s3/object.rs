use super::headers::{checksum_headers, single};
use super::xml::{CopyObjectResult, CopyPartResult, xml_response};
use super::{
    AppState, check_conditions, check_copy_source_conditions, format_time, metadata_from_headers,
    object_headers, parse_copy_source, parse_range, quoted,
};
use crate::engine::Engine;
use crate::model::{ObjectCondition, ObjectHead};
use crate::request_error::RequestError;
use anyhow::{Context, Result, bail, ensure};
use axum::body::Body;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::{StreamExt, TryStreamExt, stream};

pub(super) async fn get_object(
    engine: &Engine,
    bucket: &str,
    key: &str,
    headers: &HeaderMap,
    head_only: bool,
    part: Option<i32>,
    request_id: &str,
) -> Result<Response> {
    let requested = single(headers, "range")?;
    ensure!(
        requested.is_none() || part.is_none(),
        RequestError::InvalidRequest
    );
    let checksum_mode = match single(headers, "x-amz-checksum-mode")? {
        Some("ENABLED") => true,
        None => false,
        _ => bail!(RequestError::InvalidArgument),
    };
    let select = |object: &ObjectHead| {
        check_conditions(object, headers)?;
        if let Some(part) = &object.part {
            return Ok(part.offset..part.offset + part.size);
        }
        parse_range(requested, object.size)
    };
    let partial = requested.is_some() || part.is_some();
    let response_headers =
        |object: &ObjectHead, range: &std::ops::Range<i64>| -> Result<HeaderMap> {
            let mut result = object_headers(object, range, partial);
            if part.is_some()
                && let Some(count) = object.metadata.part_count
            {
                result.insert("x-amz-mp-parts-count", count.into());
            }
            if checksum_mode && requested.is_none() {
                let checksum = match &object.part {
                    Some(part) => part.checksum.as_ref(),
                    None => object.metadata.checksum.as_ref(),
                };
                if let Some(checksum) = checksum {
                    checksum_headers(&mut result, checksum)?;
                }
            }
            Ok(result)
        };
    let status = if partial {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    if head_only {
        let head = engine.head_object(bucket, key, part).await?;
        let headers = response_headers(&head, &select(&head)?)?;
        return Ok((status, headers, Body::empty()).into_response());
    }

    let read = engine.open_read(bucket, key, part, select).await?;
    let range = &read.snapshot.range;
    let headers = response_headers(&read.snapshot.head, range)?;
    if range.is_empty() {
        return Ok((status, headers, Body::empty()).into_response());
    }
    // Keep the first chunk, so a missing backend document can still produce
    // a normal S3 error before any successful headers reach the client.
    let expected = range.end - range.start;
    let mut source = Box::pin(engine.range_stream(read));
    let first = source.try_next().await?.context("empty backend stream")?;
    let mut progress = DownloadProgress {
        request_id: request_id.to_owned(),
        expected,
        produced: 0,
        failed: false,
    };
    let stream = stream::once(async { Ok(first) }).chain(source).inspect(move |result| {
        match result {
            Ok(bytes) => progress.produced += bytes.len() as i64,
            Err(error) => {
                progress.failed = true;
                tracing::error!(request_id = %progress.request_id, bytes = progress.produced, ?error, "S3 download failed");
            }
        }
    });
    Ok((status, headers, Body::from_stream(stream)).into_response())
}

struct DownloadProgress {
    request_id: String,
    expected: i64,
    produced: i64,
    failed: bool,
}

impl Drop for DownloadProgress {
    fn drop(&mut self) {
        if !self.failed {
            if self.produced == self.expected {
                tracing::info!(request_id = %self.request_id, bytes = self.produced, "S3 download completed");
            } else {
                tracing::debug!(request_id = %self.request_id, bytes = self.produced, expected = self.expected, "S3 download interrupted");
            }
        }
    }
}

pub(super) async fn copy_object(
    state: &AppState,
    bucket: &str,
    key: &str,
    source: &str,
    headers: &HeaderMap,
    condition: &ObjectCondition,
) -> Result<Response> {
    let (source_bucket, source_key) = parse_copy_source(source)?;
    let source_object = state
        .engine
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
    let object = state
        .engine
        .copy_object(&source_object, bucket, key, &metadata, condition)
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
    source: &str,
    headers: &HeaderMap,
) -> Result<Response> {
    let (source_bucket, source_key) = parse_copy_source(source)?;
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
                        .ok_or(RequestError::InvalidRange)?;
                    let start = start
                        .parse::<i64>()
                        .map_err(|_| RequestError::InvalidRange)?;
                    let end = end.parse::<i64>().map_err(|_| RequestError::InvalidRange)?;
                    ensure!(
                        start >= 0 && start <= end && end < head.size,
                        RequestError::InvalidRange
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

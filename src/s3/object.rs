use super::xml::{CopyObjectResult, xml_response};
use super::{
    AppState, check_conditions, check_copy_source_conditions, format_time, metadata_from_headers,
    object_headers, parse_copy_source, parse_range, quoted,
};
use crate::engine::Engine;
use crate::model::{ObjectCondition, ObjectHead};
use anyhow::{Context, Result};
use axum::body::Body;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_util::{StreamExt, TryStreamExt, stream};

pub(super) async fn get_object(
    engine: &Engine,
    bucket: &str,
    key: &str,
    headers: &HeaderMap,
    head_only: bool,
    request_id: &str,
) -> Result<Response> {
    let requested = headers
        .get(header::RANGE)
        .and_then(|value| value.to_str().ok());
    let select = |object: &ObjectHead| {
        check_conditions(object, headers)?;
        parse_range(requested, object.size)
    };
    let partial = requested.is_some();
    let status = if partial {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    if head_only {
        let head = engine.head_object(bucket, key).await?;
        let headers = object_headers(&head, &select(&head)?, partial);
        return Ok((status, headers, Body::empty()).into_response());
    }

    let read = engine.open_read(bucket, key, select).await?;
    let range = &read.snapshot.range;
    let headers = object_headers(&read.snapshot.head, range, partial);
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
    let source_object = state.engine.get_object(&source_bucket, &source_key).await?;
    check_copy_source_conditions(&source_object, headers)?;
    let metadata = if headers
        .get("x-amz-metadata-directive")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.eq_ignore_ascii_case("REPLACE"))
        .unwrap_or(false)
    {
        metadata_from_headers(headers)
    } else {
        source_object.metadata.clone()
    };
    let object = state
        .engine
        .copy_object(&source_object, bucket, key, &metadata, condition)
        .await?;
    xml_response(CopyObjectResult {
        etag: quoted(&object.etag),
        last_modified: format_time(object.modified_at),
    })
}

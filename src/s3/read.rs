use super::{
    Engine, Reply, RequestError, S3Request, S3Response, access::Access, headers, timestamp,
};
use crate::model::{ObjectHead, ObjectKey, matches_etag};
use anyhow::{Context, Result, ensure};
use axum::body::Body;
use futures_util::{StreamExt, TryStreamExt, stream};
use http::{HeaderValue, StatusCode, header};
use s3s::dto::{
    ChecksumType, ETag, ETagCondition, GetObjectInput, GetObjectOutput, HeadObjectInput,
    HeadObjectOutput, Range as ByteRange, Timestamp, TimestampFormat,
};
use std::ops::Range;
use std::time::Instant;

pub(super) async fn head(
    engine: &Engine,
    req: S3Request<HeadObjectInput>,
) -> Reply<HeadObjectOutput> {
    // Both operations select the same snapshot. s3s applies response
    // overrides on GET; its HEAD serializer expects them in the DTO.
    let req = req.map_input(|i| GetObjectInput {
        bucket: i.bucket,
        key: i.key,
        version_id: i.version_id,
        part_number: i.part_number,
        range: i.range,
        checksum_mode: i.checksum_mode,
        if_match: i.if_match,
        if_none_match: i.if_none_match,
        if_modified_since: i.if_modified_since,
        if_unmodified_since: i.if_unmodified_since,
        response_cache_control: i.response_cache_control,
        response_content_type: i.response_content_type,
        response_content_disposition: i.response_content_disposition,
        response_content_encoding: i.response_content_encoding,
        response_content_language: i.response_content_language,
        response_expires: i.response_expires,
        ..Default::default()
    });
    Ok(get(engine, req).await?.map_output(|o| HeadObjectOutput {
        e_tag: o.e_tag,
        version_id: o.version_id,
        last_modified: o.last_modified,
        cache_control: o.cache_control,
        expires: o.expires,
        accept_ranges: o.accept_ranges,
        content_length: o.content_length,
        content_range: o.content_range,
        content_type: o.content_type,
        content_disposition: o.content_disposition,
        content_encoding: o.content_encoding,
        content_language: o.content_language,
        metadata: o.metadata,
        tag_count: o.tag_count,
        parts_count: o.parts_count,
        checksum_type: o.checksum_type,
        checksum_crc32: o.checksum_crc32,
        checksum_crc32c: o.checksum_crc32c,
        checksum_crc64nvme: o.checksum_crc64nvme,
        checksum_sha1: o.checksum_sha1,
        checksum_sha256: o.checksum_sha256,
        ..Default::default()
    }))
}

pub(super) fn modified(
    object: &ObjectHead,
    if_match: Option<&ETagCondition>,
    if_none_match: Option<&ETagCondition>,
    if_modified_since: Option<&Timestamp>,
    if_unmodified_since: Option<&Timestamp>,
) -> Result<bool> {
    let modified = timestamp(object.modified_at);
    // Entity tags take precedence over dates. If-Match compares strongly,
    // If-None-Match accepts weak tags too.
    let etag = Some(object.etag.as_str());
    let allowed = match if_match {
        Some(tag) => matches_etag(tag, etag, false),
        None => if_unmodified_since.is_none_or(|date| modified <= *date),
    };
    ensure!(allowed, RequestError::PreconditionFailed);
    Ok(match if_none_match {
        Some(tag) => !matches_etag(tag, etag, true),
        None => if_modified_since.is_none_or(|date| modified > *date),
    })
}

fn select(
    req: &S3Request<GetObjectInput>,
    object: &ObjectHead,
) -> Result<(StatusCode, Range<i64>)> {
    let i = &req.input;
    if !modified(
        object,
        i.if_match.as_ref(),
        i.if_none_match.as_ref(),
        i.if_modified_since.as_ref(),
        i.if_unmodified_since.as_ref(),
    )? {
        return Ok((StatusCode::NOT_MODIFIED, 0..0));
    }
    if let Some(part) = &object.part {
        return Ok((
            StatusCode::PARTIAL_CONTENT,
            part.offset..part.offset + part.size,
        ));
    }
    // Multiple writes can share a Last-Modified second. Only a strong
    // entity tag identifies the exact bytes for a resumed transfer.
    let range = i.range.filter(|_| {
        let mut values = req.headers.get_all(header::IF_RANGE).iter();
        values.next().is_none_or(|value| {
            values.next().is_none()
                && ETag::parse_http_header(value.as_bytes())
                    .is_ok_and(|v| v.as_strong() == Some(&object.etag))
        })
    });
    let status = if range.is_some() || i.part_number.is_some() {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    Ok((status, parse_range(range, object.size)?))
}

fn reply(
    req: S3Request<GetObjectInput>,
    head: &ObjectHead,
    status: StatusCode,
    range: &Range<i64>,
) -> Reply<GetObjectOutput> {
    let access = *req.extensions.get::<Access>().expect("authorized");
    let i = req.input;
    let m = &head.metadata;
    let cache = match (access, &m.cache_control) {
        (Access::Presigned, _) => "private, no-store".into(),
        (_, Some(value)) => value.clone(),
        (Access::Public(_), None) if m.expires.is_some() => "public".into(),
        (Access::Public(age), None) => format!("public, max-age={age}"),
        _ => "private, no-store".into(),
    };
    let mut output = GetObjectOutput {
        version_id: head.version_id.map(|id| id.to_string()),
        e_tag: Some(ETag::Strong(head.etag.clone())),
        last_modified: Some(timestamp(head.modified_at)),
        cache_control: Some(cache),
        expires: m.expires.clone(),
        ..Default::default()
    };
    if status != StatusCode::NOT_MODIFIED {
        let partial = status == StatusCode::PARTIAL_CONTENT;
        output.accept_ranges = Some("bytes".into());
        output.content_length = Some(range.end - range.start);
        output.content_range = (partial && !range.is_empty())
            .then(|| format!("bytes {}-{}/{}", range.start, range.end - 1, head.size));
        output.content_language = m.content_language.clone();
        output.content_disposition = m.content_disposition.clone();
        output.content_encoding = m.content_encoding.clone();
        output.content_type = Some(
            m.content_type
                .clone()
                .unwrap_or_else(|| "application/octet-stream".into()),
        );
        output.metadata = Some(m.user.clone());
        if head.tag_count > 0 && !matches!(access, Access::Public(_)) {
            output.tag_count = Some(head.tag_count);
        }
        if i.part_number.is_some() {
            output.parts_count = m.part_count.map(|n| n as i32);
        }
        if i.checksum_mode.is_some() && (!partial || i.part_number.is_some()) {
            let checksum = match &head.part {
                Some(part) => &part.checksum,
                None => &m.checksum,
            };
            if let Some(c) = checksum {
                output.checksum_type = Some(ChecksumType::from_static(c.spec.kind.name()));
                headers::set_checksum!(output, Some(c.clone()));
            }
        }
    }
    if req.method == http::Method::HEAD {
        output.cache_control = i.response_cache_control.or(output.cache_control);
        if let Some(date) = i.response_expires {
            let mut bytes = Vec::new();
            date.format(TimestampFormat::HttpDate, &mut bytes)?;
            output.expires = Some(String::from_utf8(bytes)?);
        }
        if status != StatusCode::NOT_MODIFIED {
            output.content_type = i.response_content_type.or(output.content_type);
            output.content_language = i.response_content_language.or(output.content_language);
            output.content_encoding = i.response_content_encoding.or(output.content_encoding);
            output.content_disposition = i
                .response_content_disposition
                .or(output.content_disposition);
        }
    }
    let mut response = S3Response::new(output);
    response.headers.insert(
        header::VARY,
        HeaderValue::from_static("Authorization, X-Amz-Checksum-Mode"),
    );
    // s3s 0.17 ignores S3Response.status for modeled GET/HEAD operations.
    response.extensions.insert(status);
    Ok(response)
}

pub(super) async fn get(engine: &Engine, req: S3Request<GetObjectInput>) -> Reply<GetObjectOutput> {
    let started = Instant::now();
    let log = super::RequestLog::get(&req.extensions);
    let i = &req.input;
    ensure!(
        i.part_number
            .is_none_or(|n| (1..=crate::engine::MAX_MULTIPART_PARTS as i32).contains(&n)),
        RequestError::InvalidArgument
    );
    ensure!(
        i.range.is_none() || i.part_number.is_none(),
        RequestError::InvalidRequest
    );
    ensure!(
        i.checksum_mode
            .as_ref()
            .is_none_or(|m| m.as_str() == "ENABLED"),
        RequestError::InvalidArgument
    );
    let object = ObjectKey::new(&i.bucket, &i.key, i.version_id.as_deref())?;
    let head_only = req.method == http::Method::HEAD;
    let conditional = i.if_match.is_some()
        || i.if_none_match.is_some()
        || i.if_modified_since.is_some()
        || i.if_unmodified_since.is_some();
    // Revalidation needs no transfer slot. Recheck in the transaction
    // pinning the actual download if a conditional GET proceeds.
    if head_only || conditional {
        let head = engine.head_object(object, i.part_number).await?;
        let (status, range) = select(&req, &head)?;
        if head_only || status == StatusCode::NOT_MODIFIED {
            return reply(req, &head, status, &range);
        }
    }
    let mut status = StatusCode::OK;
    let read = engine
        .open_read(object, i.part_number, |head| {
            let (selected, range) = select(&req, head)?;
            status = selected;
            Ok(range)
        })
        .await?;
    let range = &read.snapshot.range;
    let mut response = reply(req, &read.snapshot.head, status, range)?;
    if range.is_empty() {
        return Ok(response);
    }
    // Keep the first chunk, so a missing backend document can still produce
    // a normal S3 error before any successful headers reach the client.
    let expected = range.end - range.start;
    let mut source = Box::pin(engine.range_stream(read));
    let first = source.try_next().await?.context("empty backend stream")?;
    let mut progress = DownloadProgress {
        started,
        request_id: log.id.clone(),
        expected,
        produced: 0,
        failed: false,
    };
    let stream =
        stream::once(async { Ok(first) })
            .chain(source)
            .inspect(move |result| match result {
                Ok(bytes) => progress.produced += bytes.len() as i64,
                Err(error) => {
                    progress.failed = true;
                    tracing::error!(
                        request_id = %progress.request_id,
                        bytes = progress.produced,
                        expected = progress.expected,
                        elapsed_ms = progress.started.elapsed().as_millis() as u64,
                        error = crate::diagnostic(error),
                        "S3 download failed"
                    );
                }
            });
    response.output.body = Some(s3s::Body::http_body_unsync(Body::from_stream(stream)).into());
    Ok(response)
}

struct DownloadProgress {
    started: Instant,
    request_id: String,
    expected: i64,
    produced: i64,
    failed: bool,
}

impl Drop for DownloadProgress {
    fn drop(&mut self) {
        if !self.failed {
            let elapsed_ms = self.started.elapsed().as_millis() as u64;
            if self.produced == self.expected {
                tracing::info!(request_id = %self.request_id, bytes = self.produced, elapsed_ms, "S3 download completed");
            } else {
                tracing::debug!(request_id = %self.request_id, bytes = self.produced, expected = self.expected, elapsed_ms, "S3 download interrupted");
            }
        }
    }
}

fn parse_range(range: Option<ByteRange>, size: i64) -> Result<Range<i64>> {
    let Some(range) = range else {
        return Ok(0..size);
    };
    let selected = range
        .check(size as u64)
        .map_err(|_| RequestError::InvalidRange(size))?;
    ensure!(!selected.is_empty(), RequestError::InvalidRange(size));
    Ok(selected.start as i64..selected.end as i64)
}

use super::access::Access;
use super::headers::{checksum_headers, single};
use super::target::response_header;
use super::{insert_dynamic_header, insert_header, quoted};
use crate::engine::Engine;
use crate::model::{ObjectHead, etag_matches};
use crate::request_error::RequestError;
use anyhow::{Context, Result, bail, ensure};
use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_util::{StreamExt, TryStreamExt, stream};
use std::ops::Range;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub(super) struct ReadRequest<'a> {
    headers: &'a HeaderMap,
    range: Option<&'a str>,
    part: Option<i32>,
    head_only: bool,
    checksum: bool,
    access: Access,
    overrides: HeaderMap,
}

impl<'a> ReadRequest<'a> {
    pub(super) fn new(
        headers: &'a HeaderMap,
        query: &[(String, String)],
        access: Access,
        head_only: bool,
        part: Option<i32>,
    ) -> Result<Self> {
        let range = single(headers, "range")?;
        ensure!(
            range.is_none() || part.is_none(),
            RequestError::InvalidRequest
        );
        let checksum = match single(headers, "x-amz-checksum-mode")? {
            Some("ENABLED") => true,
            None => false,
            _ => bail!(RequestError::InvalidArgument),
        };
        let mut overrides = HeaderMap::new();
        for (name, value) in query {
            if let Some(name) = response_header(name) {
                ensure!(
                    matches!(access, Access::Signed | Access::Presigned),
                    RequestError::AccessDenied
                );
                let value =
                    HeaderValue::from_str(value).map_err(|_| RequestError::InvalidArgument)?;
                ensure!(
                    overrides.insert(name, value).is_none(),
                    RequestError::InvalidArgument
                );
            }
        }
        Ok(Self {
            headers,
            range,
            part,
            head_only,
            checksum,
            access,
            overrides,
        })
    }

    fn select(&self, object: &ObjectHead) -> Result<(StatusCode, Range<i64>)> {
        if !modified(object, self.headers)? {
            return Ok((StatusCode::NOT_MODIFIED, 0..0));
        }
        if let Some(part) = &object.part {
            return Ok((
                StatusCode::PARTIAL_CONTENT,
                part.offset..part.offset + part.size,
            ));
        }
        // Multiple writes can share a Last-Modified second. Only a strong
        // entity tag can identify the exact bytes for a resumed transfer.
        let range = self.range.filter(|_| {
            let mut validators = self.headers.get_all(header::IF_RANGE).iter();
            match validators.next() {
                None => true,
                Some(value) => {
                    validators.next().is_none() && value == quoted(&object.etag).as_str()
                }
            }
        });
        let status = if range.is_some() || self.part.is_some() {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        };
        Ok((status, parse_range(range, object.size)?))
    }

    fn response_headers(
        mut self,
        object: &ObjectHead,
        status: StatusCode,
        range: &Range<i64>,
    ) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        insert_header(&mut headers, header::ETAG, &quoted(&object.etag));
        insert_header(
            &mut headers,
            header::LAST_MODIFIED,
            &httpdate::fmt_http_date(modified_at(object)),
        );
        headers.insert(
            header::VARY,
            HeaderValue::from_static("Authorization, X-Amz-Checksum-Mode"),
        );
        let metadata = &object.metadata;
        if let Some(value) = &metadata.expires {
            insert_header(&mut headers, header::EXPIRES, value);
        }
        match (self.access, &metadata.cache_control) {
            (Access::Presigned, _) => {
                insert_header(&mut headers, header::CACHE_CONTROL, "private, no-store")
            }
            (_, Some(value)) => insert_header(&mut headers, header::CACHE_CONTROL, value),
            (Access::Public(_), None) if metadata.expires.is_some() => {
                insert_header(&mut headers, header::CACHE_CONTROL, "public")
            }
            (Access::Public(age), None) => insert_header(
                &mut headers,
                header::CACHE_CONTROL,
                &format!("public, max-age={age}"),
            ),
            _ => insert_header(&mut headers, header::CACHE_CONTROL, "private, no-store"),
        }
        if status == StatusCode::NOT_MODIFIED {
            for name in [header::CACHE_CONTROL, header::EXPIRES] {
                if let Some(value) = self.overrides.remove(&name) {
                    headers.insert(name, value);
                }
            }
            return Ok(headers);
        }

        let partial = status == StatusCode::PARTIAL_CONTENT;
        representation_headers(&mut headers, object, range, partial);
        if self.part.is_some()
            && let Some(count) = metadata.part_count
        {
            headers.insert("x-amz-mp-parts-count", count.into());
        }
        if self.checksum && (!partial || self.part.is_some()) {
            let checksum = match &object.part {
                Some(part) => part.checksum.as_ref(),
                None => metadata.checksum.as_ref(),
            };
            if let Some(checksum) = checksum {
                checksum_headers(&mut headers, checksum)?;
            }
        }
        if status == StatusCode::OK {
            headers.extend(self.overrides);
        }
        Ok(headers)
    }

    pub(super) async fn respond(
        self,
        engine: &Engine,
        bucket: &str,
        key: &str,
        request_id: &str,
    ) -> Result<Response> {
        let started = Instant::now();
        let conditional = [
            header::IF_MATCH,
            header::IF_NONE_MATCH,
            header::IF_MODIFIED_SINCE,
            header::IF_UNMODIFIED_SINCE,
        ]
        .iter()
        .any(|name| self.headers.contains_key(name));
        // Revalidation needs no transfer slot. A GET that proceeds rechecks
        // the conditions in the transaction pinning the actual download.
        if self.head_only || conditional {
            let head = engine.head_object(bucket, key, self.part).await?;
            let (status, range) = self.select(&head)?;
            if self.head_only || status == StatusCode::NOT_MODIFIED {
                let headers = self.response_headers(&head, status, &range)?;
                return Ok((status, headers, Body::empty()).into_response());
            }
        }
        let mut status = StatusCode::OK;
        let read = engine
            .open_read(bucket, key, self.part, |head| {
                let (selected, range) = self.select(head)?;
                status = selected;
                Ok(range)
            })
            .await?;
        let range = &read.snapshot.range;
        let headers = self.response_headers(&read.snapshot.head, status, range)?;
        if range.is_empty() {
            return Ok((status, headers, Body::empty()).into_response());
        }
        // Keep the first chunk, so a missing backend document can still produce
        // a normal S3 error before any successful headers reach the client.
        let expected = range.end - range.start;
        let mut source = Box::pin(engine.range_stream(read));
        let first = source.try_next().await?.context("empty backend stream")?;
        let mut progress = DownloadProgress {
            started,
            request_id: request_id.to_owned(),
            expected,
            produced: 0,
            failed: false,
        };
        let stream = stream::once(async { Ok(first) })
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
        Ok((status, headers, Body::from_stream(stream)).into_response())
    }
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

fn modified_at(object: &ObjectHead) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(object.modified_at.max(0) as u64)
}

pub(super) fn modified(object: &ObjectHead, headers: &HeaderMap) -> Result<bool> {
    let matches = |name, weak| {
        headers.get_all(name).iter().any(|value| {
            value
                .to_str()
                .is_ok_and(|v| etag_matches(v, Some(&object.etag), weak))
        })
    };
    let date = |name| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| httpdate::parse_http_date(value).ok())
    };
    let failed = if headers.contains_key(header::IF_MATCH) {
        !matches(header::IF_MATCH, false)
    } else {
        date(header::IF_UNMODIFIED_SINCE).is_some_and(|since| modified_at(object) > since)
    };
    ensure!(!failed, RequestError::PreconditionFailed);
    if headers.contains_key(header::IF_NONE_MATCH) {
        return Ok(!matches(header::IF_NONE_MATCH, true));
    }
    Ok(date(header::IF_MODIFIED_SINCE).is_none_or(|since| modified_at(object) > since))
}

fn representation_headers(
    headers: &mut HeaderMap,
    object: &ObjectHead,
    range: &Range<i64>,
    partial: bool,
) {
    let length = range.end - range.start;
    insert_header(headers, header::CONTENT_LENGTH, &length.to_string());
    insert_header(headers, header::ACCEPT_RANGES, "bytes");
    insert_header(
        headers,
        header::CONTENT_TYPE,
        object
            .metadata
            .content_type
            .as_deref()
            .unwrap_or("application/octet-stream"),
    );
    if let Some(value) = &object.metadata.content_language {
        insert_header(headers, header::CONTENT_LANGUAGE, value);
    }
    if let Some(value) = &object.metadata.content_disposition {
        insert_header(headers, header::CONTENT_DISPOSITION, value);
    }
    if let Some(value) = &object.metadata.content_encoding {
        insert_header(headers, header::CONTENT_ENCODING, value);
    }
    for (key, value) in &object.metadata.user {
        let name = format!("x-amz-meta-{key}");
        insert_dynamic_header(headers, &name, value);
    }
    if partial && !range.is_empty() {
        insert_header(
            headers,
            header::CONTENT_RANGE,
            &format!("bytes {}-{}/{}", range.start, range.end - 1, object.size),
        );
    }
}

pub(super) fn parse_range(value: Option<&str>, size: i64) -> Result<Range<i64>> {
    let invalid = RequestError::InvalidRange(size);
    if size == 0 {
        if value.is_some() {
            bail!(invalid);
        }
        return Ok(0..0);
    }
    let Some(value) = value else {
        return Ok(0..size);
    };
    let value = value.strip_prefix("bytes=").ok_or(invalid)?;
    if value.contains(',') {
        bail!(invalid);
    }
    let (start, end) = value.split_once('-').ok_or(invalid)?;
    if start.is_empty() {
        let suffix = end.parse::<i64>().map_err(|_| invalid)?;
        if suffix <= 0 {
            bail!(invalid);
        }
        return Ok((size - suffix).max(0)..size);
    }
    let start = start.parse::<i64>().map_err(|_| invalid)?;
    if start < 0 || start >= size {
        bail!(invalid);
    }
    let end = if end.is_empty() {
        size - 1
    } else {
        end.parse::<i64>().map_err(|_| invalid)?.min(size - 1)
    };
    if end < start {
        bail!(invalid);
    }
    Ok(start..end + 1)
}

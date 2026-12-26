//! One boundary for public S3 failures, final response headers and request logs.
use super::{cors::apply_cors, insert_header};
use crate::engine::Engine;
use crate::limits::LimitError;
use crate::request_error::RequestError;
use anyhow::Result;
use axum::body::Body;
use axum::http::{HeaderValue, Method, header, request::Parts};
use axum::response::Response;
use s3s::S3Error;
use std::sync::{Arc, OnceLock};
use std::time::Instant;
use tracing::Level;

pub(super) fn classify(error: &anyhow::Error) -> RequestError {
    if let Some(&kind) = error.downcast_ref::<RequestError>() {
        return kind;
    }
    for cause in error.chain() {
        if let Some(&kind) = cause.downcast_ref::<RequestError>() {
            return kind;
        }
        if let Some(kind) = cause.downcast_ref::<LimitError>() {
            return match kind {
                LimitError::SlowDown => RequestError::SlowDown(None),
                LimitError::EntityTooLarge => RequestError::EntityTooLarge,
            };
        }
        if cause.downcast_ref::<std::io::Error>().is_some_and(|err| {
            matches!(
                err.kind(),
                std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded
            )
        }) || matches!(cause.downcast_ref::<sqlx::Error>(), Some(sqlx::Error::Database(err))
            if err.code().as_deref() == Some("13"))
        // SQLITE_FULL
        {
            return RequestError::SlowDown(None);
        }
    }
    RequestError::InternalError
}

fn wire_error(kind: RequestError, method: &Method, request_id: &str) -> S3Error {
    let mut error = S3Error::new(kind.code());
    error.set_status_code(kind.status());
    error.set_request_id(request_id);
    let mut headers = http::HeaderMap::new();
    if let Some(seconds) = kind.retry_after() {
        headers.insert(header::RETRY_AFTER, seconds.into());
    }
    if let RequestError::InvalidRange(size) = kind
        && matches!(*method, Method::GET | Method::HEAD)
    {
        insert_header(
            &mut headers,
            header::CONTENT_RANGE,
            &format!("bytes */{size}"),
        );
    }
    if let RequestError::DeleteMarker {
        id,
        modified_at,
        explicit,
    } = kind
    {
        headers.insert("x-amz-delete-marker", HeaderValue::from_static("true"));
        insert_header(&mut headers, "x-amz-version-id", &id.to_string());
        if explicit {
            let mut bytes = Vec::new();
            super::timestamp(modified_at)
                .format(s3s::dto::TimestampFormat::HttpDate, &mut bytes)
                .expect("HTTP date");
            headers.insert(
                header::LAST_MODIFIED,
                HeaderValue::from_bytes(&bytes).expect("HTTP date"),
            );
        }
    }
    if !headers.is_empty() {
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/xml"),
        );
        error.set_headers(headers);
    }
    error
}

pub(super) fn error_response(kind: RequestError, parts: &Parts, request_id: &str) -> Response {
    wire_error(kind, &parts.method, request_id)
        .to_http_response()
        .expect("static S3 error")
        .map(Body::new)
}

// The generated operation serializers consume S3Error. Retain the original
// cause locally so the final status and diagnostics are logged exactly once.
pub(super) struct RequestLog {
    pub id: String,
    started: Instant,
    failure: OnceLock<(RequestError, anyhow::Error)>,
}

impl RequestLog {
    pub fn new() -> Self {
        Self {
            id: uuid::Uuid::new_v4().simple().to_string(),
            started: Instant::now(),
            failure: OnceLock::new(),
        }
    }

    pub fn get(extensions: &http::Extensions) -> Arc<Self> {
        extensions.get::<Arc<Self>>().expect("request log").clone()
    }

    fn record(&self, error: anyhow::Error) -> RequestError {
        let kind = classify(&error);
        let _ = self.failure.set((kind, error));
        kind
    }

    pub fn error(&self, error: anyhow::Error, method: &Method) -> S3Error {
        wire_error(self.record(error), method, &self.id)
    }

    pub async fn finish(
        &self,
        state: &Engine,
        parts: &Parts,
        bucket: Option<&str>,
        result: Result<Response>,
    ) -> Response {
        let request_id = &self.id;
        let mut response = match result {
            Ok(response) => response,
            Err(error) => error_response(self.record(error), parts, request_id),
        };
        if let Err(error) = apply_cors(state, parts, bucket, &mut response).await {
            if parts.method == Method::OPTIONS && self.failure.get().is_none() {
                *response.status_mut() = self.record(error).status();
            } else {
                // The object operation may already have committed. Withhold CORS
                // grants without changing its outcome or encouraging a replay.
                tracing::error!(%request_id, error = crate::diagnostic(&error), "failed to apply bucket CORS policy");
            }
        }
        insert_header(response.headers_mut(), "x-amz-request-id", request_id);
        response
            .headers_mut()
            .entry(header::CACHE_CONTROL)
            .or_insert(HeaderValue::from_static("no-store"));
        if parts.method == Method::HEAD {
            *response.body_mut() = Body::empty();
        }
        let status = response.status();
        let kind = self.failure.get().map(|(kind, _)| *kind);
        let cause = self.failure.get().and_then(|(kind, error)| match kind {
            RequestError::InternalError | RequestError::SlowDown(_) => Some(error),
            _ => None,
        });
        // The status can change during CORS processing. Streaming bodies report
        // their own completion or interruption after these headers are returned.
        macro_rules! report {
            ($level:expr) => {
                tracing::event!($level,
                    %request_id, method = %parts.method, bucket,
                    status = status.as_u16(),
                    code = kind.map(RequestError::code).as_ref().map(|code|code.as_str()),
                    retry_after = kind.and_then(RequestError::retry_after),
                    elapsed_ms = self.started.elapsed().as_millis() as u64,
                    error = cause.map(crate::diagnostic),
                    "S3 response ready"
                )
            };
        }
        match status.as_u16() {
            503 | 403 => report!(Level::WARN),
            500..=599 => report!(Level::ERROR),
            _ => report!(Level::INFO),
        }
        response
    }
}

//! One boundary for public S3 failures, final response headers and request logs.
use super::{Target, cors::apply_cors, insert_header, xml::ErrorXml};
use crate::engine::Engine;
use crate::limits::LimitError;
use crate::request_error::RequestError;
use anyhow::Result;
use axum::body::Body;
use axum::http::{HeaderValue, Method, header, request::Parts};
use axum::response::Response;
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

pub(super) fn error_response(kind: RequestError, parts: &Parts, request_id: &str) -> Response {
    let error = ErrorXml {
        code: kind.code().into(),
        message: kind.public_message().into(),
        resource: parts.uri.path().to_owned(),
        request_id: request_id.into(),
    };
    let xml = quick_xml::se::to_string(&error)
        .unwrap_or_else(|_| "<Error><Code>InternalError</Code></Error>".to_string());
    let mut response = Response::new(Body::from(format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>{xml}"
    )));
    *response.status_mut() = kind.status();
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/xml"),
    );
    if let Some(seconds) = kind.retry_after() {
        headers.insert(header::RETRY_AFTER, seconds.into());
    }
    if let RequestError::InvalidRange(size) = kind
        && matches!(parts.method, Method::GET | Method::HEAD)
    {
        insert_header(headers, header::CONTENT_RANGE, &format!("bytes */{size}"));
    }
    response
}

pub(super) async fn finish(
    state: &Engine,
    parts: &Parts,
    target: Option<&Target>,
    request_id: &str,
    started: Instant,
    result: Result<Response>,
) -> Response {
    let (mut response, mut failure) = match result {
        Ok(response) => (response, None),
        Err(error) => {
            let kind = classify(&error);
            (error_response(kind, parts, request_id), Some((kind, error)))
        }
    };
    if let Err(error) = apply_cors(state, parts, target, &mut response).await {
        if parts.method == Method::OPTIONS && failure.is_none() {
            let kind = classify(&error);
            *response.status_mut() = kind.status();
            failure = Some((kind, error));
        } else {
            // The object operation may already have committed. Withhold CORS
            // grants without changing its outcome or encouraging a replay.
            tracing::error!(%request_id, error = crate::diagnostic(&error), "failed to apply bucket CORS policy");
        }
    }
    insert_header(response.headers_mut(), "x-amz-request-id", request_id);
    let status = response.status();
    let kind = failure.as_ref().map(|(kind, _)| *kind);
    let cause = failure.as_ref().and_then(|(kind, error)| match kind {
        RequestError::InternalError | RequestError::SlowDown(_) => Some(error),
        _ => None,
    });
    // The status can change during CORS processing. Streaming bodies report
    // their own completion or interruption after these headers are returned.
    macro_rules! report {
        ($level:expr) => {
            tracing::event!($level,
                %request_id, method = %parts.method, bucket = target.and_then(|target| target.bucket.as_deref()),
                status = status.as_u16(),
                code = kind.map(RequestError::code),
                retry_after = kind.and_then(RequestError::retry_after),
                elapsed_ms = started.elapsed().as_millis() as u64,
                error = cause.map(crate::diagnostic),
                "S3 response ready"
            )
        };
    }
    match kind {
        Some(RequestError::InternalError) => report!(Level::ERROR),
        Some(
            RequestError::SlowDown(_)
            | RequestError::AccessDenied
            | RequestError::SignatureDoesNotMatch
            | RequestError::RequestTimeTooSkewed,
        ) => report!(Level::WARN),
        _ => report!(Level::INFO),
    }
    response
}

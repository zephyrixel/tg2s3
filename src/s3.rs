use self::cors::apply_cors;
use self::target::decode_path;
use self::xml::{ErrorXml, with_namespace};
use crate::auth::SigV4;
use crate::engine::Engine;
use crate::model::{
    CorsConfiguration, ObjectCondition, ObjectHead, ObjectMetadata, ObjectRecord, normalize_etag,
};
use crate::request_error::RequestError;
use anyhow::{Result, anyhow, bail};
use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, Request, StatusCode, Uri, header};
use axum::response::Response;
use axum::routing::get;
use quick_xml::se::to_string;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::Arc;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use url::form_urlencoded;
use uuid::Uuid;

mod body;
mod cors;
mod list;
mod multipart;
mod object;
mod route;
mod target;
#[cfg(test)]
mod tests;
mod xml;

#[derive(Clone)]
pub struct AppState {
    pub engine: Engine,
    pub auth: SigV4,
    pub public_host: Option<String>,
    pub cors: CorsConfiguration,
}

pub fn router(state: AppState) -> axum::Router {
    axum::Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .fallback(handle)
        .with_state(Arc::new(state))
}

async fn healthz() -> Response {
    empty_response(StatusCode::OK)
}

async fn readyz(State(state): State<Arc<AppState>>) -> Response {
    match state.engine.ready().await {
        Ok(()) => empty_response(StatusCode::OK),
        Err(error) => {
            tracing::warn!(error = %error, "catalog readiness check failed");
            empty_response(StatusCode::SERVICE_UNAVAILABLE)
        }
    }
}

async fn handle(State(state): State<Arc<AppState>>, request: Request<Body>) -> Response {
    let (parts, mut body) = request.into_parts();
    let request_id = Uuid::new_v4().simple().to_string();
    let request_uri = &parts.uri;
    let request_headers = &parts.headers;
    let query: Vec<_> = form_urlencoded::parse(parts.uri.query().unwrap_or_default().as_bytes())
        .into_owned()
        .collect();
    let query_keys: Vec<_> = query.iter().map(|(key, _)| key).collect();
    let is_cors_put = parts.method == Method::PUT && query.iter().any(|(key, _)| key == "cors");
    let payload_hash = if is_cors_put && !parts.headers.contains_key("x-amz-content-sha256") {
        match to_bytes(body, 1024 * 1024).await {
            Ok(bytes) => {
                let hash = hex::encode(Sha256::digest(&bytes));
                body = Body::from(bytes);
                Some(hash)
            }
            Err(error) => {
                let response = error_response(
                    StatusCode::BAD_REQUEST,
                    "InvalidRequest".to_string(),
                    &format!("read CORS request body: {error}"),
                    request_uri,
                    &request_id,
                );
                return apply_cors(&state, request_uri, request_headers, response).await;
            }
        }
    } else {
        None
    };
    if parts.method != Method::OPTIONS
        && let Err(error) = state.auth.verify_with_payload_hash(
            &parts.method,
            &parts.uri,
            &parts.headers,
            payload_hash.as_deref(),
        )
    {
        tracing::warn!(
            request_id = %request_id,
            method = %parts.method,
            path = %parts.uri.path(),
            query_keys = ?query_keys,
            host = ?parts.headers.get(header::HOST).and_then(|value| value.to_str().ok()),
            signed_headers = ?parts
                .headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.split("SignedHeaders=").nth(1))
                .and_then(|value| value.split(',').next()),
            content_sha256 = ?parts
                .headers
                .get("x-amz-content-sha256")
                .and_then(|value| value.to_str().ok()),
            computed_payload_sha256 = ?payload_hash,
            error = %error,
            "S3 request authentication failed"
        );
        let code = classify(&error)
            .unwrap_or(RequestError::AccessDenied)
            .to_string();
        return apply_cors(
            &state,
            request_uri,
            request_headers,
            error_response(
                StatusCode::FORBIDDEN,
                code.clone(),
                &code,
                &parts.uri,
                &request_id,
            ),
        )
        .await;
    }
    tracing::info!(
        request_id = %request_id,
        method = %parts.method,
        path = %request_uri.path(),
        query_keys = ?query_keys,
        host = ?request_headers.get(header::HOST).and_then(|value| value.to_str().ok()),
        "S3 request received"
    );
    if parts.method != Method::OPTIONS && is_streaming_payload(&parts.headers) {
        // aws-chunked bodies carry chunk framing and chunk signatures; storing
        // them verbatim would corrupt the object, so reject them up front.
        let response = error_response(
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented".to_string(),
            "aws-chunked streaming payloads are not supported; retry with a non-streaming payload",
            request_uri,
            &request_id,
        );
        return apply_cors(&state, request_uri, request_headers, response).await;
    }
    let request_method = &parts.method;
    let mut response = match route::dispatch(&state, &parts, &query, body, &request_id).await {
        Ok(response) => response,
        Err(error) => {
            let status = status_for(&error);
            let code = error_code(&error);
            let message = public_error_message(&code).to_string();
            log_request_failure(
                &request_id,
                request_method,
                request_uri.path(),
                status,
                &code,
                &error,
            );
            error_response(status, code, &message, request_uri, &request_id)
        }
    };
    insert_header(response.headers_mut(), "x-amz-request-id", &request_id);
    tracing::info!(%request_id, status = %response.status(), "S3 response ready");
    apply_cors(&state, request_uri, request_headers, response).await
}

fn parse_copy_source(source: &str) -> Result<(String, String)> {
    if source.contains('?') {
        bail!(RequestError::NotImplemented);
    }
    let source = source.trim_start_matches('/');
    let mut parts = source.splitn(2, '/');
    let bucket = decode_path(parts.next().unwrap_or_default())?;
    let key = decode_path(parts.next().unwrap_or_default())?;
    if bucket.is_empty() || key.is_empty() {
        bail!(RequestError::InvalidRequest);
    }
    Ok((bucket, key))
}

fn metadata_from_headers(headers: &HeaderMap) -> ObjectMetadata {
    let text = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(ToOwned::to_owned)
    };
    let mut user = BTreeMap::new();
    for (name, value) in headers {
        if let Some(name) = name.as_str().strip_prefix("x-amz-meta-")
            && let Ok(value) = value.to_str()
        {
            user.insert(name.to_string(), value.to_string());
        }
    }
    ObjectMetadata {
        content_type: text("content-type"),
        content_disposition: text("content-disposition"),
        content_encoding: text("content-encoding"),
        cache_control: text("cache-control"),
        expires: text("expires"),
        user,
    }
}

fn object_headers(object: &ObjectHead, range: &std::ops::Range<i64>, partial: bool) -> HeaderMap {
    let length = range.end - range.start;
    let mut headers = HeaderMap::new();
    insert_header(&mut headers, header::ETAG, &quoted(&object.etag));
    insert_header(
        &mut headers,
        header::LAST_MODIFIED,
        &httpdate::fmt_http_date(
            std::time::UNIX_EPOCH
                + std::time::Duration::from_secs(object.modified_at.max(0) as u64),
        ),
    );
    insert_header(&mut headers, header::CONTENT_LENGTH, &length.to_string());
    insert_header(&mut headers, header::ACCEPT_RANGES, "bytes");
    insert_header(
        &mut headers,
        header::CONTENT_TYPE,
        object
            .metadata
            .content_type
            .as_deref()
            .unwrap_or("application/octet-stream"),
    );
    if let Some(value) = &object.metadata.content_disposition {
        insert_header(&mut headers, header::CONTENT_DISPOSITION, value);
    }
    if let Some(value) = &object.metadata.content_encoding {
        insert_header(&mut headers, header::CONTENT_ENCODING, value);
    }
    if let Some(value) = &object.metadata.cache_control {
        insert_header(&mut headers, header::CACHE_CONTROL, value);
    }
    if let Some(value) = &object.metadata.expires {
        insert_header(&mut headers, header::EXPIRES, value);
    }
    for (key, value) in &object.metadata.user {
        let name = format!("x-amz-meta-{key}");
        insert_dynamic_header(&mut headers, &name, value);
    }
    if partial {
        insert_header(
            &mut headers,
            header::CONTENT_RANGE,
            &format!("bytes {}-{}/{}", range.start, range.end - 1, object.size),
        );
    }
    headers
}

fn check_conditions(object: &ObjectHead, headers: &HeaderMap) -> Result<()> {
    let has_if_match = headers.contains_key(header::IF_MATCH);
    if let Some(value) = headers
        .get(header::IF_MATCH)
        .and_then(|value| value.to_str().ok())
        && value != "*"
        && !value
            .split(',')
            .any(|candidate| normalize_etag(candidate) == object.etag)
    {
        bail!(RequestError::PreconditionFailed);
    }
    let has_if_none_match = headers.contains_key(header::IF_NONE_MATCH);
    if let Some(value) = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|value| value.to_str().ok())
        && (value == "*"
            || value
                .split(',')
                .any(|candidate| normalize_etag(candidate) == object.etag))
    {
        bail!(RequestError::NotModified);
    }
    if !has_if_match
        && let Some(value) = headers
            .get(header::IF_UNMODIFIED_SINCE)
            .and_then(|value| value.to_str().ok())
        && let Ok(timestamp) = httpdate::parse_http_date(value)
    {
        let modified = std::time::UNIX_EPOCH
            + std::time::Duration::from_secs(object.modified_at.max(0) as u64);
        if modified > timestamp {
            bail!(RequestError::PreconditionFailed);
        }
    }
    if !has_if_none_match
        && let Some(value) = headers
            .get(header::IF_MODIFIED_SINCE)
            .and_then(|value| value.to_str().ok())
        && let Ok(timestamp) = httpdate::parse_http_date(value)
    {
        let modified = std::time::UNIX_EPOCH
            + std::time::Duration::from_secs(object.modified_at.max(0) as u64);
        if modified <= timestamp {
            bail!(RequestError::NotModified);
        }
    }
    Ok(())
}

fn object_condition(headers: &HeaderMap) -> ObjectCondition {
    ObjectCondition {
        if_match: headers
            .get(header::IF_MATCH)
            .and_then(|value| value.to_str().ok())
            .map(ToOwned::to_owned),
        if_none_match: headers
            .get(header::IF_NONE_MATCH)
            .and_then(|value| value.to_str().ok())
            .map(ToOwned::to_owned),
    }
}

fn check_copy_source_conditions(object: &ObjectRecord, headers: &HeaderMap) -> Result<()> {
    if let Some(value) = headers
        .get("x-amz-copy-source-if-match")
        .and_then(|value| value.to_str().ok())
        && value != "*"
        && !value
            .split(',')
            .any(|candidate| normalize_etag(candidate) == object.etag)
    {
        bail!(RequestError::PreconditionFailed);
    }
    if let Some(value) = headers
        .get("x-amz-copy-source-if-none-match")
        .and_then(|value| value.to_str().ok())
        && (value == "*"
            || value
                .split(',')
                .any(|candidate| normalize_etag(candidate) == object.etag))
    {
        bail!(RequestError::PreconditionFailed);
    }
    Ok(())
}

fn parse_range(value: Option<&str>, size: i64) -> Result<std::ops::Range<i64>> {
    if size == 0 {
        if value.is_some() {
            bail!(RequestError::InvalidRange);
        }
        return Ok(0..0);
    }
    let Some(value) = value else {
        return Ok(0..size);
    };
    let value = value
        .strip_prefix("bytes=")
        .ok_or_else(|| anyhow!(RequestError::InvalidRange))?;
    if value.contains(',') {
        bail!(RequestError::InvalidRange);
    }
    let (start, end) = value
        .split_once('-')
        .ok_or_else(|| anyhow!(RequestError::InvalidRange))?;
    if start.is_empty() {
        let suffix = end
            .parse::<i64>()
            .map_err(|_| anyhow!(RequestError::InvalidRange))?;
        if suffix <= 0 {
            bail!(RequestError::InvalidRange);
        }
        return Ok((size - suffix).max(0)..size);
    }
    let start = start
        .parse::<i64>()
        .map_err(|_| anyhow!(RequestError::InvalidRange))?;
    if start < 0 || start >= size {
        bail!(RequestError::InvalidRange);
    }
    let end = if end.is_empty() {
        size - 1
    } else {
        end.parse::<i64>()
            .map_err(|_| anyhow!(RequestError::InvalidRange))?
            .min(size - 1)
    };
    if end < start {
        bail!(RequestError::InvalidRange);
    }
    Ok(start..end + 1)
}

fn validate_bucket(bucket: &str) -> Result<()> {
    if bucket.is_empty()
        || bucket.len() > 63
        || !bucket
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'.')
        || !bucket.as_bytes()[0].is_ascii_alphanumeric()
        || !bucket.as_bytes()[bucket.len() - 1].is_ascii_alphanumeric()
    {
        bail!(RequestError::InvalidBucketName);
    }
    Ok(())
}

fn query_value(query: &[(String, String)], name: &str) -> Option<String> {
    query
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.clone())
}
fn quoted(value: &str) -> String {
    format!("\"{value}\"")
}
fn format_time(timestamp: i64) -> String {
    OffsetDateTime::from_unix_timestamp(timestamp.max(0))
        .unwrap_or(OffsetDateTime::UNIX_EPOCH)
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}
fn insert_header(headers: &mut HeaderMap, name: impl header::IntoHeaderName, value: &str) {
    if let Ok(value) = HeaderValue::from_str(value) {
        headers.insert(name, value);
    }
}
fn insert_dynamic_header(headers: &mut HeaderMap, name: &str, value: &str) {
    if let (Ok(name), Ok(value)) = (
        HeaderName::from_bytes(name.as_bytes()),
        HeaderValue::from_str(value),
    ) {
        headers.insert(name, value);
    }
}

fn empty_response(status: StatusCode) -> Response {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = status;
    response
}

fn classify(error: &anyhow::Error) -> Option<RequestError> {
    use crate::limits::LimitError;
    error.downcast_ref::<RequestError>().copied().or_else(|| {
        error.chain().find_map(|cause| {
            if let Some(kind) = cause.downcast_ref::<RequestError>() {
                return Some(*kind);
            }
            cause.downcast_ref::<LimitError>().map(|kind| match kind {
                LimitError::SlowDown => RequestError::SlowDown,
                LimitError::EntityTooLarge => RequestError::EntityTooLarge,
            })
        })
    })
}

fn status_for(error: &anyhow::Error) -> StatusCode {
    use RequestError::*;
    match classify(error) {
        Some(NoSuchKey | NoSuchBucket | NoSuchUpload) => StatusCode::NOT_FOUND,
        Some(EntityTooLarge) => StatusCode::PAYLOAD_TOO_LARGE,
        Some(RequestTimeout) => StatusCode::REQUEST_TIMEOUT,
        Some(SlowDown) => StatusCode::SERVICE_UNAVAILABLE,
        Some(PreconditionFailed) => StatusCode::PRECONDITION_FAILED,
        Some(NotModified) => StatusCode::NOT_MODIFIED,
        Some(BucketNotEmpty) => StatusCode::CONFLICT,
        Some(InvalidRange) => StatusCode::RANGE_NOT_SATISFIABLE,
        Some(NotImplemented) => StatusCode::NOT_IMPLEMENTED,
        Some(MethodNotAllowed) => StatusCode::METHOD_NOT_ALLOWED,
        Some(AccessDenied | SignatureDoesNotMatch | RequestTimeTooSkewed) => StatusCode::FORBIDDEN,
        Some(
            EntityTooSmall
            | IncompleteBody
            | BadDigest
            | InvalidDigest
            | XAmzContentSHA256Mismatch
            | InvalidPartOrder
            | InvalidPart
            | InvalidRequest
            | InvalidArgument
            | InvalidBucketName
            | MalformedXML,
        ) => StatusCode::BAD_REQUEST,
        None => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

fn error_code(error: &anyhow::Error) -> String {
    classify(error)
        .map(|kind| kind.to_string())
        .unwrap_or_else(|| "InternalError".to_string())
}

fn public_error_message(code: &str) -> &str {
    if code == "InternalError" {
        "Internal server error"
    } else {
        code
    }
}

fn log_request_failure(
    request_id: &str,
    method: &Method,
    path: &str,
    status: StatusCode,
    code: &str,
    error: &anyhow::Error,
) {
    if matches!(code, "NoSuchKey" | "NoSuchUpload") {
        tracing::debug!(
            request_id,
            %method,
            path,
            %status,
            code,
            error = %error,
            "S3 request failed"
        );
    } else {
        tracing::error!(
            request_id,
            %method,
            path,
            %status,
            code,
            error = %error,
            "S3 request failed"
        );
    }
}

fn error_response(
    status: StatusCode,
    code: String,
    message: &str,
    uri: &Uri,
    request_id: &str,
) -> Response {
    if status == StatusCode::NOT_MODIFIED {
        // 304 responses must not carry a body.
        let mut response = empty_response(status);
        insert_header(response.headers_mut(), "x-amz-request-id", request_id);
        return response;
    }
    let retryable = code == "SlowDown";
    let response = ErrorXml {
        code,
        message: message.to_string(),
        resource: uri.path().to_string(),
        request_id: request_id.to_string(),
    };
    let xml = to_string(&response)
        .unwrap_or_else(|_| "<Error><Code>InternalError</Code></Error>".to_string());
    let mut response = Response::new(Body::from(format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>{}",
        with_namespace(&xml)
    )));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/xml"),
    );
    insert_header(response.headers_mut(), "x-amz-request-id", request_id);
    if retryable {
        insert_header(response.headers_mut(), "retry-after", "5");
    }
    response
}

fn is_streaming_payload(headers: &HeaderMap) -> bool {
    headers
        .get("x-amz-content-sha256")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("STREAMING-"))
        || headers
            .get(header::CONTENT_ENCODING)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(',')
                    .any(|token| token.trim().eq_ignore_ascii_case("aws-chunked"))
            })
}

fn request_content_length(headers: &HeaderMap) -> Result<Option<i64>> {
    let Some(value) = headers.get(header::CONTENT_LENGTH) else {
        return Ok(None);
    };
    let value = value
        .to_str()
        .map_err(|_| anyhow!(RequestError::InvalidRequest))?
        .parse::<i64>()
        .map_err(|_| anyhow!(RequestError::InvalidRequest))?;
    if value < 0 {
        bail!(RequestError::InvalidRequest);
    }
    Ok(Some(value))
}

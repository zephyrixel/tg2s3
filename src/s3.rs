use self::cors::apply_cors;
use self::target::decode_path;
use self::xml::ErrorXml;
use crate::engine::Engine;
use crate::model::{ObjectCondition, ObjectMetadata};
use crate::request_error::RequestError;
use anyhow::{Result, bail};
use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, Request, StatusCode, Uri, header};
use axum::response::Response;
use quick_xml::se::to_string;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::Arc;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use url::form_urlencoded;
use uuid::Uuid;

mod access;
mod attributes;
mod body;
mod chunked;
mod cors;
mod headers;
mod list;
mod multipart;
mod object;
mod read;
mod route;
mod target;
#[cfg(test)]
mod tests;
mod xml;

pub fn router(state: Engine) -> axum::Router {
    axum::Router::new()
        .fallback(handle)
        .layer(axum::middleware::map_response(
            |mut response: Response| async move {
                response
                    .headers_mut()
                    .entry(header::CACHE_CONTROL)
                    .or_insert(HeaderValue::from_static("no-store"));
                response
            },
        ))
        .with_state(Arc::new(state))
}

async fn readyz(state: &Engine) -> Response {
    match state.ready().await {
        Ok(()) => empty_response(StatusCode::OK),
        Err(error) => {
            tracing::warn!(error = %error, "catalog readiness check failed");
            empty_response(StatusCode::SERVICE_UNAVAILABLE)
        }
    }
}

async fn handle(State(state): State<Arc<Engine>>, request: Request<Body>) -> Response {
    let (parts, mut body) = request.into_parts();
    // Probe paths can also be object keys on bucket hosts.
    if matches!(parts.uri.path(), "/healthz" | "/readyz")
        && matches!(parts.method, Method::GET | Method::HEAD)
        && parts.uri.query().is_none()
        && !parts.headers.contains_key(header::AUTHORIZATION)
        && target::Target::virtual_bucket(&parts.headers, state.config.public_host.as_deref())
            .is_none()
    {
        return if parts.uri.path() == "/readyz" {
            readyz(&state).await
        } else {
            empty_response(StatusCode::OK)
        };
    }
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
                return apply_cors(&state, &parts, response).await;
            }
        }
    } else {
        None
    };
    let authorized = match access::authorize(&state.config, &parts, &query, payload_hash.as_deref())
    {
        Ok(authorized) => authorized,
        Err(error) => {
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
                &parts,
                error_response(
                    if classify(&error) == Some(RequestError::InvalidRequest) {
                        StatusCode::BAD_REQUEST
                    } else {
                        StatusCode::FORBIDDEN
                    },
                    code.clone(),
                    &code,
                    &parts.uri,
                    &request_id,
                ),
            )
            .await;
        }
    };
    tracing::info!(
        request_id = %request_id,
        method = %parts.method,
        path = %request_uri.path(),
        query_keys = ?query_keys,
        host = ?request_headers.get(header::HOST).and_then(|value| value.to_str().ok()),
        "S3 request received"
    );
    let request_method = &parts.method;
    let mut response =
        match route::dispatch(&state, &parts, &query, body, &request_id, authorized).await {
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
                let mut response = error_response(status, code, &message, request_uri, &request_id);
                if matches!(*request_method, Method::GET | Method::HEAD)
                    && let Some(RequestError::InvalidRange(size)) = classify(&error)
                {
                    insert_header(
                        response.headers_mut(),
                        header::CONTENT_RANGE,
                        &format!("bytes */{size}"),
                    );
                }
                response
            }
        };
    insert_header(response.headers_mut(), "x-amz-request-id", &request_id);
    tracing::info!(%request_id, status = %response.status(), "S3 response ready");
    apply_cors(&state, &parts, response).await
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
        content_language: text("content-language"),
        content_disposition: text("content-disposition"),
        content_encoding: text("content-encoding").and_then(|value| {
            let encodings = value
                .split(',')
                .map(str::trim)
                .filter(|part| !part.eq_ignore_ascii_case("aws-chunked"))
                .collect::<Vec<_>>()
                .join(", ");
            (!encodings.is_empty()).then_some(encodings)
        }),
        cache_control: text("cache-control"),
        expires: text("expires"),
        user,
        ..Default::default()
    }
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

fn check_copy_source_conditions(etag: &str, modified_at: i64, headers: &HeaderMap) -> Result<()> {
    let header = |name| headers.get(name).and_then(|value| value.to_str().ok());
    let modified =
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(modified_at.max(0) as u64);
    let condition = ObjectCondition {
        if_match: header("x-amz-copy-source-if-match").map(str::to_owned),
        if_none_match: header("x-amz-copy-source-if-none-match").map(str::to_owned),
    };
    if !condition.allows(Some(etag))
        || (condition.if_match.is_none()
            && header("x-amz-copy-source-if-unmodified-since")
                .and_then(|v| httpdate::parse_http_date(v).ok())
                .is_some_and(|since| modified > since))
        || (condition.if_none_match.is_none()
            && header("x-amz-copy-source-if-modified-since")
                .and_then(|v| httpdate::parse_http_date(v).ok())
                .is_some_and(|since| modified <= since))
    {
        bail!(RequestError::PreconditionFailed);
    }
    Ok(())
}

fn validate_bucket(bucket: &str) -> Result<()> {
    crate::config::validate_bucket_name(bucket).map_err(|_| RequestError::InvalidBucketName.into())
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
            if cause.downcast_ref::<std::io::Error>().is_some_and(|err| {
                matches!(
                    err.kind(),
                    std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded
                )
            }) || matches!(cause.downcast_ref::<sqlx::Error>(), Some(sqlx::Error::Database(err))
                    if err.code().as_deref() == Some("13"))
            // SQLITE_FULL
            {
                return Some(RequestError::SlowDown);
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
        Some(BucketNotEmpty) => StatusCode::CONFLICT,
        Some(InvalidRange(_)) => StatusCode::RANGE_NOT_SATISFIABLE,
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
    let retryable = code == "SlowDown";
    let response = ErrorXml {
        code,
        message: message.to_string(),
        resource: uri.path().to_string(),
        request_id: request_id.to_string(),
    };
    let xml = to_string(&response)
        .unwrap_or_else(|_| "<Error><Code>InternalError</Code></Error>".to_string());
    // S3 clients identify errors by the unqualified root element.
    let mut response = Response::new(Body::from(format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>{xml}"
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

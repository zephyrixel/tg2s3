use self::target::{Target, decode_path};
use crate::engine::Engine;
use crate::model::{ObjectCondition, ObjectMetadata};
use crate::request_error::RequestError;
use anyhow::{Result, bail};
use axum::body::Body;
use axum::extract::State;
use axum::http::{
    HeaderMap, HeaderName, HeaderValue, Method, Request, StatusCode, header, request::Parts,
};
use axum::response::Response;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;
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
mod response;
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
            tracing::warn!(
                error = crate::diagnostic(&error),
                "catalog readiness check failed"
            );
            empty_response(StatusCode::SERVICE_UNAVAILABLE)
        }
    }
}

async fn handle(State(state): State<Arc<Engine>>, request: Request<Body>) -> Response {
    let (parts, body) = request.into_parts();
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
    let started = Instant::now();
    let request_id = Uuid::new_v4().simple().to_string();
    tracing::debug!(
        %request_id, method = %parts.method, path = ?parts.uri.path(),
        host = ?parts.headers.get(header::HOST),
        "S3 request received"
    );
    let (target, result) = match Target::parse(
        &parts.uri,
        &parts.headers,
        state.config.public_host.as_deref(),
    ) {
        Ok(target) => {
            let result = dispatch(&state, &parts, &target, body, &request_id).await;
            (Some(target), result)
        }
        Err(error) => (None, Err(error)),
    };
    response::finish(
        &state,
        &parts,
        target.as_ref(),
        &request_id,
        started,
        result,
    )
    .await
}

async fn dispatch(
    state: &Engine,
    parts: &Parts,
    target: &Target,
    mut body: Body,
    request_id: &str,
) -> Result<Response> {
    let query: Vec<_> = form_urlencoded::parse(parts.uri.query().unwrap_or_default().as_bytes())
        .into_owned()
        .collect();
    let is_cors_put = parts.method == Method::PUT && query.iter().any(|(key, _)| key == "cors");
    let payload_hash = if is_cors_put && !parts.headers.contains_key("x-amz-content-sha256") {
        let bytes = body::control_bytes(body, body::MAX_CORS_BODY).await?;
        let hash = hex::encode(Sha256::digest(&bytes));
        body = Body::from(bytes);
        Some(hash)
    } else {
        None
    };
    let authorized = access::authorize(
        &state.config,
        parts,
        target,
        &query,
        payload_hash.as_deref(),
    )?;
    route::dispatch(state, parts, &query, body, request_id, authorized).await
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

use crate::engine::Engine;
use crate::request_error::RequestError;
use anyhow::Result;
use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::Response;
use response::RequestLog;
use s3s::dto::Timestamp;
use s3s::{S3Request, S3Response};

mod access;
mod acl;
mod attributes;
mod body;
mod bucket;
mod control;
mod cors;
mod headers;
mod list;
mod multipart;
mod object;
mod parameters;
mod post;
mod protocol;
mod public_access;
mod read;
mod response;
mod tagging;
#[cfg(test)]
mod tests;
mod versions;

pub use protocol::router;

type Query = Vec<(String, String)>;
type Reply<T> = Result<S3Response<T>>;

fn timestamp(seconds: i64) -> Timestamp {
    time::OffsetDateTime::from_unix_timestamp(seconds.max(0))
        .unwrap_or(time::OffsetDateTime::UNIX_EPOCH)
        .into()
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

// These three s3s write inputs share the same metadata fields.
macro_rules! metadata {
    ($i:ident) => {
        crate::model::ObjectMetadata {
            content_type: $i.content_type,
            content_language: $i.content_language,
            content_disposition: $i.content_disposition,
            content_encoding: $i.content_encoding.and_then(|value| {
                let encodings = value
                    .split(',')
                    .map(str::trim)
                    .filter(|part| !part.eq_ignore_ascii_case("aws-chunked"))
                    .collect::<Vec<_>>()
                    .join(", ");
                (!encodings.is_empty()).then_some(encodings)
            }),
            cache_control: $i.cache_control,
            expires: $i.expires,
            user: $i.metadata.unwrap_or_default(),
            ..Default::default()
        }
    };
}
use metadata;

fn insert_header(headers: &mut HeaderMap, name: impl header::IntoHeaderName, value: &str) {
    if let Ok(value) = HeaderValue::from_str(value) {
        headers.insert(name, value);
    }
}
fn empty_response(status: StatusCode) -> Response {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

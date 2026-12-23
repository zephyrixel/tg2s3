use super::target::Target;
use crate::auth::ChunkVerifier;
use crate::config::Config;
use crate::request_error::RequestError;
use anyhow::{Result, ensure};
use axum::http::{Method, header, request::Parts};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Access {
    Signed,
    Presigned,
    Public(u32),
    Anonymous,
}

pub(super) struct Authorized<'a> {
    pub target: &'a Target,
    pub access: Access,
    pub scope: Option<&'a str>,
    pub verifier: Option<ChunkVerifier>,
}

pub(super) fn authorize<'a>(
    config: &'a Config,
    request: &Parts,
    target: &'a Target,
    query: &[(String, String)],
    payload_hash: Option<&str>,
) -> Result<Authorized<'a>> {
    let Parts {
        method,
        uri,
        headers,
        ..
    } = request;
    let unsigned = if method == Method::OPTIONS || config.allow_anonymous {
        Some(Access::Anonymous)
    } else {
        public_read(config, target, request, query)
    };
    if let Some(access) = unsigned {
        return Ok(Authorized {
            target,
            access,
            scope: None,
            verifier: None,
        });
    }

    let signed = config
        .auth
        .authenticate(method, uri, headers, query, payload_hash)
        .map_err(|error| {
            error
                .downcast_ref::<RequestError>()
                .copied()
                .unwrap_or(RequestError::AccessDenied)
        })?;
    if let (Some(scope), Some(bucket)) = (signed.bucket, &target.bucket) {
        ensure!(scope == bucket, RequestError::AccessDenied);
    }
    Ok(Authorized {
        target,
        access: if signed.presigned {
            Access::Presigned
        } else {
            Access::Signed
        },
        scope: signed.bucket,
        verifier: signed.verifier,
    })
}

fn public_read(
    config: &Config,
    target: &Target,
    request: &Parts,
    query: &[(String, String)],
) -> Option<Access> {
    let bucket = config.buckets.get(target.bucket.as_ref()?)?;
    let key = target.key.as_deref()?;
    // Only unsigned object reads qualify. Never retry a failed signature
    // anonymously or expose the bucket's administrative subresources.
    (matches!(request.method, Method::GET | Method::HEAD)
        && bucket.allows_public_read(key)
        && !request.headers.contains_key(header::AUTHORIZATION)
        && !request.headers.contains_key("x-amz-date")
        && !request.headers.contains_key("x-amz-security-token")
        && query
            .iter()
            .all(|(name, _)| matches!(name.as_str(), "v" | "x-id" | "partNumber")))
    .then_some(Access::Public(bucket.public_max_age))
}

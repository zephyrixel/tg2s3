use crate::request_error::RequestError;
use anyhow::{Result, anyhow, bail};
use axum::http::{HeaderMap, Method, Uri, header};

pub(super) struct Target {
    pub(super) bucket: Option<String>,
    pub(super) key: Option<String>,
}

impl Target {
    pub(super) fn parse(uri: &Uri, headers: &HeaderMap, public_host: Option<&str>) -> Result<Self> {
        let host = headers
            .get(header::HOST)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        let path = uri.path().strip_prefix('/').unwrap_or(uri.path());
        if let Some(public_host) = public_host {
            let public_host = public_host.trim_end_matches('/');
            if host != public_host {
                let bucket = host
                    .strip_suffix(public_host)
                    .and_then(|prefix| prefix.strip_suffix('.'))
                    .unwrap_or_default();
                if !bucket.is_empty() {
                    return Ok(Self {
                        bucket: Some(bucket.to_string()),
                        key: if path.is_empty() {
                            None
                        } else {
                            Some(decode_path(path)?)
                        },
                    });
                }
            }
        }
        if path.is_empty() {
            return Ok(Self {
                bucket: None,
                key: None,
            });
        }
        let (bucket, key) = match path.split_once('/') {
            Some((bucket, key)) => (bucket, (!key.is_empty()).then_some(key)),
            None => (path, None),
        };
        Ok(Self {
            bucket: Some(decode_path(bucket)?),
            key: key.map(decode_path).transpose()?,
        })
    }
}

/// Subresources never fall through to plain object or bucket writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Resource<'a> {
    Base,
    Cors,
    Location,
    Attributes,
    ReadPart(i32),
    Delete,
    Uploads,
    Upload(&'a str),
}

impl<'a> Resource<'a> {
    pub(super) fn parse(method: &Method, query: &'a [(String, String)]) -> Result<Self> {
        let mut resource = Self::Base;
        let mut part = false;
        for (name, value) in query {
            let selector = match name.as_str() {
                "cors" => Self::Cors,
                "location" => Self::Location,
                "attributes" if *method == Method::GET => Self::Attributes,
                "partNumber" if matches!(*method, Method::GET | Method::HEAD) => {
                    let number = value
                        .parse::<i32>()
                        .ok()
                        .filter(|n| (1..=crate::engine::MAX_MULTIPART_PARTS as i32).contains(n))
                        .ok_or(RequestError::InvalidArgument)?;
                    Self::ReadPart(number)
                }
                "delete" => Self::Delete,
                "uploads" => Self::Uploads,
                "uploadId" if !value.is_empty() => Self::Upload(value),
                "uploadId" => bail!(RequestError::InvalidArgument),
                "partNumber" if *method == Method::PUT && !part => {
                    part = true;
                    continue;
                }
                "x-id" => continue,
                "v" if matches!(*method, Method::GET | Method::HEAD) => continue,
                name if name
                    .get(..6)
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case("x-amz-")) =>
                {
                    continue;
                }
                name if *method == Method::GET && is_read_parameter(name) => continue,
                name if *method == Method::HEAD && response_header(name).is_some() => continue,
                _ => bail!(RequestError::NotImplemented),
            };
            if resource != Self::Base {
                bail!(RequestError::InvalidRequest);
            }
            resource = selector;
        }
        if part && !matches!(resource, Self::Upload(_)) {
            bail!(RequestError::InvalidRequest);
        }
        Ok(resource)
    }
}

fn is_read_parameter(name: &str) -> bool {
    matches!(
        name,
        "list-type"
            | "prefix"
            | "delimiter"
            | "encoding-type"
            | "marker"
            | "max-keys"
            | "start-after"
            | "continuation-token"
            | "fetch-owner"
            | "key-marker"
            | "upload-id-marker"
            | "max-uploads"
            | "part-number-marker"
            | "max-parts"
    ) || response_header(name).is_some()
}

pub(super) fn response_header(name: &str) -> Option<header::HeaderName> {
    match name {
        "response-content-type" => Some(header::CONTENT_TYPE),
        "response-content-disposition" => Some(header::CONTENT_DISPOSITION),
        "response-content-encoding" => Some(header::CONTENT_ENCODING),
        "response-content-language" => Some(header::CONTENT_LANGUAGE),
        "response-cache-control" => Some(header::CACHE_CONTROL),
        "response-expires" => Some(header::EXPIRES),
        _ => None,
    }
}

pub(super) fn decode_path(path: &str) -> Result<String> {
    Ok(percent_encoding::percent_decode_str(path)
        .decode_utf8()
        .map_err(|_| anyhow!(RequestError::InvalidRequest))?
        .to_string())
}

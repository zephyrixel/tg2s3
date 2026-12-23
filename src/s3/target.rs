use crate::request_error::RequestError;
use anyhow::{Result, anyhow, bail};
use axum::http::{HeaderMap, Method, Uri, header};

pub(super) struct Target {
    pub(super) bucket: Option<String>,
    pub(super) key: Option<String>,
}

impl Target {
    // Match the DNS suffix without changing the bucket's spelling or the
    // original Host header used when verifying the signature.
    pub(super) fn virtual_bucket<'a>(
        headers: &'a HeaderMap,
        public_host: Option<&str>,
    ) -> Option<&'a str> {
        let suffix = public_host?;
        let host = headers.get(header::HOST)?.to_str().ok()?;
        let host = match host.rsplit_once(':') {
            Some((name, port)) if !suffix.contains(':') && port.parse::<u16>().is_ok() => name,
            _ => host,
        };
        let (prefix, domain) = host.split_at_checked(host.len().checked_sub(suffix.len())?)?;
        let bucket = prefix.strip_suffix('.')?;
        (!bucket.is_empty() && domain.eq_ignore_ascii_case(suffix)).then_some(bucket)
    }

    pub(super) fn parse(uri: &Uri, headers: &HeaderMap, public_host: Option<&str>) -> Result<Self> {
        let path = uri.path().strip_prefix('/').unwrap_or(uri.path());
        if let Some(bucket) = Self::virtual_bucket(headers, public_host) {
            return Ok(Self {
                bucket: Some(bucket.to_string()),
                key: (!path.is_empty()).then(|| decode_path(path)).transpose()?,
            });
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

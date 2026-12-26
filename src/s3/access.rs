use super::{Query, RequestError, RequestLog, headers};
use crate::config::Config;
use anyhow::{Result, bail, ensure};
use http::{Method, header};
use s3s::access::{S3Access, S3AccessContext};
use s3s::host::{S3Host, VirtualHost};
use s3s::{S3Request, S3Result};
use std::sync::Arc;

pub(super) struct PublicHost(pub String);

// Preserve the signed Host spelling and respect explicitly configured ports.
pub(super) fn virtual_bucket<'a>(host: &'a str, suffix: &str) -> Option<&'a str> {
    let host = match host.rsplit_once(':') {
        Some((name, port)) if !suffix.contains(':') && port.parse::<u16>().is_ok() => name,
        _ => host,
    };
    let (prefix, domain) = host.split_at_checked(host.len().checked_sub(suffix.len())?)?;
    let bucket = prefix.strip_suffix('.')?;
    (!bucket.is_empty() && domain.eq_ignore_ascii_case(suffix)).then_some(bucket)
}

impl S3Host for PublicHost {
    fn parse_host_header<'a>(&'a self, host: &'a str) -> S3Result<VirtualHost<'a>> {
        Ok(match virtual_bucket(host, &self.0) {
            Some(bucket) => VirtualHost::new(&self.0).with_bucket(bucket),
            None => VirtualHost::new(host),
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Access {
    Signed,
    Presigned,
    Public(u32),
    Anonymous,
}

pub(super) struct Policy(pub Arc<Config>);

pub(super) fn scope<'a, T>(config: &'a Config, req: &S3Request<T>) -> Option<&'a str> {
    config
        .auth
        .bucket_for_access_key(&req.credentials.as_ref()?.access_key)
}

pub(super) fn is_admin<T>(config: &Config, req: &S3Request<T>) -> bool {
    req.credentials.is_some() && scope(config, req).is_none()
}

#[async_trait::async_trait]
impl S3Access for Policy {
    async fn check(&self, cx: &mut S3AccessContext<'_>) -> S3Result<()> {
        let query = cx.extensions_mut().remove::<Query>().expect("parsed query");
        let log = RequestLog::get(cx.extensions_mut());
        let access = self
            .authorize(cx, &query)
            .map_err(|error| log.error(error, cx.method()))?;
        validate(cx, &query).map_err(|error| log.error(error, cx.method()))?;
        cx.extensions_mut().insert(access);
        Ok(())
    }
}

impl Policy {
    fn authorize(&self, cx: &S3AccessContext<'_>, query: &Query) -> Result<Access> {
        let path = cx.s3_path();
        if let Some(credentials) = cx.credentials() {
            if let (Some(scope), Some(bucket)) = (
                self.0.auth.bucket_for_access_key(&credentials.access_key),
                path.get_bucket_name(),
            ) {
                ensure!(scope == bucket, RequestError::AccessDenied);
            }
            return Ok(if query.iter().any(|(name, _)| name == "X-Amz-Signature") {
                Access::Presigned
            } else {
                Access::Signed
            });
        }
        if self.0.allow_anonymous {
            ensure!(
                !matches!(
                    cx.s3_op().name(),
                    "GetBucketVersioning" | "PutBucketVersioning" | "ListObjectVersions"
                ) && !query.iter().any(|(name, _)| name == "versionId"),
                RequestError::AccessDenied
            );
            return Ok(Access::Anonymous);
        }
        if matches!(cx.s3_op().name(), "GetObject" | "HeadObject")
            && let Some((bucket, key)) = path.as_object()
            && let Some(policy) = self.0.buckets.get(bucket)
            && policy.allows_public_read(key)
            && !cx.headers().contains_key(header::AUTHORIZATION)
            && !cx.headers().contains_key("x-amz-date")
            && !cx.headers().contains_key("x-amz-security-token")
            && query
                .iter()
                .all(|(name, _)| matches!(name.as_str(), "v" | "x-id" | "partNumber"))
        {
            return Ok(Access::Public(policy.public_max_age));
        }
        bail!(RequestError::AccessDenied)
    }
}

// s3s tolerates unmodeled query parameters. Never let an unsupported
// subresource fall through to a plain object overwrite or delete.
fn validate(cx: &S3AccessContext<'_>, query: &Query) -> Result<()> {
    let op = cx.s3_op().name();
    let mut selectors = std::collections::HashSet::new();
    for (name, value) in query {
        if matches!(
            name.as_str(),
            "tagging"
                | "versionId"
                | "versions"
                | "versioning"
                | "version-id-marker"
                | "key-marker"
        ) {
            ensure!(selectors.insert(name), RequestError::InvalidArgument);
            match name.as_str() {
                "versionId" => {
                    ensure!(!value.is_empty(), RequestError::InvalidArgument);
                    ensure!(
                        matches!(
                            op,
                            "GetObject"
                                | "HeadObject"
                                | "GetObjectAttributes"
                                | "DeleteObject"
                                | "GetObjectTagging"
                                | "PutObjectTagging"
                                | "DeleteObjectTagging"
                        ),
                        RequestError::InvalidRequest
                    );
                }
                "tagging" => ensure!(
                    matches!(
                        op,
                        "GetObjectTagging"
                            | "PutObjectTagging"
                            | "DeleteObjectTagging"
                            | "GetBucketTagging"
                            | "PutBucketTagging"
                            | "DeleteBucketTagging"
                    ) && value.is_empty(),
                    RequestError::InvalidRequest
                ),
                "versioning" => ensure!(
                    matches!(op, "GetBucketVersioning" | "PutBucketVersioning") && value.is_empty(),
                    RequestError::InvalidRequest
                ),
                "versions" => ensure!(
                    op == "ListObjectVersions" && value.is_empty(),
                    RequestError::InvalidRequest
                ),
                "version-id-marker" => ensure!(
                    op == "ListObjectVersions" && !value.is_empty(),
                    RequestError::InvalidArgument
                ),
                "key-marker" => ensure!(
                    matches!(op, "ListObjectVersions" | "ListMultipartUploads"),
                    RequestError::InvalidArgument
                ),
                _ => unreachable!(),
            }
            continue;
        }
        if name.starts_with("response-") {
            ensure!(cx.credentials().is_some(), RequestError::AccessDenied);
        }
        if matches!(*cx.method(), Method::GET | Method::HEAD)
            || name == "x-id"
            || matches!(
                name.as_str(),
                "X-Amz-Algorithm"
                    | "X-Amz-Credential"
                    | "X-Amz-SignedHeaders"
                    | "X-Amz-Date"
                    | "X-Amz-Expires"
                    | "X-Amz-Signature"
                    | "X-Amz-Security-Token"
                    | "X-Amz-Content-Sha256"
            )
        {
            continue;
        }
        let allowed = match name.as_str() {
            "cors" => matches!(op, "PutBucketCors" | "DeleteBucketCors"),
            "uploads" => op == "CreateMultipartUpload",
            "delete" => op == "DeleteObjects",
            "uploadId" => matches!(
                op,
                "AbortMultipartUpload"
                    | "CompleteMultipartUpload"
                    | "UploadPart"
                    | "UploadPartCopy"
            ),
            "partNumber" => matches!(op, "UploadPart" | "UploadPartCopy"),
            _ => false,
        };
        ensure!(allowed, RequestError::NotImplemented);
    }
    let headers = cx.headers();
    headers::check_features(headers)?;
    if headers.contains_key("x-amz-mfa") {
        bail!(RequestError::NotImplemented);
    }
    if let Some(source) = headers::single(headers, "x-amz-copy-source")?
        && let Some((_, query)) = source.split_once('?')
    {
        ensure!(
            query.starts_with("versionId=") && !query.contains(['&', '?']),
            RequestError::InvalidArgument
        );
    }
    if headers.contains_key("x-amz-copy-source") && !matches!(op, "CopyObject" | "UploadPartCopy")
        || headers::single(headers, "x-amz-tagging")?.is_some()
            && !matches!(op, "PutObject" | "CreateMultipartUpload" | "CopyObject")
        || headers::single(headers, "x-amz-tagging-directive")?.is_some() && op != "CopyObject"
        || headers.contains_key("x-amz-copy-source-range") && op != "UploadPartCopy"
        || headers.contains_key("x-amz-checksum-algorithm")
            && !matches!(
                op,
                "PutObject" | "UploadPart" | "CreateMultipartUpload" | "CopyObject"
            )
        || headers.contains_key("x-amz-checksum-type")
            && !matches!(
                op,
                "PutObject" | "UploadPart" | "CreateMultipartUpload" | "CompleteMultipartUpload"
            )
    {
        bail!(RequestError::InvalidRequest);
    }
    Ok(())
}

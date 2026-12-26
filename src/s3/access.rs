use super::{Engine, Query, RequestError, RequestLog, acl, headers};
use crate::config::Config;
use anyhow::{Result, bail, ensure};
use http::{Method, header};
use s3s::access::{S3Access, S3AccessContext};
use s3s::host::{S3Host, VirtualHost};
use s3s::{S3Request, S3Result};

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

pub(super) struct Policy(pub Engine);

pub(super) fn check_scope(config: &Config, key: &str, bucket: &str) -> Result<()> {
    ensure!(
        config
            .auth
            .bucket_for_access_key(key)
            .is_none_or(|scope| scope == bucket),
        RequestError::AccessDenied
    );
    Ok(())
}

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
        if matches!(access, Access::Public(_) | Access::Anonymous)
            && let Some(bucket) = cx.s3_path().get_bucket_name()
        {
            self.0
                .require_public_access(bucket)
                .await
                .map_err(|error| log.error(error, cx.method()))?;
        }
        cx.extensions_mut().insert(access);
        Ok(())
    }
}

impl Policy {
    fn authorize(&self, cx: &S3AccessContext<'_>, query: &Query) -> Result<Access> {
        let path = cx.s3_path();
        if let Some(credentials) = cx.credentials() {
            if let Some(bucket) = path.get_bucket_name() {
                check_scope(&self.0.config, &credentials.access_key, bucket)?;
            }
            return Ok(if query.iter().any(|(name, _)| name == "X-Amz-Signature") {
                Access::Presigned
            } else {
                Access::Signed
            });
        }
        if self.0.config.allow_anonymous {
            ensure!(
                !matches!(
                    cx.s3_op().name(),
                    "GetBucketVersioning" | "PutBucketVersioning" | "ListObjectVersions"
                ) && !query.iter().any(|(name, _)| matches!(
                    name.as_str(),
                    "versionId" | "acl" | "ownershipControls" | "publicAccessBlock"
                )),
                RequestError::AccessDenied
            );
            return Ok(Access::Anonymous);
        }
        if matches!(cx.s3_op().name(), "GetObject" | "HeadObject")
            && let Some((bucket, key)) = path.as_object()
            && let Some(policy) = self.0.config.buckets.get(bucket)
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

// s3s tolerates unmodeled query parameters. Bind each selector to its
// operation so a typo or a mixed request can never overwrite or delete data.
fn selector_operations(name: &str) -> Option<&'static [&'static str]> {
    Some(match name {
        "acl" => &[
            "GetBucketAcl",
            "PutBucketAcl",
            "GetObjectAcl",
            "PutObjectAcl",
        ],
        "publicAccessBlock" => &[
            "GetPublicAccessBlock",
            "PutPublicAccessBlock",
            "DeletePublicAccessBlock",
        ],
        "ownershipControls" => &[
            "GetBucketOwnershipControls",
            "PutBucketOwnershipControls",
            "DeleteBucketOwnershipControls",
        ],
        "tagging" => &[
            "GetObjectTagging",
            "PutObjectTagging",
            "DeleteObjectTagging",
            "GetBucketTagging",
            "PutBucketTagging",
            "DeleteBucketTagging",
        ],
        "versioning" => &["GetBucketVersioning", "PutBucketVersioning"],
        "versions" | "version-id-marker" => &["ListObjectVersions"],
        "key-marker" => &["ListObjectVersions", "ListMultipartUploads"],
        "versionId" => &[
            "GetObject",
            "HeadObject",
            "GetObjectAttributes",
            "DeleteObject",
            "GetObjectAcl",
            "PutObjectAcl",
            "GetObjectTagging",
            "PutObjectTagging",
            "DeleteObjectTagging",
        ],
        _ => return None,
    })
}

fn validate(cx: &S3AccessContext<'_>, query: &Query) -> Result<()> {
    let op = cx.s3_op().name();
    let mut selectors = std::collections::HashSet::new();
    for (name, value) in query {
        if let Some(operations) = selector_operations(name) {
            ensure!(selectors.insert(name), RequestError::InvalidArgument);
            match name.as_str() {
                "versionId" | "version-id-marker" => {
                    ensure!(!value.is_empty(), RequestError::InvalidArgument)
                }
                "key-marker" => {}
                _ => ensure!(value.is_empty(), RequestError::InvalidRequest),
            }
            let error = if name.ends_with("-marker") {
                RequestError::InvalidArgument
            } else {
                RequestError::InvalidRequest
            };
            ensure!(operations.contains(&op), error);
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
    validate_headers(op, cx.headers())
}

fn validate_headers(op: &str, headers: &http::HeaderMap) -> Result<()> {
    headers::check_features(headers)?;
    if let Some(value) = headers::single(headers, "x-amz-acl")? {
        ensure!(
            matches!(
                op,
                "CreateBucket"
                    | "PutObject"
                    | "CopyObject"
                    | "CreateMultipartUpload"
                    | "PutBucketAcl"
                    | "PutObjectAcl"
            ),
            RequestError::InvalidRequest
        );
        acl::check_canned(value)?;
    }
    if let Some(value) = headers::single(headers, "x-amz-object-ownership")? {
        ensure!(op == "CreateBucket", RequestError::InvalidRequest);
        acl::check_ownership(value)?;
    }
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

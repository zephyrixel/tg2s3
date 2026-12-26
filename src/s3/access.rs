use super::{Engine, Query, RequestError, RequestLog, headers, parameters};
use crate::config::Config;
use anyhow::{Result, bail, ensure};
use http::header;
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
        let op = cx.s3_op().name();
        parameters::validate(op, cx.method(), cx.credentials().is_some(), &query)
            .and_then(|()| headers::validate(op, cx.headers()))
            .map_err(|error| log.error(error, cx.method()))?;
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

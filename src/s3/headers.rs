use crate::checksum::{Algorithm, Checksum, ChecksumSpec, Kind};
use crate::request_error::RequestError;
use anyhow::{Result, bail, ensure};
use axum::http::{HeaderMap, HeaderName, HeaderValue};
use std::borrow::Cow;

pub(super) fn single<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>> {
    let mut values = headers.get_all(name).iter();
    let value = values.next();
    ensure!(values.next().is_none(), RequestError::InvalidArgument);
    value
        .map(|v| v.to_str().map_err(|_| RequestError::InvalidArgument.into()))
        .transpose()
}

/// Some presigners move x-amz-* headers into the authenticated query.
/// Resolve them only after verifying the original wire representation.
pub(super) fn request_headers<'a>(
    headers: &'a HeaderMap,
    query: &[(String, String)],
) -> Result<Cow<'a, HeaderMap>> {
    let mut resolved = Cow::Borrowed(headers);
    for (name, value) in query {
        if !name
            .get(..6)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("x-amz-"))
        {
            continue;
        }
        let name =
            HeaderName::from_bytes(name.as_bytes()).map_err(|_| RequestError::InvalidArgument)?;
        if matches!(
            name.as_str(),
            "x-amz-algorithm"
                | "x-amz-credential"
                | "x-amz-signedheaders"
                | "x-amz-date"
                | "x-amz-expires"
                | "x-amz-signature"
                | "x-amz-security-token"
                | "x-amz-content-sha256"
        ) {
            continue;
        }
        let value = HeaderValue::from_str(value).map_err(|_| RequestError::InvalidArgument)?;
        if let Some(previous) = resolved.get(&name) {
            ensure!(*previous == value, RequestError::InvalidRequest);
        } else {
            resolved.to_mut().insert(name, value);
        }
    }
    Ok(resolved)
}

/// Never acknowledge an unimplemented storage, retention or access policy.
pub(super) fn check_features(headers: &HeaderMap) -> Result<()> {
    for name in headers.keys() {
        let key = name.as_str();
        if matches!(
            key,
            "x-amz-acl"
                | "x-amz-tagging"
                | "x-amz-tagging-directive"
                | "x-amz-website-redirect-location"
                | "x-amz-expected-bucket-owner"
                | "x-amz-source-expected-bucket-owner"
                | "x-amz-copy-source-expected-bucket-owner"
                | "x-amz-bucket-object-lock-enabled"
                | "x-amz-object-ownership"
                | "x-amz-bypass-governance-retention"
                | "x-amz-write-offset-bytes"
        ) || key.starts_with("x-amz-grant-")
            || key.starts_with("x-amz-object-lock-")
            || key.starts_with("x-amz-server-side-encryption")
            || key.starts_with("x-amz-copy-source-server-side-encryption")
        {
            bail!(RequestError::NotImplemented);
        }
    }
    if single(headers, "x-amz-storage-class")?.is_some_and(|class| class != "STANDARD") {
        bail!(RequestError::NotImplemented);
    }
    Ok(())
}

pub(super) fn checksum_kind(headers: &HeaderMap) -> Result<Option<Kind>> {
    match single(headers, "x-amz-checksum-type")? {
        Some("FULL_OBJECT") => Ok(Some(Kind::FullObject)),
        Some("COMPOSITE") => Ok(Some(Kind::Composite)),
        None => Ok(None),
        _ => bail!(RequestError::InvalidArgument),
    }
}

pub(super) fn multipart_spec(headers: &HeaderMap) -> Result<Option<ChecksumSpec>> {
    let kind = checksum_kind(headers)?;
    match single(headers, "x-amz-checksum-algorithm")? {
        Some(name) => Ok(Some(ChecksumSpec::multipart(
            Algorithm::parse(name)?,
            kind,
        )?)),
        None if kind.is_some() => bail!(RequestError::InvalidRequest),
        None => Ok(None),
    }
}

pub(super) fn spec_headers(headers: &mut HeaderMap, spec: ChecksumSpec) {
    headers.insert(
        "x-amz-checksum-algorithm",
        HeaderValue::from_static(spec.algorithm.name()),
    );
    headers.insert(
        "x-amz-checksum-type",
        HeaderValue::from_static(spec.kind.name()),
    );
}

pub(super) fn checksum_headers(headers: &mut HeaderMap, checksum: &Checksum) -> Result<()> {
    let name = format!("x-amz-checksum-{}", checksum.spec.algorithm.name());
    headers.insert(
        HeaderName::from_bytes(name.as_bytes())?,
        HeaderValue::from_str(&checksum.value)?,
    );
    headers.insert(
        "x-amz-checksum-type",
        HeaderValue::from_static(checksum.spec.kind.name()),
    );
    Ok(())
}

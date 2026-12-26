use crate::checksum::{Algorithm, ChecksumSpec, Kind};
use crate::request_error::RequestError;
use anyhow::{Result, bail, ensure};
use axum::http::HeaderMap;

pub(super) fn single<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>> {
    let mut values = headers.get_all(name).iter();
    let value = values.next();
    ensure!(values.next().is_none(), RequestError::InvalidArgument);
    value
        .map(|v| v.to_str().map_err(|_| RequestError::InvalidArgument.into()))
        .transpose()
}

/// Never acknowledge an unimplemented storage, retention or access policy.
pub(super) fn validate(op: &str, headers: &HeaderMap) -> Result<()> {
    for name in headers.keys() {
        let key = name.as_str();
        if key.starts_with("x-amz-grant-") {
            bail!(RequestError::AccessControlListNotSupported);
        }
        if matches!(
            key,
            "x-amz-mfa"
                | "x-amz-if-match-size"
                | "x-amz-if-match-last-modified-time"
                | "x-amz-if-match-initiated-time"
                | "x-amz-website-redirect-location"
                | "x-amz-expected-bucket-owner"
                | "x-amz-source-expected-bucket-owner"
                | "x-amz-copy-source-expected-bucket-owner"
                | "x-amz-bucket-object-lock-enabled"
                | "x-amz-bypass-governance-retention"
                | "x-amz-write-offset-bytes"
        ) || key.starts_with("x-amz-object-lock-")
            || key.starts_with("x-amz-server-side-encryption")
            || key.starts_with("x-amz-copy-source-server-side-encryption")
        {
            bail!(RequestError::NotImplemented);
        }
    }
    if single(headers, "x-amz-storage-class")?.is_some_and(|class| class != "STANDARD") {
        bail!(RequestError::NotImplemented);
    }
    for &(name, operations) in OPERATION_HEADERS {
        let Some(value) = single(headers, name)? else {
            continue;
        };
        ensure!(operations.contains(&op), RequestError::InvalidRequest);
        match name {
            "x-amz-acl" => super::acl::check_canned(value)?,
            "x-amz-object-ownership" => super::acl::check_ownership(value)?,
            "x-amz-copy-source" => {
                if let Some((_, query)) = value.split_once('?') {
                    ensure!(
                        query.starts_with("versionId=") && !query.contains(['&', '?']),
                        RequestError::InvalidArgument
                    );
                }
            }
            _ => {}
        }
    }
    Ok(())
}

const OPERATION_HEADERS: &[(&str, &[&str])] = &[
    (
        "x-amz-acl",
        &[
            "CreateBucket",
            "PutObject",
            "CopyObject",
            "CreateMultipartUpload",
            "PutBucketAcl",
            "PutObjectAcl",
        ],
    ),
    ("x-amz-object-ownership", &["CreateBucket"]),
    ("x-amz-copy-source", &["CopyObject", "UploadPartCopy"]),
    ("x-amz-copy-source-range", &["UploadPartCopy"]),
    (
        "x-amz-tagging",
        &["PutObject", "CreateMultipartUpload", "CopyObject"],
    ),
    ("x-amz-tagging-directive", &["CopyObject"]),
    (
        "x-amz-checksum-algorithm",
        &[
            "PutObject",
            "UploadPart",
            "CreateMultipartUpload",
            "CopyObject",
        ],
    ),
    (
        "x-amz-checksum-type",
        &[
            "PutObject",
            "UploadPart",
            "CreateMultipartUpload",
            "CompleteMultipartUpload",
        ],
    ),
];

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

// s3s generates the same five fields on several distinct XML result types.
macro_rules! set_checksum {
    ($output:ident,$checksum:expr) => {
        if let Some(checksum) = $checksum {
            use crate::checksum::Algorithm::*;
            match checksum.spec.algorithm {
                Crc32 => $output.checksum_crc32 = Some(checksum.value),
                Crc32c => $output.checksum_crc32c = Some(checksum.value),
                Crc64nvme => $output.checksum_crc64nvme = Some(checksum.value),
                Sha1 => $output.checksum_sha1 = Some(checksum.value),
                Sha256 => $output.checksum_sha256 = Some(checksum.value),
            }
        }
    };
}
pub(super) use set_checksum;

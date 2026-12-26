//! Bind each control selector to its XML root before routing and to the
//! allowed S3 operations after routing. s3s otherwise ignores unknown parameters.
use super::{Query, RequestError};
use anyhow::{Result, ensure};
use http::Method;

struct Control {
    selector: &'static str,
    root: &'static str,
    operations: &'static [&'static str],
}

const CONTROLS: &[Control] = &[
    Control {
        selector: "acl",
        root: "AccessControlPolicy",
        operations: &[
            "GetBucketAcl",
            "PutBucketAcl",
            "GetObjectAcl",
            "PutObjectAcl",
        ],
    },
    Control {
        selector: "tagging",
        root: "Tagging",
        operations: &[
            "GetObjectTagging",
            "PutObjectTagging",
            "DeleteObjectTagging",
            "GetBucketTagging",
            "PutBucketTagging",
            "DeleteBucketTagging",
        ],
    },
    Control {
        selector: "publicAccessBlock",
        root: "PublicAccessBlockConfiguration",
        operations: &[
            "GetPublicAccessBlock",
            "PutPublicAccessBlock",
            "DeletePublicAccessBlock",
        ],
    },
    Control {
        selector: "ownershipControls",
        root: "OwnershipControls",
        operations: &[
            "GetBucketOwnershipControls",
            "PutBucketOwnershipControls",
            "DeleteBucketOwnershipControls",
        ],
    },
    Control {
        selector: "versioning",
        root: "VersioningConfiguration",
        operations: &["GetBucketVersioning", "PutBucketVersioning"],
    },
];

fn control(name: &str) -> Option<&'static Control> {
    CONTROLS.iter().find(|c| c.selector == name)
}

pub(super) fn xml_root(query: &Query) -> Option<&'static str> {
    query
        .iter()
        .find_map(|(name, _)| control(name).map(|c| c.root))
}

fn selector_operations(name: &str) -> Option<&'static [&'static str]> {
    Some(match name {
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
        _ => control(name)?.operations,
    })
}

pub(super) fn validate(op: &str, method: &Method, signed: bool, query: &Query) -> Result<()> {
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
            ensure!(signed, RequestError::AccessDenied);
        }
        if matches!(*method, Method::GET | Method::HEAD)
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
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selectors_match_registered_operations_and_never_fall_through_to_object_writes() {
        for c in CONTROLS {
            let query = vec![(c.selector.into(), String::new())];
            assert_eq!(xml_root(&query), Some(c.root));
            for &op in c.operations {
                // The gateway enforces bucket ownership permanently. Let s3s
                // return its default NotImplemented for the removal operation.
                if op != "DeleteBucketOwnershipControls" {
                    assert!(
                        super::super::protocol::INPUTS
                            .iter()
                            .any(|input| input.strip_suffix("Input") == Some(op)),
                        "{op}"
                    );
                }
                assert!(validate(op, &Method::PUT, true, &query).is_ok(), "{op}");
            }
            for op in ["PutObject", "CopyObject", "DeleteObject", "UploadPart"] {
                assert!(
                    validate(op, &Method::PUT, true, &query).is_err(),
                    "{op} ?{}",
                    c.selector
                );
            }
            let mut duplicate = query.clone();
            duplicate.extend(query);
            assert!(validate(c.operations[0], &Method::GET, true, &duplicate).is_err());
        }
    }

    #[test]
    fn version_selectors_do_not_change_an_unrelated_operation() {
        for (op, name, value, valid) in [
            ("GetObjectTagging", "versionId", "null", true),
            ("PutObject", "versionId", "null", false),
            ("DeleteObject", "versionId", "", false),
            ("ListObjectVersions", "key-marker", "", true),
            ("ListMultipartUploads", "version-id-marker", "null", false),
            ("GetObject", "versioning", "", false),
        ] {
            let query = vec![(name.into(), value.into())];
            assert_eq!(
                validate(op, &Method::GET, true, &query).is_ok(),
                valid,
                "{op} {name}"
            );
        }
    }
}

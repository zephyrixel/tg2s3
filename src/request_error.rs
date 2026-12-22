use std::fmt;

/// Stable client-facing classifications. Internal and upstream errors never
/// inherit a public code merely because their diagnostic mentions that code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RequestError {
    NoSuchKey,
    NoSuchBucket,
    NoSuchUpload,
    EntityTooLarge,
    SlowDown,
    PreconditionFailed,
    NotModified,
    BucketNotEmpty,
    EntityTooSmall,
    IncompleteBody,
    BadDigest,
    InvalidDigest,
    RequestTimeout,
    XAmzContentSHA256Mismatch,
    InvalidPartOrder,
    InvalidPart,
    InvalidRequest,
    InvalidRange,
    InvalidArgument,
    InvalidBucketName,
    MalformedXML,
    NotImplemented,
    MethodNotAllowed,
    AccessDenied,
    SignatureDoesNotMatch,
    RequestTimeTooSkewed,
}

impl fmt::Display for RequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for RequestError {}

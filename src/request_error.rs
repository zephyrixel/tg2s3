use http::StatusCode;
use std::fmt;

/// Stable client-facing classifications. Internal and upstream errors never
/// inherit a public code merely because their diagnostic mentions that code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RequestError {
    NoSuchKey,
    NoSuchBucket,
    NoSuchUpload,
    EntityTooLarge,
    /// Seconds until an upstream cooldown expires, if known.
    SlowDown(Option<u64>),
    PreconditionFailed,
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
    InvalidRange(i64),
    InvalidArgument,
    InvalidBucketName,
    MalformedXML,
    NotImplemented,
    MethodNotAllowed,
    AccessDenied,
    SignatureDoesNotMatch,
    RequestTimeTooSkewed,
    InternalError,
}

impl RequestError {
    /// The S3 wire format must be independent of Debug and variant payloads.
    fn definition(self) -> (StatusCode, &'static str) {
        match self {
            Self::NoSuchKey => (StatusCode::NOT_FOUND, "NoSuchKey"),
            Self::NoSuchBucket => (StatusCode::NOT_FOUND, "NoSuchBucket"),
            Self::NoSuchUpload => (StatusCode::NOT_FOUND, "NoSuchUpload"),
            Self::EntityTooLarge => (StatusCode::PAYLOAD_TOO_LARGE, "EntityTooLarge"),
            Self::SlowDown(_) => (StatusCode::SERVICE_UNAVAILABLE, "SlowDown"),
            Self::PreconditionFailed => (StatusCode::PRECONDITION_FAILED, "PreconditionFailed"),
            Self::BucketNotEmpty => (StatusCode::CONFLICT, "BucketNotEmpty"),
            Self::EntityTooSmall => (StatusCode::BAD_REQUEST, "EntityTooSmall"),
            Self::IncompleteBody => (StatusCode::BAD_REQUEST, "IncompleteBody"),
            Self::BadDigest => (StatusCode::BAD_REQUEST, "BadDigest"),
            Self::InvalidDigest => (StatusCode::BAD_REQUEST, "InvalidDigest"),
            Self::RequestTimeout => (StatusCode::REQUEST_TIMEOUT, "RequestTimeout"),
            Self::XAmzContentSHA256Mismatch => {
                (StatusCode::BAD_REQUEST, "XAmzContentSHA256Mismatch")
            }
            Self::InvalidPartOrder => (StatusCode::BAD_REQUEST, "InvalidPartOrder"),
            Self::InvalidPart => (StatusCode::BAD_REQUEST, "InvalidPart"),
            Self::InvalidRequest => (StatusCode::BAD_REQUEST, "InvalidRequest"),
            Self::InvalidRange(_) => (StatusCode::RANGE_NOT_SATISFIABLE, "InvalidRange"),
            Self::InvalidArgument => (StatusCode::BAD_REQUEST, "InvalidArgument"),
            Self::InvalidBucketName => (StatusCode::BAD_REQUEST, "InvalidBucketName"),
            Self::MalformedXML => (StatusCode::BAD_REQUEST, "MalformedXML"),
            Self::NotImplemented => (StatusCode::NOT_IMPLEMENTED, "NotImplemented"),
            Self::MethodNotAllowed => (StatusCode::METHOD_NOT_ALLOWED, "MethodNotAllowed"),
            Self::AccessDenied => (StatusCode::FORBIDDEN, "AccessDenied"),
            Self::SignatureDoesNotMatch => (StatusCode::FORBIDDEN, "SignatureDoesNotMatch"),
            Self::RequestTimeTooSkewed => (StatusCode::FORBIDDEN, "RequestTimeTooSkewed"),
            Self::InternalError => (StatusCode::INTERNAL_SERVER_ERROR, "InternalError"),
        }
    }

    pub(crate) fn status(self) -> StatusCode {
        self.definition().0
    }

    pub(crate) fn code(self) -> &'static str {
        self.definition().1
    }

    pub(crate) fn retry_after(self) -> Option<u64> {
        match self {
            Self::SlowDown(wait) => Some(wait.unwrap_or(5)),
            _ => None,
        }
    }

    pub(crate) fn public_message(self) -> &'static str {
        match self {
            Self::InternalError => "Internal server error",
            _ => self.code(),
        }
    }
}

impl fmt::Display for RequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

impl std::error::Error for RequestError {}

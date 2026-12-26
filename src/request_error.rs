use http::StatusCode;
use std::fmt;

/// Stable client-facing classifications. Internal and upstream errors never
/// inherit a public code merely because their diagnostic mentions that code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RequestError {
    NoSuchKey,
    NoSuchVersion,
    DeleteMarker {
        id: crate::model::VersionId,
        modified_at: i64,
        explicit: bool,
    },
    NoSuchBucket,
    NoSuchTagSet,
    NoSuchPublicAccessBlockConfiguration,
    AccessControlListNotSupported,
    InvalidTag,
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
    InvalidPartOrder,
    InvalidPart,
    InvalidRequest,
    InvalidRange(i64),
    InvalidArgument,
    MalformedXML,
    NotImplemented,
    AccessDenied,
    InvalidAccessKeyId,
    InvalidPolicyDocument,
    MalformedPOSTRequest,
    SignatureDoesNotMatch,
    InternalError,
}

impl RequestError {
    pub(crate) fn code(self) -> s3s::S3ErrorCode {
        use s3s::S3ErrorCode as Code;
        match self {
            Self::NoSuchKey
            | Self::DeleteMarker {
                explicit: false, ..
            } => Code::NoSuchKey,
            Self::DeleteMarker { explicit: true, .. } => Code::MethodNotAllowed,
            Self::NoSuchVersion => Code::NoSuchVersion,
            Self::NoSuchBucket => Code::NoSuchBucket,
            Self::NoSuchTagSet => Code::NoSuchTagSet,
            Self::NoSuchPublicAccessBlockConfiguration => {
                Code::Custom("NoSuchPublicAccessBlockConfiguration".into())
            }
            Self::AccessControlListNotSupported => Code::AccessControlListNotSupported,
            Self::InvalidTag => Code::InvalidTag,
            Self::NoSuchUpload => Code::NoSuchUpload,
            Self::EntityTooLarge => Code::EntityTooLarge,
            Self::SlowDown(_) => Code::SlowDown,
            Self::PreconditionFailed => Code::PreconditionFailed,
            Self::BucketNotEmpty => Code::BucketNotEmpty,
            Self::EntityTooSmall => Code::EntityTooSmall,
            Self::IncompleteBody => Code::IncompleteBody,
            Self::BadDigest => Code::BadDigest,
            Self::InvalidDigest => Code::InvalidDigest,
            Self::RequestTimeout => Code::RequestTimeout,
            Self::InvalidPartOrder => Code::InvalidPartOrder,
            Self::InvalidPart => Code::InvalidPart,
            Self::InvalidRequest => Code::InvalidRequest,
            Self::InvalidRange(_) => Code::InvalidRange,
            Self::InvalidArgument => Code::InvalidArgument,
            Self::MalformedXML => Code::MalformedXML,
            Self::NotImplemented => Code::NotImplemented,
            Self::AccessDenied => Code::AccessDenied,
            Self::InvalidAccessKeyId => Code::InvalidAccessKeyId,
            Self::InvalidPolicyDocument => Code::InvalidPolicyDocument,
            Self::MalformedPOSTRequest => Code::MalformedPOSTRequest,
            Self::SignatureDoesNotMatch => Code::SignatureDoesNotMatch,
            Self::InternalError => Code::InternalError,
        }
    }

    pub(crate) fn status(self) -> StatusCode {
        if self == Self::NoSuchPublicAccessBlockConfiguration {
            return StatusCode::NOT_FOUND;
        }
        self.code()
            .status_code()
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
    }

    pub(crate) fn retry_after(self) -> Option<u64> {
        match self {
            Self::SlowDown(wait) => Some(wait.unwrap_or(5)),
            _ => None,
        }
    }
}

impl fmt::Display for RequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code().as_str())
    }
}

impl std::error::Error for RequestError {}

use super::Query;
use super::headers::{checksum_kind, single};
use crate::checksum::{Algorithm, Checksums, Expected, Kind};
use crate::engine::{UploadInput, WriteStream};
use crate::request_error::RequestError;
use anyhow::{Result, bail, ensure};
use axum::body::{Body, to_bytes};
use axum::http::{HeaderMap, header};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::TryStreamExt;
use http::{Method, request::Parts};
use s3s::stream::{aws_chunked_stream::AwsChunkedStreamError, upload_stream::UploadStreamError};
use s3s::{TrailingHeaders, dto::StreamingBlob};

pub(super) const MAX_CONTROL_BODY: usize = 4 << 20;
fn is_streaming_payload(headers: &HeaderMap) -> bool {
    headers
        .get("x-amz-content-sha256")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("STREAMING-"))
        || headers
            .get(header::CONTENT_ENCODING)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(',')
                    .any(|token| token.trim().eq_ignore_ascii_case("aws-chunked"))
            })
}

pub(super) fn upload_input(
    headers: &HeaderMap,
    body: Option<StreamingBlob>,
    content_length: Option<i64>,
    trailers: Option<TrailingHeaders>,
) -> Result<UploadInput> {
    // Header-authenticated object bytes pass through s3s's UploadStream.
    let mut checksums = checksums(headers, false, !headers.contains_key(header::AUTHORIZATION))?;
    let stream: WriteStream = Box::pin(
        body.unwrap_or_else(|| StreamingBlob::from_bytes(Bytes::new()))
            .map_err(|error| {
                match error.downcast_ref::<AwsChunkedStreamError>() {
                    Some(AwsChunkedStreamError::SignatureMismatch) => {
                        RequestError::SignatureDoesNotMatch
                    }
                    Some(AwsChunkedStreamError::ChunkDataTooLarge(..)) => {
                        RequestError::EntityTooLarge
                    }
                    _ if matches!(
                        error.downcast_ref::<UploadStreamError>(),
                        Some(UploadStreamError::Sha256Mismatch)
                    ) =>
                    {
                        RequestError::BadDigest
                    }
                    _ => RequestError::IncompleteBody,
                }
                .into()
            }),
    );
    // Only s3s may decode aws-chunked. Reject unprocessed framing so it
    // cannot be persisted as object data on anonymous requests.
    let length = if trailers.is_some() {
        single(headers, "x-amz-decoded-content-length")?
            .map(str::parse::<i64>)
            .transpose()
            .map_err(|_| RequestError::InvalidRequest)?
    } else {
        ensure!(!is_streaming_payload(headers), RequestError::NotImplemented);
        content_length
    };
    let mode = single(headers, "x-amz-content-sha256")?.unwrap_or_default();
    match (
        mode.ends_with("-TRAILER"),
        single(headers, "x-amz-trailer")?,
    ) {
        (true, Some(name)) => {
            let name = name.to_ascii_lowercase();
            let algorithm = Algorithm::parse(
                name.strip_prefix("x-amz-checksum-")
                    .ok_or(RequestError::InvalidRequest)?,
            )?;
            ensure!(
                checksums.algorithm().is_none(),
                RequestError::InvalidRequest
            );
            let trailers = trailers.ok_or(RequestError::InvalidRequest)?;
            // The stream publishes verified trailers at EOF, before verify().
            checksums.add(
                algorithm,
                Expected::Trailer(Box::new(move || {
                    let map = trailers.take().ok_or(RequestError::IncompleteBody)?;
                    let digest = single(&map, &name)?.ok_or(RequestError::InvalidRequest)?;
                    algorithm.decode(digest)
                })),
            );
        }
        (false, None) => {}
        _ => bail!(RequestError::InvalidRequest),
    }
    check_sdk_algorithm(headers, &checksums)?;
    // Some clients request a server-computed checksum even on a single
    // PUT. A supplied digest or trailer must still use that same algorithm.
    if let Some(name) = single(headers, "x-amz-checksum-algorithm")? {
        checksums.select(Algorithm::parse(name)?)?;
    }
    ensure!(
        checksum_kind(headers)? != Some(Kind::Composite),
        RequestError::InvalidRequest
    );
    Ok(UploadInput {
        checksums,
        ..UploadInput::new(stream, length)
    })
}

// XML and other control requests are bounded separately from object bytes.
// CompleteMultipartUpload's extra checksum describes the assembled object.
pub(super) async fn prepare(
    parts: &Parts,
    query: &Query,
    body: Body,
    object: bool,
) -> Result<Body> {
    let headers = &parts.headers;
    // Browser POST policies are outside the supported object-write path.
    if parts.method == Method::POST
        && single(headers, "content-type")?.is_some_and(|value| {
            value
                .split(';')
                .next()
                .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("multipart/form-data"))
        })
    {
        bail!(RequestError::NotImplemented);
    }
    let tagging = parts.method == Method::PUT && query.iter().any(|(name, _)| name == "tagging");
    if !matches!(parts.method, Method::PUT | Method::POST | Method::DELETE)
        || (parts.method == Method::PUT
            && object
            && !headers.contains_key("x-amz-copy-source")
            && !tagging)
    {
        return Ok(body);
    }
    if is_streaming_payload(headers) || headers.contains_key("x-amz-trailer") {
        bail!(RequestError::NotImplemented);
    }
    let completion =
        parts.method == Method::POST && query.iter().any(|(name, _)| name == "uploadId");
    let cors = parts.method == Method::PUT && query.iter().any(|(name, _)| name == "cors");
    let limit = if cors {
        1 << 20
    } else if completion {
        2 << 20
    } else {
        MAX_CONTROL_BODY
    };
    let checks = checksums(headers, completion, true)?;
    if !completion {
        check_sdk_algorithm(headers, &checks)?;
    }
    let bytes = to_bytes(body, limit)
        .await
        .map_err(|_| RequestError::InvalidRequest)?;
    checks.verify_bytes(&bytes)?;
    if tagging {
        super::tagging::validate_xml(&bytes)?;
    } else if parts.method == Method::PUT && query.iter().any(|(name, _)| name == "versioning") {
        validate_versioning_fields(&bytes)?;
    }
    Ok(Body::from(bytes))
}

// s3s skips unknown fields in VersioningConfiguration. A misspelled
// protection setting (e.g. MFADelete) must not receive a success response.
fn validate_versioning_fields(bytes: &[u8]) -> Result<()> {
    use s3s::xml::{DeError, Deserializer};
    Deserializer::new(bytes)
        .named_element("VersioningConfiguration", |xml| {
            xml.for_each_element(|field, name| match name {
                b"Status" | b"MfaDelete" => field.text(|_| Ok(())),
                _ => Err(DeError::UnexpectedTagName),
            })
        })
        .map_err(|_| RequestError::MalformedXML.into())
}

fn check_sdk_algorithm(headers: &HeaderMap, checks: &Checksums) -> Result<()> {
    if let Some(name) = single(headers, "x-amz-sdk-checksum-algorithm")? {
        ensure!(
            Some(Algorithm::parse(name)?) == checks.algorithm(),
            RequestError::InvalidRequest
        );
    }
    Ok(())
}

pub(super) fn checksum_value(headers: &HeaderMap) -> Result<Option<(Algorithm, String)>> {
    let mut value = None;
    for name in headers.keys() {
        let Some(algorithm) = name.as_str().strip_prefix("x-amz-checksum-") else {
            continue;
        };
        if matches!(algorithm, "algorithm" | "type") {
            continue;
        }
        ensure!(value.is_none(), RequestError::InvalidRequest);
        let digest = single(headers, name.as_str())?.expect("header from keys");
        value = Some((Algorithm::parse(algorithm)?, digest.to_owned()));
    }
    Ok(value)
}

fn checksums(headers: &HeaderMap, completion: bool, verify_payload: bool) -> Result<Checksums> {
    let mut checks = Checksums::default();
    if verify_payload
        && let Some(value) = single(headers, "x-amz-content-sha256")?
        && value != "UNSIGNED-PAYLOAD"
        && !value.starts_with("STREAMING-")
    {
        let mut expected = [0; 32];
        hex::decode_to_slice(value, &mut expected).map_err(|_| RequestError::InvalidArgument)?;
        checks.signed = Some(expected);
    }
    if let Some(value) = single(headers, "content-md5")? {
        let mut expected = [0; 16];
        if STANDARD.decode_slice(value, &mut expected) != Ok(16) {
            bail!(RequestError::InvalidDigest);
        }
        checks.md5 = Some(expected);
    }
    if !completion && let Some((algorithm, value)) = checksum_value(headers)? {
        checks.add(algorithm, Expected::Header(algorithm.decode(&value)?));
    }
    Ok(checks)
}

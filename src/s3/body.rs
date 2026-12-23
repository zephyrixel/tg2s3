use super::{
    chunked,
    headers::{checksum_kind, single},
};
use crate::auth::ChunkVerifier;
use crate::checksum::{Algorithm, Checksums, Expected, Kind};
use crate::engine::{UploadInput, WriteStream};
use crate::request_error::RequestError;
use anyhow::{Result, bail, ensure};
use axum::body::{Body, to_bytes};
use axum::http::{HeaderMap, header};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::TryStreamExt;

const MAX_CONTROL_BODY: usize = 4 * 1024 * 1024;
pub(super) const MAX_CORS_BODY: usize = 1024 * 1024;

/// Bounded XML/control requests share the same public failure, including
/// reads performed before authentication to calculate the payload hash.
pub(super) async fn control_bytes(body: Body, limit: usize) -> Result<Bytes> {
    to_bytes(body, limit)
        .await
        .map_err(|_| RequestError::InvalidRequest.into())
}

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

fn length(headers: &HeaderMap, name: &str) -> Result<Option<i64>> {
    single(headers, name)?
        .map(|value| {
            value
                .parse::<i64>()
                .ok()
                .filter(|n| *n >= 0)
                .ok_or_else(|| RequestError::InvalidRequest.into())
        })
        .transpose()
}

pub(super) fn upload_input(
    headers: &HeaderMap,
    body: Body,
    verifier: Option<ChunkVerifier>,
) -> Result<UploadInput> {
    let mut checksums = checksums(headers, false)?;
    let stream: WriteStream = Box::pin(
        body.into_data_stream()
            .map_err(|_| RequestError::IncompleteBody.into()),
    );
    let (stream, length) = if is_streaming_payload(headers) {
        let stream = chunked::decode(headers, stream, verifier, &mut checksums)?;
        (stream, length(headers, "x-amz-decoded-content-length")?)
    } else {
        ensure!(
            !headers.contains_key("x-amz-trailer"),
            RequestError::InvalidRequest
        );
        (stream, length(headers, "content-length")?)
    };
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

// On CompleteMultipartUpload the checksum describes the assembled object.
// Content-MD5 and the SigV4 payload digest still cover the control XML.
pub(super) async fn verify_control(
    headers: &HeaderMap,
    body: Body,
    completion: bool,
) -> Result<Body> {
    if is_streaming_payload(headers) || headers.contains_key("x-amz-trailer") {
        bail!(RequestError::NotImplemented);
    }
    let checks = checksums(headers, completion)?;
    if !completion {
        check_sdk_algorithm(headers, &checks)?;
    }
    if checks.md5.is_none() && checks.signed.is_none() && checks.algorithm().is_none() {
        return Ok(body);
    }
    let bytes = control_bytes(body, MAX_CONTROL_BODY).await?;
    checks.verify_bytes(&bytes)?;
    Ok(Body::from(bytes))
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

fn checksums(headers: &HeaderMap, completion: bool) -> Result<Checksums> {
    let mut checks = Checksums::default();
    if let Some(value) = single(headers, "x-amz-content-sha256")?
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

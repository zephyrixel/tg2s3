use super::request_content_length;
use crate::checksum::{Checksum, Checksums};
use crate::engine::UploadInput;
use crate::request_error::RequestError;
use anyhow::{Result, anyhow, bail};
use axum::body::{Body, to_bytes};
use axum::http::{HeaderMap, HeaderValue};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use crc::Crc;
use futures_util::TryStreamExt;

const MAX_CONTROL_BODY: usize = 4 * 1024 * 1024;
static CRC32: Crc<u32> = Crc::<u32>::new(&crc::CRC_32_ISO_HDLC);
static CRC32C: Crc<u32> = Crc::<u32>::new(&crc::CRC_32_ISCSI);
static CRC64NVME: Crc<u64> = Crc::<u64>::new(&crc::CRC_64_NVME);

pub(super) fn upload_input(headers: &HeaderMap, body: Body) -> Result<UploadInput> {
    let stream = body.into_data_stream().map_err(anyhow::Error::from);
    Ok(UploadInput {
        stream: Box::pin(stream),
        length: request_content_length(headers)?,
        checksums: checksums(headers)?,
    })
}

// Control operations can mutate the catalog without polling the request
// body. Verify them before dispatch, even for an otherwise bodyless DELETE.
pub(super) async fn verify_control(headers: &HeaderMap, body: Body) -> Result<Body> {
    let checks = checksums(headers)?;
    if checks.md5.is_none() && checks.extra.is_empty() {
        return Ok(body);
    }
    let bytes = to_bytes(body, MAX_CONTROL_BODY).await.map_err(|error| {
        anyhow!(RequestError::InvalidRequest).context(format!("read control body: {error}"))
    })?;
    checks.verify_bytes(&bytes)?;
    Ok(Body::from(bytes))
}

fn checksums(headers: &HeaderMap) -> Result<Checksums> {
    let mut checks = Checksums::default();
    let mut sha256 = None;
    if let Some(value) = single(headers, "x-amz-content-sha256")?
        && value != "UNSIGNED-PAYLOAD"
    {
        let mut expected = [0; 32];
        hex::decode_to_slice(value.as_bytes(), &mut expected)
            .map_err(|_| anyhow!(RequestError::InvalidArgument))?;
        sha256 = Some(expected);
        checks.extra.push(Checksum::Sha256(
            Default::default(),
            expected,
            RequestError::XAmzContentSHA256Mismatch,
        ));
    }
    if let Some(value) = single(headers, "content-md5")? {
        checks.md5 = Some(decode(value).map_err(|_| anyhow!(RequestError::InvalidDigest))?);
    }
    if let Some(algorithm) = single(headers, "x-amz-sdk-checksum-algorithm")? {
        let algorithm = algorithm
            .to_str()
            .map_err(|_| anyhow!(RequestError::InvalidArgument))?;
        if !headers.contains_key(format!("x-amz-checksum-{algorithm}")) {
            bail!(RequestError::InvalidRequest);
        }
    }
    for name in headers.keys() {
        let Some(algorithm) = name.as_str().strip_prefix("x-amz-checksum-") else {
            continue;
        };
        let value = single(headers, name.as_str())?.unwrap();
        let checksum = match algorithm {
            "crc32" => Checksum::Crc32(CRC32.digest(), decode(value)?),
            "crc32c" => Checksum::Crc32(CRC32C.digest(), decode(value)?),
            "crc64nvme" => Checksum::Crc64(CRC64NVME.digest(), decode(value)?),
            "sha1" => Checksum::Sha1(Default::default(), decode(value)?),
            "sha256" => {
                let expected = decode(value)?;
                if let Some(signed) = sha256 {
                    if signed != expected {
                        bail!(RequestError::BadDigest);
                    }
                    continue;
                }
                Checksum::Sha256(Default::default(), expected, RequestError::BadDigest)
            }
            _ => bail!(RequestError::NotImplemented),
        };
        checks.extra.push(checksum);
    }
    Ok(checks)
}

fn single<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a HeaderValue>> {
    let mut values = headers.get_all(name).iter();
    let value = values.next();
    if values.next().is_some() {
        bail!(RequestError::InvalidArgument);
    }
    Ok(value)
}

fn decode<const N: usize>(value: &HeaderValue) -> Result<[u8; N]> {
    let mut expected = [0; N];
    if STANDARD.decode_slice(value.as_bytes(), &mut expected) != Ok(N) {
        bail!(RequestError::InvalidArgument);
    }
    Ok(expected)
}

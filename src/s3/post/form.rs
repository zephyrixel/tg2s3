//! Keep only the small form prefix in memory. The file remains a stream,
//! including when the client sends the entire request with chunked encoding.
use super::{Fields, RequestError, headers};
use crate::engine::{UploadInput, WriteStream};
use anyhow::{Result, bail, ensure};
use axum::body::Body;
use futures_util::{StreamExt, TryStreamExt, stream};
use http::HeaderMap;
use s3s_multipart::{Boundary, Error, Multipart, parse_content_disposition};
use std::ops::RangeInclusive;

const MAX_OVERHEAD: usize = 20 * 1024;
const MALFORMED: RequestError = RequestError::MalformedPOSTRequest;

pub(super) struct Form {
    pub fields: Fields,
    file: WriteStream,
    length: Option<u64>,
}

fn parse_error(error: Error) -> RequestError {
    match error {
        Error::StreamReadFailed(_) | Error::IncompleteStreamPart | Error::IncompleteStream => {
            RequestError::IncompleteBody
        }
        Error::HeaderSizeExceeded { .. } => RequestError::EntityTooLarge,
        _ => MALFORMED,
    }
}

fn text(bytes: &[u8]) -> Result<String> {
    Ok(std::str::from_utf8(bytes)
        .map_err(|_| MALFORMED)?
        .to_owned())
}

pub(super) async fn read(headers: &HeaderMap, body: Body) -> Result<Form> {
    let content_type = headers::single(headers, "content-type")?
        .ok_or(MALFORMED)?
        .parse::<mime::Mime>()
        .map_err(|_| MALFORMED)?;
    let boundary = content_type.get_param(mime::BOUNDARY).ok_or(MALFORMED)?;
    let boundary = Boundary::new(boundary.as_str().as_bytes()).map_err(parse_error)?;
    let total = headers::single(headers, "content-length")?
        .map(str::parse::<u64>)
        .transpose()
        .map_err(|_| MALFORMED)?;
    let input = body.into_data_stream().map_err(Error::stream_read_failed);
    let mut parser = Multipart::new(input, &boundary, MAX_OVERHEAD);
    let mut fields = Fields::new();
    let mut remaining = MAX_OVERHEAD;
    while let Some(mut part) = parser.next_part().await.map_err(parse_error)? {
        let mut name = None;
        let mut filename = None;
        while let Some(header) = part.next_header().await.map_err(parse_error)? {
            remaining = remaining
                .checked_sub(header.name.len() + header.value.len())
                .ok_or(RequestError::EntityTooLarge)?;
            if header.name.eq_ignore_ascii_case("content-disposition") {
                ensure!(name.is_none(), MALFORMED);
                let disposition = parse_content_disposition(header.value).ok_or(MALFORMED)?;
                name = Some(text(disposition.name.ok_or(MALFORMED)?)?.to_ascii_lowercase());
                filename = disposition.file_name.map(text).transpose()?;
            }
        }
        let name = name.ok_or(MALFORMED)?;
        if name == "file" {
            let file = part.take_data_stream().map_err(parse_error)?.into_final();
            // into_final checks the closing delimiter and EOF before publication.
            let overhead = file.multipart_consumed() + boundary.len() as u64 + 8;
            ensure!(
                overhead <= MAX_OVERHEAD as u64,
                RequestError::EntityTooLarge
            );
            let length = total
                .map(|n| n.checked_sub(overhead).ok_or(MALFORMED))
                .transpose()?;
            let key = fields.get_mut("key").ok_or(MALFORMED)?;
            if key.contains("${filename}") {
                let filename = filename
                    .as_deref()
                    .unwrap_or_default()
                    .rsplit(['/', '\\'])
                    .next()
                    .unwrap_or_default();
                ensure!(
                    s3s::path::check_key(filename),
                    RequestError::InvalidArgument
                );
                *key = key.replace("${filename}", filename);
            }
            ensure!(
                !key.is_empty() && s3s::path::check_key(key) && !key.chars().any(char::is_control),
                RequestError::InvalidArgument
            );
            return Ok(Form {
                fields,
                file: Box::pin(file.map_err(|error| parse_error(error).into())),
                length,
            });
        }
        ensure!(
            filename.is_none() && !name.is_empty() && !fields.contains_key(&name),
            MALFORMED
        );
        let mut value = Vec::new();
        while let Some(chunk) = part.next_data().await.map_err(parse_error)? {
            remaining = remaining
                .checked_sub(chunk.len())
                .ok_or(RequestError::EntityTooLarge)?;
            value.extend_from_slice(&chunk);
        }
        fields.insert(name, String::from_utf8(value).map_err(|_| MALFORMED)?);
    }
    bail!(MALFORMED)
}

impl Form {
    pub fn into_input(self, sizes: RangeInclusive<u64>) -> Result<UploadInput> {
        let (min, max) = sizes.into_inner();
        if let Some(length) = self.length {
            ensure!(length >= min, RequestError::EntityTooSmall);
            ensure!(length <= max, RequestError::EntityTooLarge);
        }
        // The HTTP length describes an envelope. Only trust the file length
        // after the final boundary and EOF have both been verified.
        let expected = self.length;
        let stream = stream::try_unfold((self.file, 0u64), move |(mut file, size)| async move {
            let Some(bytes) = file.next().await.transpose()? else {
                ensure!(
                    expected.is_none_or(|n| n == size),
                    RequestError::IncompleteBody
                );
                ensure!(size >= min, RequestError::EntityTooSmall);
                return Ok(None);
            };
            let size = size + bytes.len() as u64;
            ensure!(size <= max, RequestError::EntityTooLarge);
            Ok(Some((bytes, (file, size))))
        });
        // Use the engine's streaming path. Bot API stages one document at a
        // time before sending, so a truncated file cannot start a partial send.
        Ok(UploadInput::new(Box::pin(stream), None))
    }
}

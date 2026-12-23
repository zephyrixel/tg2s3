//! Decode the inner S3 framing after HTTP transport framing has been removed.
//! Only control lines are assembled. A data chunk can be larger than memory.
use super::headers::single;
use crate::auth::ChunkVerifier;
use crate::checksum::{Algorithm, Checksums, Expected, Trailer};
use crate::engine::WriteStream;
use crate::request_error::RequestError;
use anyhow::{Result, bail, ensure};
use axum::http::HeaderMap;
use bytes::Bytes;
use futures_util::{TryStreamExt, stream};
use sha2::{Digest, Sha256};

pub(super) fn decode(
    headers: &HeaderMap,
    stream: WriteStream,
    verifier: Option<ChunkVerifier>,
    checks: &mut Checksums,
) -> Result<WriteStream> {
    let mode = single(headers, "x-amz-content-sha256")?.unwrap_or_default();
    let with_trailer = match mode {
        "STREAMING-UNSIGNED-PAYLOAD-TRAILER" => true,
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD" | "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
            if verifier.is_some() =>
        {
            mode.ends_with("-TRAILER")
        }
        _ => bail!(RequestError::NotImplemented),
    };
    let trailer = match (with_trailer, single(headers, "x-amz-trailer")?) {
        (true, Some(name)) => {
            let name = name.to_ascii_lowercase();
            let algorithm = Algorithm::parse(
                name.strip_prefix("x-amz-checksum-")
                    .ok_or(RequestError::InvalidRequest)?,
            )?;
            ensure!(checks.algorithm().is_none(), RequestError::InvalidRequest);
            let result = Trailer::default();
            checks.add(algorithm, Expected::Trailer(result.clone()));
            Some((name, algorithm, result))
        }
        (false, None) => None,
        _ => bail!(RequestError::InvalidRequest),
    };
    let decoder = Decoder {
        stream,
        pending: Bytes::new(),
        verifier,
        trailer,
        remaining: 0,
        signature: String::new(),
        hash: Sha256::new(),
    };
    Ok(Box::pin(stream::try_unfold(
        decoder,
        |mut decoder| async move {
            let Some(data) = decoder.next().await? else {
                return Ok(None);
            };
            Ok(Some((data, decoder)))
        },
    )))
}

struct Decoder {
    stream: WriteStream,
    pending: Bytes,
    verifier: Option<ChunkVerifier>,
    trailer: Option<(String, Algorithm, Trailer)>,
    remaining: usize,
    signature: String,
    hash: Sha256,
}

impl Decoder {
    async fn fill(&mut self) -> Result<bool> {
        while self.pending.is_empty() {
            let Some(bytes) = self.stream.try_next().await? else {
                return Ok(false);
            };
            self.pending = bytes;
        }
        Ok(true)
    }

    async fn read_to_lf(&mut self) -> Result<String> {
        let mut buf = Vec::new();
        loop {
            ensure!(self.fill().await?, RequestError::IncompleteBody);
            let n = self
                .pending
                .iter()
                .position(|b| *b == b'\n')
                .map_or(self.pending.len(), |i| i + 1);
            ensure!(buf.len() + n <= 1024, RequestError::InvalidRequest);
            buf.extend_from_slice(&self.pending.split_to(n));
            if buf.ends_with(b"\n") {
                buf.pop();
                return String::from_utf8(buf).map_err(|_| RequestError::InvalidRequest.into());
            }
        }
    }

    async fn line(&mut self) -> Result<String> {
        let mut line = self.read_to_lf().await?;
        ensure!(line.pop() == Some('\r'), RequestError::InvalidRequest);
        Ok(line)
    }

    async fn checksum_line(&mut self) -> Result<String> {
        let mut field = self.read_to_lf().await?;
        if field.ends_with('\r') {
            field.pop();
        } else {
            // MinIO Go writes the canonical field (including its LF) before
            // the CRLF delimiter. Keep chunk headers and signatures strict.
            ensure!(self.line().await?.is_empty(), RequestError::InvalidRequest);
        }
        Ok(field)
    }

    async fn next(&mut self) -> Result<Option<Bytes>> {
        if self.remaining == 0 {
            let line = self.line().await?;
            let size = if self.verifier.is_some() {
                let (size, signature) = line
                    .split_once(";chunk-signature=")
                    .ok_or(RequestError::InvalidRequest)?;
                signature.clone_into(&mut self.signature);
                size
            } else {
                &line
            };
            ensure!(
                size.bytes().all(|b| b.is_ascii_hexdigit()),
                RequestError::InvalidRequest
            );
            self.remaining =
                usize::from_str_radix(size, 16).map_err(|_| RequestError::InvalidRequest)?;
            if self.remaining == 0 {
                self.verify_chunk()?;
                self.finish().await?;
                return Ok(None);
            }
        }
        ensure!(self.fill().await?, RequestError::IncompleteBody);
        let data = self
            .pending
            .split_to(self.remaining.min(self.pending.len()));
        self.remaining -= data.len();
        if self.verifier.is_some() {
            self.hash.update(&data);
        }
        if self.remaining == 0 {
            self.verify_chunk()?;
            ensure!(self.line().await?.is_empty(), RequestError::InvalidRequest);
        }
        Ok(Some(data))
    }

    fn verify_chunk(&mut self) -> Result<()> {
        if let Some(verifier) = &mut self.verifier {
            verifier.chunk(std::mem::take(&mut self.hash), &self.signature)?;
        }
        Ok(())
    }

    async fn finish(&mut self) -> Result<()> {
        if let Some((name, algorithm, result)) = self.trailer.take() {
            let line = self.checksum_line().await?;
            let (field, value) = line.split_once(':').ok_or(RequestError::InvalidRequest)?;
            ensure!(
                name.eq_ignore_ascii_case(field),
                RequestError::InvalidRequest
            );
            let value = value.trim();
            if let Some(mut verifier) = self.verifier.take() {
                let signature = self.line().await?;
                let signature = signature
                    .strip_prefix("x-amz-trailer-signature:")
                    .ok_or(RequestError::SignatureDoesNotMatch)?;
                verifier.trailer(&format!("{name}:{value}\n"), signature.trim())?;
            }
            result
                .set(algorithm.decode(value)?)
                .map_err(|_| RequestError::InvalidRequest)?;
        }
        ensure!(
            self.line().await?.is_empty() && !self.fill().await?,
            RequestError::InvalidRequest
        );
        Ok(())
    }
}

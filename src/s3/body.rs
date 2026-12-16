use crate::engine::WriteStream;
use anyhow::{Result, anyhow, bail};
use axum::body::{Body, to_bytes};
use axum::http::HeaderMap;
use futures_util::{StreamExt, stream};
use sha2::{Digest, Sha256};

const MAX_CONTROL_BODY: usize = 4 * 1024 * 1024;

pub(super) fn into_write_stream(body: Body) -> WriteStream {
    Box::pin(
        body.into_data_stream()
            .map(|item| item.map_err(anyhow::Error::from)),
    )
}

pub(super) async fn attest_payload(
    headers: &HeaderMap,
    body: Body,
    streamed: bool,
) -> Result<Body> {
    let mut values = headers.get_all("x-amz-content-sha256").iter();
    let Some(value) = values.next() else {
        return Ok(body);
    };
    if values.next().is_some() {
        bail!("InvalidArgument: duplicate x-amz-content-sha256");
    }
    if value.as_bytes() == b"UNSIGNED-PAYLOAD" {
        return Ok(body);
    }
    let mut expected = [0; 32];
    hex::decode_to_slice(value.as_bytes(), &mut expected)
        .map_err(|_| anyhow!("InvalidArgument: invalid x-amz-content-sha256"))?;

    if !streamed {
        let bytes = to_bytes(body, MAX_CONTROL_BODY).await.map_err(|error| {
            anyhow!("InvalidRequest: could not read signed control body: {error}")
        })?;
        compare(Sha256::digest(&bytes).into(), expected)?;
        return Ok(Body::from(bytes));
    }

    // The object engine only publishes after reading EOF. A late mismatch
    // takes its normal failed-upload path; buffered control operations are
    // verified before dispatching any mutation.
    let input = stream::try_unfold(
        (body.into_data_stream(), Sha256::new()),
        move |(mut input, mut hash)| async move {
            match input.next().await {
                Some(chunk) => {
                    let chunk = chunk?;
                    hash.update(&chunk);
                    Ok::<_, anyhow::Error>(Some((chunk, (input, hash))))
                }
                None => {
                    compare(hash.finalize().into(), expected)?;
                    Ok(None)
                }
            }
        },
    );
    Ok(Body::from_stream(input))
}

fn compare(actual: [u8; 32], expected: [u8; 32]) -> Result<()> {
    if actual != expected {
        bail!("XAmzContentSHA256Mismatch");
    }
    Ok(())
}

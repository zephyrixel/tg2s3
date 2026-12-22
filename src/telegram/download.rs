use super::DownloadStream;
use anyhow::anyhow;
use bytes::Bytes;
use futures_util::{Stream, StreamExt, stream};

pub(crate) fn exact_range_stream<S>(source: S, skip: u64, length: u64) -> DownloadStream
where
    S: Stream<Item = anyhow::Result<Bytes>> + Send + 'static,
{
    Box::pin(stream::try_unfold(
        (Box::pin(source), skip, length),
        |(mut source, mut skip, remaining)| async move {
            if remaining == 0 {
                return Ok(None);
            }
            while let Some(chunk) = source.next().await {
                let chunk = chunk?;
                if skip >= chunk.len() as u64 {
                    skip -= chunk.len() as u64;
                    continue;
                }
                let len = remaining.min(chunk.len() as u64 - skip);
                let bytes = chunk.slice(skip as usize..(skip + len) as usize);
                return Ok(Some((bytes, (source, 0, remaining - len))));
            }
            Err(anyhow!(
                "Telegram returned a short stream: {remaining} bytes remain"
            ))
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream;

    #[tokio::test]
    async fn emits_only_the_requested_range_without_joining_chunks() {
        let source = stream::iter(vec![
            Ok(Bytes::from_static(b"012")),
            Ok(Bytes::from_static(b"3456")),
            Ok(Bytes::from_static(b"789")),
        ]);
        let mut output = exact_range_stream(source, 2, 5);
        let mut result = Vec::new();
        while let Some(chunk) = output.next().await {
            result.extend_from_slice(&chunk.expect("range should be valid"));
        }
        assert_eq!(result, b"23456");
    }

    #[tokio::test]
    async fn reports_short_sources() {
        let source = stream::iter(vec![Ok(Bytes::from_static(b"0123"))]);
        let mut output = exact_range_stream(source, 0, 5);
        assert_eq!(
            output.next().await.unwrap().unwrap(),
            Bytes::from_static(b"0123")
        );
        let error = output.next().await.unwrap().expect_err("source is short");
        assert!(error.to_string().contains("short stream"));
    }
}

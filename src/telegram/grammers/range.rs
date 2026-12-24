//! Physical document ranges. S3 offsets and pack spans have already been resolved.
use crate::block_store::DownloadStream;
use crate::transfer::exact_range_stream;
use anyhow::Result;
use bytes::Bytes;
use futures_util::{
    StreamExt,
    stream::{self, FuturesOrdered},
};
use std::{
    ops::Range,
    sync::Arc,
    task::{Poll, ready},
};
use tokio::sync::Semaphore;

const KIB: i64 = 1024;
const WINDOW: i64 = 1024 * KIB;
// Leave room for the RPC envelope below grammers' message size limit.
const MAX: i64 = WINDOW / 2;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(super) struct Part {
    pub offset: i64,
    pub limit: i32,
}

struct Parts(Range<i64>);

impl Parts {
    fn new(range: &Range<i64>) -> Self {
        let start = range.start / KIB * KIB;
        let end = (range.end - 1) / KIB * KIB + KIB;
        Self(start..end)
    }
}

impl Iterator for Parts {
    type Item = Part;

    fn next(&mut self) -> Option<Part> {
        if self.0.is_empty() {
            return None;
        }
        // A precise getFile can start anywhere on a KiB boundary, but
        // cannot cross a 1 MiB window. Split only if this span needs it.
        let offset = self.0.start;
        let window_end = (offset / WINDOW + 1) * WINDOW;
        let end = self.0.end.min(window_end);
        self.0.start = if end - offset > MAX {
            window_end - MAX
        } else {
            end
        };
        Some(Part {
            offset,
            limit: (self.0.start - offset) as i32,
        })
    }
}

pub(super) fn ordered<F>(
    range: Range<i64>,
    slots: Arc<Semaphore>,
    window: impl Fn() -> usize + Send + 'static,
    fetch: impl Fn(Part) -> F + Send + 'static,
) -> DownloadStream
where
    F: Future<Output = Result<Bytes>> + Send + 'static,
{
    let mut parts = Parts::new(&range);
    let skip = range.start - parts.0.start;
    let mut queue = FuturesOrdered::new();
    let mut extra = Vec::new();
    let mut first = true;
    let source = stream::poll_fn(move |cx| {
        if queue.is_empty() {
            let Some(part) = parts.next() else {
                return Poll::Ready(None);
            };
            queue.push_back(fetch(part));
        }
        // The active block owns the head slot. Each speculative result,
        // including out-of-order completions, keeps a slot until promoted.
        let limit = if first { 1 } else { window() };
        while queue.len() < limit
            && !parts.0.is_empty()
            && let Ok(permit) = slots.clone().try_acquire_owned()
        {
            extra.push(permit);
            queue.push_back(fetch(parts.next().unwrap()));
        }
        let bytes = ready!(queue.poll_next_unpin(cx));
        first = false;
        extra.pop();
        Poll::Ready(bytes)
    });
    exact_range_stream(source, skip as u64, (range.end - range.start) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::TryStreamExt;
    use tokio::sync::Notify;

    #[test]
    fn splits_only_at_required_boundaries() {
        let requests = |range| {
            Parts::new(&range)
                .map(|p| (p.offset, i64::from(p.limit)))
                .collect::<Vec<_>>()
        };
        assert_eq!(requests(1..7), [(0, KIB)]);
        assert_eq!(requests(500 * KIB..520 * KIB), [(500 * KIB, 20 * KIB)]);
        assert_eq!(
            requests(WINDOW - 1..WINDOW + 1),
            [(WINDOW - KIB, KIB), (WINDOW, KIB)]
        );
        assert_eq!(requests(17..WINDOW), [(0, MAX), (MAX, MAX)]);
    }

    #[tokio::test]
    async fn prefetches_on_demand_and_accounts_for_reordered_results() -> Result<()> {
        let slots = Arc::new(Semaphore::new(3));
        let ready = Arc::new(Notify::new());
        let signal = ready.clone();
        let mut chunks = ordered(
            0..5 * MAX,
            slots.clone(),
            || 4,
            move |part| {
                let signal = signal.clone();
                async move {
                    let index = part.offset / MAX;
                    match index {
                        1 => signal.notified().await,
                        4 => signal.notify_one(),
                        _ => {}
                    }
                    Ok(Bytes::from(vec![index as u8; MAX as usize]))
                }
            },
        );
        assert_eq!(chunks.try_next().await?.unwrap()[0], 0);
        assert_eq!(slots.available_permits(), 3);
        let second =
            tokio::time::timeout(std::time::Duration::from_secs(1), chunks.try_next()).await??;
        assert_eq!(second.unwrap()[0], 1);
        assert_eq!(slots.available_permits(), 1);
        for n in 2..=4 {
            assert_eq!(chunks.try_next().await?.unwrap()[0], n);
        }
        assert_eq!(slots.available_permits(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn adjusts_prefetch_as_sessions_join_and_cool_down() -> Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let slots = Arc::new(Semaphore::new(4));
        let window = Arc::new(AtomicUsize::new(2));
        let current = window.clone();
        let mut chunks = ordered(
            0..10 * MAX,
            slots.clone(),
            move || current.load(Ordering::Relaxed),
            |part| async move { Ok(Bytes::from(vec![0; part.limit as usize])) },
        );
        for (width, free) in [(2, 4), (2, 4), (6, 1), (1, 2), (1, 3), (1, 4)] {
            window.store(width, Ordering::Relaxed);
            assert!(chunks.try_next().await?.is_some());
            assert_eq!(slots.available_permits(), free);
        }
        Ok(())
    }

    #[tokio::test]
    async fn never_waits_for_a_spare_slot_and_releases_it_on_cancel() -> Result<()> {
        let slots = Arc::new(Semaphore::new(1));
        let busy = slots.try_acquire()?;
        let mut chunks = ordered(
            0..4 * MAX,
            slots.clone(),
            || 4,
            |part| async move {
                if part.offset >= 2 * MAX {
                    std::future::pending::<()>().await;
                }
                Ok(Bytes::from(vec![0; part.limit as usize]))
            },
        );
        for _ in 0..2 {
            assert!(matches!(
                futures_util::poll!(chunks.try_next()),
                std::task::Poll::Ready(Ok(Some(_)))
            ));
        }
        drop(busy);
        assert!(futures_util::poll!(chunks.try_next()).is_pending());
        assert_eq!(slots.available_permits(), 0);
        drop(chunks);
        assert_eq!(slots.available_permits(), 1);
        Ok(())
    }
}

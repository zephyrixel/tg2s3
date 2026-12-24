//! Physical document ranges. S3 offsets and pack spans have already been resolved.
use crate::block_store::DownloadStream;
use crate::transfer::exact_range_stream;
use anyhow::Result;
use bytes::Bytes;
use futures_util::{
    TryStreamExt,
    stream::{self, FuturesOrdered},
};
use std::{ops::Range, sync::Arc};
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
    cooling: impl Fn() -> bool + Send + 'static,
    fetch: impl Fn(Part) -> F + Send + 'static,
) -> DownloadStream
where
    F: Future<Output = Result<Bytes>> + Send + 'static,
{
    let parts = Parts::new(&range);
    let skip = range.start - parts.0.start;
    let state = (parts, FuturesOrdered::new(), true, slots, cooling, fetch);
    let source = stream::try_unfold(
        state,
        |(mut parts, mut queue, first, slots, cooling, fetch)| async move {
            if queue.is_empty() {
                let Some(part) = parts.next() else {
                    return Ok(None);
                };
                queue.push_back(fetch(part));
            }
            // The active block owns one slot. Borrow another only until the
            // oldest result is delivered, then the remaining RPC owns the base slot.
            let mut extra = None;
            if !first
                && !parts.0.is_empty()
                && !cooling()
                && let Ok(permit) = slots.try_acquire()
            {
                extra = Some(permit);
                queue.push_back(fetch(parts.next().unwrap()));
            }
            let bytes = queue.try_next().await?.expect("nonempty download queue");
            drop(extra);
            Ok(Some((bytes, (parts, queue, false, slots, cooling, fetch))))
        },
    );
    exact_range_stream(source, skip as u64, (range.end - range.start) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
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
    async fn waits_for_demand_then_reorders_with_one_spare_slot() -> Result<()> {
        let slots = Arc::new(Semaphore::new(1));
        let ready = Arc::new(Notify::new());
        let signal = ready.clone();
        let mut chunks = ordered(
            0..3 * MAX,
            slots.clone(),
            || false,
            move |part| {
                let signal = signal.clone();
                async move {
                    let index = part.offset / MAX;
                    match index {
                        1 => signal.notified().await,
                        2 => signal.notify_one(),
                        _ => {}
                    }
                    Ok(Bytes::from(vec![index as u8; MAX as usize]))
                }
            },
        );
        assert_eq!(chunks.try_next().await?.unwrap()[0], 0);
        assert_eq!(slots.available_permits(), 1);
        let second =
            tokio::time::timeout(std::time::Duration::from_secs(1), chunks.try_next()).await??;
        assert_eq!(second.unwrap()[0], 1);
        assert_eq!(chunks.try_next().await?.unwrap()[0], 2);
        assert_eq!(slots.available_permits(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn never_waits_for_a_spare_slot_and_releases_it_on_cancel() -> Result<()> {
        let slots = Arc::new(Semaphore::new(1));
        let busy = slots.try_acquire()?;
        let mut chunks = ordered(
            0..4 * MAX,
            slots.clone(),
            || false,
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

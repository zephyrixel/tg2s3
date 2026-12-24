//! Physical document ranges. S3 offsets and pack spans have already been resolved.
use crate::block_store::DownloadStream;
use crate::limits::{DownloadPermit, DownloadSlots, ReadWindow};
use crate::transfer::exact_range_stream;
use anyhow::Result;
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use std::{collections::VecDeque, ops::Range};
use tokio::sync::OwnedSemaphorePermit;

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

struct Pipeline<F, Start, Limit> {
    parts: Parts,
    ahead: VecDeque<(F, OwnedSemaphorePermit)>,
    slots: DownloadSlots,
    reserved: Option<DownloadPermit>,
    start: Start,
    limit: Limit,
}

/// `start` dispatches immediately. The queue holds handles, so waiting for
/// ordered delivery cannot defer the start of a replacement RPC.
pub(super) fn ordered<F>(
    range: Range<i64>,
    window: ReadWindow,
    limit: impl Fn() -> Option<usize> + Send + 'static,
    start: impl Fn(Part, DownloadPermit) -> F + Send + 'static,
) -> DownloadStream
where
    F: Future<Output = Result<Bytes>> + Send + 'static,
{
    let mut parts = Parts::new(&range);
    let skip = range.start - parts.0.start;
    // Only the first segment starts on open, including a cross-block prefetch.
    let reserved = window.reservation();
    let first = start(parts.next().expect("nonempty range"), window.first);
    let pipeline = Pipeline {
        parts,
        ahead: VecDeque::new(),
        slots: window.slots,
        reserved,
        start,
        limit,
    };
    let rest = stream::try_unfold(pipeline, |mut p| async move {
        let head = if let Some((task, _buffer)) = p.ahead.pop_front() {
            task
        } else {
            let Some(part) = p.parts.next() else {
                return Ok(None);
            };
            let slot = match &p.reserved {
                Some(slot) => slot.clone(),
                None => p.slots.acquire().await?,
            };
            (p.start)(part, slot)
        };

        let limit = (p.limit)();
        while !p.parts.0.is_empty() && limit.is_none_or(|n| 1 + p.ahead.len() < n) {
            let Some((slot, buffer)) = p.slots.try_ahead() else {
                break;
            };
            let part = p.parts.next().unwrap();
            p.ahead.push_back(((p.start)(part, slot), buffer));
        }
        Ok(Some((head.await?, p)))
    });
    let source = stream::once(first).chain(rest);
    exact_range_stream(source, skip as u64, (range.end - range.start) as u64)
}

#[cfg(test)]
mod tests {
    use super::super::flight;
    use super::*;
    use futures_util::TryStreamExt;
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::sync::Notify;
    use tokio::time::{Duration, timeout};

    async fn window(slots: &DownloadSlots, reserved: bool) -> Result<ReadWindow> {
        Ok(slots.window(slots.acquire().await?, reserved))
    }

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
    async fn full_window_runs_ahead_of_a_slow_head_and_releases_network_capacity() -> Result<()> {
        let slots = DownloadSlots::new(16);
        let ready = Arc::new(Notify::new());
        let signal = ready.clone();
        let flights = Arc::new(Mutex::new(flight::Flights::default()));
        let mut chunks = ordered(
            0..17 * MAX,
            window(&slots, false).await?,
            || None,
            move |part, slot| {
                let signal = signal.clone();
                flight::share(flights.clone(), (1, part), async move {
                    let _slot = slot;
                    let index = part.offset / MAX;
                    match index {
                        1 => signal.notified().await,
                        16 => signal.notify_one(),
                        _ => {}
                    }
                    Ok(Bytes::from(vec![index as u8; MAX as usize]))
                })
            },
        );
        assert_eq!(chunks.try_next().await?.unwrap()[0], 0);
        let second = timeout(Duration::from_secs(2), chunks.try_next()).await??;
        assert_eq!(second.unwrap()[0], 1);
        // Even with 15 results waiting for a slow consumer, another request
        // can use every network slot. No more speculative data may be held.
        let permits = timeout(Duration::from_secs(2), async {
            let mut permits = Vec::new();
            for _ in 0..16 {
                permits.push(slots.acquire().await.unwrap());
            }
            permits
        })
        .await?;
        drop(permits);
        assert!(slots.try_ahead().is_none());
        for n in 2..=16 {
            assert_eq!(chunks.try_next().await?.unwrap()[0], n);
        }
        assert!(slots.try_ahead().is_some());
        Ok(())
    }

    #[tokio::test]
    async fn starts_replacements_before_yielding_buffered_results_and_obeys_cooldown() -> Result<()>
    {
        let slots = DownloadSlots::new(4);
        let cap = Arc::new(AtomicUsize::new(4));
        let limit = cap.clone();
        let starts = Arc::new(AtomicUsize::new(0));
        let count = starts.clone();
        let mut chunks = ordered(
            0..12 * MAX,
            window(&slots, false).await?,
            move || Some(limit.load(Ordering::Relaxed)),
            move |part, _| {
                count.fetch_add(1, Ordering::Relaxed);
                std::future::ready(Ok(Bytes::from(vec![0; part.limit as usize])))
            },
        );
        for (width, started) in [(4, 1), (4, 5), (4, 6), (1, 6), (1, 6), (2, 7), (4, 10)] {
            cap.store(width, Ordering::Relaxed);
            assert!(chunks.try_next().await?.is_some());
            assert_eq!(starts.load(Ordering::Relaxed), started);
        }
        drop(chunks);
        assert!(slots.try_ahead().is_some());
        Ok(())
    }

    #[tokio::test]
    async fn speculation_never_queues_and_a_disconnect_cancels_pending_fetches() -> Result<()> {
        let slots = DownloadSlots::new(3);
        let busy = slots.acquire().await?;
        let flights = Arc::new(Mutex::new(flight::Flights::default()));
        let mut chunks = ordered(
            0..10 * MAX,
            window(&slots, false).await?,
            || None,
            move |part, slot| {
                flight::share(flights.clone(), (1, part), async move {
                    let _slot = slot;
                    if part.offset >= 2 * MAX {
                        std::future::pending::<()>().await;
                    }
                    Ok(Bytes::from(vec![0; MAX as usize]))
                })
            },
        );
        for _ in 0..2 {
            assert!(
                timeout(Duration::from_secs(1), chunks.try_next())
                    .await??
                    .is_some()
            );
        }
        drop(busy);
        assert!(futures_util::poll!(chunks.try_next()).is_pending());
        drop(chunks);
        // Aborting the shared jobs releases the last in-flight permits.
        let permits = timeout(Duration::from_secs(1), async {
            tokio::try_join!(slots.acquire(), slots.acquire(), slots.acquire())
        })
        .await??;
        drop(permits);
        let _ahead = slots.try_ahead().unwrap();
        assert!(slots.try_ahead().is_some());
        Ok(())
    }

    #[tokio::test]
    async fn paused_serial_readers_release_the_slot_but_copies_reuse_it() -> Result<()> {
        let slots = DownloadSlots::new(1);
        for reserved in [false, true] {
            let mut chunks = ordered(
                0..3 * MAX,
                window(&slots, reserved).await?,
                || None,
                |part, permit| async move {
                    drop(permit);
                    Ok(Bytes::from(vec![0; part.limit as usize]))
                },
            );
            assert!(chunks.try_next().await?.is_some());
            assert_eq!(
                futures_util::poll!(std::pin::pin!(slots.acquire())).is_pending(),
                reserved
            );
            assert_eq!(
                timeout(Duration::from_secs(1), chunks.try_collect::<Vec<_>>())
                    .await??
                    .len(),
                2
            );
        }
        Ok(())
    }
}

//! Idempotent Telegram operations may wait and repeat after an explicit flood.
use super::{Rejection, invocation_error, rejection};
use crate::request_error::RequestError;
use anyhow::{Context, Result};
use grammers_client::InvocationError;
use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::time::{Instant, sleep, sleep_until, timeout};

pub(super) struct Reads {
    timeout: Duration,
    max_wait: Duration,
    resume: Mutex<Instant>,
    authorized_at: tokio::sync::Mutex<HashMap<i32, Instant>>,
    // File reads use an adaptive cap below the configured global maximum.
    // Telegram's flood limits are shared across all sessions, so increasing
    // every connection independently only creates retry bursts.
    read_max: AtomicUsize,
    read_cap: AtomicUsize,
    read_successes: AtomicUsize,
    retry_stagger: AtomicUsize,
}

impl Reads {
    pub fn new(timeout: Duration, max_wait: Duration) -> Self {
        Self {
            timeout,
            max_wait,
            resume: Mutex::new(Instant::now()),
            authorized_at: Default::default(),
            read_max: AtomicUsize::new(usize::MAX),
            read_cap: AtomicUsize::new(usize::MAX),
            read_successes: AtomicUsize::new(0),
            retry_stagger: AtomicUsize::new(0),
        }
    }

    pub fn configure_read_capacity(&self, capacity: usize) {
        let capacity = capacity.max(1);
        self.read_max.store(capacity, Ordering::Relaxed);
        update_atomic(&self.read_cap, |current| current.min(capacity).max(1));
    }

    pub fn read_limit(&self, transport_limit: Option<usize>) -> usize {
        let cap = self.read_cap.load(Ordering::Relaxed).max(1);
        transport_limit.map_or(cap, |limit| limit.max(1).min(cap))
    }

    pub fn cooling(&self) -> bool {
        *self.resume.lock().unwrap() > Instant::now()
    }

    pub async fn authorize(
        &self,
        dc: i32,
        started: Instant,
        login: impl Future<Output = Result<()>>,
    ) -> Result<()> {
        timeout(self.timeout, async {
            let mut last = self.authorized_at.lock().await;
            // Only requests already in flight during a successful authorization
            // can reuse it. A later rejection needs a fresh export/import.
            if last.get(&dc).is_none_or(|&at| at <= started) {
                login.await?;
                last.insert(dc, Instant::now());
            }
            Ok(())
        })
        .await
        .context("Telegram DC authorization timed out")?
    }

    pub async fn call<T, F: Future<Output = Result<T, InvocationError>>>(
        &self,
        operation: &'static str,
        rpc: impl FnMut() -> F,
    ) -> Result<T> {
        self.call_with(operation, rpc, invocation_error).await
    }

    pub async fn call_with<T, F, M>(
        &self,
        operation: &'static str,
        mut rpc: impl FnMut() -> F,
        map_error: M,
    ) -> Result<T>
    where
        F: Future<Output = Result<T, InvocationError>>,
        M: Fn(InvocationError) -> anyhow::Error + Copy,
    {
        let mut budget = self.max_wait;
        let mut retried = false;
        loop {
            let until = *self.resume.lock().unwrap();
            let delay = until.saturating_duration_since(Instant::now());
            if !delay.is_zero() {
                if delay > budget {
                    return Err(anyhow::anyhow!(slow_down(until))
                        .context("Telegram operation cooling down"));
                }
                budget -= delay;
                sleep_until(until).await;
                // Do not let a whole read window wake on the same tick. The
                // stagger is bounded and every caller rechecks the shared
                // deadline before issuing its RPC.
                let ordinal = self.retry_stagger.fetch_add(1, Ordering::Relaxed) % 16;
                let stagger = Duration::from_millis((ordinal * 20) as u64).min(budget);
                budget -= stagger;
                sleep(stagger).await;
                // Another reader may have extended the deadline.
                continue;
            }
            let error = match timeout(self.timeout, rpc())
                .await
                .context(format!("Telegram {operation} timed out"))?
            {
                Ok(data) => {
                    self.note_read_success(operation);
                    return Ok(data);
                }
                Err(error) => error,
            };
            let Some(Rejection::RateLimited(seconds)) =
                rejection(&error).or_else(|| super::transport::transport_limit(&error))
            else {
                return Err(map_error(error));
            };
            let error = map_error(error);
            let wait_secs = seconds.max(1);
            self.note_read_limit(operation);
            let (until, report) = self.cooldown(wait_secs);
            let retry = !retried && until.saturating_duration_since(Instant::now()) <= budget;
            if report {
                tracing::warn!(
                    operation,
                    wait_secs,
                    retry,
                    read_limit = self.read_limit(None),
                    error = crate::diagnostic(&error),
                    "Telegram read rate limited"
                );
            } else {
                tracing::debug!(operation, wait_secs, retry, "Telegram read joined cooldown");
            }
            if !retry {
                return Err(error.context(slow_down(until)));
            }
            retried = true;
        }
    }

    fn note_read_success(&self, operation: &'static str) {
        if operation != "getFile" {
            return;
        }
        let successes = self.read_successes.fetch_add(1, Ordering::Relaxed) + 1;
        if successes < 8 {
            return;
        }
        self.read_successes.store(0, Ordering::Relaxed);
        let max = self.read_max.load(Ordering::Relaxed).max(1);
        update_atomic(&self.read_cap, |current| current.saturating_add(1).min(max));
    }

    fn note_read_limit(&self, operation: &'static str) {
        if operation != "getFile" {
            return;
        }
        self.read_successes.store(0, Ordering::Relaxed);
        update_atomic(&self.read_cap, |current| (current / 2).max(1));
    }

    // Concurrent segments commonly report the same flood. Honor every
    // deadline, but warn only on a new pause or a longer wait.
    fn cooldown(&self, seconds: u64) -> (Instant, bool) {
        let mut resume = self.resume.lock().unwrap();
        let now = Instant::now();
        let until = now + Duration::from_secs(seconds);
        let report = until.saturating_duration_since(*resume) >= Duration::from_secs(1);
        *resume = (*resume).max(until);
        (*resume, report)
    }
}

fn update_atomic(value: &AtomicUsize, update: impl Fn(usize) -> usize) {
    let mut current = value.load(Ordering::Relaxed);
    loop {
        let next = update(current);
        if next == current {
            return;
        }
        match value.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return,
            Err(observed) => current = observed,
        }
    }
}

fn slow_down(until: Instant) -> RequestError {
    RequestError::SlowDown(Some(
        until
            .saturating_duration_since(Instant::now())
            .as_secs_f64()
            .ceil() as u64,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::ready;

    #[test]
    fn concurrent_floods_share_one_warning_and_never_shorten_the_wait() {
        let reads = Reads::new(Duration::from_secs(2), Duration::ZERO);
        assert!(reads.cooldown(30).1);
        let (until, report) = reads.cooldown(30);
        assert!(!report);
        assert_eq!(reads.cooldown(5), (until, false));
        assert!(reads.cooldown(60).1);
    }

    #[test]
    fn file_read_capacity_backs_off_and_recovers_without_exceeding_config() {
        let reads = Reads::new(Duration::from_secs(2), Duration::ZERO);
        reads.configure_read_capacity(16);
        assert_eq!(reads.read_limit(None), 16);
        assert_eq!(reads.read_limit(Some(4)), 4);

        reads.note_read_limit("getFile");
        assert_eq!(reads.read_limit(None), 8);
        for _ in 0..64 {
            reads.note_read_success("getFile");
        }
        assert_eq!(reads.read_limit(None), 16);
        reads.note_read_success("resolvePeer");
        assert_eq!(reads.read_limit(None), 16);
    }

    #[tokio::test]
    async fn flood_wait_is_shared_and_only_the_first_rejection_can_retry() {
        let reads = Reads::new(Duration::from_secs(2), Duration::from_secs(2));
        let mut calls = 0;
        let mut fetch = || {
            calls += 1;
            ready(Err::<(), _>(InvocationError::Rpc(
                grammers_client::tl::types::RpcError {
                    error_code: 420,
                    error_message: if calls == 1 {
                        "FLOOD_WAIT_1"
                    } else {
                        "FLOOD_WAIT_60"
                    }
                    .into(),
                }
                .into(),
            )))
        };
        for _ in 0..2 {
            let error = reads.call("getFile", &mut fetch).await.unwrap_err();
            assert!(matches!(
                error.downcast_ref::<RequestError>(),
                Some(RequestError::SlowDown(Some(59..=60)))
            ));
        }
        assert_eq!(calls, 2);
    }
}

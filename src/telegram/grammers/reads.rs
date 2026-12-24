//! Only idempotent reads may wait and repeat after an explicit Telegram flood.
use super::{Rejection, invocation_error, rejection};
use crate::request_error::RequestError;
use anyhow::{Context, Result};
use grammers_client::InvocationError;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;
use tokio::time::{Instant, sleep_until, timeout};

pub(super) struct Reads {
    timeout: Duration,
    max_wait: Duration,
    resume: Mutex<Instant>,
    authorized_at: tokio::sync::Mutex<HashMap<i32, Instant>>,
}

impl Reads {
    pub fn new(timeout: Duration, max_wait: Duration) -> Self {
        Self {
            timeout,
            max_wait,
            resume: Mutex::new(Instant::now()),
            authorized_at: Default::default(),
        }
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
        mut rpc: impl FnMut() -> F,
    ) -> Result<T> {
        let mut budget = self.max_wait;
        let mut retried = false;
        loop {
            let until = *self.resume.lock().unwrap();
            let delay = until.saturating_duration_since(Instant::now());
            if !delay.is_zero() {
                if delay > budget {
                    return Err(
                        anyhow::anyhow!(slow_down(until)).context("Telegram download cooling down")
                    );
                }
                budget -= delay;
                sleep_until(until).await;
                // Another reader may have extended the deadline.
                continue;
            }
            let error = match timeout(self.timeout, rpc())
                .await
                .context("Telegram read timed out")?
            {
                Ok(data) => return Ok(data),
                Err(error) => error,
            };
            let Some(Rejection::RateLimited(seconds)) =
                rejection(&error).or_else(|| super::transport::transport_limit(&error))
            else {
                return Err(invocation_error(error));
            };
            let error = invocation_error(error);
            let wait_secs = seconds.max(1);
            let (until, report) = self.cooldown(wait_secs);
            let retry = !retried && until.saturating_duration_since(Instant::now()) <= budget;
            if report {
                tracing::warn!(
                    operation,
                    wait_secs,
                    retry,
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

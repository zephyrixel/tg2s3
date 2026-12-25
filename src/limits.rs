mod download;
pub(crate) use download::{DownloadPermit, DownloadSlots, ReadWindow};

use crate::config::Config;
use crate::request_error::RequestError;
use anyhow::{Result, anyhow, bail};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::sleep;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransferDirection {
    Upload,
    Download,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LimitError {
    SlowDown,
    EntityTooLarge,
}

impl fmt::Display for LimitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::SlowDown => "SlowDown",
            Self::EntityTooLarge => "EntityTooLarge",
        })
    }
}

impl std::error::Error for LimitError {}

#[derive(Clone)]
pub struct AdmissionController {
    global: Arc<Semaphore>,
    wait: Duration,
}

pub struct AdmissionPermit {
    _global: OwnedSemaphorePermit,
}

impl AdmissionController {
    pub fn new(config: &Config) -> Self {
        Self {
            global: Arc::new(Semaphore::new(config.max_concurrent_transfers)),
            wait: Duration::from_secs(config.max_wait_secs),
        }
    }

    pub async fn acquire(&self) -> Result<AdmissionPermit> {
        if self.wait.is_zero() {
            let global = self.global.clone().try_acquire_owned().map_err(|_| {
                anyhow!(LimitError::SlowDown).context("all transfer slots are busy")
            })?;
            return Ok(AdmissionPermit { _global: global });
        }
        let global = tokio::time::timeout(self.wait, self.global.clone().acquire_owned())
            .await
            .map_err(|_| anyhow!(LimitError::SlowDown).context("transfer admission timed out"))?
            .map_err(|_| anyhow!("transfer admission controller closed"))?;
        Ok(AdmissionPermit { _global: global })
    }
}

#[derive(Clone)]
pub struct BandwidthLimiter {
    global_upload: Arc<Mutex<RateSchedule>>,
    global_download: Arc<Mutex<RateSchedule>>,
    upload_rate: u64,
    download_rate: u64,
    wait: Duration,
}

#[derive(Default)]
struct RateSchedule {
    next: Option<Instant>,
}

impl BandwidthLimiter {
    pub fn new(config: &Config) -> Self {
        Self {
            global_upload: Arc::new(Mutex::new(RateSchedule::default())),
            global_download: Arc::new(Mutex::new(RateSchedule::default())),
            upload_rate: config.upload_rate_bps,
            download_rate: config.download_rate_bps,
            wait: Duration::from_secs(config.max_wait_secs),
        }
    }

    pub async fn throttle(
        &self,
        direction: TransferDirection,
        bytes: usize,
        bounded: bool,
    ) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        let (rate, schedule) = match direction {
            TransferDirection::Upload => (self.upload_rate, &self.global_upload),
            TransferDirection::Download => (self.download_rate, &self.global_download),
        };
        let Some(wait) = reserve(schedule, rate, bytes, bounded.then_some(self.wait)) else {
            return Err(anyhow!(LimitError::SlowDown)
                .context("bandwidth reservation exceeds the wait limit"));
        };
        if !wait.is_zero() {
            sleep(wait).await;
        }
        Ok(())
    }
}

/// Reserves `bytes` of bandwidth and returns how long the caller must wait, or
/// `None` when the wait would exceed `max_wait`. A rejected reservation is not
/// committed, so refused transfers do not consume budget.
fn reserve(
    schedule: &Arc<Mutex<RateSchedule>>,
    rate: u64,
    bytes: usize,
    max_wait: Option<Duration>,
) -> Option<Duration> {
    if rate == 0 {
        return Some(Duration::ZERO);
    }
    let duration = Duration::from_secs_f64(bytes as f64 / rate as f64);
    let now = Instant::now();
    let Ok(mut state) = schedule.lock() else {
        return Some(duration);
    };
    let start = state.next.unwrap_or(now).max(now);
    let wait = start.saturating_duration_since(now);
    if let Some(max_wait) = max_wait
        && wait > max_wait
    {
        return None;
    }
    state.next = Some(start + duration);
    Some(wait)
}

pub fn check_size(length: Option<i64>, max_size: i64) -> Result<()> {
    if length.is_some_and(|length| length < 0 || length > max_size) {
        bail!(LimitError::EntityTooLarge);
    }
    Ok(())
}

pub(crate) struct SpoolBudget {
    max_bytes: u64,
    usage: Mutex<SpoolUsage>,
}

struct SpoolUsage {
    active: u64,
    retained: u64,
}

impl SpoolBudget {
    pub(crate) fn new(max_bytes: u64, retained: u64) -> Self {
        Self {
            max_bytes,
            usage: Mutex::new(SpoolUsage {
                active: 0,
                retained,
            }),
        }
    }

    fn usage(&self) -> std::sync::MutexGuard<'_, SpoolUsage> {
        self.usage.lock().expect("spool budget poisoned")
    }

    pub(crate) fn reserved(&self) -> u64 {
        let usage = self.usage();
        usage.active + usage.retained
    }

    pub(crate) fn has_retained_files(&self) -> bool {
        self.usage().retained != 0
    }

    pub(crate) fn set_retained(&self, bytes: u64) {
        self.usage().retained = bytes;
    }

    pub(crate) fn reserve(&self, bytes: u64) -> Result<()> {
        let mut usage = self.usage();
        if bytes > self.max_bytes.saturating_sub(usage.active + usage.retained) {
            return Err(anyhow!(RequestError::SlowDown(None))
                .context("shared upload spool budget exhausted"));
        }
        usage.active += bytes;
        Ok(())
    }

    pub(crate) fn release(&self, bytes: u64) {
        self.usage().active -= bytes;
    }
}

#[derive(Clone)]
pub struct TransferLimits {
    pub admission: AdmissionController,
    pub(crate) downloads: DownloadSlots,
    pub bandwidth: BandwidthLimiter,
    pub max_object_size: i64,
    pub(crate) upload_idle: Duration,
    pub(crate) spool: Arc<SpoolBudget>,
}

impl TransferLimits {
    pub fn new(config: &Config, retained_spool_bytes: u64) -> Self {
        Self {
            admission: AdmissionController::new(config),
            downloads: DownloadSlots::new(config.max_concurrent_downloads),
            bandwidth: BandwidthLimiter::new(config),
            max_object_size: config.max_object_size,
            upload_idle: Duration::from_secs(config.upload_idle_timeout_secs),
            spool: Arc::new(SpoolBudget::new(
                config.upload_spool_limit,
                retained_spool_bytes,
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enforces_configured_object_size() {
        assert!(check_size(Some(10), 10).is_ok());
        assert!(
            check_size(Some(11), 10)
                .unwrap_err()
                .to_string()
                .contains("EntityTooLarge")
        );
        assert!(check_size(Some(-1), 10).is_err());
        assert!(check_size(None, 10).is_ok());
    }

    #[test]
    fn rejected_reservations_do_not_consume_bandwidth_budget() {
        let schedule = Arc::new(Mutex::new(RateSchedule::default()));
        // 1000 B/s: the first reservation fills one second of budget.
        assert_eq!(
            reserve(&schedule, 1000, 1000, Some(Duration::from_secs(5))),
            Some(Duration::ZERO)
        );
        // A huge request would need to wait ~1s, above its 0s bound: rejected.
        assert_eq!(reserve(&schedule, 1000, 10_000, Some(Duration::ZERO)), None);
        // The rejected request must not have advanced the schedule: a request
        // with a 2s bound still only waits the original ~1s.
        let wait = reserve(&schedule, 1000, 1000, Some(Duration::from_secs(2)))
            .expect("reservation within bound");
        assert!(wait <= Duration::from_secs(1) + Duration::from_millis(50));
    }
}

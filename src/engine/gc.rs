use super::{Engine, now};
use crate::block_store::{BlockReason, DeleteError, Store};
use crate::config::MAX_GC_LIMIT;
use crate::model::{GarbageRecord, TelegramBackend};
use anyhow::{Result, ensure};
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tokio::time::{MissedTickBehavior, interval, sleep};

const BATCH_SIZE: usize = 100;

#[derive(Debug, Default)]
pub struct GcReport {
    /// Includes messages Telegram reports as already absent.
    pub completed: usize,
    pub blocked: usize,
    pub retried: usize,
    pub skipped: usize,
    pub expired_uploads: usize,
    pub expired_receipts: usize,
    pub queued: usize,
}

impl GcReport {
    fn processed(&self) -> usize {
        self.completed + self.retried + self.blocked
    }
}

impl Engine {
    /// One worker wakes on release, on the next durable retry or on the
    /// maintenance timer. No SQLite transaction spans a Telegram request.
    pub async fn run_background_gc(self) {
        let mut timer = interval(Duration::from_secs(self.config.gc_interval));
        timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let limit = self.config.gc_limit;
        // A retry can become due during a long network call. Schedule from
        // the start of the previous pass, ignoring pins already seen there.
        let mut scanned_through = now();
        loop {
            let retry = match self.db.next_gc_retry(scanned_through).await {
                Ok(next) => next,
                Err(error) => {
                    tracing::error!(
                        error = crate::diagnostic(&error),
                        "could not schedule next GC retry"
                    );
                    None
                }
            };
            let wait = retry.map_or(0, |at| (at - now()).max(0) as u64);
            let maintenance = tokio::select! {
                _ = timer.tick() => true,
                _ = self.db.gc_notified() => false,
                _ = sleep(Duration::from_secs(wait)), if retry.is_some() => false,
            };
            scanned_through = now();
            match self.collect(limit, maintenance).await {
                Ok(report) => {
                    if report.processed() > 0
                        || report.queued > 0
                        || report.expired_uploads > 0
                        || report.expired_receipts > 0
                    {
                        tracing::info!(
                            completed = report.completed,
                            retried = report.retried,
                            blocked = report.blocked,
                            skipped = report.skipped,
                            queued = report.queued,
                            expired_uploads = report.expired_uploads,
                            expired_receipts = report.expired_receipts,
                            "background Telegram garbage collection completed"
                        );
                    }
                    // Continue full maintenance batches without waiting an entire
                    // interval. A manual GC invocation still does just one batch.
                    if report.expired_receipts == limit
                        || report.expired_uploads == limit
                        || report.queued == limit
                    {
                        timer.reset_immediately();
                    } else if report.processed() > 0 && report.processed() + report.skipped >= limit
                    {
                        self.db.wake_gc();
                    }
                }
                Err(error) => {
                    tracing::error!(
                        error = crate::diagnostic(&error),
                        "background Telegram garbage collection failed"
                    )
                }
            }
        }
    }

    pub async fn run_gc(&self, limit: usize) -> Result<GcReport> {
        ensure!(
            (1..=MAX_GC_LIMIT).contains(&limit),
            "GC limit must be between 1 and {MAX_GC_LIMIT}"
        );
        self.collect(limit, true).await
    }

    async fn collect(&self, limit: usize, maintenance: bool) -> Result<GcReport> {
        let _gc_guard = self.gc_lock.lock().await;
        let mut report = GcReport::default();
        if maintenance {
            if self.limits.spool.has_retained_files() {
                match crate::transfer::cleanup_stale_spools(&self.config.data_dir).await {
                    Ok((_, retained)) => self.limits.spool.set_retained(retained),
                    Err(error) => {
                        tracing::warn!(
                            error = crate::diagnostic(&error),
                            "could not recheck legacy upload spools"
                        )
                    }
                }
            }
            let timestamp = now();
            report.expired_receipts = self.db.expire_receipts(timestamp, limit).await?;
            report.expired_uploads = self.db.expire_uploads(timestamp, limit).await?;
            report.queued = self.db.queue_stale_blocks(timestamp - 3600, limit).await?;
        }
        let timestamp = now();
        let (jobs, skipped) = self.db.select_gc(timestamp, limit).await?;
        report.skipped = skipped;
        let mut groups = HashMap::<_, Vec<GarbageRecord>>::new();
        let mut blocked = HashMap::<_, Vec<i64>>::new();
        for job in jobs {
            let storage = job.message.storage_id;
            match self.stores.deletion_route(&job, timestamp) {
                Ok(backend) => {
                    groups.entry((storage, backend)).or_default().push(job);
                }
                Err(reason) => {
                    blocked
                        .entry((storage, reason.as_str()))
                        .or_default()
                        .push(job.block_id);
                }
            }
        }
        for ((storage_id, reason), ids) in blocked {
            self.db.gc_block(&ids, reason).await?;
            report.blocked += ids.len();
            tracing::warn!(
                storage_id,
                reason,
                count = ids.len(),
                "Telegram cleanup blocked"
            );
        }
        let mut cooling = HashSet::new();
        for ((id, backend), group) in groups {
            let store = self.stores.by_id(id)?;
            if cooling.contains(&store.bot_id) {
                report.skipped += group.len();
                continue;
            }
            self.delete_group(store, backend, &group, &mut report, &mut cooling)
                .await?;
        }
        Ok(report)
    }

    async fn delete_group(
        &self,
        store: &Store,
        backend: TelegramBackend,
        mut group: &[GarbageRecord],
        report: &mut GcReport,
        cooling: &mut HashSet<i64>,
    ) -> Result<()> {
        let mut singles = 0;
        while !group.is_empty() {
            if self.db.bot_retry_after(store.bot_id).await?.is_some() {
                report.skipped += group.len();
                break;
            }
            let len = if singles > 0 {
                1
            } else {
                group.len().min(BATCH_SIZE)
            };
            let batch = &group[..len];
            let ids: Vec<_> = batch.iter().map(|job| job.message.message_id).collect();
            let result = store
                .client
                .delete_messages(backend, store.chat_id, &ids)
                .await;
            let blocks =
                |jobs: &[GarbageRecord]| jobs.iter().map(|job| job.block_id).collect::<Vec<_>>();
            match result {
                Ok(()) => {
                    self.db.gc_success_batch(&blocks(batch)).await?;
                    report.completed += len;
                }
                Err(DeleteError::Split) => {
                    // Only a known message-specific error or an unsupported
                    // batch endpoint warrants retrying the current batch singly.
                    ensure!(len > 1, "single deletion cannot be split");
                    singles = len;
                    continue;
                }
                Err(DeleteError::RateLimited(seconds)) => {
                    let timestamp = now();
                    let deadline =
                        timestamp.saturating_add(i64::try_from(seconds.max(1)).unwrap_or(i64::MAX));
                    self.db
                        .gc_retry(&blocks(batch), timestamp, Some((store.bot_id, deadline)))
                        .await?;
                    tracing::warn!(
                        storage_id = store.id,
                        %backend,
                        reason = "rate_limited",
                        retry_at = deadline,
                        count = len,
                        "Telegram cleanup deferred"
                    );
                    cooling.insert(store.bot_id);
                    report.retried += len;
                    report.skipped += group.len() - len;
                    break;
                }
                Err(DeleteError::Transient) => {
                    self.db.gc_retry(&blocks(group), now(), None).await?;
                    tracing::warn!(
                        storage_id = store.id,
                        %backend,
                        reason = "transient",
                        count = group.len(),
                        "Telegram cleanup deferred"
                    );
                    report.retried += group.len();
                    break;
                }
                Err(DeleteError::Blocked(reason)) => {
                    // Only a store-wide failure applies to unattempted batches.
                    let count = match reason {
                        BlockReason::PermissionDenied
                        | BlockReason::IdentityMismatch
                        | BlockReason::Unavailable => group.len(),
                        _ => len,
                    };
                    self.db
                        .gc_block(&blocks(&group[..count]), reason.as_str())
                        .await?;
                    tracing::warn!(
                        storage_id = store.id,
                        %backend,
                        reason = reason.as_str(),
                        count,
                        "Telegram cleanup blocked"
                    );
                    report.blocked += count;
                    if count == group.len() {
                        break;
                    }
                }
            }
            group = &group[len..];
            singles = singles.saturating_sub(1);
        }
        Ok(())
    }
}

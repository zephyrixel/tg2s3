use super::{Engine, now};
use crate::config::MAX_GC_LIMIT;
use crate::model::{GarbageRecord, TelegramBackend};
use anyhow::{Result, bail};
use std::collections::HashMap;
use std::time::Duration;
use tokio::time::{MissedTickBehavior, interval};

impl Engine {
    /// A single worker serves both periodic maintenance and coalesced wakeups.
    /// The durable queue holds the work, so a slow backend never accumulates
    /// tasks or block manifests in memory.
    pub async fn run_background_gc(self) {
        let mut timer = interval(Duration::from_secs(self.config.gc_interval));
        timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let limit = self.config.gc_limit;
        loop {
            let maintenance = tokio::select! {
                _ = timer.tick() => true,
                _ = self.db.gc_notified() => false,
            };
            match self.collect(limit, maintenance).await {
                Ok(processed) if processed > 0 => {
                    tracing::info!(
                        processed,
                        "background Telegram garbage collection completed"
                    );
                    if processed == limit {
                        self.db.wake_gc();
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::error!(%error, "background Telegram garbage collection failed")
                }
            }
        }
    }

    pub async fn run_gc(&self, limit: usize) -> Result<usize> {
        if limit == 0 || limit > MAX_GC_LIMIT {
            bail!("GC limit must be between 1 and {MAX_GC_LIMIT}");
        }
        self.collect(limit, true).await
    }

    async fn collect(&self, limit: usize, maintenance: bool) -> Result<usize> {
        let _gc_guard = self.gc_lock.lock().await;
        let timestamp = now();
        if maintenance {
            if self.limits.spool.has_retained_files() {
                match crate::transfer::cleanup_stale_spools(&self.config.data_dir).await {
                    Ok((_, retained)) => self.limits.spool.set_retained(retained),
                    Err(error) => tracing::warn!(%error, "could not recheck legacy upload spools"),
                }
            }
            self.db
                .expire_uploads(timestamp - 7 * 24 * 3600, limit)
                .await?;
        }
        // Advance the durable queue before discovering new work; otherwise
        // a full stale batch can repeatedly consume the entire GC budget.
        let candidates = self.db.gc_candidates(timestamp, limit).await?;
        let mut processed = self.process_gc_candidates(candidates, timestamp).await?;
        let remaining = limit.saturating_sub(processed);
        if maintenance && remaining > 0 {
            processed += self
                .db
                .queue_stale_blocks(timestamp - 3600, remaining)
                .await?;
        }
        Ok(processed)
    }

    /// Marks expired Bot API candidates as orphans, then deletes the rest in
    /// per-backend batches, falling back to per-message deletion when a batch
    /// call fails (for example against an older local Bot API server).
    async fn process_gc_candidates(
        &self,
        candidates: Vec<GarbageRecord>,
        timestamp: i64,
    ) -> Result<usize> {
        let mut processed = 0;
        let mut groups = HashMap::<_, Vec<GarbageRecord>>::new();
        for candidate in candidates {
            if let Err(error) = self
                .stores
                .client(candidate.storage_id)?
                .ensure_storage_chat(candidate.chat_id)
            {
                self.db
                    .gc_failure(candidate.block_id, &error.to_string(), timestamp + 300)
                    .await?;
                processed += 1;
                continue;
            }
            if bot_api_delete_window_expired(candidate.backend, candidate.message_date, timestamp) {
                self.db
                    .gc_orphan(candidate.block_id, "Telegram deleteMessage 48 hour limit")
                    .await?;
                processed += 1;
                continue;
            }
            groups
                .entry((candidate.storage_id, candidate.backend))
                .or_default()
                .push(candidate);
        }
        for ((storage, backend), group) in groups {
            processed += self
                .delete_candidate_group(storage, backend, group, timestamp)
                .await?;
        }
        Ok(processed)
    }

    async fn delete_candidate_group(
        &self,
        storage: i64,
        backend: TelegramBackend,
        group: Vec<GarbageRecord>,
        timestamp: i64,
    ) -> Result<usize> {
        if group.len() > 1 {
            let message_ids: Vec<i64> = group.iter().map(|record| record.message_id).collect();
            // All candidates have been checked against the configured chat.
            match self
                .stores
                .client(storage)?
                .delete_messages(backend, group[0].chat_id, &message_ids)
                .await
            {
                Ok(()) => {
                    let ids: Vec<_> = group.iter().map(|record| record.block_id).collect();
                    self.db.gc_success_batch(&ids).await?;
                    return Ok(ids.len());
                }
                Err(error) => {
                    tracing::warn!(
                        count = message_ids.len(),
                        error = %error,
                        "batch Telegram message deletion failed; retrying per message"
                    );
                }
            }
        }
        let mut processed = 0;
        for candidate in group {
            self.process_gc_candidate(candidate, timestamp).await?;
            processed += 1;
        }
        Ok(processed)
    }

    async fn process_gc_candidate(&self, candidate: GarbageRecord, timestamp: i64) -> Result<()> {
        let block = candidate.as_block_ref();
        match self
            .stores
            .client(block.storage_id)?
            .delete_message(&block)
            .await
        {
            Ok(()) => self.db.gc_success(candidate.block_id).await?,
            Err(error) => {
                self.db
                    .gc_failure(candidate.block_id, &error.to_string(), timestamp + 300)
                    .await?
            }
        }
        Ok(())
    }
}

fn bot_api_delete_window_expired(
    backend: TelegramBackend,
    message_date: i64,
    timestamp: i64,
) -> bool {
    backend == TelegramBackend::BotApi && message_date > 0 && message_date < timestamp - 48 * 3600
}

#[cfg(test)]
mod tests {
    use super::bot_api_delete_window_expired;
    use crate::model::TelegramBackend;

    #[test]
    fn only_bot_api_messages_are_limited_by_the_48_hour_window() {
        let now = 200_000;
        assert!(bot_api_delete_window_expired(
            TelegramBackend::BotApi,
            now - 48 * 3600 - 1,
            now
        ));
        assert!(!bot_api_delete_window_expired(
            TelegramBackend::BotApi,
            now - 48 * 3600,
            now
        ));
        assert!(!bot_api_delete_window_expired(
            TelegramBackend::Grammers,
            now - 90 * 24 * 3600,
            now
        ));
    }
}

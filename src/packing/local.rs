use super::{AppendFile, Destination, Packs, Pending, Writer};
use crate::config::{Config, PackingConfig};
use crate::db::{Db, UploadTarget};
use crate::model::PartRecord;
use crate::request_error::RequestError;
use anyhow::{Result, anyhow};
use std::collections::HashSet;
use tokio::sync::OwnedMutexGuard;
use tokio::time::{Duration, Instant, sleep, timeout_at};
use tokio_util::sync::CancellationToken;

/// Holds the allocator only through placement. Dropping this before
/// handoff is cancellation-safe because nothing has been reserved yet.
pub(crate) struct AppendPermit {
    state: OwnedMutexGuard<Pending>,
    writer: Writer,
    dest: Destination,
}

impl Packs {
    pub async fn recover(&self, db: &Db, enabled: bool) -> Result<()> {
        self.pending.lock().await.bytes = db.pack_bytes().await?;
        self.cleanup(db, &HashSet::new()).await?;
        self.check_files(enabled, db.local_prefixes().await?)
            .await?;
        if !enabled {
            db.seal_packs(i64::MAX, &[]).await?;
        }
        Ok(())
    }

    pub(super) async fn cleanup(&self, db: &Db, active: &HashSet<i64>) -> Result<Vec<i64>> {
        let mut state = self.pending.lock().await;
        let mut removed = Vec::new();
        for (id, token, size) in db.disposable_packs().await? {
            if !active.contains(&id) && !state.writers.contains_key(&id) {
                self.truncate(token, 0).await?;
                db.forget_pack(id).await?;
                state.bytes -= size;
                self.released.notify_waiters();
                removed.push(id);
            }
        }
        Ok(removed)
    }

    /// Wait before reading a new part. Once a direct prefix exists, the
    /// final fragment can always follow it through the streaming path.
    pub async fn admit(&self, dest: Destination, config: &Config) -> Result<Option<AppendPermit>> {
        let writer = dest.writer();
        let mut deadline = None;
        loop {
            let mut state = self.pending.clone().lock_owned().await;
            let busy = state.writers.values().any(|(active, _)| active == &writer);
            let over_budget = state.bytes + dest.size > config.packing.max_pending_bytes;
            let low_disk = !busy && !over_budget && {
                let reserved: u64 = state.writers.values().map(|(_, bytes)| bytes).sum();
                reserved + dest.size > self.available()?
            };
            if !busy && !over_budget && !low_disk {
                return Ok(Some(AppendPermit {
                    state,
                    writer,
                    dest,
                }));
            }
            if over_budget || low_disk {
                if dest.offset > 0 {
                    return Ok(None);
                }
                state.pressure = true;
                self.changed.notify_one();
                deadline.get_or_insert_with(|| {
                    Instant::now() + Duration::from_secs(config.limit_wait_secs)
                });
            }
            // Subscribe while holding the lock. No wait holds the allocator,
            // consumes the body or resets the first shortage's deadline.
            let released = self.released.notified();
            drop(state);
            let wake = async {
                tokio::select! {
                    _ = released => {},
                    // Other users of the filesystem cannot notify us.
                    _ = sleep(Duration::from_secs(1)), if low_disk => {}
                }
            };
            if let Some(until) = deadline {
                if Instant::now() >= until || timeout_at(until, wake).await.is_err() {
                    let reason = if low_disk {
                        "insufficient disk space for a local pack"
                    } else {
                        "local pack space wait timed out"
                    };
                    return Err(anyhow!(RequestError::SlowDown(None)).context(reason));
                }
            } else {
                wake.await;
            }
        }
    }

    /// Only this handoff runs in a task that survives cancellation.
    /// Cancellation interrupts the input stream, never the commit or rollback.
    pub async fn store<T: UploadTarget>(
        &self,
        db: &Db,
        permit: AppendPermit,
        config: &PackingConfig,
        cancel: &CancellationToken,
        target: T,
        write: impl AsyncFnOnce(&Destination, &mut [AppendFile]) -> Result<PartRecord>,
    ) -> Result<T::Output> {
        let AppendPermit {
            mut state,
            writer,
            dest,
        } = permit;
        let plan = db.plan_append(&dest, &state.busy()).await?;
        state.bytes += dest.size;
        for pos in &plan {
            state.writers.insert(pos.id, (writer.clone(), pos.size));
        }
        drop(state);

        let result = async {
            let part = self
                .append(&plan, cancel, async |files| write(&dest, files).await)
                .await?;
            db.attach_spans(&plan, &dest, part, config, target).await
        }
        .await;

        let mut state = self.pending.lock().await;
        for pos in &plan {
            state.writers.remove(&pos.id);
            if let Some(preview) = state.previews.remove(&pos.id)
                && result.is_err()
            {
                preview.rollback.cancel();
            }
        }
        self.released.notify_waiters();
        self.changed.notify_one();
        if result.is_err() {
            // All spans commit atomically. Check the first cursor in case
            // SQLite committed but the acknowledgement was lost.
            let first = &plan[0];
            if db.committed_size(first.id).await? == first.offset {
                for pos in plan {
                    self.truncate(pos.token, pos.offset).await?;
                    state.bytes -= pos.size;
                    if pos.offset == 0 {
                        db.forget_pack(pos.id).await?;
                    }
                }
            }
        } else if state.bytes >= config.max_pending_bytes * 9 / 10 {
            state.pressure = true;
        }
        result
    }
}

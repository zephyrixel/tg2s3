use super::{Append, AppendFile, Destination, Packs};
use crate::config::PackingConfig;
use crate::db::Db;
use crate::model::PartRecord;
use crate::request_error::RequestError;
use anyhow::{Result, bail, ensure};
use std::collections::HashSet;
use tokio_util::sync::CancellationToken;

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
                removed.push(id);
            }
        }
        Ok(removed)
    }

    /// Serialize only allocation. Parts of the same upload take turns at
    /// their tail. Independent bodies can stream into different files.
    async fn reserve(
        &self,
        db: &Db,
        dest: &Destination,
        limit: u64,
        cancel: &CancellationToken,
    ) -> Result<Vec<Append>> {
        let writer = dest.writer();
        loop {
            let released = self.released.notified();
            let mut state = self.pending.lock().await;
            ensure!(!cancel.is_cancelled(), "upload cancelled");
            if state.writers.values().any(|(active, _)| active == &writer) {
                drop(state);
                tokio::select! {
                    _ = released => continue,
                    _ = cancel.cancelled() => bail!("upload cancelled"),
                }
            }
            let busy = state.busy();
            let reserved: u64 = state.writers.values().map(|(_, bytes)| bytes).sum();
            if state.bytes + dest.size > limit || reserved + dest.size > self.available()? {
                db.relieve_pressure(&busy).await?;
                bail!(RequestError::SlowDown);
            }

            let plan = db.plan_append(dest, &busy).await?;
            state.bytes += dest.size;
            for pos in &plan {
                state.writers.insert(pos.id, (writer.clone(), pos.size));
            }
            return Ok(plan);
        }
    }

    /// The caller runs this handoff in a task that survives cancellation.
    /// Cancellation interrupts the input stream, never the commit or rollback.
    pub async fn store(
        &self,
        db: &Db,
        dest: &Destination,
        config: &PackingConfig,
        cancel: &CancellationToken,
        write: impl AsyncFnOnce(&mut [AppendFile]) -> Result<PartRecord>,
    ) -> Result<PartRecord> {
        let plan = self
            .reserve(db, dest, config.max_pending_bytes, cancel)
            .await?;
        let result = async {
            let mut part = self.append(&plan, cancel, write).await?;
            db.attach_spans(&plan, dest, &mut part, config).await?;
            Ok(part)
        }
        .await;

        let mut state = self.pending.lock().await;
        for pos in &plan {
            state.writers.remove(&pos.id);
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
        } else if state.bytes >= config.max_pending_bytes * 9 / 10
            && let Err(error) = db.relieve_pressure(&state.busy()).await
        {
            tracing::warn!(%error, "could not seal a pack under disk pressure");
        }
        result
    }
}

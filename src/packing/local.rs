use super::{Destination, PackInput, Packs, SEGMENT, now_ms};
use crate::config::PackingConfig;
use crate::db::Db;
use crate::model::{PartRecord, TelegramBackend};
use crate::request_error::RequestError;
use anyhow::{Result, bail};
use std::collections::HashSet;

impl Packs {
    pub async fn recover(&self, db: &Db, enabled: bool) -> Result<()> {
        *self.pending.lock().await = db.pack_bytes().await?;
        self.cleanup(db, &HashSet::new()).await?;
        self.check_files(enabled, db.local_prefixes().await?)
            .await?;
        if !enabled {
            db.seal_packs(i64::MAX).await?;
        }
        Ok(())
    }

    pub(super) async fn cleanup(&self, db: &Db, active: &HashSet<i64>) -> Result<Vec<i64>> {
        let mut used = self.pending.lock().await;
        let mut removed = Vec::new();
        for (id, token, size) in db.disposable_packs().await? {
            if !active.contains(&id) {
                self.truncate(token, 0).await?;
                db.forget_pack(id).await?;
                *used -= size;
                removed.push(id);
            }
        }
        Ok(removed)
    }

    /// The request has already been validated. Never wait on a client or
    /// Telegram between choosing an append offset and committing its span.
    pub async fn store(
        &self,
        db: &Db,
        dest: Destination,
        config: &PackingConfig,
        mut part: PartRecord,
        source: PackInput,
    ) -> Result<PartRecord> {
        let mut used = self.pending.lock().await;
        let size = part.size as u64;
        if *used + size > config.max_pending_bytes {
            db.seal_packs(i64::MAX).await?;
            self.changed.notify_one();
            bail!(RequestError::SlowDown);
        }
        let deadline = now_ms() + config.max_wait_secs as i64 * 1000;
        let position = db.append_position(&dest, &part, deadline).await?;
        let end = position.offset + size;
        let pressure = config.max_pending_bytes * 9 / 10;
        let seal = end >= dest.target
            || position.entries + 1 >= config.max_files
            || (*used < pressure && *used + size >= pressure);
        let result = async {
            self.append(position.token, position.offset, source, size)
                .await?;
            db.attach_span(&position, &dest, &mut part, seal).await
        }
        .await;
        if let Err(error) = result {
            // A failed commit can be ambiguous. Only undo uncommitted bytes.
            if db.committed_size(position.id).await? == position.offset {
                self.truncate(position.token, position.offset).await?;
                if position.offset == 0 {
                    db.forget_pack(position.id).await?;
                }
            } else {
                *used += size;
                self.changed.notify_one();
            }
            return Err(error);
        }
        *used += size;
        let full_segment =
            dest.backend == TelegramBackend::Grammers && position.offset / SEGMENT != end / SEGMENT;
        if seal || position.offset == 0 || full_segment {
            self.changed.notify_one();
        }
        Ok(part)
    }
}

use super::Engine;
use crate::packing::Worker;
use anyhow::Result;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

impl Engine {
    fn pack_worker(&self) -> Worker {
        Worker {
            db: self.db.clone(),
            stores: self.stores.clone(),
            slots: self.upload_slots.clone(),
            send_slots: self.send_slots.clone(),
            concurrency: self.config.max_concurrent_uploads,
        }
    }

    pub async fn run_background_packs(self, stop: CancellationToken) {
        if !self.config.packing_enabled() && self.db.packs.bytes().await == 0 {
            return;
        }
        let _worker = self.db.packs.worker.lock().await;
        while let Err(error) = self.pack_worker().run(false, &stop).await {
            tracing::error!(
                error = crate::diagnostic(&error),
                "cannot schedule local packs"
            );
            tokio::select! {
                _ = stop.cancelled() => return,
                _ = tokio::time::sleep(Duration::from_secs(5)) => {}
            }
        }
    }

    pub async fn flush_packs(&self) -> Result<()> {
        let _worker = self.db.packs.worker.try_lock()?;
        self.pack_worker()
            .run(true, &CancellationToken::new())
            .await
    }
}

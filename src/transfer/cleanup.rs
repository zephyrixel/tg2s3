use crate::db::Db;
use std::sync::Mutex;

/// Each in-flight block owns a share of this guard. When the last task exits,
/// any acknowledged IDs not adopted by publication go to the durable queue.
pub(super) struct StagedBlocks {
    db: Db,
    upload_id: String,
    ids: Mutex<Vec<i64>>,
}

impl StagedBlocks {
    pub(super) fn new(db: &Db, upload_id: &str) -> Self {
        Self {
            db: db.clone(),
            upload_id: upload_id.to_owned(),
            ids: Mutex::default(),
        }
    }

    pub(super) fn register(&self, id: i64) {
        self.ids.lock().expect("staged blocks poisoned").push(id);
    }

    pub(crate) fn adopted(&self) {
        self.ids.lock().expect("staged blocks poisoned").clear();
    }
}

impl Drop for StagedBlocks {
    fn drop(&mut self) {
        let ids = std::mem::take(self.ids.get_mut().expect("staged blocks poisoned"));
        if ids.is_empty() {
            return;
        }
        let db = self.db.clone();
        let upload_id = std::mem::take(&mut self.upload_id);
        // No Telegram work runs here. Crash recovery covers runtime shutdown.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                if let Err(error) = db.release_staged(&upload_id, &ids).await {
                    tracing::error!(
                        upload_id,
                        error = crate::diagnostic(&error),
                        "could not queue released upload blocks"
                    );
                }
            });
        }
    }
}

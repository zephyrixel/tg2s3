//! A transfer permit covers backend work. A buffer permit covers one speculative
//! result until its reader needs it, even when the RPC finished out of order.
use std::sync::Arc;
use tokio::sync::{AcquireError, OwnedSemaphorePermit, Semaphore};

pub(crate) type DownloadPermit = Arc<OwnedSemaphorePermit>;

#[derive(Clone)]
pub(crate) struct DownloadSlots {
    requests: Arc<Semaphore>,
    buffers: Arc<Semaphore>,
    capacity: usize,
}

/// Opening a block already paid for the first request. Copies keep that
/// permit across blocks so that an upload can never wait for a new head slot.
pub(crate) struct ReadWindow {
    pub slots: DownloadSlots,
    pub first: DownloadPermit,
    reserved: bool,
}

impl ReadWindow {
    pub fn reservation(&self) -> Option<DownloadPermit> {
        self.reserved.then(|| self.first.clone())
    }
}

impl DownloadSlots {
    pub fn new(concurrency: usize) -> Self {
        Self {
            requests: Arc::new(Semaphore::new(concurrency)),
            buffers: Arc::new(Semaphore::new(concurrency - 1)),
            capacity: concurrency,
        }
    }

    pub async fn acquire(&self) -> Result<DownloadPermit, AcquireError> {
        self.requests.clone().acquire_owned().await.map(Arc::new)
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Speculation never queues ahead of a waiting reader.
    pub fn try_ahead(&self) -> Option<(DownloadPermit, OwnedSemaphorePermit)> {
        let buffer = self.buffers.clone().try_acquire_owned().ok()?;
        let request = self.requests.clone().try_acquire_owned().ok()?;
        Some((Arc::new(request), buffer))
    }

    pub fn window(&self, first: DownloadPermit, reserved: bool) -> ReadWindow {
        ReadWindow {
            slots: self.clone(),
            first,
            reserved,
        }
    }
}

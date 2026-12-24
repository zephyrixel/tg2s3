//! Share only outstanding physical reads. No detached task or retained payload.
use super::range::Part;
use crate::request_error::RequestError;
use anyhow::{Result, anyhow};
use bytes::Bytes;
use futures_util::future::{BoxFuture, FutureExt, WeakShared};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

type Key = (i64, Part);
type Fetch = BoxFuture<'static, Result<Bytes, Arc<anyhow::Error>>>;

#[derive(Default)]
pub(super) struct Flights {
    next: u64,
    active: HashMap<Key, (u64, WeakShared<Fetch>)>,
}

struct Registration {
    flights: Arc<Mutex<Flights>>,
    key: Key,
    generation: u64,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut flights = self.flights.lock().unwrap();
        // A cancelled future can be replaced before its destructor runs.
        if let Some((generation, _)) = flights.active.get(&self.key)
            && *generation == self.generation
        {
            flights.active.remove(&self.key);
        }
    }
}

pub(super) async fn share(
    flights: &Arc<Mutex<Flights>>,
    key: Key,
    fetch: impl Future<Output = Result<Bytes>> + Send + 'static,
) -> Result<Bytes> {
    let shared = {
        let mut state = flights.lock().unwrap();
        if let Some(task) = state.active.get(&key).and_then(|(_, task)| task.upgrade()) {
            task
        } else {
            state.next += 1;
            let generation = state.next;
            let entry = Registration {
                flights: flights.clone(),
                key,
                generation,
            };
            let task = async move {
                let _entry = entry;
                fetch.await.map_err(Arc::new)
            }
            .boxed()
            .shared();
            state
                .active
                .insert(key, (generation, task.downgrade().unwrap()));
            task
        }
    };
    shared.await.map_err(|error| {
        // Preserve the public S3 classification as well as the operator detail.
        let detail = anyhow!("{error:#}");
        match error.downcast_ref::<RequestError>() {
            Some(kind) => detail.context(*kind),
            None => detail,
        }
    })
}

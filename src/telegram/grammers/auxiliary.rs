//! Home-DC file traffic can use independent bot logins. Slot zero is the
//! primary connection and remains available while other sessions start.
use super::{
    invocation_error,
    login::Login,
    reads::Reads,
    transport::{BACKOFF, FileRpc, transport_limit},
};
use crate::{config::TelegramConfig, request_error::RequestError};
use grammers_client::{Client, InvocationError};
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::{Instant, timeout};
use tokio_util::task::AbortOnDropHandle;

pub(super) struct AuxiliaryPool {
    home: i32,
    login: Arc<Login>,
    reads: Arc<Reads>,
    dir: PathBuf,
    limit: usize,
    timeout: Duration,
    state: Mutex<State>,
}

struct State {
    slots: Vec<Slot>,
    next: usize,
    opening: Option<AbortOnDropHandle<()>>,
    login_after: Instant,
}

struct Slot {
    client: Option<Client>,
    active: usize,
    retry_at: Instant,
}

// Count requests, not sockets. Dropping a canceled RPC releases its load.
struct Lease<'a> {
    pool: &'a AuxiliaryPool,
    index: usize,
    client: Client,
}

impl Lease<'_> {
    fn fallback(&mut self, error: InvocationError) {
        let mut state = self.pool.state.lock().unwrap();
        let slot = &mut state.slots[self.index];
        if slot.client.take().is_some() {
            slot.retry_at = Instant::now() + BACKOFF;
            tracing::warn!(
                dc = self.pool.home,
                session = self.index,
                error = crate::diagnostic(&invocation_error(error)),
                "Telegram auxiliary session paused"
            );
        }
        slot.active -= 1;
        state.slots[0].active += 1;
        self.index = 0;
        self.client = state.slots[0].client.as_ref().unwrap().clone();
    }
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        self.pool.state.lock().unwrap().slots[self.index].active -= 1;
    }
}

impl State {
    fn new(main: Client) -> Self {
        let now = Instant::now();
        Self {
            slots: vec![Slot {
                client: Some(main),
                active: 0,
                retry_at: now,
            }],
            next: 0,
            opening: None,
            login_after: now,
        }
    }

    fn ready(&self) -> usize {
        self.slots.iter().filter(|s| s.client.is_some()).count()
    }

    // Rotate ties so sequential segments don't all land on the primary.
    fn select(&mut self) -> usize {
        let len = self.slots.len();
        let index = (self.next..self.next + len)
            .map(|i| i % len)
            .filter(|&i| self.slots[i].client.is_some())
            .min_by_key(|&i| self.slots[i].active)
            .expect("primary is always present");
        self.next = (index + 1) % len;
        self.slots[index].active += 1;
        index
    }

    fn login_slot(&mut self, limit: usize, now: Instant) -> Option<usize> {
        if self.opening.as_ref().is_some_and(|job| !job.is_finished()) || now < self.login_after {
            return None;
        }
        let vacant = self
            .slots
            .iter()
            .position(|s| s.client.is_none() && s.active == 0 && now >= s.retry_at);
        let index = match vacant {
            Some(index) => index,
            // A failed slot still counts toward demand. A broken session
            // directory must not create new logins on every request.
            None if self.slots.len() <= limit
                && self.slots.len() < self.slots.iter().map(|s| s.active).sum() =>
            {
                self.slots.push(Slot {
                    client: None,
                    active: 0,
                    retry_at: now,
                });
                self.slots.len() - 1
            }
            None => return None,
        };
        Some(index)
    }

    fn finish_login(
        &mut self,
        index: usize,
        result: anyhow::Result<Client>,
        now: Instant,
    ) -> anyhow::Result<()> {
        match result {
            Ok(client) => {
                self.slots[index].client = Some(client);
                Ok(())
            }
            Err(error) => {
                self.slots[index].retry_at = now + BACKOFF;
                if let Some(RequestError::SlowDown(Some(wait))) = error.downcast_ref() {
                    self.login_after = now + Duration::from_secs(*wait);
                }
                Err(error)
            }
        }
    }
}

impl AuxiliaryPool {
    pub fn new(
        config: &TelegramConfig,
        home: i32,
        main: Client,
        login: Login,
        reads: Arc<Reads>,
    ) -> Arc<Self> {
        Arc::new(Self {
            home,
            login: Arc::new(login),
            reads,
            dir: config.auxiliary_dir(),
            limit: config.mtproto_auxiliary_sessions,
            timeout: Duration::from_secs(config.request_timeout_secs),
            state: Mutex::new(State::new(main)),
        })
    }

    fn checkout(self: &Arc<Self>) -> Lease<'_> {
        let mut state = self.state.lock().unwrap();
        let index = state.select();
        // Grow one session at a time, only if every ready client was busy.
        if state.slots[index].active > 1
            && !self.reads.cooling()
            && let Some(slot) = state.login_slot(self.limit, Instant::now())
        {
            state.opening = Some(self.start_login(slot));
        }
        let client = state.slots[index].client.as_ref().unwrap().clone();
        tracing::debug!(
            dc = self.home,
            session = index,
            active = state.slots[index].active,
            "Telegram file RPC"
        );
        Lease {
            pool: self,
            index,
            client,
        }
    }

    fn start_login(self: &Arc<Self>, index: usize) -> AbortOnDropHandle<()> {
        // The pool owns the job. Closing it must release the primary and
        // cancel any login still accessing this storage's session files.
        let pool = Arc::downgrade(self);
        let login = self.login.clone();
        let path = self.dir.join(format!("{index}.sqlite3"));
        let home = self.home;
        let budget = self.timeout;
        AbortOnDropHandle::new(tokio::spawn(async move {
            let result = timeout(budget, login.open(&path, Some(home)))
                .await
                .unwrap_or_else(|_| Err(anyhow::anyhow!("auxiliary login timed out")))
                .map(|authorized| authorized.transfer);
            let Some(pool) = pool.upgrade() else { return };
            let mut state = pool.state.lock().unwrap();
            match state.finish_login(index, result, Instant::now()) {
                Ok(()) => tracing::info!(
                    dc = home,
                    session = index,
                    ready = state.ready(),
                    "Telegram auxiliary session ready"
                ),
                Err(error) => tracing::warn!(
                    dc = home,
                    session = index,
                    error = crate::diagnostic(&error),
                    "Telegram auxiliary login paused"
                ),
            }
        }))
    }

    pub async fn invoke<R: FileRpc>(
        self: &Arc<Self>,
        request: &R,
    ) -> Result<R::Return, InvocationError> {
        let mut lease = self.checkout();
        if lease.index == 0 {
            return lease.client.invoke(request).await;
        }
        // Keep time for one primary read within Reads::call's original
        // deadline. Cancellation by a disconnected reader is not a failure.
        let call = lease.client.invoke(request);
        let result = if R::RETRY_ON_TIMEOUT {
            timeout(self.timeout / 2, call).await.unwrap_or_else(|_| {
                Err(InvocationError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "auxiliary Telegram read timed out",
                )))
            })
        } else {
            call.await
        };
        let error = match result {
            Err(error) if session_failure(&error) => error,
            result => return result,
        };
        // Only file RPCs can reach here. A rejected auxiliary key is
        // unrelated to cross-DC authorization on the primary.
        lease.fallback(error);
        lease.client.invoke(request).await
    }
}

fn session_failure(error: &InvocationError) -> bool {
    match error {
        InvocationError::Rpc(rpc) => rpc.code == 401 || rpc.name == "AUTH_KEY_DUPLICATED",
        _ => transport_limit(error).is_none(),
    }
}

#[cfg(test)]
mod tests;

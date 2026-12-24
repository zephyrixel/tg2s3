use super::{BACKOFF, CONNECT};
use grammers_client::sender::{self, ServerAddr};
use grammers_mtproto::{mtp::Encrypted, transport::Full};
use std::{
    collections::VecDeque,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{Semaphore, SemaphorePermit},
    time::{Instant, sleep_until, timeout},
};

const IDLE: Duration = Duration::from_secs(60);
type Socket = sender::Sender<Full, Encrypted>;

pub(super) struct Dc {
    pub(super) addr: SocketAddr,
    slots: Semaphore,
    idle: Mutex<VecDeque<(Instant, Socket)>>,
    retry: Mutex<Instant>,
}

impl Dc {
    pub(super) fn new(addr: SocketAddr, limit: usize) -> Arc<Self> {
        let pool = Arc::new(Self {
            addr,
            slots: Semaphore::new(limit),
            idle: Mutex::default(),
            retry: Mutex::new(Instant::now()),
        });
        let weak = Arc::downgrade(&pool);
        tokio::spawn(async move {
            let mut wake = Instant::now() + IDLE;
            loop {
                sleep_until(wake).await;
                let Some(pool) = weak.upgrade() else { break };
                let now = Instant::now();
                let mut idle = pool.idle.lock().unwrap();
                while idle.front().is_some_and(|(until, _)| *until <= now) {
                    idle.pop_front();
                }
                wake = idle.front().map_or(now + IDLE, |(until, _)| *until);
            }
        });
        pool
    }

    // The permit covers both opening and using a socket. A canceled request
    // drops its half-used sender, leaving the slot ready for a fresh session.
    pub(super) async fn checkout(
        &self,
        key: [u8; 256],
    ) -> Option<(SemaphorePermit<'_>, Socket, bool)> {
        let slot = self.slots.acquire().await.ok()?;
        let idle = self.idle.lock().unwrap().pop_back();
        if let Some((expiry, socket)) = idle
            && expiry > Instant::now()
            && socket.auth_key() == key
        {
            return Some((slot, socket, false));
        }
        if Instant::now() < *self.retry.lock().unwrap() {
            return None;
        }
        let addr = ServerAddr::Tcp { address: self.addr };
        match timeout(CONNECT, sender::connect_with_auth(Full::new(), addr, key)).await {
            Ok(Ok(socket)) => Some((slot, socket, true)),
            _ => {
                self.backoff();
                tracing::warn!("media connection failed, using ordinary Telegram connection");
                None
            }
        }
    }

    pub(super) fn put(&self, socket: Socket) {
        self.idle
            .lock()
            .unwrap()
            .push_back((Instant::now() + IDLE, socket));
    }

    pub(super) fn backoff(&self) {
        *self.retry.lock().unwrap() = Instant::now() + BACKOFF;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn parallel_sockets_are_bounded_and_reused_only_with_their_key() -> std::io::Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let pool = Dc::new(listener.local_addr()?, 2);
        let key = [7; 256];
        let (a, b) = tokio::join!(pool.checkout(key), pool.checkout(key));
        let (slot, socket, fresh) = a.unwrap();
        let other = b.unwrap();
        assert!(fresh && other.2);
        let first = listener.accept().await?;
        let second = listener.accept().await?;
        assert_ne!(first.1, second.1);
        assert!(futures_util::FutureExt::now_or_never(pool.checkout(key)).is_none());
        pool.put(socket);
        drop(slot);
        let (slot, socket, fresh) = pool.checkout(key).await.unwrap();
        assert!(!fresh);
        pool.put(socket);
        drop(slot);
        let (_, _, fresh) = pool.checkout([8; 256]).await.unwrap();
        assert!(fresh);
        Ok(())
    }
}

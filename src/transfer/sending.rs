use crate::block_store::Store;
use crate::db::Db;
use crate::engine::now;
use crate::request_error::RequestError;
use crate::telegram::Rejection;
use anyhow::{Result, bail};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, sleep_until};

/// One schedule per verified bot, shared by all stores and both transports.
#[derive(Default)]
pub(crate) struct SendSchedule(Mutex<Schedule>);

#[derive(Default)]
struct Schedule {
    bot: Option<Instant>,
    chats: HashMap<i64, Instant>,
}

impl SendSchedule {
    fn delay(&self, chat: i64, group: bool, ordinal: i64) -> Option<Instant> {
        let mut schedule = self.0.lock().expect("send schedule poisoned");
        let now = Instant::now();
        // Allow a short burst only for consecutive chunks of one stream.
        // Charge every send to the same chat clock, including burst sends.
        let interval = Duration::from_secs(if group { 3 } else { 1 });
        let next = schedule.chats.get(&chat).copied().unwrap_or(now).max(now);
        let credit = interval * ordinal.min(3) as u32;
        let until = schedule.bot.unwrap_or(now).max(next - credit);
        if until > now {
            return Some(until);
        }
        schedule.bot = Some(now + Duration::from_millis(35));
        schedule.chats.insert(chat, next + interval);
        None
    }
}

impl Store {
    /// A paced chat must not hold the global upload slots while sleeping.
    pub(crate) async fn send_slot(
        &self,
        db: &Db,
        slots: &Arc<Semaphore>,
        ordinal: i64,
    ) -> Result<OwnedSemaphorePermit> {
        loop {
            let permit = slots.clone().acquire_owned().await?;
            if db.bot_cooling(self.bot_id).await? {
                bail!(RequestError::SlowDown);
            }
            match self
                .schedule
                .as_ref()
                .and_then(|s| s.delay(self.chat_id, self.group, ordinal))
            {
                None => return Ok(permit),
                Some(until) => {
                    drop(permit);
                    sleep_until(until).await;
                }
            }
        }
    }

    pub(crate) async fn record_flood(&self, db: &Db, error: &anyhow::Error) -> Result<bool> {
        if let Some(Rejection::RateLimited(seconds)) = error.downcast_ref() {
            let delay = i64::try_from(*seconds).unwrap_or(i64::MAX).max(1);
            db.pause_bot(self.bot_id, now().saturating_add(delay).saturating_add(1))
                .await?;
            return Ok(true);
        }
        Ok(false)
    }
}

use crate::block_store::{SentMessage, Store};
use crate::db::Db;
use crate::engine::now;
use crate::request_error::RequestError;
use crate::telegram::PreparedDocument;
use anyhow::{Result, anyhow, ensure};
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
            self.check_cooldown(db).await?;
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

    /// A missing message ID is an uncertain send. Only Telegram's explicit
    /// rejection can release the durable attempt without a confirmed ID.
    pub(crate) async fn send(
        &self,
        document: PreparedDocument,
        filename: &str,
    ) -> Result<SentMessage> {
        let sent = self.client.send(document, filename).await?;
        ensure!(
            sent.message_id > 0,
            "Telegram returned no usable message ID"
        );
        Ok(sent)
    }

    pub(crate) async fn check_cooldown(&self, db: &Db) -> Result<()> {
        if let Some(wait) = db.bot_retry_after(self.bot_id).await? {
            return Err(anyhow!(RequestError::SlowDown(Some(wait)))
                .context("Telegram bot cooldown is active"));
        }
        Ok(())
    }

    pub(crate) async fn record_flood(&self, db: &Db, seconds: u64) -> Result<u64> {
        // Keep the longest deadline across concurrent uploads and cleanup.
        let start = now();
        let delay = i64::try_from(seconds).unwrap_or(i64::MAX).max(1);
        let until = db
            .pause_bot(self.bot_id, start.saturating_add(delay).saturating_add(1))
            .await?;
        Ok((until - start) as u64)
    }
}

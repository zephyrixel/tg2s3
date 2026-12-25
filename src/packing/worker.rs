use super::{Pack, Problem, Session};
use crate::block_store::{Store, Stores};
use crate::db::Db;
use crate::model::{DocumentKind, TelegramBackend};
use crate::request_error::RequestError;
use crate::telegram::{PreparedDocument, Rejection, failure_code};
use crate::transfer::segments::Sender;
use anyhow::{Context, Result, ensure};
use futures_util::TryStreamExt;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::fs::File;
use tokio::io::AsyncReadExt;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

type Jobs = JoinSet<Result<(i64, Option<Session>)>>;

#[derive(Clone)]
pub(crate) struct Worker {
    pub db: Db,
    pub stores: Arc<Stores>,
    pub slots: Arc<Semaphore>,
    pub send_slots: Arc<Semaphore>,
    pub concurrency: usize,
}

impl Worker {
    pub async fn run(&self, flush: bool, stop: &CancellationToken) -> Result<()> {
        let mut tasks = JoinSet::new();
        let mut result = self.schedule(flush, stop, &mut tasks).await;
        // Never cancel another pack's final send on shutdown or when the
        // catalog fails. Let each job record its own outcome before returning.
        while let Some(job) = tasks.join_next().await {
            let error = match job {
                Ok(Ok(_)) => continue,
                Ok(Err(error)) => error,
                Err(error) => error.into(),
            };
            if result.is_ok() {
                result = Err(error);
            } else {
                tracing::error!(
                    error = crate::diagnostic(&error),
                    "another pack job failed while draining"
                );
            }
        }
        result
    }

    async fn schedule(
        &self,
        flush: bool,
        stop: &CancellationToken,
        tasks: &mut Jobs,
    ) -> Result<()> {
        // A job can hold SQLite's writer lock while the scheduler seals
        // another pack. Both must make progress independently.
        let mut sessions = HashMap::<_, Session>::new();
        let mut active = HashSet::new();
        loop {
            let since = super::now_ms();
            if stop.is_cancelled() {
                return Ok(());
            }
            let (pending, previews) = {
                let mut state = self.db.packs.pending.lock().await;
                if state.bytes != 0 {
                    let busy = state.busy();
                    self.db
                        .seal_packs(if flush { i64::MAX } else { since }, &busy)
                        .await?;
                    // Coalesce concurrent requests into a single sealing pass.
                    if state.pressure && !flush {
                        self.db.relieve_pressure(&busy).await?;
                    }
                }
                state.pressure = false;
                // Completion wakes us for an active job. Coalesce further
                // writes to its file instead of querying SQLite per segment.
                for (id, preview) in &mut state.previews {
                    preview.scheduled = active.contains(id);
                }
                (state.bytes, state.previews.clone())
            };
            sessions.retain(|_, session| session.valid());
            if pending == 0 && tasks.is_empty() {
                if flush {
                    return Ok(());
                }
                tokio::select! {
                    _ = stop.cancelled() => return Ok(()),
                    _ = self.db.packs.changed.notified() => continue,
                }
            }
            for id in self.db.packs.cleanup(&self.db, &active).await? {
                sessions.remove(&id);
            }
            {
                let jobs = self.db.due_packs(previews.keys().copied().collect());
                tokio::pin!(jobs);
                while active.len() < self.concurrency
                    && let Some(mut pack) = jobs.try_next().await?
                {
                    let id = pack.id;
                    if active.contains(&id) {
                        continue;
                    }
                    // A rollback can race the catalog query. Discard any
                    // temporary ID that included bytes from that append.
                    let mut session = sessions
                        .remove(&id)
                        .filter(Session::valid)
                        .unwrap_or_default();
                    if !session.ready(&mut pack, previews.get(&id)) {
                        sessions.insert(id, session);
                        continue;
                    }
                    active.insert(id);
                    let worker = self.clone();
                    tasks.spawn(async move {
                        let rollback = session.rollback.clone();
                        let job = worker.process(pack, session);
                        let result = match rollback {
                            Some(token) => token.run_until_cancelled(job).await.unwrap_or(Ok(None)),
                            None => job.await,
                        };
                        let session =
                            result.with_context(|| format!("process local pack block_id={id}"))?;
                        Ok((id, session))
                    });
                }
            }
            if flush && tasks.is_empty() {
                let bytes = self.db.packs.bytes().await;
                if bytes != 0 {
                    let detail = self
                        .db
                        .pack_blocker()
                        .await?
                        .map(|(id, status, reason)| {
                            let reason = reason.as_deref().unwrap_or("-");
                            format!(" (block_id={id} status={status} reason={reason})")
                        })
                        .unwrap_or_default();
                    anyhow::bail!(
                        "{bytes} local bytes remain blocked or awaiting retry{detail}, see inspect --packs"
                    );
                }
                return Ok(());
            }
            let next = self.db.next_pack_check(since).await?;
            let wait = Duration::from_millis((next.unwrap_or(0) - super::now_ms()).max(0) as u64);
            tokio::select! {
                _ = stop.cancelled() => {},
                _ = self.db.packs.changed.notified() => {},
                _ = tokio::time::sleep(wait), if next.is_some() => {},
                Some(job) = tasks.join_next(), if !tasks.is_empty() => {
                    // Upload failures have already been classified and persisted.
                    // A catalog error has no durable backoff, so end this pass.
                    let (id, progress) = job??;
                    active.remove(&id);
                    if let Some(progress) = progress {
                        sessions.insert(id, progress);
                    }
                }
            }
        }
    }

    async fn process(&self, pack: Pack, mut session: Session) -> Result<Option<Session>> {
        let store = self.stores.by_id(pack.storage_id)?;
        let attempt = Uuid::new_v4().simple().to_string();
        let filename = DocumentKind::Pack.filename(&attempt);
        let document = match self.prepare(&pack, store, &mut session, &filename).await {
            Ok(Some(doc)) => doc,
            Ok(None) => return Ok(Some(session)),
            Err(error) => return self.failure(&pack, store, session, error, None).await,
        };
        let _slot = match store.send_slot(&self.db, &self.send_slots, 0).await {
            Ok(permit) => permit,
            Err(error) => return self.failure(&pack, store, session, error, None).await,
        };
        if !self.db.begin_pack_send(pack.id, &attempt).await? {
            return Ok(None);
        }
        let sent = match store.send(document, &filename).await {
            Ok(sent) => sent,
            Err(error) => {
                return self
                    .failure(&pack, store, session, error, Some(&attempt))
                    .await;
            }
        };
        let message = sent.message_id;
        let date = sent.message_date;
        let adoption = match sent.validate(pack.size as i64) {
            Ok(document) => self.db.confirm_pack(pack.id, &attempt, &document).await,
            Err(error) => Err(error),
        };
        if let Err(error) = adoption {
            tracing::error!(
                block_id = pack.id,
                storage_id = pack.storage_id,
                backend = %pack.backend,
                attempt_id = attempt,
                message_id = message,
                error = crate::diagnostic(&error),
                "cannot adopt sent pack, retaining local bytes"
            );
            self.db
                .reject_block_attempt(&attempt, message, date)
                .await?;
        } else {
            tracing::info!(
                block_id = pack.id,
                storage_id = pack.storage_id,
                backend = %pack.backend,
                bytes = pack.size,
                message_id = message,
                "published Telegram pack"
            );
        }
        Ok(None)
    }

    async fn prepare(
        &self,
        pack: &Pack,
        store: &Store,
        session: &mut Session,
        filename: &str,
    ) -> Result<Option<PreparedDocument>> {
        let file = File::open(self.db.packs.path(pack.token)).await?;
        ensure!(
            file.metadata().await?.len() >= pack.size,
            "short local pack"
        );
        match pack.backend {
            TelegramBackend::BotApi => {
                ensure!(!pack.open, "Bot API requires a sealed pack");
                Ok(Some(PreparedDocument::BotApi(
                    Box::pin(file.take(pack.size)),
                    pack.size,
                )))
            }
            TelegramBackend::Grammers => {
                let sender = Sender {
                    db: &self.db,
                    store,
                    slots: &self.slots,
                    window: self.concurrency,
                };
                session.upload(&sender, file, pack, filename).await
            }
        }
    }

    async fn failure(
        &self,
        pack: &Pack,
        store: &Store,
        mut session: Session,
        error: anyhow::Error,
        attempt_id: Option<&str>,
    ) -> Result<Option<Session>> {
        let id = pack.id;
        let problem = match error.downcast_ref::<Rejection>() {
            Some(Rejection::RateLimited(seconds)) => {
                store.record_flood(&self.db, *seconds).await?;
                Problem::Limited
            }
            Some(Rejection::Missing(index))
                if attempt_id.is_some() && session.request_repair(*index, pack.size) =>
            {
                Problem::Repair
            }
            Some(Rejection::Missing(_) | Rejection::Expired) => Problem::Expired,
            Some(Rejection::Refused) if pack.open => Problem::Temporary,
            Some(Rejection::Refused) => Problem::Refused,
            None if attempt_id.is_some() => Problem::Unknown,
            None if matches!(error.downcast_ref(), Some(RequestError::SlowDown(_))) => {
                Problem::Limited
            }
            None => Problem::Temporary,
        };
        let stage = if attempt_id.is_some() {
            "send"
        } else {
            "prepare"
        };
        let code = failure_code(&error);
        tracing::warn!(
            block_id = id,
            storage_id = pack.storage_id,
            backend = %pack.backend,
            attempt_id,
            stage,
            reason = problem.reason(),
            upstream_code = code.as_deref(),
            error = crate::diagnostic(&error),
            "pack upload paused, retaining local bytes"
        );
        self.db.pack_problem(id, problem, code.as_deref()).await?;
        let resume = pack.backend == TelegramBackend::Grammers
            && matches!(
                problem,
                Problem::Limited | Problem::Temporary | Problem::Repair
            );
        Ok(resume.then_some(session))
    }
}

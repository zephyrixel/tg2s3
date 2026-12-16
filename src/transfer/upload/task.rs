use super::{BlockSpec, UploadContext, UploadTask, UploadedBlock, uploaded_block};
use crate::db::{BlockAttempt, Db};
use crate::model::TelegramBackend;
use crate::telegram::is_missing_message;
use crate::telegram::{StoredDocument, UploadReader};
use anyhow::{Result, anyhow, bail};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::path::PathBuf;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::OwnedSemaphorePermit;

pub(super) struct UploadTasks {
    inner: FuturesUnordered<UploadTask>,
}

impl UploadTasks {
    pub(super) fn new() -> Self {
        Self {
            inner: FuturesUnordered::new(),
        }
    }

    pub(super) fn push(&mut self, task: UploadTask) {
        self.inner.push(task);
    }

    pub(super) fn len(&self) -> usize {
        self.inner.len()
    }

    pub(super) async fn next(
        &mut self,
    ) -> Option<std::result::Result<Result<UploadedBlock>, tokio::task::JoinError>> {
        self.inner.next().await
    }
}

impl Drop for UploadTasks {
    fn drop(&mut self) {
        for task in self.inner.iter_mut() {
            task.abort();
        }
    }
}

pub(super) struct PipeTask {
    pub(super) writer: tokio::io::DuplexStream,
    pub(super) size: u64,
    pub(super) written: u64,
    task: UploadTask,
}

pub(super) fn start_pipe_task(context: &UploadContext, spec: BlockSpec) -> PipeTask {
    let (writer, reader) = tokio::io::duplex(super::super::STREAM_BUFFER_SIZE);
    let reader: UploadReader = Box::pin(reader);
    let size = spec.size;
    let task = spawn_upload_task(context.clone(), spec, reader);
    PipeTask {
        writer,
        size,
        written: 0,
        task,
    }
}

pub(super) async fn finish_pipe_task(mut block: PipeTask, tasks: &mut UploadTasks) -> Result<()> {
    if let Err(error) = block.writer.shutdown().await {
        block.task.abort();
        return Err(error.into());
    }
    tasks.push(block.task);
    Ok(())
}

pub(super) fn start_file_task(
    context: &UploadContext,
    spec: BlockSpec,
    path: PathBuf,
) -> UploadTask {
    let context = context.clone();
    let offset = spec.offset;
    let size = spec.size;
    let task = async move {
        let mut file = File::open(path).await?;
        file.seek(std::io::SeekFrom::Start(offset as u64)).await?;
        let reader: UploadReader = Box::pin(file.take(size));
        upload_one(context, spec, reader).await
    };
    tokio::spawn(task)
}

fn spawn_upload_task(context: UploadContext, spec: BlockSpec, reader: UploadReader) -> UploadTask {
    tokio::spawn(upload_one(context, spec, reader))
}

struct MessageCleanupGuard {
    telegram: crate::telegram::TelegramClient,
    backend: TelegramBackend,
    chat_id: i64,
    message_id: i64,
    armed: bool,
}

impl MessageCleanupGuard {
    fn new(
        telegram: &crate::telegram::TelegramClient,
        chat_id: i64,
        document: &StoredDocument,
    ) -> Self {
        Self {
            telegram: telegram.clone(),
            backend: document.backend,
            chat_id,
            message_id: document.message_id,
            armed: true,
        }
    }

    async fn cleanup(mut self) -> bool {
        let result = self
            .telegram
            .delete_message_by_id(self.backend, self.chat_id, self.message_id)
            .await;
        self.armed = false;
        match result {
            Ok(()) => true,
            Err(error) if is_missing_message(&error) => true,
            Err(error) => {
                tracing::warn!(message_id = self.message_id, error = %error, "failed to delete Telegram upload message");
                false
            }
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for MessageCleanupGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let telegram = self.telegram.clone();
        let backend = self.backend;
        let chat_id = self.chat_id;
        let message_id = self.message_id;
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            tracing::error!(
                message_id,
                "cannot schedule cleanup for Telegram upload message without a Tokio runtime"
            );
            return;
        };
        handle.spawn(async move {
            if let Err(error) = telegram.delete_message_by_id(backend, chat_id, message_id).await {
                tracing::warn!(message_id, error = %error, "failed to delete Telegram upload message");
            }
        });
    }
}

async fn upload_one(
    context: UploadContext,
    spec: BlockSpec,
    reader: UploadReader,
) -> Result<UploadedBlock> {
    let _permit: OwnedSemaphorePermit = context
        .upload_slots
        .acquire_owned()
        .await
        .map_err(|_| anyhow!("upload semaphore closed"))?;
    let attempt = context
        .db
        .begin_block_attempt(BlockAttempt {
            upload_id: &spec.upload_id,
            part_number: spec.part_number,
            ordinal: spec.ordinal,
            backend: context.telegram.active_backend(),
            chat_id: context.config.chat_id,
            size: i64::try_from(spec.size)?,
        })
        .await?;
    let filename = format!("tg2s3-{attempt}.part");
    let document = match context
        .telegram
        .upload_stream(reader, spec.size, &filename)
        .await
    {
        Ok(document) => document,
        Err(error) => {
            record_failure(&context.db, &attempt, false).await;
            return Err(error.context("Telegram upload outcome could not be confirmed"));
        }
    };
    let message_cleanup =
        MessageCleanupGuard::new(&context.telegram, context.config.chat_id, &document);
    if document.file_size != 0 && document.file_size != spec.size as i64 {
        let remote_absent = message_cleanup.cleanup().await;
        record_failure(&context.db, &attempt, remote_absent).await;
        bail!(
            "Telegram stored chunk with size {}, expected {}",
            document.file_size,
            spec.size
        );
    }
    let mut block = uploaded_block(spec.ordinal, spec.offset, spec.size as i64, document);
    let reference = block.to_block_ref(context.config.chat_id);
    block.id = match context.db.confirm_block_attempt(&attempt, &reference).await {
        Ok(id) => id,
        Err(error) => {
            let remote_absent = message_cleanup.cleanup().await;
            record_failure(&context.db, &attempt, remote_absent).await;
            return Err(error);
        }
    };
    context
        .cleanup
        .register(block.to_block_ref(context.config.chat_id));
    message_cleanup.disarm();
    Ok(block)
}

async fn record_failure(db: &Db, attempt: &str, remote_absent: bool) {
    if let Err(error) = db.finish_failed_block_attempt(attempt, remote_absent).await {
        // The original intent is already on disk, so process restart still
        // surfaces it as unknown if this update cannot be written.
        tracing::warn!(attempt, error = %error, "could not record Telegram upload outcome");
    }
}

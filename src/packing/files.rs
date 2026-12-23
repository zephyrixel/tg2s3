use super::{Append, Packs};
use crate::block_store::DownloadStream;
use crate::model::PartRecord;
use anyhow::{Context, Result, ensure};
use futures_util::TryStreamExt;
use std::io::{ErrorKind, SeekFrom};
use std::path::PathBuf;
use tokio::fs::{self, File};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio_util::io::ReaderStream;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub(crate) struct AppendFile {
    pub id: i64,
    pub offset: u64,
    pub file: File,
    pub size: u64,
}

impl Packs {
    pub fn path(&self, token: Uuid) -> PathBuf {
        self.directory.join(format!("{}.pack", token.simple()))
    }

    /// Only run under the exclusive catalog lock before accepting transfers.
    /// An interrupted append can leave an extra suffix, never a shorter file.
    pub(super) async fn check_files(
        &self,
        enabled: bool,
        expected: Vec<(Uuid, u64)>,
    ) -> Result<()> {
        let root = self.directory.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            if enabled && !root.try_exists()? {
                std::fs::create_dir(&root)?;
                std::fs::File::open(root.parent().unwrap())?.sync_all()?;
            }
            for (token, size) in expected {
                let path = root.join(format!("{}.pack", token.simple()));
                let metadata = path.symlink_metadata().with_context(|| format!(
                    "missing local pack {token}, restore the matching pack directory and catalog"
                ))?;
                ensure!(
                    metadata.is_file() && metadata.len() >= size,
                    "short local pack {token}, restore the matching pack directory and catalog"
                );
                if metadata.len() > size {
                    std::fs::OpenOptions::new()
                        .write(true)
                        .open(path)?
                        .set_len(size)?;
                }
            }
            Ok(())
        })
        .await?
    }

    /// Reserve headroom for the catalog and WAL on the same filesystem.
    #[cfg(unix)]
    pub(super) fn available(&self) -> Result<u64> {
        let fs = rustix::fs::statvfs(&self.directory)?;
        let margin = (fs.f_blocks * fs.f_frsize / 100).min(16 * 1024 * 1024);
        Ok((fs.f_bavail * fs.f_frsize).saturating_sub(margin))
    }

    #[cfg(not(unix))]
    pub(super) fn available(&self) -> Result<u64> {
        Ok(u64::MAX)
    }

    async fn open_append(&self, pos: &Append) -> Result<AppendFile> {
        let mut file = File::options()
            .write(true)
            .create_new(pos.offset == 0)
            .open(self.path(pos.token))
            .await?;
        if pos.offset != 0 {
            let end = file.seek(SeekFrom::End(0)).await?;
            ensure!(
                end == pos.offset,
                "local pack length differs from the committed prefix"
            );
        }
        Ok(AppendFile {
            id: pos.id,
            offset: pos.offset,
            file,
            size: pos.size,
        })
    }

    pub(super) async fn append(
        &self,
        plan: &[Append],
        cancel: &CancellationToken,
        write: impl AsyncFnOnce(&mut [AppendFile]) -> Result<PartRecord>,
    ) -> Result<PartRecord> {
        let mut files = Vec::with_capacity(plan.len());
        for pos in plan {
            files.push(self.open_append(pos).await?);
        }
        let result = tokio::select! {
            _ = cancel.cancelled() => Err(anyhow::anyhow!("upload cancelled")),
            part = write(&mut files) => part,
        };
        // Drain outstanding filesystem work before a cancelled write can
        // race truncation. Only a fully validated part needs syncing.
        for output in &mut files {
            output.file.flush().await?;
        }
        let part = result?;
        for output in files {
            output.file.sync_all().await?;
        }
        if plan.iter().any(|pos| pos.offset == 0) {
            File::open(&self.directory).await?.sync_all().await?;
        }
        Ok(part)
    }

    pub async fn truncate(&self, token: Uuid, offset: u64) -> Result<()> {
        let path = self.path(token);
        if offset == 0 {
            match fs::remove_file(path).await {
                Ok(()) => File::open(&self.directory).await?.sync_all().await?,
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        } else {
            let file = File::options().write(true).open(path).await?;
            ensure!(
                file.metadata().await?.len() >= offset,
                "short local pack {token}"
            );
            file.set_len(offset).await?;
        }
        Ok(())
    }

    pub async fn read(&self, token: Uuid, range: std::ops::Range<i64>) -> Result<DownloadStream> {
        let mut file = File::open(self.path(token)).await?;
        let size = (range.end - range.start) as u64;
        file.seek(SeekFrom::Start(range.start as u64)).await?;
        let bytes = ReaderStream::with_capacity(file.take(size), (size.min(128 * 1024)) as usize)
            .map_err(anyhow::Error::from);
        Ok(crate::transfer::exact_range_stream(bytes, 0, size))
    }
}

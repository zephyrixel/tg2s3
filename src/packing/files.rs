use super::{PackInput, Packs};
use crate::block_store::DownloadStream;
use anyhow::{Context, Result, ensure};
use futures_util::TryStreamExt;
use std::io::{ErrorKind, SeekFrom};
use std::path::PathBuf;
use tokio::fs::{self, File};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio_util::io::ReaderStream;
use uuid::Uuid;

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

    pub async fn append(
        &self,
        token: Uuid,
        offset: u64,
        mut source: PackInput,
        size: u64,
    ) -> Result<()> {
        let mut file = File::options()
            .write(true)
            .create_new(offset == 0)
            .open(self.path(token))
            .await?;
        if offset > 0 {
            let end = file.seek(SeekFrom::End(0)).await?;
            ensure!(
                end == offset,
                "local pack length differs from the committed prefix"
            );
        }
        let written = tokio::io::copy_buf(&mut source, &mut file).await?;
        ensure!(written == size, "short pack input");
        file.flush().await?;
        file.sync_all().await?;
        if offset == 0 {
            File::open(&self.directory).await?.sync_all().await?;
        }
        Ok(())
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

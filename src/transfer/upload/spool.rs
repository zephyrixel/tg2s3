use crate::limits::SpoolBudget;
use anyhow::Result;
use std::io;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::fs::{self, File};
use tokio::io::{AsyncRead, AsyncSeekExt, AsyncWriteExt, ReadBuf};

/// Only legacy uploads have named .part files. Active uploads use anonymous
/// files, so a retry cannot remove a live spool or double-count its size.
pub(crate) async fn cleanup_stale_spools(data_dir: &Path) -> Result<(usize, u64)> {
    scan_spools(data_dir, true).await
}

pub(crate) async fn spool_bytes(data_dir: &Path) -> Result<u64> {
    Ok(scan_spools(data_dir, false).await?.1)
}

async fn scan_spools(data_dir: &Path, cleanup: bool) -> Result<(usize, u64)> {
    let directory = data_dir.join("upload-spool");
    let mut entries = match fs::read_dir(&directory).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok((0, 0)),
        Err(error) => return Err(error.into()),
    };
    let mut removed = 0;
    let mut retained = 0;
    while let Some(entry) = entries.next_entry().await? {
        let metadata = entry.metadata().await?;
        if !metadata.is_file() {
            continue;
        }
        if cleanup && entry.path().extension().is_some_and(|ext| ext == "part") {
            match fs::remove_file(entry.path()).await {
                Ok(()) => {
                    removed += 1;
                    continue;
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => {
                    tracing::warn!(path = %entry.path().display(), %error, "could not remove legacy upload spool")
                }
            }
        }
        retained += metadata.len();
    }
    Ok((removed, retained))
}

/// A single anonymous block. Ownership moves into the backend reader so the
/// reservation lasts exactly as long as the file, even on cancellation.
pub(super) struct Spool {
    file: File,
    budget: Arc<SpoolBudget>,
    size: u64,
}

impl Spool {
    pub(super) async fn new(data_dir: &Path, budget: Arc<SpoolBudget>) -> Result<Self> {
        let directory = data_dir.join("upload-spool");
        let file = tokio::task::spawn_blocking(move || {
            tempfile::tempfile_in(&directory).or_else(|error| {
                if error.kind() != io::ErrorKind::NotFound {
                    return Err(error);
                }
                std::fs::create_dir_all(&directory)?;
                tempfile::tempfile_in(directory)
            })
        })
        .await??;
        Ok(Self {
            file: File::from_std(file),
            budget,
            size: 0,
        })
    }

    pub(super) async fn write(&mut self, bytes: &[u8]) -> Result<()> {
        self.budget.reserve(bytes.len() as u64)?;
        self.size += bytes.len() as u64;
        self.file.write_all(bytes).await?;
        Ok(())
    }

    pub(super) fn buffered(self) -> crate::packing::PackInput {
        Box::new(tokio::io::BufReader::with_capacity(256 * 1024, self))
    }

    pub(super) async fn rewind(&mut self) -> Result<u64> {
        self.file.flush().await?;
        self.file.rewind().await?;
        Ok(self.size)
    }
}

impl AsyncRead for Spool {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.file).poll_read(cx, buf)
    }
}

impl Drop for Spool {
    fn drop(&mut self) {
        self.budget.release(self.size);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn dropping_an_incomplete_spool_returns_its_budget() -> Result<()> {
        let dir = tempdir()?;
        let budget = Arc::new(SpoolBudget::new(8, 1));
        let mut spool = Spool::new(dir.path(), budget.clone()).await?;
        spool.write(b"fixture").await?;
        assert!(spool.write(b"x").await.is_err());
        budget.set_retained(0);
        assert_eq!(budget.reserved(), 7);
        drop(spool);
        assert_eq!(budget.reserved(), 0);
        assert!(
            fs::read_dir(dir.path().join("upload-spool"))
                .await?
                .next_entry()
                .await?
                .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    async fn recovery_removes_recent_legacy_spools_only() -> Result<()> {
        let dir = tempdir()?;
        let spool = dir.path().join("upload-spool");
        fs::create_dir(&spool).await?;
        fs::write(spool.join("interrupted.part"), b"abandoned").await?;
        fs::write(spool.join("keep"), b"other").await?;
        assert_eq!(spool_bytes(dir.path()).await?, 14);
        assert_eq!(cleanup_stale_spools(dir.path()).await?, (1, 5));
        assert!(spool.join("keep").exists());
        Ok(())
    }
}

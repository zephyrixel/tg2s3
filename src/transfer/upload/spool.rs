use crate::limits::SpoolBudget;
use anyhow::Result;
use std::io;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::fs::File;
use tokio::io::{AsyncRead, AsyncSeekExt, AsyncWriteExt, ReadBuf};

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
        let budget = Arc::new(SpoolBudget::new(7));
        let mut spool = Spool::new(dir.path(), budget.clone()).await?;
        spool.write(b"fixture").await?;
        assert!(spool.write(b"x").await.is_err());
        assert_eq!(budget.reserved(), 7);
        drop(spool);
        assert_eq!(budget.reserved(), 0);
        assert!(
            tokio::fs::read_dir(dir.path().join("upload-spool"))
                .await?
                .next_entry()
                .await?
                .is_none()
        );
        Ok(())
    }
}

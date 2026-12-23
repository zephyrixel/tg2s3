use super::{Destination, PartRecord, Spool, UploadBody, UploadContext, UploadInput};
use crate::limits::TransferLimits;
use crate::packing::{APPEND_BUFFER, AppendFile};
use anyhow::{Result, ensure};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio_util::sync::CancellationToken;

pub(super) enum PackBody {
    Incoming(UploadInput),
    Buffered(Vec<u8>, PartRecord),
    Spooled(Spool, PartRecord),
}

impl PackBody {
    pub async fn incoming(
        context: &UploadContext,
        dest: &Destination,
        body: UploadInput,
    ) -> Result<Self> {
        if !dest.buffered_put() {
            return Ok(Self::Incoming(body));
        }
        let mut input = UploadBody::new(body, &context.limits);
        let mut bytes = Vec::with_capacity(dest.size as usize);
        input.write_until(dest.size as i64, &mut bytes).await?;
        Ok(Self::Buffered(bytes, finish(input, dest).await?))
    }

    pub async fn store(self, context: &UploadContext, dest: Destination) -> Result<PartRecord> {
        let db = context.db.clone();
        let config = context.config.clone();
        let limits = context.limits.clone();
        let cancel = CancellationToken::new();
        let _on_disconnect = cancel.clone().drop_guard();

        tokio::spawn(async move {
            db.packs
                .store(&db, &dest, &config.packing, &cancel, async |files| {
                    self.write(&dest, &limits, files).await
                })
                .await
        })
        .await?
    }

    async fn write(
        self,
        dest: &Destination,
        limits: &TransferLimits,
        files: &mut [AppendFile],
    ) -> Result<PartRecord> {
        match self {
            Self::Incoming(body) => {
                let mut input = UploadBody::new(body, limits);
                for output in files {
                    let end = input.position + output.size as i64;
                    let mut writer = BufWriter::with_capacity(APPEND_BUFFER, &mut output.file);
                    input.write_until(end, &mut writer).await?;
                    writer.flush().await?;
                }
                finish(input, dest).await
            }
            Self::Buffered(bytes, part) => {
                files[0].file.write_all(&bytes).await?;
                Ok(part)
            }
            Self::Spooled(spool, part) => {
                // Without a decoded length we only know eligibility at EOF.
                let mut source = BufReader::with_capacity(APPEND_BUFFER, spool);
                for output in files {
                    let mut span = (&mut source).take(output.size);
                    let size = tokio::io::copy_buf(&mut span, &mut output.file).await?;
                    ensure!(size == output.size, "short upload spool");
                }
                Ok(part)
            }
        }
    }
}

// Poll EOF for trailing signatures, length and checksum errors.
async fn finish(mut input: UploadBody<'_>, dest: &Destination) -> Result<PartRecord> {
    input.has_data().await?;
    input.finish(&dest.upload, dest.number, Vec::new())
}

use super::{InFlight, PartRecord, UploadBody, UploadContext, UploadReader};
use crate::packing::{APPEND_BUFFER, AppendFile, AppendPermit};
use anyhow::{Result, ensure};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio_util::sync::CancellationToken;

pub(super) async fn store(
    context: &UploadContext,
    permit: AppendPermit,
    mut input: UploadBody,
    source: Option<UploadReader>,
    mut uploads: InFlight,
) -> Result<PartRecord> {
    let context = context.clone();
    let cancel = CancellationToken::new();
    let _on_disconnect = cancel.clone().drop_guard();

    tokio::spawn(async move {
        let db = &context.db;
        let part = db
            .packs
            .store(
                db,
                permit,
                &context.config.packing,
                &cancel,
                async |dest, files| {
                    // A direct prefix and the local tail share one S3 digest and
                    // one catalog commit. Keep the staged prefix alive through both.
                    uploads.during(write(&mut input, source, files)).await?;
                    input.finish(&dest.upload, dest.number, uploads.finish().await?)
                },
            )
            .await?;
        context.staged.adopted();
        Ok(part)
    })
    .await?
}

async fn write(
    input: &mut UploadBody,
    source: Option<UploadReader>,
    files: &mut [AppendFile],
) -> Result<()> {
    if let Some(reader) = source {
        let capacity = input.position.min(APPEND_BUFFER as i64) as usize;
        let mut source = BufReader::with_capacity(capacity, reader);
        for output in files {
            let mut span = (&mut source).take(output.size);
            let size = tokio::io::copy_buf(&mut span, &mut output.file).await?;
            ensure!(size == output.size, "short buffered upload");
        }
    } else {
        for output in files {
            let end = input.position + output.size as i64;
            let mut writer = BufWriter::with_capacity(APPEND_BUFFER, &mut output.file);
            input.write_until(end, &mut writer).await?;
            writer.flush().await?;
        }
        // Buffered inputs have already passed EOF and any signature trailers.
        input.has_data().await?;
    }
    Ok(())
}

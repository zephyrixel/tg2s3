use super::{InFlight, UploadBody, UploadContext, UploadReader, UploadTarget};
use crate::model::TelegramBackend;
use crate::packing::{APPEND_BUFFER, AppendFile, AppendPermit, Packs};
use crate::transfer::segments::prefix_size;
use anyhow::{Result, ensure};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio_util::sync::CancellationToken;

pub(super) async fn store<T: UploadTarget>(
    context: &UploadContext,
    permit: AppendPermit,
    mut input: UploadBody,
    source: Option<UploadReader>,
    mut uploads: InFlight,
    target: T,
) -> Result<T::Output> {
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
                target,
                async |dest, files| {
                    // A direct prefix and the local tail share one S3 digest and
                    // one catalog commit. Keep the staged prefix alive through both.
                    let preview =
                        (dest.backend == TelegramBackend::Grammers).then_some(db.packs.as_ref());
                    uploads
                        .during(write(&mut input, source, files, preview))
                        .await?;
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
    preview: Option<&Packs>,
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
            let mut reported = prefix_size(output.offset);
            while let Some(frame) = input.next_until(end).await? {
                writer.write_all(&frame).await?;
                let written = output.offset + output.size - (end - input.position) as u64;
                if let Some(packs) = preview
                    && prefix_size(written) > reported
                {
                    writer.flush().await?;
                    reported = prefix_size(written);
                    packs.preview(output.id, written).await;
                }
            }
            writer.flush().await?;
        }
        // Buffered inputs have already passed EOF and any signature trailers.
        input.has_data().await?;
    }
    Ok(())
}

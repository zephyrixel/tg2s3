//! Verify bytes and segment numbering across local and published reads.
use super::*;

async fn read_object(engine: &Engine, key: &str) -> Result<Vec<u8>> {
    let read = engine
        .open_read(crate::model::ObjectKey::current("bucket", key), None, |h| {
            Ok(0..h.size)
        })
        .await?;
    Ok(engine
        .range_stream(read)
        .try_collect::<Vec<_>>()
        .await?
        .concat())
}

#[tokio::test]
async fn s3_streamed_uploads_round_trip_with_and_without_a_partial_tail() -> Result<()> {
    let dir = tempdir()?;
    let (engine, tg) = streamed_engine_with(&dir, 1 << 31, 60).await?;
    tg.resume.notify_one();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/bucket/object", listener.local_addr()?);
    let router = crate::s3::router(engine.clone());
    let _server = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    }));
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()?;
    let get = async || {
        http.get(&url)
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await
    };
    let segment = SEGMENT as usize;
    let mut data = Vec::new();
    for n in 0..12 {
        data.extend(std::iter::repeat_n(n, segment));
    }
    data.push(0xff);
    let data = Bytes::from(data);
    for chunked in [false, true] {
        for size in [0, segment / 2, segment, 12 * segment, 12 * segment + 1] {
            let expected = data.slice(..size);
            let body = if chunked {
                reqwest::Body::wrap_stream(write_bytes(expected.clone()))
            } else {
                reqwest::Body::from(expected.clone())
            };
            http.put(&url).body(body).send().await?.error_for_status()?;
            let packed = size > 0 && (!chunked || size < segment);
            if packed {
                assert_eq!(engine.db.packs.bytes().await, size as u64);
                assert!(get().await? == expected);
                engine.flush_packs().await?;
            }
            assert_eq!(engine.db.packs.bytes().await, 0);
            assert!(get().await? == expected);
            if size == 0 {
                continue;
            }
            let (id, count) = *tg.sends.lock().unwrap().last().unwrap();
            assert_eq!(count as usize, size.div_ceil(segment));
            let parts = tg.parts.lock().unwrap();
            assert_eq!(parts.iter().filter(|p| p.0 == id).count(), count as usize);
            let last = parts.last().unwrap();
            assert_eq!((last.0, last.1, last.2), (id, count - 1, count));
            assert_eq!(last.3.len(), (size - 1) % segment + 1);
        }
    }
    assert_eq!(tg.sends.lock().unwrap().len(), 8);
    assert_eq!(engine.db.unknown_upload_attempts().await?, 0);
    Ok(())
}

#[tokio::test]
async fn idle_multipart_pack_preuploads_and_repairs_a_full_final_segment() -> Result<()> {
    use crate::model::{CompletionRequest, RequestedPart};

    let dir = tempdir()?;
    let (engine, tg) = streamed_engine_with(&dir, 1 << 31, 2).await?;
    tg.resume.notify_one();
    tg.failures
        .lock()
        .unwrap()
        .push_back(Rejection::Missing(11));
    let stop = CancellationToken::new();
    let worker = tokio::spawn(engine.clone().run_background_packs(stop.clone()));
    let id = engine
        .create_multipart("bucket", "multi", Default::default())
        .await?;
    let mut parts = Vec::new();
    for (number, size) in [(1, 5 << 20), (2, 1 << 20)] {
        let input = UploadInput::new(
            write_bytes(Bytes::from(vec![number as u8; size])),
            Some(size as i64),
        );
        let part = engine
            .upload_part("bucket", "multi", &id, number, input)
            .await?;
        if number == 1 {
            timeout(Duration::from_secs(3), tg.started.notified()).await?;
            assert!(tg.sends.lock().unwrap().is_empty());
        }
        parts.push(RequestedPart {
            number,
            etag: part.etag,
            checksum: None,
        });
    }
    let request = CompletionRequest {
        parts,
        checksum: None,
        kind: None,
        size: Some(6 << 20),
    };
    engine
        .complete_multipart("bucket", "multi", &id, &request, &Default::default())
        .await?;
    timeout(Duration::from_secs(5), async {
        tg.published.notified().await;
        while engine.db.packs.bytes().await != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    stop.cancel();
    worker.await?;
    let bytes = read_object(&engine, "multi").await?;
    assert_eq!(bytes.len(), 6 << 20);
    assert!(bytes[..5 << 20].iter().all(|b| *b == 1));
    assert!(bytes[5 << 20..].iter().all(|b| *b == 2));
    assert_eq!(engine.db.unknown_upload_attempts().await?, 0);
    let path = engine.config.database.clone();
    drop(engine);
    let snapshot = crate::db::CatalogSnapshot::connect(&path).await?;
    assert!(snapshot.packs(0, 1).await?.is_empty());
    let sends = tg.sends.lock().unwrap();
    assert_eq!(sends.as_slice(), [(sends[0].0, 12); 2]);
    let saved = tg.parts.lock().unwrap();
    assert_eq!(saved.len(), 13);
    assert_eq!(saved[11], saved[12]);
    assert_eq!(
        (saved[12].1, saved[12].2, saved[12].3.len()),
        (11, 12, SEGMENT as usize)
    );
    Ok(())
}

#[tokio::test]
async fn one_upload_slot_handles_an_unaligned_chunk_then_an_aligned_eof() -> Result<()> {
    let dir = tempdir()?;
    let chunk = 2 * SEGMENT + 17;
    let (engine, tg) = streamed_engine_with(&dir, chunk, 60).await?;
    tg.resume.notify_one();
    let slots = engine.upload_slots.clone();
    let _busy = slots
        .acquire_many(engine.config.max_concurrent_uploads as u32 - 1)
        .await?;
    let data = Bytes::from(
        (0..(chunk + 2 * SEGMENT))
            .map(|n| n as u8)
            .collect::<Vec<_>>(),
    );
    let first = data.slice(..SEGMENT as usize);
    let rest = data.slice(SEGMENT as usize..);
    let free = slots.clone();
    let frames = stream::iter([Ok(first), Ok(Bytes::new())]).chain(stream::once(async move {
        // Looking for the next nonempty frame must leave the last slot free.
        let _permit = free.try_acquire()?;
        Ok(rest)
    }));
    let object = timeout(
        Duration::from_secs(3),
        engine.put_object(
            "bucket",
            "boundary",
            UploadInput::new(Box::pin(frames), None),
            Default::default(),
            Default::default(),
        ),
    )
    .await??;
    assert_eq!(object.blocks.len(), 2);
    assert_eq!(object.blocks[0].size, chunk as i64);
    assert_eq!(object.blocks[1].size, 2 * SEGMENT as i64);
    assert_eq!(tg.parts.lock().unwrap().len(), 5);
    assert_eq!(engine.db.packs.bytes().await, 0);
    assert!(read_object(&engine, "boundary").await? == data);
    Ok(())
}

#[tokio::test]
async fn refused_segment_is_diagnosable_and_the_local_pack_can_be_retried() -> Result<()> {
    use crate::db::{CatalogSnapshot, Recovery};

    let dir = tempdir()?;
    let (engine, tg) = streamed_engine(&dir).await?;
    let rpc = grammers_client::tl::types::RpcError {
        error_code: 400,
        error_message: "FILE_PART_INVALID".into(),
    };
    let error = crate::telegram::upload_error(grammers_client::InvocationError::Rpc(rpc.into()));
    *tg.segment_failure.lock().unwrap() = Some((0, error));
    let data = Bytes::from(vec![7; SEGMENT as usize]);
    let object = put(&engine, "retry", data.clone()).await?;
    let id = object.blocks[0].id;
    let error = engine.flush_packs().await.unwrap_err().to_string();
    assert!(
        error.contains(&format!(
            "block_id={id} status=failed reason=request_rejected/400/FILE_PART_INVALID"
        )),
        "{error}"
    );
    assert!(tg.sends.lock().unwrap().is_empty());
    assert_eq!(engine.db.unknown_upload_attempts().await?, 0);
    assert!(read_object(&engine, "retry").await? == data);
    let path = engine.config.database.clone();
    drop(engine);
    {
        let snapshot = CatalogSnapshot::connect(&path).await?;
        let packs = snapshot.packs(0, 1).await?;
        assert_eq!(packs[0].status, "failed");
        assert_eq!(
            packs[0].error.as_deref(),
            Some("request_rejected/400/FILE_PART_INVALID")
        );
    }
    Recovery::RetryPack {
        id,
        accept_duplicate: false,
    }
    .run(&path)
    .await?;
    let (engine, tg) = streamed_engine(&dir).await?;
    tg.resume.notify_one();
    engine.flush_packs().await?;
    assert_eq!(engine.db.packs.bytes().await, 0);
    assert!(read_object(&engine, "retry").await? == data);
    assert_eq!(tg.sends.lock().unwrap().len(), 1);
    Ok(())
}

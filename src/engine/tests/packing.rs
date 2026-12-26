mod round_trip;

use super::*;
use crate::block_store::{
    BlockStore, DeleteResult, DocumentReader, DownloadStream, PartKind, SentMessage, StoredDocument,
};
use crate::packing::SEGMENT;
use crate::telegram::{ChatCheck, PreparedDocument, Rejection};
use futures_util::future::BoxFuture;
use tokio::time::{Duration, timeout};
use tokio_util::sync::CancellationToken;

type SavedPart = (i64, i32, i32, Vec<u8>);

#[derive(Default)]
struct Streamed {
    parts: Mutex<Vec<SavedPart>>,
    documents: Mutex<HashMap<i64, Bytes>>,
    failures: Mutex<std::collections::VecDeque<Rejection>>,
    segment_failure: Mutex<Option<(i32, anyhow::Error)>>,
    sends: Mutex<Vec<(i64, i32)>>,
    started: Notify,
    resume: Notify,
    published: Notify,
}

impl DocumentReader for Streamed {
    fn read<'a>(
        &'a self,
        doc: crate::model::DocumentRef<'a>,
        range: std::ops::Range<i64>,
        _window: crate::limits::ReadWindow,
    ) -> BoxFuture<'a, Result<DownloadStream>> {
        Box::pin(async move {
            let id = doc.document_id.context("missing document ID")?;
            let data = self.documents.lock().unwrap()[&id].clone();
            assert_eq!(data.len() as i64, doc.size);
            let bytes = data.slice(range.start as usize..range.end as usize);
            Ok(Box::pin(stream::iter([Ok(bytes)])) as DownloadStream)
        })
    }
}

impl BlockStore for Streamed {
    fn active_backend(&self) -> TelegramBackend {
        TelegramBackend::Grammers
    }

    fn save_part(
        &self,
        id: i64,
        index: i32,
        kind: PartKind,
        data: Vec<u8>,
    ) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let total = match kind {
                PartKind::Small => 0,
                PartKind::Big(parts) => parts,
                PartKind::Streaming => -1,
            };
            if data.is_empty() || index < 0 || (total > 0 && index >= total) {
                return Err(Rejection::Refused.into());
            }
            assert!(data.len() <= SEGMENT as usize);
            if total == -1 {
                assert_eq!(data.len(), SEGMENT as usize);
            }
            let count = {
                let mut parts = self.parts.lock().unwrap();
                parts.push((id, index, total, data));
                parts.len()
            };
            if let Some((_, error)) = self
                .segment_failure
                .lock()
                .unwrap()
                .take_if(|(n, _)| *n == index)
            {
                return Err(error);
            }
            // A second RPC must start while the first one is still in flight.
            match count {
                1 => self.resume.notified().await,
                2 => self.started.notify_one(),
                _ => {}
            }
            Ok(())
        })
    }

    fn send<'a>(&'a self, doc: PreparedDocument, _: &'a str) -> BoxFuture<'a, Result<SentMessage>> {
        Box::pin(async move {
            let PreparedDocument::Grammers(upload) = doc else {
                panic!()
            };
            let grammers_client::tl::enums::InputFile::Big(file) = upload.raw else {
                panic!()
            };
            let mut sends = self.sends.lock().unwrap();
            sends.push((file.id, file.parts));
            if let Some(error) = self.failures.lock().unwrap().pop_front() {
                return Err(error.into());
            }
            // Reassemble by index, independently of completion order or repairs.
            let parts = self.parts.lock().unwrap();
            let mut data = Vec::new();
            for i in 0..file.parts {
                let (_, _, total, bytes) = parts
                    .iter()
                    .rev()
                    .find(|p| p.0 == file.id && p.1 == i)
                    .context("missing streamed part")?;
                assert_eq!(*total, if i + 1 == file.parts { file.parts } else { -1 });
                data.extend_from_slice(bytes);
            }
            let size = data.len() as i64;
            self.documents.lock().unwrap().insert(file.id, data.into());
            self.published.notify_one();
            Ok(SentMessage {
                message_id: sends.len() as i64,
                message_date: now(),
                document: Ok(StoredDocument {
                    document_id: Some(file.id),
                    file_id: String::new(),
                    file_unique_id: file.id.to_string(),
                    file_size: Some(size),
                }),
            })
        })
    }

    fn delete_messages<'a>(
        &'a self,
        _: TelegramBackend,
        _: i64,
        _: &'a [i64],
    ) -> BoxFuture<'a, DeleteResult> {
        unreachable!()
    }
}

async fn put(engine: &Engine, key: &str, bytes: Bytes) -> Result<ObjectRecord> {
    let size = bytes.len() as i64;
    engine
        .put_object(
            "bucket",
            key,
            UploadInput::new(write_bytes(bytes), Some(size)),
            UploadMetadata::default(),
            ObjectCondition::default(),
        )
        .await
}

async fn streamed_engine(dir: &tempfile::TempDir) -> Result<(Engine, Arc<Streamed>)> {
    streamed_engine_with(dir, 3 * SEGMENT, 10).await
}

async fn streamed_engine_with(
    dir: &tempfile::TempDir,
    document_size: u64,
    idle: u64,
) -> Result<(Engine, Arc<Streamed>)> {
    let config = Config::parse(
        &format!(
            "transfer.upload_spool_limit=0
            s3.allow_anonymous=true
            [telegram]
            chat_id=-100
            backend='mtproto'
            document_size={document_size}
            [packing]
            enabled=true
            idle_secs={idle}
            max_age_secs=300
            max_pending_bytes=8589934592"
        ),
        dir.path(),
    )?;
    let db = Db::connect(&config).await?;
    db.bind_stores(&[("", 7, -100)]).await?;
    db.create_bucket("bucket").await?;
    let client = Arc::new(Streamed::default());
    let mut stores = Stores::default();
    let check = ChatCheck {
        bot_id: 7,
        title: String::new(),
        kind: "channel".into(),
        can_post: true,
        can_delete: true,
    };
    stores.insert(0, &check, &config.telegram, client.clone(), HashMap::new());
    Ok((Engine::new(config, db, stores), client))
}

#[tokio::test]
async fn known_documents_use_one_slot_and_preserve_the_telegram_file_format() -> Result<()> {
    use crate::transfer::segments::{Sender, StreamUpload};
    use grammers_client::tl::enums::InputFile;
    use md5::{Digest, Md5};

    let dir = tempdir()?;
    let (engine, client) = streamed_engine(&dir).await?;
    let slots = tokio::sync::Semaphore::new(1);
    let sender = Sender {
        db: &engine.db,
        store: engine.stores.for_bucket("bucket")?,
        slots: &slots,
        window: 4,
    };
    client.resume.notify_one();
    let small = [vec![1; SEGMENT as usize], vec![2; 7]].concat();
    let hash = format!("{:x}", Md5::digest(&small));
    let size = small.len() as u64;
    let upload = StreamUpload::known(
        &sender,
        Box::pin(std::io::Cursor::new(small)),
        size,
        "small",
    );
    let PreparedDocument::Grammers(doc) = timeout(Duration::from_secs(2), upload).await?? else {
        panic!()
    };
    assert!(matches!(doc.raw, InputFile::File(f) if f.parts == 2 && f.md5_checksum == hash));
    let big = StreamUpload::known(
        &sender,
        Box::pin(tokio::io::repeat(3)),
        20 * SEGMENT + 1,
        "big",
    )
    .await?;
    let PreparedDocument::Grammers(doc) = big else {
        panic!()
    };
    assert!(matches!(doc.raw, InputFile::Big(f) if f.parts == 21));
    let parts = client.parts.lock().unwrap();
    assert!(parts[..2].iter().all(|p| p.2 == 0));
    assert!(parts[2..].iter().all(|p| p.2 == 21));
    assert_eq!(parts.last().unwrap().3, [3]);
    Ok(())
}

#[tokio::test]
async fn unknown_length_streams_before_eof_and_packs_a_short_last_document() -> Result<()> {
    let dir = tempdir()?;
    let (engine, client) = streamed_engine(&dir).await?;
    let size = SEGMENT as usize;
    let gate = client.clone();
    let frames = stream::iter([
        Ok(Bytes::from(vec![1; size - 2])),
        Ok(Bytes::from(vec![2; size + 2])),
        // The next byte proves that segment 1 is not the end of the stream.
        Ok(Bytes::from_static(&[3])),
    ])
    .chain(stream::once(async move {
        // No further input until two full segments reached Telegram.
        gate.started.notified().await;
        gate.resume.notify_one();
        Ok(Bytes::from(vec![3; size + 6]))
    }));
    let object = timeout(
        Duration::from_secs(3),
        engine.put_object(
            "bucket",
            "chunked",
            UploadInput::new(Box::pin(frames), None),
            UploadMetadata::default(),
            ObjectCondition::default(),
        ),
    )
    .await??;
    assert_eq!(object.size, 3 * SEGMENT as i64 + 7);
    assert_eq!(object.blocks.len(), 2);
    assert_eq!(object.blocks[0].remote()?.message_id, 1);
    assert_eq!(engine.db.packs.bytes().await, 7);
    let mut parts = client.parts.lock().unwrap();
    parts.sort_by_key(|part| part.1);
    assert_eq!(parts.len(), 3);
    assert_eq!(parts[0].3[size - 3..], [1, 2, 2]);
    assert_eq!(parts[2], (parts[0].0, 2, 3, vec![3; size]));
    Ok(())
}

#[tokio::test]
async fn segment_flood_interrupts_a_stalled_unknown_length_body() -> Result<()> {
    let dir = tempdir()?;
    let (engine, client) = streamed_engine(&dir).await?;
    // Part zero stays blocked. Part one must surface the flood immediately.
    *client.segment_failure.lock().unwrap() = Some((1, Rejection::RateLimited(1).into()));
    let frames =
        stream::iter([Ok(Bytes::from(vec![1; 2 * SEGMENT as usize + 1]))]).chain(stream::pending());
    let result = timeout(
        Duration::from_secs(3),
        engine.put_object(
            "bucket",
            "stalled",
            UploadInput::new(Box::pin(frames), None),
            UploadMetadata::default(),
            ObjectCondition::default(),
        ),
    )
    .await?;
    let error = result.err().context("upload should have failed")?;
    assert!(matches!(
        error.downcast_ref::<RequestError>(),
        Some(RequestError::SlowDown(Some(2)))
    ));
    assert!(engine.db.bot_retry_after(7).is_some());
    assert_eq!(engine.db.unknown_upload_attempts().await?, 0);
    Ok(())
}

#[tokio::test]
async fn rollback_discards_preuploads_before_reusing_the_same_pack() -> Result<()> {
    let dir = tempdir()?;
    let (engine, client) = streamed_engine(&dir).await?;
    let stop = CancellationToken::new();
    let worker = tokio::spawn(engine.clone().run_background_packs(stop.clone()));
    let first = put(&engine, "prefix", Bytes::from_static(b"a")).await?;
    let size = SEGMENT as usize;
    let gate = client.clone();
    let short = stream::once(async move { Ok(Bytes::from(vec![1; 2 * size])) }).chain(
        stream::once(async move {
            gate.started.notified().await;
            Err(anyhow!("client disconnected"))
        }),
    );
    let result = timeout(
        Duration::from_secs(3),
        engine.put_object(
            "bucket",
            "aborted",
            UploadInput::new(Box::pin(short), Some(2 * SEGMENT as i64 + 1)),
            UploadMetadata::default(),
            ObjectCondition::default(),
        ),
    )
    .await?;
    assert!(result.is_err());
    assert_eq!(engine.db.packs.bytes().await, 1);
    let replacement = put(&engine, "replacement", Bytes::from(vec![2; 3 * size - 1])).await?;
    assert_eq!(first.blocks[0].id, replacement.blocks[0].id);
    timeout(Duration::from_secs(3), client.published.notified()).await?;
    stop.cancel();
    worker.await?;
    let sends = client.sends.lock().unwrap();
    let parts = client.parts.lock().unwrap();
    assert_eq!(sends.len(), 1);
    assert_ne!(sends[0].0, parts[0].0);
    assert_eq!(parts.len(), 5);
    assert!(
        parts[2..]
            .iter()
            .all(|p| p.0 == sends[0].0 && !p.3.contains(&1))
    );
    Ok(())
}

#[tokio::test]
async fn streamed_pack_repairs_gaps_resumes_after_flood_and_rebuilds_on_repeat() -> Result<()> {
    let dir = tempdir()?;
    let (engine, client) = streamed_engine(&dir).await?;
    *client.segment_failure.lock().unwrap() = Some((2, Rejection::RateLimited(1).into()));
    client.failures.lock().unwrap().extend([
        Rejection::Missing(1),
        Rejection::RateLimited(1),
        Rejection::Missing(1),
    ]);
    let stop = CancellationToken::new();
    let worker = tokio::spawn(engine.clone().run_background_packs(stop.clone()));
    let size = SEGMENT as usize;
    let a = put(&engine, "a", Bytes::from(vec![1; 2 * size + 3])).await?;
    timeout(Duration::from_secs(3), client.started.notified()).await?;
    let b = timeout(
        Duration::from_secs(3),
        put(&engine, "b", Bytes::from(vec![2; size - 3])),
    )
    .await??;
    assert_eq!(a.blocks[0].id, b.blocks[0].id);
    assert_eq!(engine.db.unknown_upload_attempts().await?, 0);
    let read = engine
        .open_read(
            crate::model::ObjectKey::current("bucket", "b"),
            None,
            |_| Ok(0..3),
        )
        .await?;
    client.resume.notify_one();
    timeout(Duration::from_secs(10), client.published.notified()).await?;
    stop.cancel();
    worker.await?;
    let after = engine.get_object("bucket", "b").await?;
    assert_eq!(after.blocks[0].id, b.blocks[0].id);
    assert_eq!(after.blocks[0].remote()?.message_id, 4);
    assert_eq!(engine.db.unknown_upload_attempts().await?, 0);
    assert_eq!(
        engine.db.pack_stats().await?.retired_bytes,
        3 * SEGMENT as i64
    );
    let bytes = engine.range_stream(read).try_collect::<Vec<_>>().await?;
    assert_eq!(&bytes.concat(), &[2; 3]);
    put(&engine, "tiny", Bytes::from_static(b"abc")).await?;
    engine.flush_packs().await?;
    assert_eq!(engine.db.packs.bytes().await, 0);

    let sends = client.sends.lock().unwrap();
    let mut parts = client.parts.lock().unwrap();
    assert_eq!((sends.len(), parts.len()), (5, 9));
    let refused = parts.remove(2);
    assert_eq!(refused.1, 2);
    assert_eq!(refused, parts[2]);
    assert_eq!(sends[..3], [sends[0]; 3]);
    assert_ne!(sends[0].0, sends[3].0);
    assert_eq!(parts.remove(3), (sends[0].0, 1, -1, vec![1; size]));
    for ((id, total), segments) in [sends[0], sends[3]]
        .into_iter()
        .zip(parts.as_chunks_mut::<3>().0)
    {
        assert_eq!(total, 3);
        segments.sort_by_key(|part| part.1);
        assert_eq!(segments[0], (id, 0, -1, vec![1; size]));
        assert_eq!(segments[1], (id, 1, -1, vec![1; size]));
        assert_eq!(
            segments[2],
            (id, 2, 3, [vec![1; 3], vec![2; size - 3]].concat())
        );
    }
    assert_eq!(parts[6], (sends[4].0, 0, 1, b"abc".to_vec()));
    Ok(())
}

async fn bot_config(dir: &tempfile::TempDir, setting: &str) -> Result<(Config, MockState)> {
    let (address, tg) = mock_server().await?;
    let config = Config::parse(
        &format!(
            r#"
            telegram.chat_id = -100
            telegram.bot_token = "fixture"
            telegram.bot_api.endpoint = "http://{address}"
            routes.bucket.packing = true
            {setting}
        "#
        ),
        dir.path(),
    )?;
    Ok((config, tg))
}

#[tokio::test]
async fn changing_routes_keeps_pending_packs_on_the_original_store() -> Result<()> {
    let dir = tempdir()?;
    let (archive, new) = mock_server().await?;
    let (mut config, old) = bot_config(
        &dir,
        &format!(
            "stores.archive.chat_id = -200\nstores.archive.bot_api.endpoint = 'http://{archive}'"
        ),
    )
    .await?;
    let engine = crate::bootstrap::prepare(config.clone()).await?;
    engine.create_bucket("bucket").await?;
    put(&engine, "before", Bytes::from_static(b"first")).await?;
    assert!(old.files.lock().unwrap().is_empty());
    engine.db.pool().close().await;
    drop(engine);

    config.routes.get_mut("bucket").unwrap().store = Some("archive".into());
    let engine = crate::bootstrap::prepare(config).await?;
    put(&engine, "after", Bytes::from_static(b"second")).await?;
    engine.flush_packs().await?;
    for (tg, bytes) in [(old, b"first".as_slice()), (new, b"second".as_slice())] {
        let files = tg.files.lock().unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files.values().next().unwrap(), bytes);
    }
    Ok(())
}

#[tokio::test]
async fn multipart_splits_only_its_own_tail_and_releases_it_on_completion() -> Result<()> {
    multipart_packing(None).await
}

postgres_test!(postgres_multipart_packing, multipart_packing);

async fn multipart_packing(postgres: Option<url::Url>) -> Result<()> {
    use crate::model::{CompletionRequest, RequestedPart};

    let dir = tempdir()?;
    let (mut config, _) = bot_config(&dir, "telegram.document_size = 8").await?;
    if let Some(url) = postgres {
        config.database = crate::config::Database::Postgres(url);
    }
    let engine = crate::bootstrap::prepare(config).await?;
    engine.create_bucket("bucket").await?;
    let start = async |key: &str| {
        engine
            .create_multipart("bucket", key, UploadMetadata::default())
            .await
    };
    let part = async |key: &str, id: &str, n| {
        let body = UploadInput::new(write_bytes(Bytes::from_static(b"abc")), Some(3));
        engine.upload_part("bucket", key, id, n, body).await
    };
    let a = start("a").await?;
    let b = start("b").await?;
    let body = UploadInput::new(write_bytes(Bytes::from_static(b"01234567abc")), Some(11));
    let first = engine.upload_part("bucket", "a", &a, 1, body).await?;
    let other = part("b", &b, 1).await?;
    let id = first.blocks[1].id;
    assert_eq!(first.blocks[1].offset, 8);
    assert_ne!(other.blocks[0].id, id);
    let request = CompletionRequest {
        parts: vec![RequestedPart {
            number: 1,
            etag: first.etag,
            checksum: None,
        }],
        checksum: None,
        kind: None,
        size: Some(11),
    };
    engine
        .complete_multipart("bucket", "a", &a, &request, &ObjectCondition::default())
        .await?;
    let read = engine
        .open_read(
            crate::model::ObjectKey::current("bucket", "a"),
            None,
            |_| Ok(6..11),
        )
        .await?;
    let data = engine.range_stream(read).try_collect::<Vec<_>>().await?;
    assert_eq!(data.concat(), b"67abc");
    let c = start("c").await?;
    let next = part("c", &c, 1).await?;
    assert_eq!((next.blocks[0].id, next.blocks[0].document_offset), (id, 3));
    assert_eq!(part("b", &b, 2).await?.blocks[0].id, other.blocks[0].id);
    engine.abort_multipart("bucket", "c", &c).await?;
    let tail = put(&engine, "d", Bytes::from_static(b"de")).await?;
    assert_eq!((tail.blocks[0].id, tail.blocks[0].document_offset), (id, 6));

    // Fill the last two bytes of B's document. A short third part must
    // release both reservations and leave its first two parts intact.
    let short = UploadInput::new(write_bytes(Bytes::from_static(b"ab")), Some(3));
    let err = engine
        .upload_part("bucket", "b", &b, 3, short)
        .await
        .unwrap_err();
    assert_eq!(err.downcast_ref(), Some(&RequestError::IncompleteBody));
    assert_eq!(engine.db.packs.bytes().await, 14);
    let split = part("b", &b, 3).await?;
    let [left, right] = split.blocks.as_slice() else {
        panic!("expected a split part")
    };
    assert_eq!(
        (left.id, left.document_offset, left.size),
        (other.blocks[0].id, 6, 2)
    );
    assert_ne!(left.id, right.id);
    assert_eq!((right.offset, right.document_offset, right.size), (2, 0, 1));
    Ok(())
}

#[tokio::test]
async fn space_pressure_seals_a_partial_pack_and_resumes_after_cleanup() -> Result<()> {
    let dir = tempdir()?;
    let (config, tg) = bot_config(&dir, "packing.max_pending_bytes = 10").await?;
    let engine = crate::bootstrap::prepare(config).await?;
    engine.create_bucket("bucket").await?;
    put(&engine, "a", Bytes::from_static(b"pending")).await?;
    let read = engine
        .open_read(
            crate::model::ObjectKey::current("bucket", "a"),
            None,
            |_| Ok(0..1),
        )
        .await?;
    let stop = CancellationToken::new();
    let worker = tokio::spawn(engine.clone().run_background_packs(stop.clone()));

    let next = put(&engine, "b", Bytes::from_static(b"next"));
    tokio::pin!(next);
    tokio::select! {
        result = &mut next => panic!("write finished while its space was pinned: {result:?}"),
        started = timeout(Duration::from_secs(2), tg.upload_started.notified()) => started?,
    }
    assert_eq!(engine.db.packs.bytes().await, 7);
    drop(read);
    timeout(Duration::from_secs(2), next).await??;
    assert_eq!(engine.db.packs.bytes().await, 4);
    stop.cancel();
    worker.await?;
    Ok(())
}

#[tokio::test]
async fn flush_reports_catalog_failure_before_sending_and_preserves_local_bytes() -> Result<()> {
    let dir = tempdir()?;
    let (engine, tg) = streamed_engine(&dir).await?;
    tg.resume.notify_one();
    let object = put(&engine, "held", Bytes::from_static(b"durable")).await?;
    let id = object.blocks[0].id;
    sqlx::query(
        "CREATE TRIGGER fail_attempt BEFORE UPDATE OF status ON local_packs
        WHEN NEW.status='unknown' BEGIN SELECT RAISE(ABORT, 'cannot record attempt'); END",
    )
    .execute(engine.db.pool())
    .await?;
    let error = timeout(Duration::from_secs(2), engine.flush_packs())
        .await?
        .unwrap_err();
    let detail = format!("{error:#}");
    assert!(
        detail.contains(&format!("block_id={id}")) && detail.contains("cannot record attempt"),
        "{detail}"
    );
    assert!(tg.sends.lock().unwrap().is_empty());
    assert_eq!(engine.db.unknown_upload_attempts().await?, 0);
    assert_eq!(engine.db.packs.bytes().await, 7);
    sqlx::query("DROP TRIGGER fail_attempt")
        .execute(engine.db.pool())
        .await?;
    engine.flush_packs().await?;
    assert_eq!(tg.sends.lock().unwrap().len(), 1);
    assert_eq!(engine.db.packs.bytes().await, 0);
    Ok(())
}

#[tokio::test]
async fn interrupted_send_keeps_the_committed_prefix_until_explicit_retry() -> Result<()> {
    pack_recovery(None).await
}

postgres_test!(postgres_pack_recovery, pack_recovery);

async fn pack_recovery(postgres: Option<url::Url>) -> Result<()> {
    use crate::db::Recovery;
    use crate::model::BlockLocation;
    use std::io::Write;

    let dir = tempdir()?;
    let (mut config, tg) = bot_config(
        &dir,
        "packing.max_pending_bytes = 6\ntransfer.max_wait_secs = 0",
    )
    .await?;
    if let Some(url) = postgres {
        config.database = crate::config::Database::Postgres(url);
    }
    let engine = crate::bootstrap::prepare(config.clone()).await?;
    engine.create_bucket("bucket").await?;
    let a = put(&engine, "a", Bytes::from_static(b"one")).await?;
    let b = put(&engine, "b", Bytes::from_static(b"two")).await?;
    let id = a.blocks[0].id;
    assert_eq!((b.blocks[0].id, b.blocks[0].document_offset), (id, 3));
    let full = put(&engine, "c", Bytes::from_static(b"x"))
        .await
        .unwrap_err();
    assert_eq!(full.downcast_ref(), Some(&RequestError::SlowDown(None)));

    let BlockLocation::Local(token) = a.blocks[0].location else {
        panic!()
    };
    let path = engine.db.packs.path(token);
    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)?
        .write_all(b"uncommitted")?;
    assert!(engine.db.begin_pack_send(id, "lost").await?);
    drop(engine);

    let engine = crate::bootstrap::prepare(config.clone()).await?;
    assert!(engine.flush_packs().await.is_err());
    assert_eq!(std::fs::read(&path)?, b"onetwo");
    assert!(tg.files.lock().unwrap().is_empty());
    let local = engine
        .open_read(
            crate::model::ObjectKey::current("bucket", "b"),
            None,
            |_| Ok(1..3),
        )
        .await?;
    assert_eq!(
        engine
            .range_stream(local)
            .try_collect::<Vec<_>>()
            .await?
            .concat(),
        b"wo"
    );
    drop(engine);

    let retry = |accept_duplicate| Recovery::RetryPack {
        id,
        accept_duplicate,
    };
    assert!(retry(false).run(&config.database).await.is_err());
    retry(true).run(&config.database).await?;
    let snapshot = crate::db::CatalogSnapshot::connect(&config.database).await?;
    let attempts = snapshot.attempts(0, 10).await?;
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].filename(), "tg2s3-lost.pack");
    drop(snapshot);
    let engine = crate::bootstrap::prepare(config).await?;
    engine.flush_packs().await?;
    assert!(!path.exists());
    assert_eq!(engine.db.unknown_upload_attempts().await?, 1);
    assert_eq!(tg.files.lock().unwrap().len(), 1);
    // The same physical document serves two different logical ranges.
    let a = engine
        .open_read(
            crate::model::ObjectKey::current("bucket", "a"),
            None,
            |_| Ok(0..3),
        )
        .await?;
    let b = engine
        .open_read(
            crate::model::ObjectKey::current("bucket", "b"),
            None,
            |_| Ok(1..3),
        )
        .await?;
    let doc = a.snapshot.blocks[0].document()?;
    assert_eq!(doc.key, b.snapshot.blocks[0].document()?.key);
    assert_eq!(doc.size, 6);
    for (read, expected) in [(a, b"one".as_slice()), (b, b"wo")] {
        let chunks = engine.range_stream(read).try_collect::<Vec<_>>().await?;
        assert_eq!(chunks.concat(), expected);
    }
    Ok(())
}

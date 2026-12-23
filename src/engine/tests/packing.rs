use super::*;
use crate::block_store::{
    BlockStore, DeleteResult, DocumentReader, DownloadStream, SentMessage, StoredDocument,
    UploadReader,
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
    sends: Mutex<Vec<(i64, i32)>>,
    started: Notify,
    resume: Notify,
    published: Notify,
}

impl DocumentReader for Streamed {
    fn read<'a>(
        &'a self,
        _: crate::model::DocumentRef<'a>,
        _: std::ops::Range<i64>,
    ) -> BoxFuture<'a, Result<DownloadStream>> {
        unreachable!()
    }
}

impl BlockStore for Streamed {
    fn active_backend(&self) -> TelegramBackend {
        TelegramBackend::Grammers
    }

    fn save_stream_part(
        &self,
        id: i64,
        index: i32,
        total: i32,
        data: Vec<u8>,
    ) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let first = {
                let mut parts = self.parts.lock().unwrap();
                parts.push((id, index, total, data));
                parts.len() == 1
            };
            if first {
                self.started.notify_one();
                self.resume.notified().await;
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
            if sends.len() == 1 {
                return Err(Rejection::Expired.into());
            }
            self.published.notify_one();
            Ok(SentMessage {
                message_id: sends.len() as i64,
                message_date: now(),
                document: Ok(StoredDocument {
                    document_id: Some(file.id),
                    file_id: String::new(),
                    file_unique_id: file.id.to_string(),
                    file_size: None,
                }),
            })
        })
    }

    fn prepare_stream<'a>(
        &'a self,
        _: UploadReader,
        _: u64,
        _: &'a str,
    ) -> BoxFuture<'a, Result<PreparedDocument>> {
        unreachable!()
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
            ObjectMetadata::default(),
            ObjectCondition::default(),
        )
        .await
}

#[tokio::test]
async fn streamed_pack_appends_during_preupload_and_rebuilds_expired_parts() -> Result<()> {
    let dir = tempdir()?;
    let config = Config::parse(
        "[telegram]\nchat_id=-100\nbackend='grammers'\n[buckets.bucket]\npacking=true\n[packing]\nmax_files=2",
        dir.path(),
    )?;
    let db = Db::open_with_packing(&config.db_path, true).await?;
    db.bind_stores(&[("", 7, -100)], false).await?;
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
    stores.insert(
        "",
        0,
        &check,
        &config.telegram,
        client.clone(),
        HashMap::new(),
    );
    let engine = Engine::new(config, db, stores, 0);
    let stop = CancellationToken::new();
    let worker = tokio::spawn(engine.clone().run_background_packs(stop.clone()));
    let size = SEGMENT as usize;
    let a = put(&engine, "a", Bytes::from(vec![1; size + 3])).await?;
    timeout(Duration::from_secs(3), client.started.notified()).await?;
    let b = timeout(
        Duration::from_secs(3),
        put(&engine, "b", Bytes::from(vec![2; size - 3])),
    )
    .await??;
    assert_eq!(a.blocks[0].id, b.blocks[0].id);
    assert_eq!(engine.db.unknown_upload_attempts().await?, 0);
    let read = engine.open_read("bucket", "b", None, |_| Ok(0..3)).await?;
    client.resume.notify_one();
    timeout(Duration::from_secs(5), client.published.notified()).await?;
    stop.cancel();
    worker.await?;
    let after = engine.get_object("bucket", "b").await?;
    assert_eq!(after.blocks[0].id, b.blocks[0].id);
    assert_eq!(after.blocks[0].remote()?.message_id, 2);
    assert_eq!(engine.db.unknown_upload_attempts().await?, 0);
    assert_eq!(
        engine.db.pack_stats().await?.retired_bytes,
        2 * SEGMENT as i64
    );
    let bytes = engine.range_stream(read).try_collect::<Vec<_>>().await?;
    assert_eq!(&bytes.concat(), &[2; 3]);
    put(&engine, "tiny", Bytes::from_static(b"abc")).await?;
    engine.flush_packs().await?;
    assert_eq!(*engine.db.packs.pending.lock().await, 0);

    let sends = client.sends.lock().unwrap();
    let parts = client.parts.lock().unwrap();
    assert_eq!((sends.len(), parts.len()), (3, 7));
    assert_ne!(sends[0].0, sends[1].0);
    for (&(id, total), segments) in sends.iter().zip(parts.as_chunks::<3>().0) {
        assert_eq!(total, 2);
        assert_eq!(segments[0], (id, 0, -1, vec![1; size]));
        assert_eq!(
            segments[1],
            (id, 1, -1, [vec![1; 3], vec![2; size - 3]].concat())
        );
        assert_eq!(segments[2], (id, 2, 2, vec![]));
    }
    assert_eq!(parts[6], (sends[2].0, 0, 1, b"abc".to_vec()));
    Ok(())
}

#[tokio::test]
async fn interrupted_send_keeps_the_committed_prefix_until_explicit_retry() -> Result<()> {
    use crate::db::Recovery;
    use crate::model::BlockLocation;
    use std::io::Write;

    let (address, tg) = mock_server().await?;
    let dir = tempdir()?;
    let config = Config::parse(
        &format!(
            r#"
        [telegram]
        chat_id = -100
        bot_token = "fixture"
        api_url = "http://{address}"
        [buckets.bucket]
        packing = true
        [packing]
        max_file_size = 3
        target_size = 6
        max_pending_bytes = 6
    "#
        ),
        dir.path(),
    )?;
    let engine = crate::bootstrap::prepare(config.clone()).await?;
    let a = put(&engine, "a", Bytes::from_static(b"one")).await?;
    let b = put(&engine, "b", Bytes::from_static(b"two")).await?;
    let id = a.blocks[0].id;
    assert_eq!((b.blocks[0].id, b.blocks[0].document_offset), (id, 3));
    let full = put(&engine, "c", Bytes::from_static(b"x"))
        .await
        .unwrap_err();
    assert_eq!(full.downcast_ref(), Some(&RequestError::SlowDown));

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
    let local = engine.open_read("bucket", "b", None, |_| Ok(1..3)).await?;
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
    assert!(retry(false).apply(&config.db_path).await.is_err());
    retry(true).apply(&config.db_path).await?;
    let engine = crate::bootstrap::prepare(config).await?;
    engine.flush_packs().await?;
    assert!(!path.exists());
    assert_eq!(engine.db.unknown_upload_attempts().await?, 1);
    assert_eq!(tg.files.lock().unwrap().len(), 1);
    // The same physical document serves two different logical ranges.
    let a = engine.open_read("bucket", "a", None, |_| Ok(0..3)).await?;
    let b = engine.open_read("bucket", "b", None, |_| Ok(1..3)).await?;
    let doc = a.snapshot.blocks[0].document()?;
    assert_eq!(doc.key, b.snapshot.blocks[0].document()?.key);
    assert_eq!(doc.size, 6);
    for (read, expected) in [(a, b"one".as_slice()), (b, b"wo")] {
        let chunks = engine.range_stream(read).try_collect::<Vec<_>>().await?;
        assert_eq!(chunks.concat(), expected);
    }
    Ok(())
}

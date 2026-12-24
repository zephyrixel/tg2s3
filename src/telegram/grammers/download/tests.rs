use super::*;
use crate::limits::DownloadSlots;
use crate::model::{MessageLocator, TelegramBackend};
use futures_util::{TryStreamExt, poll};
use std::{
    collections::VecDeque,
    sync::atomic::{AtomicI64, AtomicUsize},
    time::Duration,
};

const SIZE: i64 = 1024 * 1024 + 7;

#[derive(Default)]
struct Mock {
    document_id: AtomicI64,
    window_dcs: Mutex<Vec<i32>>,
    lookups: AtomicUsize,
    authorizations: Mutex<Vec<i32>>,
    requests: Mutex<Vec<(i32, i64, i32)>>,
    failures: Mutex<VecDeque<&'static str>>,
    started: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl Origin for Mock {
    fn media_window(&self, dc: i32) -> Option<usize> {
        self.window_dcs.lock().unwrap().push(dc);
        None
    }

    async fn locate(&self, _: i32) -> Result<Option<File>, InvocationError> {
        let generation = self.lookups.fetch_add(1, Ordering::Relaxed);
        tokio::task::yield_now().await;
        let id = self.document_id.load(Ordering::Relaxed);
        Ok(Some(File {
            id,
            size: SIZE,
            dc: AtomicI32::new(2),
            location: tl::types::InputDocumentFileLocation {
                id,
                access_hash: 9,
                file_reference: vec![generation as u8],
                thumb_size: String::new(),
            }
            .into(),
        }))
    }

    async fn get(&self, dc: i32, request: &GetFile) -> Result<Bytes, InvocationError> {
        assert!(request.precise && !request.cdn_supported);
        let start = request.offset;
        self.requests
            .lock()
            .unwrap()
            .push((dc, start, request.limit));
        let mut end = SIZE.min(start + i64::from(request.limit));
        let action = self.failures.lock().unwrap().pop_front();
        match action {
            Some("hold") => {
                self.started.notify_one();
                self.release.notified().await;
            }
            Some("short") => end -= 1,
            Some(name) => {
                tokio::task::yield_now().await;
                return Err(InvocationError::Rpc(
                    tl::types::RpcError {
                        error_code: 400,
                        error_message: name.into(),
                    }
                    .into(),
                ));
            }
            None => {}
        }
        Ok(Bytes::from(
            (start..end).map(|i| i as u8).collect::<Vec<_>>(),
        ))
    }

    async fn authorize(&self, dc: i32) -> Result<()> {
        self.authorizations.lock().unwrap().push(dc);
        Ok(())
    }
}

fn reader(errors: &[&'static str]) -> Arc<Downloads<Mock>> {
    let origin = Mock {
        document_id: 7.into(),
        failures: Mutex::new(errors.iter().copied().collect()),
        ..Mock::default()
    };
    Arc::new(Downloads::new(
        origin,
        Arc::new(Reads::new(Duration::from_secs(2), Duration::ZERO)),
    ))
}

async fn open(reader: &Arc<Downloads<Mock>>, range: Range<i64>) -> Result<DownloadStream> {
    let doc = DocumentRef {
        key: MessageLocator {
            storage_id: 1,
            chat_id: -1,
            message_id: 42,
        },
        size: SIZE,
        backend: TelegramBackend::Grammers,
        document_id: Some(7),
        file_id: "",
    };
    let slots = DownloadSlots::new(1);
    reader
        .open(doc, range, slots.window(slots.acquire().await?, false))
        .await
}

#[tokio::test]
async fn shared_ranges_survive_one_disconnect_and_retain_no_data() -> Result<()> {
    let reader = reader(&["hold", "hold"]);
    let (mut a, mut b) = tokio::try_join!(open(&reader, 3..8), open(&reader, 7..10))?;
    assert!(poll!(a.try_next()).is_pending());
    assert!(poll!(b.try_next()).is_pending());
    reader.origin.started.notified().await;
    drop(a);
    reader.origin.release.notify_one();
    assert_eq!(b.try_next().await?.unwrap().as_ref(), &[7, 8, 9]);
    assert_eq!(reader.origin.lookups.load(Ordering::Relaxed), 1);
    assert_eq!(*reader.origin.requests.lock().unwrap(), [(2, 0, 1024)]);
    let mut cancelled = open(&reader, 3..8).await?;
    assert!(poll!(cancelled.try_next()).is_pending());
    reader.origin.started.notified().await;
    drop(cancelled);
    assert_eq!(
        open(&reader, 3..8).await?.try_next().await?.unwrap().len(),
        5
    );
    assert_eq!(reader.origin.requests.lock().unwrap().len(), 3);
    Ok(())
}

#[tokio::test]
async fn clips_at_eof_and_reuses_the_migrated_dc() -> Result<()> {
    let reader = reader(&["FILE_MIGRATE_3", "AUTH_KEY_UNREGISTERED"]);
    let chunks = open(&reader, SIZE - 9..SIZE)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(chunks.concat(), [254, 255, 0, 1, 2, 3, 4, 5, 6]);
    assert_eq!(*reader.origin.authorizations.lock().unwrap(), [3]);
    assert_eq!(
        reader
            .origin
            .requests
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.0)
            .collect::<Vec<_>>(),
        [2, 3, 3, 3]
    );
    // A later loss of authorization needs one new import for both readers.
    reader
        .origin
        .failures
        .lock()
        .unwrap()
        .extend(["AUTH_KEY_UNREGISTERED"; 2]);
    let mut a = open(&reader, 0..1).await?;
    let mut b = open(&reader, 1024..1025).await?;
    tokio::try_join!(a.try_next(), b.try_next())?;
    assert_eq!(*reader.origin.authorizations.lock().unwrap(), [3, 3]);
    Ok(())
}

#[tokio::test]
async fn mismatched_and_repeatedly_rejected_references_are_not_reused() -> Result<()> {
    let reader = reader(&["FILE_REFERENCE_EXPIRED", "FILE_REFERENCE_INVALID"]);
    reader.origin.document_id.store(8, Ordering::Relaxed);
    assert!(open(&reader, 0..1).await.is_err());
    reader.origin.document_id.store(7, Ordering::Relaxed);
    let mut stream = open(&reader, 0..1).await?;
    assert!(stream.try_next().await.is_err());
    assert_eq!(reader.origin.requests.lock().unwrap().len(), 2);
    let mut retry = open(&reader, 0..1).await?;
    assert_eq!(retry.try_next().await?.unwrap().as_ref(), &[0]);
    assert_eq!(reader.origin.lookups.load(Ordering::Relaxed), 4);
    Ok(())
}

#[tokio::test]
async fn parallel_misses_refresh_once_and_short_replies_fail() -> Result<()> {
    let reader = reader(&["FILE_REFERENCE_EXPIRED", "FILE_REFERENCE_INVALID"]);
    let mut a = open(&reader, 1..3).await?;
    let mut b = open(&reader, 1024..1026).await?;
    let (a, b) = tokio::try_join!(a.try_next(), b.try_next())?;
    assert_eq!(a.unwrap().as_ref(), &[1, 2]);
    assert_eq!(b.unwrap().as_ref(), &[0, 1]);
    assert_eq!(reader.origin.lookups.load(Ordering::Relaxed), 2);
    reader.origin.failures.lock().unwrap().push_back("short");
    assert!(open(&reader, 1..3).await?.try_next().await.is_err());
    Ok(())
}

#[tokio::test]
async fn open_starts_only_the_first_segment_and_tracks_the_refreshed_dc() -> Result<()> {
    let reader = reader(&["hold", "FILE_REFERENCE_EXPIRED", "FILE_MIGRATE_3"]);
    let mut stream = open(&reader, 0..SIZE).await?;
    tokio::time::timeout(Duration::from_secs(1), reader.origin.started.notified()).await?;
    assert_eq!(reader.origin.requests.lock().unwrap().len(), 1);
    reader.origin.release.notify_one();
    assert_eq!(stream.try_next().await?.unwrap().len(), 512 * 1024);
    assert_eq!(stream.try_next().await?.unwrap().len(), 512 * 1024);
    assert_eq!(stream.try_next().await?.unwrap().len(), 7);
    assert_eq!(reader.origin.lookups.load(Ordering::Relaxed), 2);
    assert_eq!(*reader.origin.window_dcs.lock().unwrap(), [2, 3]);
    Ok(())
}

#[tokio::test]
async fn a_refreshed_reference_can_migrate_again_but_a_redirect_loop_stops() -> Result<()> {
    let r = reader(&["FILE_MIGRATE_3", "FILE_REFERENCE_EXPIRED", "FILE_MIGRATE_3"]);
    let mut stream = open(&r, 0..1).await?;
    assert_eq!(stream.try_next().await?.unwrap().as_ref(), &[0]);
    assert_eq!(r.origin.lookups.load(Ordering::Relaxed), 2);
    assert_eq!(
        r.origin
            .requests
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.0)
            .collect::<Vec<_>>(),
        [2, 3, 2, 3]
    );

    let r = reader(&["FILE_MIGRATE_3", "FILE_MIGRATE_2"]);
    assert!(open(&r, 0..1).await?.try_next().await.is_err());
    assert_eq!(r.origin.requests.lock().unwrap().len(), 2);
    Ok(())
}

#[tokio::test]
async fn authorization_is_retried_once_per_dc() -> Result<()> {
    let r = reader(&[
        "AUTH_KEY_UNREGISTERED",
        "FILE_MIGRATE_3",
        "AUTH_KEY_UNREGISTERED",
    ]);
    assert!(open(&r, 0..1).await?.try_next().await?.is_some());
    assert_eq!(*r.origin.authorizations.lock().unwrap(), [2, 3]);

    let r = reader(&["AUTH_KEY_UNREGISTERED", "AUTH_KEY_UNREGISTERED"]);
    assert!(open(&r, 0..1).await?.try_next().await.is_err());
    assert_eq!(*r.origin.authorizations.lock().unwrap(), [2]);
    Ok(())
}

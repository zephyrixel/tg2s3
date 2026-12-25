//! MTProto reads for one authenticated storage chat. File references are
//! replaceable. The document ID and physical byte coordinates are immutable.
use super::{
    flight::{self, Flights},
    invocation_error,
    range::{self, Part},
    reads::Reads,
    transport::Transport,
};
use crate::{block_store::DownloadStream, model::DocumentRef};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use grammers_client::{
    Client, InvocationError,
    media::{Document, Downloadable, Media},
    tl,
};
use grammers_session::types::PeerRef;
use hashlink::LruCache;
use std::collections::HashSet;
use std::ops::Range;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicI32, Ordering},
};
use tokio::time::Instant;

type GetFile = tl::functions::upload::GetFile;

pub(super) struct File {
    id: i64,
    size: i64,
    dc: AtomicI32,
    location: tl::enums::InputFileLocation,
}

impl File {
    fn from_document(doc: &Document) -> Option<Self> {
        Some(Self {
            id: doc.id(),
            size: doc.size()?.try_into().ok()?,
            dc: AtomicI32::new(doc.dc_id()?),
            location: doc.to_raw_input_location()?,
        })
    }
}

pub(super) trait Origin: Send + Sync + 'static {
    fn media_window(&self, dc: i32) -> Option<usize>;
    fn locate(
        &self,
        message: i32,
    ) -> impl Future<Output = Result<Option<File>, InvocationError>> + Send;
    fn get(
        &self,
        dc: i32,
        request: &GetFile,
    ) -> impl Future<Output = Result<Bytes, InvocationError>> + Send;
    fn authorize(&self, dc: i32) -> impl Future<Output = Result<()>> + Send;
}

pub(super) struct Telegram {
    client: Client,
    peer: PeerRef,
    transport: Arc<Transport>,
}

impl Telegram {
    pub fn new(client: Client, peer: PeerRef, transport: Arc<Transport>) -> Self {
        Self {
            client,
            peer,
            transport,
        }
    }
}

impl Origin for Telegram {
    fn media_window(&self, dc: i32) -> Option<usize> {
        self.transport.media.window(dc)
    }

    async fn locate(&self, message: i32) -> Result<Option<File>, InvocationError> {
        let messages = self
            .client
            .get_messages_by_id(self.peer, &[message])
            .await?;
        Ok(
            match messages
                .into_iter()
                .next()
                .flatten()
                .and_then(|m| m.media())
            {
                Some(Media::Document(doc)) => File::from_document(&doc),
                _ => None,
            },
        )
    }

    async fn get(&self, dc: i32, request: &GetFile) -> Result<Bytes, InvocationError> {
        match self.transport.invoke(dc, request.clone()).await? {
            tl::enums::upload::File::File(file) => Ok(Bytes::from(file.bytes)),
            tl::enums::upload::File::CdnRedirect(_) => {
                Err(InvocationError::Dropped("unexpected CDN redirect"))
            }
        }
    }

    async fn authorize(&self, dc: i32) -> Result<()> {
        ensure!(
            dc != self.transport.home,
            "Telegram home session is unauthorized"
        );
        let tl::enums::auth::ExportedAuthorization::Authorization(auth) = self
            .client
            .invoke(&tl::functions::auth::ExportAuthorization { dc_id: dc })
            .await
            .map_err(invocation_error)?;
        self.client
            .invoke_in_dc(
                dc,
                &tl::functions::auth::ImportAuthorization {
                    id: auth.id,
                    bytes: auth.bytes,
                },
            )
            .await
            .map_err(invocation_error)?;
        Ok(())
    }
}

// One lock per message. Active streams retain this handle even after LRU
// eviction, and see a refresh performed by any of their in-flight segments.
struct Location {
    message: i32,
    current: tokio::sync::Mutex<Option<Arc<File>>>,
}

impl Location {
    fn new(message: i32, file: Option<File>) -> Arc<Self> {
        Arc::new(Self {
            message,
            current: tokio::sync::Mutex::new(file.map(Arc::new)),
        })
    }

    // A reference refresh may replace the File and change its DC. Avoid
    // speculating while another segment is resolving the new reference.
    fn cached_dc(&self) -> Option<i32> {
        let current = self.current.try_lock().ok()?;
        Some(current.as_ref()?.dc.load(Ordering::Relaxed))
    }

    async fn invalidate(&self, stale: &Arc<File>) {
        // Another segment may already have replaced this reference.
        self.current
            .lock()
            .await
            .take_if(|file| Arc::ptr_eq(file, stale));
    }
}

pub(super) struct Downloads<R = Telegram> {
    origin: R,
    reads: Arc<Reads>,
    locations: Mutex<LruCache<i32, Arc<Location>>>,
    flights: Arc<Mutex<Flights>>,
}

impl<R: Origin> Downloads<R> {
    pub fn new(origin: R, reads: Arc<Reads>) -> Self {
        Self {
            origin,
            reads,
            locations: Mutex::new(LruCache::new(256)),
            flights: Default::default(),
        }
    }

    pub fn remember(&self, message: i32, doc: &Document) {
        if let Some(file) = File::from_document(doc) {
            self.locations
                .lock()
                .unwrap()
                .insert(message, Location::new(message, Some(file)));
        }
    }

    fn location(&self, message: i32) -> Arc<Location> {
        let mut locations = self.locations.lock().unwrap();
        if let Some(known) = locations.get(&message) {
            return known.clone();
        }
        let entry = Location::new(message, None);
        locations.insert(message, entry.clone());
        entry
    }

    async fn resolve(&self, location: &Location, id: Option<i64>, size: i64) -> Result<Arc<File>> {
        let mut current = location.current.lock().await;
        let file = match current.as_ref() {
            Some(known) => known.clone(),
            None => Arc::new(
                self.reads
                    .call("getMessagesById", || self.origin.locate(location.message))
                    .await?
                    .context("Telegram message or document not found")?,
            ),
        };
        ensure!(
            id.is_none_or(|id| id == file.id) && size == file.size,
            "Telegram returned a different document than the indexed block"
        );
        current.get_or_insert_with(|| file.clone());
        Ok(file)
    }

    pub async fn open(
        self: &Arc<Self>,
        doc: DocumentRef<'_>,
        range: Range<i64>,
        window: crate::limits::ReadWindow,
    ) -> Result<DownloadStream> {
        ensure!(
            range.start >= 0 && !range.is_empty() && range.end <= doc.size,
            "invalid Telegram range"
        );
        let message = i32::try_from(doc.key.message_id).context("invalid Telegram message ID")?;
        let location = self.location(message);
        let file = self.resolve(&location, doc.document_id, doc.size).await?;
        let id = file.id;
        let size = file.size;
        self.reads.configure_read_capacity(window.slots.capacity());
        let prefetch = self.clone();
        let current = location.clone();
        let reader = self.clone();
        Ok(range::ordered(
            range,
            window,
            move || {
                if prefetch.reads.cooling() {
                    return Some(1);
                }
                match current.cached_dc() {
                    Some(dc) => Some(prefetch.reads.read_limit(prefetch.origin.media_window(dc))),
                    None => Some(1),
                }
            },
            move |part, slot| {
                let client = reader.clone();
                let location = location.clone();
                flight::share(reader.flights.clone(), (id, part), async move {
                    let _slot = slot;
                    client.fetch(location, id, size, part).await
                })
            },
        ))
    }

    async fn fetch(
        self: Arc<Self>,
        location: Arc<Location>,
        id: i64,
        size: i64,
        part: Part,
    ) -> Result<Bytes> {
        enum Reply {
            Data(Bytes),
            Refresh,
            Migrate(i32),
            Authorize(Instant),
        }
        let requested = Instant::now();
        let mut refreshed = false;
        // A refreshed reference (possibly replaced by a parallel segment)
        // can advertise the old route again. Authorization belongs to the DC.
        let mut migrated = None;
        let mut authorized = HashSet::new();
        loop {
            let file = self.resolve(&location, Some(id), size).await?;
            let dc = file.dc.load(Ordering::Relaxed);
            let can_migrate = migrated.as_ref().is_none_or(|old| !Arc::ptr_eq(old, &file));
            let request = GetFile {
                precise: true,
                cdn_supported: false,
                location: file.location.clone(),
                offset: part.offset,
                limit: part.limit,
            };
            let reply = self
                .reads
                .call("getFile", || async {
                    let started = Instant::now();
                    match self.origin.get(dc, &request).await {
                        Ok(bytes) => Ok(Reply::Data(bytes)),
                        Err(InvocationError::Rpc(err)) => match (err.name.as_str(), err.value) {
                            ("FILE_REFERENCE_INVALID" | "FILE_REFERENCE_EXPIRED", _) => {
                                location.invalidate(&file).await;
                                if refreshed {
                                    Err(InvocationError::Rpc(err))
                                } else {
                                    Ok(Reply::Refresh)
                                }
                            }
                            ("FILE_MIGRATE", Some(target)) if can_migrate => {
                                Ok(Reply::Migrate(target as i32))
                            }
                            ("AUTH_KEY_UNREGISTERED", _) if !authorized.contains(&dc) => {
                                Ok(Reply::Authorize(started))
                            }
                            _ => Err(InvocationError::Rpc(err)),
                        },
                        Err(error) => Err(error),
                    }
                })
                .await
                .with_context(|| {
                    format!(
                        "getFile dc={dc} offset={} limit={}",
                        part.offset, part.limit
                    )
                })?;
            match reply {
                Reply::Data(data) => {
                    let expected = (file.size - part.offset).min(i64::from(part.limit));
                    ensure!(
                        data.len() as i64 == expected,
                        "Telegram read at {} returned {} bytes, expected {expected}",
                        part.offset,
                        data.len()
                    );
                    tracing::debug!(
                        dc,
                        offset = part.offset,
                        bytes = data.len(),
                        elapsed_ms = requested.elapsed().as_millis() as u64,
                        "Telegram segment downloaded"
                    );
                    return Ok(data);
                }
                Reply::Migrate(target) => {
                    file.dc.store(target, Ordering::Relaxed);
                    migrated = Some(file);
                }
                Reply::Authorize(started) => {
                    self.reads
                        .authorize(dc, started, self.origin.authorize(dc))
                        .await?;
                    authorized.insert(dc);
                }
                Reply::Refresh => refreshed = true,
            }
        }
    }
}

#[cfg(test)]
mod tests;

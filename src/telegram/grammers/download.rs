//! MTProto reads for one authenticated storage chat. File references are
//! replaceable. The document ID and physical byte coordinates are immutable.
use super::{
    flight::{self, Flights},
    invocation_error,
    range::{self, Part},
    reads::Reads,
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
use tokio::sync::Semaphore;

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
    home: i32,
    authorized: tokio::sync::Mutex<HashSet<i32>>,
}

impl Telegram {
    pub fn new(client: Client, peer: PeerRef, home: i32) -> Self {
        Self {
            client,
            peer,
            home,
            authorized: Default::default(),
        }
    }
}

impl Origin for Telegram {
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
        match self.client.invoke_in_dc(dc, request).await? {
            tl::enums::upload::File::File(file) => Ok(Bytes::from(file.bytes)),
            tl::enums::upload::File::CdnRedirect(_) => {
                Err(InvocationError::Dropped("unexpected CDN redirect"))
            }
        }
    }

    async fn authorize(&self, dc: i32) -> Result<()> {
        ensure!(dc != self.home, "Telegram home session is unauthorized");
        // Export/import is only needed on first use of a secondary DC.
        let mut authorized = self.authorized.lock().await;
        if !authorized.contains(&dc) {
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
            authorized.insert(dc);
        }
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

    async fn resolve(&self, location: &Location, stale: Option<&Arc<File>>) -> Result<Arc<File>> {
        let mut current = location.current.lock().await;
        if let Some(known) = &*current
            && stale.is_none_or(|old| !Arc::ptr_eq(known, old))
        {
            return Ok(known.clone());
        }
        let file = self
            .reads
            .call(|| self.origin.locate(location.message))
            .await?
            .context("Telegram message or document not found")?;
        if let Some(old) = stale {
            ensure!(
                old.id == file.id && old.size == file.size,
                "Telegram document changed during refresh"
            );
        }
        let file = Arc::new(file);
        *current = Some(file.clone());
        Ok(file)
    }

    pub async fn open(
        self: &Arc<Self>,
        doc: DocumentRef<'_>,
        range: Range<i64>,
        slots: Arc<Semaphore>,
    ) -> Result<DownloadStream> {
        ensure!(
            range.start >= 0 && !range.is_empty() && range.end <= doc.size,
            "invalid Telegram range"
        );
        let message = i32::try_from(doc.key.message_id).context("invalid Telegram message ID")?;
        let location = self.location(message);
        let file = self.resolve(&location, None).await?;
        let id = file.id;
        ensure!(
            doc.document_id.is_none_or(|id| id == file.id) && doc.size == file.size,
            "Telegram returned a different document than the indexed block"
        );
        let reads = self.reads.clone();
        let reader = self.clone();
        Ok(range::ordered(
            range,
            slots,
            move || reads.cooling(),
            move |part| {
                let reader = reader.clone();
                let location = location.clone();
                async move {
                    let flights = reader.flights.clone();
                    flight::share(&flights, (id, part), reader.fetch(location, part)).await
                }
            },
        ))
    }

    async fn fetch(self: Arc<Self>, location: Arc<Location>, part: Part) -> Result<Bytes> {
        let mut file = self.resolve(&location, None).await?;
        enum Reply {
            Data(Bytes),
            Refresh,
            Migrate(i32),
            Authorize,
        }
        let mut refreshed = false;
        let mut migrated = false;
        let mut authorized = false;
        loop {
            let dc = file.dc.load(Ordering::Relaxed);
            let request = GetFile {
                precise: true,
                cdn_supported: false,
                location: file.location.clone(),
                offset: part.offset,
                limit: part.limit,
            };
            let reply = self
                .reads
                .call(|| async {
                    match self.origin.get(dc, &request).await {
                        Ok(bytes) => Ok(Reply::Data(bytes)),
                        Err(InvocationError::Rpc(err)) => match (err.name.as_str(), err.value) {
                            ("FILE_REFERENCE_INVALID" | "FILE_REFERENCE_EXPIRED", _)
                                if !refreshed =>
                            {
                                Ok(Reply::Refresh)
                            }
                            ("FILE_MIGRATE", Some(target)) if !migrated => {
                                Ok(Reply::Migrate(target as i32))
                            }
                            ("AUTH_KEY_UNREGISTERED", _) if !authorized => Ok(Reply::Authorize),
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
                    return Ok(data);
                }
                Reply::Migrate(target) => {
                    file.dc.store(target, Ordering::Relaxed);
                    migrated = true;
                }
                Reply::Authorize => {
                    self.reads.authorize(self.origin.authorize(dc)).await?;
                    authorized = true;
                }
                Reply::Refresh => {
                    file = self.resolve(&location, Some(&file)).await?;
                    refreshed = true;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;

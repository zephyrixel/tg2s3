//! Only file RPCs may share a DC's authorization across parallel media sessions.
//! The ordinary SenderPool owns the persistent session and all control traffic.
mod connections;

use super::{Rejection, SqlxSession};
use connections::Dc;
use grammers_client::{
    Client, InvocationError,
    sender::ConnectionParams,
    tl::{self, functions::upload},
};
use grammers_mtproto::{mtp::DeserializeError, transport};
use grammers_session::Session;
use std::{collections::HashMap, net::SocketAddr, sync::Arc, time::Duration};
use tokio::time::timeout;

const CONNECT: Duration = Duration::from_secs(5);
const BACKOFF: Duration = Duration::from_secs(30);

pub(super) trait FileRpc: tl::RemoteCall {}
impl FileRpc for upload::GetFile {}
impl FileRpc for upload::SaveFilePart {}
impl FileRpc for upload::SaveBigFilePart {}

pub(super) struct MediaPool {
    main: Client,
    session: Arc<SqlxSession>,
    api_id: i32,
    params: ConnectionParams,
    limit: usize,
    connect_timeout: Duration,
    routes: tokio::sync::Mutex<Routes>,
}

#[derive(Default)]
struct Routes {
    expires: i64,
    addresses: HashMap<i32, SocketAddr>,
    active: HashMap<i32, Arc<Dc>>,
}

// A transport status read by Sender::step arrives wrapped in DeserializeError.
// It says nothing about the outcome of a final message send.
pub(super) fn transport_limit(error: &InvocationError) -> Option<Rejection> {
    use transport::Error::BadStatus;
    match error {
        InvocationError::Transport(BadStatus { status: 429 })
        | InvocationError::Deserialize(DeserializeError::Transport(BadStatus { status: 429 })) => {
            Some(Rejection::RateLimited(BACKOFF.as_secs()))
        }
        _ => None,
    }
}

fn media_address(option: &tl::types::DcOption) -> Option<SocketAddr> {
    if !option.media_only || option.cdn || option.tcpo_only || option.secret.is_some() {
        return None;
    }
    Some(SocketAddr::new(
        option.ip_address.parse().ok()?,
        option.port.try_into().ok()?,
    ))
}

impl MediaPool {
    pub fn new(
        main: Client,
        session: Arc<SqlxSession>,
        api_id: i32,
        limit: usize,
        timeout: Duration,
    ) -> Self {
        Self {
            main,
            session,
            api_id,
            limit,
            // Leave time for ordinary I/O if discovery and dialing both stall.
            connect_timeout: CONNECT.min(timeout / 3),
            params: ConnectionParams::default(),
            routes: Default::default(),
        }
    }

    // grammers keeps only ordinary DC addresses. Discover file endpoints once
    // per config lifetime without ever writing them into the shared session.
    async fn route(&self, id: i32) -> Result<Option<Arc<Dc>>, InvocationError> {
        let mut routes = self.routes.lock().await;
        let now = crate::engine::now();
        if routes.expires <= now {
            let config = timeout(
                self.connect_timeout,
                self.main.invoke(&tl::functions::help::GetConfig {}),
            )
            .await;
            match config {
                Ok(Ok(tl::enums::Config::Config(config))) => {
                    routes.expires = i64::from(config.expires);
                    routes.addresses.clear();
                    for tl::enums::DcOption::Option(option) in config.dc_options {
                        if let Some(addr) = media_address(&option) {
                            let current = routes.addresses.entry(option.id).or_insert(addr);
                            if current.is_ipv6() && addr.is_ipv4() {
                                *current = addr;
                            }
                        }
                    }
                    let Routes {
                        addresses, active, ..
                    } = &mut *routes;
                    active.retain(|dc, pool| addresses.get(dc) == Some(&pool.addr));
                    tracing::info!(
                        home_dc = self.session.home_dc_id().ok(),
                        media_dcs = ?addresses.keys(),
                        max_per_dc = self.limit,
                        "Telegram media routes"
                    );
                }
                Err(_) | Ok(Err(InvocationError::Io(_))) => {
                    routes.expires = now + BACKOFF.as_secs() as i64;
                    tracing::warn!("could not refresh Telegram media endpoints");
                }
                Ok(Err(error)) => return Err(error),
            }
        }
        let Some(&addr) = routes.addresses.get(&id) else {
            return Ok(None);
        };
        Ok(Some(
            routes
                .active
                .entry(id)
                .or_insert_with(|| Dc::new(addr, self.limit, self.connect_timeout))
                .clone(),
        ))
    }

    pub async fn invoke<R: FileRpc>(
        &self,
        dc: i32,
        request: R,
    ) -> Result<R::Return, InvocationError> {
        if self.limit == 0 {
            return self.main.invoke_in_dc(dc, &request).await;
        }
        let Some(pool) = self.route(dc).await? else {
            return self.main.invoke_in_dc(dc, &request).await;
        };
        // A first visit to another DC establishes its key via the ordinary pool.
        let key = self
            .session
            .dc_option(dc)
            .map_err(|e| InvocationError::Session(Box::new(e)))?
            .and_then(|o| o.auth_key);
        let Some(key) = key else {
            return self.main.invoke_in_dc(dc, &request).await;
        };
        let Some((_slot, mut socket, fresh)) = pool.checkout(key).await? else {
            return self.main.invoke_in_dc(dc, &request).await;
        };
        let result = if fresh {
            tracing::debug!(dc, "opened Telegram media connection");
            socket.invoke(&self.init(request)).await
        } else {
            socket.invoke(&request).await
        };
        match &result {
            Ok(_) => pool.put(socket),
            Err(InvocationError::Rpc(e)) if e.code != 401 && e.name != "AUTH_KEY_DUPLICATED" => {
                pool.put(socket)
            }
            Err(error) if transport_limit(error).is_some() => pool.backoff(),
            Err(
                InvocationError::Io(_)
                | InvocationError::Transport(_)
                | InvocationError::Deserialize(_),
            ) if fresh => pool.backoff(),
            _ => {}
        }
        result
    }

    fn init<R>(
        &self,
        query: R,
    ) -> tl::functions::InvokeWithLayer<tl::functions::InitConnection<R>> {
        let p = &self.params;
        tl::functions::InvokeWithLayer {
            layer: tl::LAYER,
            query: tl::functions::InitConnection {
                api_id: self.api_id,
                device_model: p.device_model.clone(),
                system_version: p.system_version.clone(),
                app_version: p.app_version.clone(),
                system_lang_code: p.system_lang_code.clone(),
                lang_pack: String::new(),
                lang_code: p.lang_code.clone(),
                proxy: None,
                params: None,
                query,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn wire_429_pauses_media_dials_without_reclassifying_a_final_send() -> anyhow::Result<()>
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = tempfile::tempdir()?;
        let session = Arc::new(SqlxSession::open(dir.path().join("session.db")).await?);
        let id = session.home_dc_id()?;
        let mut option = session.dc_option(id)?.unwrap();
        let key = [7; 256];
        option.auth_key = Some(key);
        session.set_dc_option(&option).await?;
        // No ordinary sender runner. The only reachable endpoint is the local peer.
        let client = Client::new(grammers_client::SenderPool::new(session.clone(), 1).handle);
        let mut media = MediaPool::new(client, session, 1, 1, CONNECT);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let routes = media.routes.get_mut();
        routes.expires = i64::MAX;
        routes.addresses.insert(id, listener.local_addr()?);
        let server = async {
            let (mut socket, _) = listener.accept().await?;
            let len = socket.read_i32_le().await?;
            socket.read_exact(&mut vec![0; len as usize - 4]).await?;
            socket.write_i32_le(-429).await
        };
        let request = upload::SaveFilePart {
            file_id: 1,
            file_part: 0,
            bytes: vec![1],
        };
        let (response, sent) = timeout(CONNECT, async {
            tokio::join!(media.invoke(id, request), server)
        })
        .await?;
        sent?;
        let error = response.unwrap_err();
        assert!(matches!(
            transport_limit(&error),
            Some(Rejection::RateLimited(30))
        ));
        assert!(!crate::telegram::upload_error(error).is::<Rejection>());
        let dc = media.route(id).await?.unwrap();
        assert!(dc.checkout(key).await?.is_none());
        Ok(())
    }

    #[test]
    fn parallel_sessions_require_a_plain_media_endpoint() {
        let mut option = tl::types::DcOption {
            id: 2,
            ip_address: "127.0.0.1".into(),
            port: 443,
            ipv6: false,
            media_only: false,
            tcpo_only: false,
            cdn: false,
            r#static: true,
            this_port_only: false,
            secret: None,
        };
        assert!(media_address(&option).is_none());
        option.media_only = true;
        assert_eq!(media_address(&option).unwrap().port(), 443);
        option.cdn = true;
        assert!(media_address(&option).is_none());
        option.cdn = false;
        option.tcpo_only = true;
        assert!(media_address(&option).is_none());
    }
}

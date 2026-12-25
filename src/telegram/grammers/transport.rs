//! Select exactly one transport per file RPC. Control RPCs never enter this module.
use super::{
    Rejection,
    auxiliary::AuxiliaryPool,
    login::{Authorized, Login},
    media::MediaPool,
    reads::Reads,
};
use crate::config::TelegramConfig;
use grammers_client::{
    Client, InvocationError,
    tl::{self, functions::upload},
};
use grammers_mtproto::{mtp::DeserializeError, transport};
use std::{sync::Arc, time::Duration};

pub(super) const BACKOFF: Duration = Duration::from_secs(30);

pub(super) trait FileRpc: tl::RemoteCall {
    const RETRY_ON_TIMEOUT: bool = false;
}
impl FileRpc for upload::GetFile {
    const RETRY_ON_TIMEOUT: bool = true;
}
impl FileRpc for upload::SaveFilePart {}
impl FileRpc for upload::SaveBigFilePart {}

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

pub(super) struct Transport {
    pub home: i32,
    main: Client,
    pub(super) media: MediaPool,
    auxiliary: Option<Arc<AuxiliaryPool>>,
}

impl Transport {
    pub fn new(
        config: &TelegramConfig,
        primary: &Authorized,
        login: Login,
        reads: Arc<Reads>,
    ) -> Self {
        let home = primary.home;
        let main = primary.transfer.clone();
        let media = MediaPool::new(
            main.clone(),
            primary.session.clone(),
            login.api_id,
            config.mtproto_media_connections,
            Duration::from_secs(config.request_timeout_secs),
        );
        let auxiliary = (config.mtproto_auxiliary_sessions > 0)
            .then(|| AuxiliaryPool::new(config, home, main.clone(), login, reads));
        tracing::info!(
            home_dc = home,
            media_connections = config.mtproto_media_connections,
            auxiliary_sessions = config.mtproto_auxiliary_sessions,
            "Telegram transfer limits"
        );
        Self {
            home,
            main,
            media,
            auxiliary,
        }
    }

    fn auxiliary_for(&self, dc: i32) -> Option<&Arc<AuxiliaryPool>> {
        self.auxiliary.as_ref().filter(|_| dc == self.home)
    }

    pub async fn invoke<R: FileRpc>(
        &self,
        dc: i32,
        request: R,
    ) -> Result<R::Return, InvocationError> {
        if let Some(pool) = self.media.route(dc).await? {
            return self.media.invoke(pool, dc, request).await;
        }
        if let Some(pool) = self.auxiliary_for(dc) {
            return pool.invoke(&request).await;
        }
        self.main.invoke_in_dc(dc, &request).await
    }
}

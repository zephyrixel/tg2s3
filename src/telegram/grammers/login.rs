//! Each ordinary TCP connection owns an independently authorized session.
use super::{Rejection, SqlxSession, bot_id_from_token, invocation_error, reads::Reads, rejection};
use crate::{config::TelegramConfig, request_error::RequestError};
use anyhow::{Context, Result, ensure};
use grammers_client::{
    Client, SenderPool,
    client::ClientConfiguration,
    sender::{ConnectionParams, NoRetries},
};
use grammers_session::Session;
use std::{path::Path, sync::Arc, time::Duration};

pub(super) struct Login {
    pub api_id: i32,
    api_hash: String,
    token: String,
    bot_id: i64,
    // Rate limits on authorization checks must not pause file downloads.
    checks: Reads,
}

pub(super) struct Authorized {
    pub home: i32,
    pub session: Arc<SqlxSession>,
    pub client: Client,
    pub transfer: Client,
}

impl Login {
    pub fn new(config: &TelegramConfig) -> Result<Self> {
        Ok(Self {
            api_id: config
                .mtproto_api_id
                .context("telegram.mtproto.api_id is required for MTProto")?,
            api_hash: config
                .mtproto_api_hash
                .clone()
                .context("telegram.mtproto.api_hash is required for MTProto")?,
            token: config.bot_token.clone(),
            bot_id: bot_id_from_token(&config.bot_token)?,
            checks: Reads::new(
                Duration::from_secs(config.request_timeout_secs),
                Duration::from_secs(config.mtproto_max_flood_wait_secs),
            ),
        })
    }

    pub async fn open(&self, path: &Path, home: Option<i32>) -> Result<Authorized> {
        let session = Arc::new(
            SqlxSession::open(path)
                .await
                .context("open grammers session")?,
        );
        // A new auxiliary can skip the initial migration. Never copy the primary key.
        let dc = session.home_dc_id()?;
        if let Some(home) = home
            && dc != home
            && session.dc_option(dc)?.is_none_or(|o| o.auth_key.is_none())
        {
            session.set_home_dc_id(home).await?;
        }
        // Retry policy is pool-wide. A lost message response must never trigger a second send.
        let pool = SenderPool::with_configuration(
            session.clone(),
            self.api_id,
            ConnectionParams {
                retry_policy: Box::new(NoRetries),
                ..Default::default()
            },
        );
        let client = Client::new(pool.handle.clone());
        let transfer = Client::with_configuration(
            pool.handle,
            ClientConfiguration {
                auto_cache_peers: false,
            },
        );
        drop(pool.updates);
        tokio::spawn(pool.runner.run());
        let me = if self
            .checks
            .call("isAuthorized", || client.is_authorized())
            .await?
        {
            self.checks.call("getMe", || client.get_me()).await?
        } else {
            client
                .bot_sign_in(&self.token, &self.api_hash)
                .await
                .map_err(login_error)?
        };
        ensure!(
            me.is_bot() && me.id().bare_id() == Some(self.bot_id),
            "grammers session belongs to a different bot"
        );
        let home_dc = session.home_dc_id()?;
        ensure!(
            home.is_none_or(|id| id == home_dc),
            "auxiliary session belongs to a different home DC"
        );
        Ok(Authorized {
            home: home_dc,
            session,
            client,
            transfer,
        })
    }
}

pub(super) fn login_error(error: grammers_client::InvocationError) -> anyhow::Error {
    let limit = rejection(&error).or_else(|| super::transport::transport_limit(&error));
    let error = invocation_error(error);
    match limit {
        Some(Rejection::RateLimited(wait)) => error.context(RequestError::SlowDown(Some(wait))),
        _ => error,
    }
}

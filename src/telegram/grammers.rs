mod auxiliary;
mod download;
mod flight;
mod login;
mod media;
mod range;
mod reads;
mod transport;
use super::session::SqlxSession;
use super::{ChatCheck, DownloadStream, Rejection, SentMessage, StoredDocument};
use crate::block_store::{BlockReason, DeleteError, DeleteResult, PartKind};
use crate::config::TelegramConfig;
use anyhow::{Context, Result, anyhow, bail};
use download::{Downloads, Telegram};
use grammers_client::media::{Media, Uploaded};
use grammers_client::message::InputMessage;
use grammers_client::peer::Peer;
use grammers_client::{Client, InvocationError};
use grammers_session::types::{ChannelKind, PeerId, PeerRef};
use login::Login;
use reads::Reads;
use std::sync::Arc;
use std::time::Duration;
use transport::Transport;

pub struct GrammersClient {
    client: Client,
    transfer: Client,
    transport: Arc<Transport>,
    reads: Arc<Reads>,
    downloads: Arc<Downloads>,
    timeout: Duration,
    peer: PeerRef,
    chat_id: i64,
}

impl GrammersClient {
    pub async fn connect(config: &TelegramConfig) -> Result<Self> {
        let login = Login::new(config)?;
        let timeout = Duration::from_secs(config.request_timeout_secs);
        let reads = Arc::new(Reads::new(
            timeout,
            Duration::from_secs(config.mtproto_max_flood_wait_secs),
        ));
        let primary = login.open(&config.mtproto_session_file, None).await?;
        let peer = resolve_storage_peer(&primary.client, config, &reads).await?;
        let transport = Arc::new(Transport::new(config, &primary, login, reads.clone()));
        let origin = Telegram::new(primary.transfer.clone(), peer, transport.clone());
        Ok(Self {
            downloads: Arc::new(Downloads::new(origin, reads.clone())),
            client: primary.client,
            transfer: primary.transfer,
            transport,
            timeout,
            reads,
            peer,
            chat_id: config.chat_id,
        })
    }

    pub async fn verify(&self) -> Result<ChatCheck> {
        let peer = self
            .reads
            .call("resolvePeer", || self.client.resolve_peer(self.peer))
            .await?;
        let Peer::Channel(channel) = peer else {
            bail!("grammers storage peer must be a channel or supergroup");
        };
        if channel.id().bot_api_dialog_id() != Some(self.chat_id) {
            bail!("grammers storage peer does not match telegram.chat_id");
        }
        let me = self.reads.call("getMe", || self.client.get_me()).await?;
        let permissions = self
            .reads
            .call("getPermissions", || {
                self.client
                    .get_permissions(self.peer, PeerRef::from(&me.raw))
            })
            .await?;
        if !permissions.is_admin() {
            bail!("grammers account must be an administrator of the storage chat");
        }
        let rights = channel.admin_rights();
        Ok(ChatCheck {
            bot_id: me
                .id()
                .bare_id()
                .context("could not verify Telegram bot identity")?,
            can_post: channel.kind() != Some(ChannelKind::Broadcast)
                || rights.as_ref().is_none_or(|r| r.post_messages),
            can_delete: rights.as_ref().is_none_or(|r| r.delete_messages),
            title: channel.title().to_string(),
            kind: if channel.kind() == Some(ChannelKind::Broadcast) {
                "channel"
            } else {
                "supergroup"
            }
            .to_owned(),
        })
    }

    pub async fn save_part(
        &self,
        file_id: i64,
        file_part: i32,
        kind: PartKind,
        bytes: Vec<u8>,
    ) -> Result<()> {
        use grammers_client::tl::functions::upload::{SaveBigFilePart, SaveFilePart};
        let invoke = || async {
            let file_total_parts = match kind {
                PartKind::Small => {
                    let request = SaveFilePart {
                        file_id,
                        file_part,
                        bytes: bytes.clone(),
                    };
                    return self.transport.invoke(self.transport.home, request).await;
                }
                PartKind::Big(total) => total,
                PartKind::Streaming => -1,
            };
            let request = SaveBigFilePart {
                file_id,
                file_part,
                file_total_parts,
                bytes: bytes.clone(),
            };
            self.transport.invoke(self.transport.home, request).await
        };
        let saved = self
            .reads
            .call_with(
                "saveFilePart",
                || async {
                    tokio::time::timeout(self.timeout, invoke())
                        .await
                        .map_err(|_| {
                            InvocationError::Io(std::io::Error::new(
                                std::io::ErrorKind::TimedOut,
                                "Telegram part upload timed out",
                            ))
                        })?
                },
                upload_part_error,
            )
            .await?;
        anyhow::ensure!(saved, "Telegram did not store the temporary file part");
        Ok(())
    }

    pub async fn send(&self, uploaded: Uploaded) -> Result<SentMessage> {
        let message = tokio::time::timeout(
            self.timeout,
            self.transfer
                .send_message(self.peer, InputMessage::new().silent(true).file(uploaded)),
        )
        .await?
        .map_err(upload_error)?;
        if message.peer_id() != self.peer.id {
            bail!("grammers returned a message from another chat");
        }
        let document = match message.media() {
            Some(Media::Document(doc)) => {
                self.downloads.remember(message.id(), &doc);
                doc.size()
                    .and_then(|size| i64::try_from(size).ok())
                    .map(|size| StoredDocument {
                        document_id: Some(doc.id()),
                        file_id: String::new(),
                        file_unique_id: doc.id().to_string(),
                        file_size: Some(size),
                    })
                    .context("grammers document size is unavailable")
            }
            _ => Err(anyhow!("grammers returned no document")),
        };
        Ok(SentMessage {
            message_id: i64::from(message.id()),
            message_date: message.date().as_second(),
            document,
        })
    }

    pub(super) async fn download_stream(
        &self,
        document: crate::model::DocumentRef<'_>,
        range: std::ops::Range<i64>,
        window: crate::limits::ReadWindow,
    ) -> Result<DownloadStream> {
        self.downloads.open(document, range, window).await
    }

    pub(super) async fn delete_messages(&self, ids: &[i64]) -> DeleteResult {
        let ids = ids
            .iter()
            .map(|id| i32::try_from(*id))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| DeleteError::Blocked(BlockReason::InvalidMessage))?;
        // Success covers every requested ID, including already absent messages.
        tokio::time::timeout(self.timeout, self.transfer.delete_messages(self.peer, &ids))
            .await
            .map_err(|_| DeleteError::Transient)?
            .map(|_| ())
            .map_err(|error| match error {
                grammers_client::InvocationError::Rpc(rpc) => {
                    delete_error(rpc.code, &rpc.name, rpc.value, ids.len() > 1)
                }
                _ => DeleteError::Transient,
            })
    }
}

fn delete_error(code: i32, name: &str, seconds: Option<u32>, batch: bool) -> DeleteError {
    match name {
        "FLOOD_WAIT" | "FLOOD_PREMIUM_WAIT" | "SLOWMODE_WAIT" => {
            DeleteError::RateLimited(seconds.unwrap_or(30).into())
        }
        "MSG_ID_INVALID" | "MESSAGE_ID_INVALID" | "MESSAGE_DELETE_FORBIDDEN" if batch => {
            DeleteError::Split
        }
        "MSG_ID_INVALID" | "MESSAGE_ID_INVALID" | "MESSAGE_DELETE_FORBIDDEN" => {
            DeleteError::Blocked(BlockReason::InvalidMessage)
        }
        "CHAT_ADMIN_REQUIRED" | "CHANNEL_PRIVATE" | "CHAT_WRITE_FORBIDDEN" => {
            DeleteError::Blocked(BlockReason::PermissionDenied)
        }
        _ if code == 401 || code == 403 => DeleteError::Blocked(BlockReason::PermissionDenied),
        _ if !(0..500).contains(&code) => DeleteError::Transient,
        _ => DeleteError::Blocked(BlockReason::Rejected),
    }
}

async fn resolve_storage_peer(
    client: &Client,
    config: &TelegramConfig,
    reads: &Reads,
) -> Result<PeerRef> {
    let peer = if let Some(username) = &config.mtproto_channel_username {
        reads
            .call("resolveUsername", || client.resolve_username(username))
            .await?
            .ok_or_else(|| anyhow!("grammers storage username was not found"))?
    } else if let Some(access_hash) = config.mtproto_channel_access_hash {
        let peer_id = PeerId::from_bot_api_dialog_id(config.chat_id)
            .ok_or_else(|| anyhow!("invalid Telegram Bot API chat ID"))?;
        let channel_id = peer_id
            .bare_id()
            .ok_or_else(|| anyhow!("invalid Telegram channel ID"))?;
        let input = grammers_client::tl::types::InputPeerChannel {
            channel_id,
            access_hash,
        };
        reads
            .call("resolvePeer", || client.resolve_peer(PeerRef::from(&input)))
            .await?
    } else {
        bail!("grammers storage username or access hash is required")
    };
    let Peer::Channel(channel) = peer else {
        bail!("grammers storage peer must be a channel or supergroup");
    };
    if channel.id().bot_api_dialog_id() != Some(config.chat_id) {
        bail!("grammers storage peer does not match telegram.chat_id");
    }
    channel
        .to_ref()
        .await
        .map_err(|error| anyhow!("cache grammers storage peer: {error}"))?
        .ok_or_else(|| anyhow!("grammers storage peer has no usable reference"))
}

fn rejection(error: &grammers_client::InvocationError) -> Option<Rejection> {
    let grammers_client::InvocationError::Rpc(rpc) = error else {
        return None;
    };
    match rpc.name.as_str() {
        "FLOOD_WAIT" | "FLOOD_PREMIUM_WAIT" | "SLOWMODE_WAIT" => {
            Some(Rejection::RateLimited(rpc.value.unwrap_or(30).into()))
        }
        "FILE_PART_MISSING" => Some(
            rpc.value
                .and_then(|n| i32::try_from(n).ok())
                .map_or(Rejection::Expired, Rejection::Missing),
        ),
        "FILE_ID_INVALID" | "FILE_REFERENCE_EXPIRED" | "FILE_REFERENCE_INVALID" => {
            Some(Rejection::Expired)
        }
        "RANDOM_ID_DUPLICATE" | "TIMEOUT" => None,
        _ if (400..500).contains(&rpc.code) => Some(Rejection::Refused),
        _ => None,
    }
}

/// Only the RPC identifier and numeric fields are safe to persist or log.
#[derive(Debug)]
pub(super) struct RpcStatus(pub String);

impl std::fmt::Display for RpcStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Telegram RPC {}", self.0)
    }
}

impl std::error::Error for RpcStatus {}

pub(crate) fn upload_error(error: grammers_client::InvocationError) -> anyhow::Error {
    let failure = rejection(&error);
    rpc_error(error, failure)
}

fn upload_part_error(error: grammers_client::InvocationError) -> anyhow::Error {
    let failure = rejection(&error).or_else(|| transport::transport_limit(&error));
    rpc_error(error, failure)
}

fn invocation_error(error: grammers_client::InvocationError) -> anyhow::Error {
    rpc_error(error, None)
}

fn rpc_error(error: grammers_client::InvocationError, failure: Option<Rejection>) -> anyhow::Error {
    let grammers_client::InvocationError::Rpc(rpc) = error else {
        let detail = anyhow!("grammers Telegram request failed: {error}");
        return match failure {
            Some(failure) => detail.context(failure),
            None => detail,
        };
    };
    let name = if !rpc.name.is_empty()
        && rpc.name.len() <= 96
        && rpc
            .name
            .bytes()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == b'_')
    {
        rpc.name.as_str()
    } else {
        "UNKNOWN"
    };
    let detail = RpcStatus(match rpc.value {
        Some(value) => format!("{}/{name}/{value}", rpc.code),
        None => format!("{}/{name}", rpc.code),
    });
    match failure {
        Some(failure) => anyhow!(failure).context(detail),
        None => anyhow!(detail),
    }
}

fn bot_id_from_token(token: &str) -> Result<i64> {
    token
        .split_once(':')
        .and_then(|(id, _)| id.parse().ok())
        .filter(|id: &i64| *id > 0)
        .ok_or_else(|| anyhow!("telegram.bot_token must start with a numeric bot id"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use grammers_mtproto::transport::Error::BadStatus;

    #[test]
    fn upload_diagnostics_preserve_rejection_and_only_print_rpc_identifiers() {
        let rpc = |code, name: &str| {
            upload_error(grammers_client::InvocationError::Rpc(
                grammers_client::tl::types::RpcError {
                    error_code: code,
                    error_message: name.into(),
                }
                .into(),
            ))
        };
        let missing = rpc(400, "FILE_PART_11_MISSING");
        assert!(matches!(
            missing.downcast_ref::<Rejection>(),
            Some(Rejection::Missing(11))
        ));
        assert!(missing.to_string().contains("400/FILE_PART_MISSING/11"));
        let refused = rpc(400, "FILE_PART_EMPTY");
        assert!(matches!(
            refused.downcast_ref::<Rejection>(),
            Some(Rejection::Refused)
        ));
        assert!(refused.to_string().contains("400/FILE_PART_EMPTY"));
        let unknown = rpc(500, "unexpected error containing private text");
        assert!(!unknown.is::<Rejection>());
        assert_eq!(format!("{unknown:#}"), "Telegram RPC 500/UNKNOWN");
    }

    #[test]
    fn missing_part_keeps_the_zero_based_rpc_index() {
        let error = grammers_client::tl::types::RpcError {
            error_code: 400,
            error_message: "FILE_PART_0_MISSING".into(),
        };
        assert!(matches!(
            rejection(&grammers_client::InvocationError::Rpc(error.into())),
            Some(Rejection::Missing(0))
        ));
    }

    #[test]
    fn upload_diagnostics_classify_transport_rate_limits() {
        let error = upload_part_error(InvocationError::Transport(BadStatus { status: 429 }));
        assert!(matches!(
            error.downcast_ref::<Rejection>(),
            Some(Rejection::RateLimited(30))
        ));
    }

    #[test]
    fn only_message_specific_rpc_errors_split_batches() {
        assert_eq!(
            delete_error(420, "FLOOD_WAIT", Some(83), true),
            DeleteError::RateLimited(83)
        );
        assert_eq!(
            delete_error(400, "CHAT_ADMIN_REQUIRED", None, true),
            DeleteError::Blocked(BlockReason::PermissionDenied)
        );
        assert_eq!(
            delete_error(400, "MSG_ID_INVALID", None, true),
            DeleteError::Split
        );
        assert_eq!(
            delete_error(400, "MSG_ID_INVALID", None, false),
            DeleteError::Blocked(BlockReason::InvalidMessage)
        );
        assert_eq!(
            delete_error(500, "INTERNAL", None, true),
            DeleteError::Transient
        );
    }
}

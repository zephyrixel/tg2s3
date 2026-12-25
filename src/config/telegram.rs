use super::*;
use serde::Deserialize;

fn deserialize_backend<'de, D>(de: D) -> std::result::Result<Option<TelegramBackend>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<String>::deserialize(de)?;
    value
        .map(|value| match value.trim().to_ascii_lowercase().as_str() {
            "bot_api" => Ok(TelegramBackend::BotApi),
            "mtproto" => Ok(TelegramBackend::Grammers),
            _ => Err(serde::de::Error::custom("expected bot_api or mtproto")),
        })
        .transpose()
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Telegram {
    #[serde(deserialize_with = "secret_string")]
    bot_token: Option<String>,
    chat_id: Option<i64>,
    #[serde(deserialize_with = "deserialize_backend")]
    backend: Option<TelegramBackend>,
    cleanup_backend: Option<CleanupBackend>,
    document_size: Option<usize>,
    bot_api: BotApi,
    mtproto: Mtproto,
    request_timeout_secs: Option<u64>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct BotApi {
    endpoint: Option<String>,
    proxy: Option<String>,
    local_files: Option<bool>,
    files_root: Option<PathBuf>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Mtproto {
    api_id: Option<i32>,
    #[serde(deserialize_with = "secret_string")]
    api_hash: Option<String>,
    session_file: Option<PathBuf>,
    channel_username: Option<String>,
    channel_access_hash: Option<i64>,
    connections: Option<usize>,
    media_connections: Option<usize>,
    auxiliary_sessions: Option<usize>,
    max_flood_wait_secs: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CleanupBackend {
    #[default]
    Original,
    BotApi,
    Mtproto,
}

impl CleanupBackend {
    pub fn resolve(self, original: TelegramBackend) -> TelegramBackend {
        match self {
            Self::Original => original,
            Self::BotApi => TelegramBackend::BotApi,
            Self::Mtproto => TelegramBackend::Grammers,
        }
    }
}

#[derive(Clone)]
pub struct TelegramConfig {
    pub bot_token: String,
    pub chat_id: i64,
    pub backend: TelegramBackend,
    pub cleanup_backend: CleanupBackend,
    pub api_url: String,
    pub proxy_url: Option<String>,
    pub local_files: bool,
    pub files_root: PathBuf,
    pub document_size: usize,
    pub pool_size: usize,
    pub request_timeout_secs: u64,
    pub mtproto_api_id: Option<i32>,
    pub mtproto_api_hash: Option<String>,
    pub mtproto_session_file: PathBuf,
    pub mtproto_channel_username: Option<String>,
    pub mtproto_channel_access_hash: Option<i64>,
    pub mtproto_media_connections: usize,
    pub mtproto_auxiliary_sessions: usize,
    pub mtproto_max_flood_wait_secs: u64,
}

impl Telegram {
    /// Missing options inherit from the global Telegram table. Backend
    /// defaults, session files and peer identifiers depend on the target.
    pub(super) fn resolve(
        &self,
        parent: &Self,
        base: &Path,
        data: &Path,
        name: &str,
        pool_size: usize,
    ) -> Result<TelegramConfig> {
        let inherited_backend = parent.backend.unwrap_or_default();
        let backend = self.backend.unwrap_or(inherited_backend);
        let document_size = self
            .document_size
            .or(parent
                .document_size
                .filter(|_| inherited_backend == backend))
            .unwrap_or(match backend {
                TelegramBackend::BotApi => DEFAULT_BOT_API_CHUNK_SIZE,
                TelegramBackend::Grammers => DEFAULT_GRAMMERS_CHUNK_SIZE,
            });
        let chat_id = self.chat_id.or(parent.chat_id).unwrap_or_default();
        let token = self
            .bot_token
            .as_deref()
            .or(parent.bot_token.as_deref())
            .unwrap_or_default()
            .trim();
        let mtproto = &self.mtproto;
        let defaults = &parent.mtproto;
        let common_connections = mtproto.connections.or(defaults.connections).unwrap_or(3);
        let media_connections = mtproto.media_connections.unwrap_or_else(|| {
            mtproto
                .connections
                .or(defaults.media_connections)
                .unwrap_or(common_connections)
        });
        let auxiliary_sessions = mtproto.auxiliary_sessions.unwrap_or_else(|| {
            mtproto
                .connections
                .or(defaults.auxiliary_sessions)
                .unwrap_or(common_connections)
        });
        let same_channel = Some(chat_id) == parent.chat_id
            && mtproto.channel_username.is_none()
            && mtproto.channel_access_hash.is_none();
        let session = mtproto
            .session_file
            .as_ref()
            .map(|p| base.join(p))
            .unwrap_or_else(|| {
                if name.is_empty() {
                    data.join("mtproto.session.sqlite3")
                } else {
                    data.join(format!("mtproto.{name}.session.sqlite3"))
                }
            });
        let username = mtproto.channel_username.as_deref().or(defaults
            .channel_username
            .as_deref()
            .filter(|_| same_channel));
        let access_hash = mtproto.channel_access_hash.or(defaults
            .channel_access_hash
            .filter(|_| same_channel && self.bot_token.is_none()));
        Ok(TelegramConfig {
            bot_token: token.to_owned(),
            chat_id,
            backend,
            cleanup_backend: self
                .cleanup_backend
                .or(parent.cleanup_backend)
                .unwrap_or_default(),
            api_url: normalize_bot_api_endpoint(
                self.bot_api
                    .endpoint
                    .as_deref()
                    .or(parent.bot_api.endpoint.as_deref())
                    .unwrap_or("https://api.telegram.org"),
            )?,
            proxy_url: self
                .bot_api
                .proxy
                .as_ref()
                .or(parent.bot_api.proxy.as_ref())
                .filter(|p| !p.is_empty())
                .cloned(),
            local_files: self
                .bot_api
                .local_files
                .or(parent.bot_api.local_files)
                .unwrap_or(false),
            files_root: self
                .bot_api
                .files_root
                .as_ref()
                .or(parent.bot_api.files_root.as_ref())
                .map(|p| base.join(p))
                .unwrap_or_else(|| "/var/lib/telegram-bot-api".into()),
            document_size,
            pool_size,
            request_timeout_secs: self
                .request_timeout_secs
                .or(parent.request_timeout_secs)
                .unwrap_or(300),
            mtproto_api_id: mtproto.api_id.or(defaults.api_id),
            mtproto_api_hash: mtproto
                .api_hash
                .as_deref()
                .or(defaults.api_hash.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            mtproto_session_file: session,
            mtproto_channel_username: username
                .map(|s| s.trim().trim_start_matches('@'))
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            mtproto_channel_access_hash: access_hash,
            mtproto_media_connections: media_connections,
            mtproto_auxiliary_sessions: auxiliary_sessions,
            mtproto_max_flood_wait_secs: mtproto
                .max_flood_wait_secs
                .or(defaults.max_flood_wait_secs)
                .unwrap_or(30),
        })
    }
}

impl TelegramConfig {
    pub(crate) fn auxiliary_dir(&self) -> PathBuf {
        let mut path = self.mtproto_session_file.as_os_str().to_owned();
        path.push(".aux");
        path.into()
    }

    pub(super) fn require_telegram(&self) -> Result<()> {
        if self.bot_token.is_empty() || self.chat_id == 0 {
            bail!(
                "telegram.bot_token and a nonzero telegram.chat_id are required for this command"
            );
        }
        if self.backend == TelegramBackend::Grammers {
            self.require_mtproto()?;
        }
        Ok(())
    }

    pub(crate) fn require_mtproto(&self) -> Result<()> {
        if self.mtproto_api_id.is_none_or(|id| id <= 0) || self.mtproto_api_hash.is_none() {
            bail!(
                "mtproto requires a positive telegram.mtproto.api_id and telegram.mtproto.api_hash"
            );
        }
        if self.mtproto_channel_username.is_some() == self.mtproto_channel_access_hash.is_some() {
            bail!(
                "configure exactly one of telegram.mtproto.channel_username and telegram.mtproto.channel_access_hash"
            );
        }
        Ok(())
    }

    pub(super) fn validate(&self) -> Result<()> {
        if self.document_size == 0 {
            bail!("telegram.document_size must be greater than zero");
        }
        if self.backend == TelegramBackend::BotApi
            && !self.local_files
            && self.document_size > 20 * 1024 * 1024
        {
            bail!("public Bot API requires telegram.document_size <= 20 MiB");
        }
        if !(1..=MAX_TIMEOUT_SECS).contains(&self.request_timeout_secs) {
            bail!("telegram.request_timeout_secs must be between 1 and {MAX_TIMEOUT_SECS}");
        }
        if self.mtproto_max_flood_wait_secs > MAX_TIMEOUT_SECS {
            bail!("mtproto.max_flood_wait_secs is too large");
        }
        if self.mtproto_media_connections > MAX_TELEGRAM_CONCURRENCY {
            bail!("mtproto.media_connections must be at most {MAX_TELEGRAM_CONCURRENCY}");
        }
        Ok(())
    }
}

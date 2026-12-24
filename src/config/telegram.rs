use super::*;
use serde::Deserialize;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Telegram {
    #[serde(deserialize_with = "secret_string")]
    bot_token: Option<String>,
    chat_id: Option<i64>,
    backend: Option<TelegramBackend>,
    delete_backend: Option<DeleteBackend>,
    api_url: Option<String>,
    proxy_url: Option<String>,
    local_bot_api: Option<bool>,
    local_files_root: Option<PathBuf>,
    chunk_size: Option<usize>,
    grammers: Grammers,
    timeout_secs: Option<u64>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Grammers {
    api_id: Option<i32>,
    #[serde(deserialize_with = "secret_string")]
    api_hash: Option<String>,
    session_path: Option<PathBuf>,
    chat_username: Option<String>,
    chat_access_hash: Option<i64>,
    extra_connections: Option<usize>,
    media_connections: Option<usize>,
    auxiliary_sessions: Option<usize>,
    max_flood_wait_secs: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DeleteBackend {
    #[default]
    Original,
    BotApi,
    Grammers,
}

impl DeleteBackend {
    pub fn resolve(self, original: TelegramBackend) -> TelegramBackend {
        match self {
            Self::Original => original,
            Self::BotApi => TelegramBackend::BotApi,
            Self::Grammers => TelegramBackend::Grammers,
        }
    }
}

#[derive(Clone)]
pub struct TelegramConfig {
    pub bot_token: String,
    pub chat_id: i64,
    pub backend: TelegramBackend,
    pub delete_backend: DeleteBackend,
    pub api_url: String,
    pub proxy_url: Option<String>,
    pub local_bot_api: bool,
    pub local_files_root: PathBuf,
    pub chunk_size: usize,
    pub pool_size: usize,
    pub timeout_secs: u64,
    pub grammers_api_id: Option<i32>,
    pub grammers_api_hash: Option<String>,
    pub grammers_session_path: PathBuf,
    pub grammers_chat_username: Option<String>,
    pub grammers_chat_access_hash: Option<i64>,
    pub grammers_media_connections: usize,
    pub grammers_auxiliary_sessions: usize,
    pub grammers_max_flood_wait_secs: u64,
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
        let chunk_size = self
            .chunk_size
            .or(parent.chunk_size.filter(|_| inherited_backend == backend))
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
        let g = &self.grammers;
        let defaults = &parent.grammers;
        // A bucket's common setting overrides both inherited limits.
        let connections = |specific: Option<usize>, inherited: Option<usize>| {
            specific
                .or(g.extra_connections)
                .or(inherited)
                .or(defaults.extra_connections)
                .unwrap_or(4)
        };
        let same_chat = Some(chat_id) == parent.chat_id
            && g.chat_username.is_none()
            && g.chat_access_hash.is_none();
        let session = g
            .session_path
            .as_ref()
            .map(|p| base.join(p))
            .unwrap_or_else(|| {
                if name.is_empty() {
                    data.join("grammers.session.sqlite3")
                } else {
                    data.join(format!("grammers.{name}.session.sqlite3"))
                }
            });
        let username = g
            .chat_username
            .as_deref()
            .or(defaults.chat_username.as_deref().filter(|_| same_chat));
        let access_hash = g.chat_access_hash.or(defaults
            .chat_access_hash
            .filter(|_| same_chat && self.bot_token.is_none()));
        Ok(TelegramConfig {
            bot_token: token.to_owned(),
            chat_id,
            backend,
            delete_backend: self
                .delete_backend
                .or(parent.delete_backend)
                .unwrap_or_default(),
            api_url: normalize_telegram_api_url(
                self.api_url
                    .as_deref()
                    .or(parent.api_url.as_deref())
                    .unwrap_or("https://api.telegram.org"),
            )?,
            proxy_url: self
                .proxy_url
                .as_ref()
                .or(parent.proxy_url.as_ref())
                .filter(|p| !p.is_empty())
                .cloned(),
            local_bot_api: self.local_bot_api.or(parent.local_bot_api).unwrap_or(false),
            local_files_root: self
                .local_files_root
                .as_ref()
                .or(parent.local_files_root.as_ref())
                .map(|p| base.join(p))
                .unwrap_or_else(|| "/var/lib/telegram-bot-api".into()),
            chunk_size,
            pool_size,
            timeout_secs: self.timeout_secs.or(parent.timeout_secs).unwrap_or(300),
            grammers_api_id: g.api_id.or(defaults.api_id),
            grammers_api_hash: g
                .api_hash
                .as_deref()
                .or(defaults.api_hash.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            grammers_session_path: session,
            grammers_chat_username: username
                .map(|s| s.trim().trim_start_matches('@'))
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            grammers_chat_access_hash: access_hash,
            grammers_media_connections: connections(
                g.media_connections,
                defaults.media_connections,
            ),
            grammers_auxiliary_sessions: connections(
                g.auxiliary_sessions,
                defaults.auxiliary_sessions,
            ),
            grammers_max_flood_wait_secs: g
                .max_flood_wait_secs
                .or(defaults.max_flood_wait_secs)
                .unwrap_or(30),
        })
    }
}

impl TelegramConfig {
    pub(crate) fn auxiliary_dir(&self) -> PathBuf {
        let mut path = self.grammers_session_path.as_os_str().to_owned();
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
            self.require_grammers()?;
        }
        Ok(())
    }

    pub(crate) fn require_grammers(&self) -> Result<()> {
        if self.grammers_api_id.is_none_or(|id| id <= 0) || self.grammers_api_hash.is_none() {
            bail!(
                "grammers requires a positive telegram.grammers.api_id and telegram.grammers.api_hash"
            );
        }
        if self.grammers_chat_username.is_some() == self.grammers_chat_access_hash.is_some() {
            bail!(
                "configure exactly one of telegram.grammers.chat_username and telegram.grammers.chat_access_hash"
            );
        }
        Ok(())
    }

    pub(super) fn validate(&self) -> Result<()> {
        if self.chunk_size == 0 {
            bail!("telegram.chunk_size must be greater than zero");
        }
        if self.backend == TelegramBackend::BotApi
            && !self.local_bot_api
            && self.chunk_size > 20 * 1024 * 1024
        {
            bail!("public Bot API requires telegram.chunk_size <= 20 MiB");
        }
        if !(1..=MAX_TIMEOUT_SECS).contains(&self.timeout_secs) {
            bail!("telegram.timeout_secs must be between 1 and {MAX_TIMEOUT_SECS}");
        }
        if self.grammers_max_flood_wait_secs > MAX_TIMEOUT_SECS {
            bail!("grammers.max_flood_wait_secs is too large");
        }
        if self.grammers_media_connections > MAX_TELEGRAM_CONCURRENCY {
            bail!("grammers.media_connections must be at most {MAX_TELEGRAM_CONCURRENCY}");
        }
        Ok(())
    }
}

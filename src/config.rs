use crate::model::{CorsConfiguration, CorsRule, TelegramBackend};
use anyhow::{Context, Result, bail};
use std::{
    collections::{BTreeMap, HashSet},
    net::SocketAddr,
    path::{Path, PathBuf},
};
use url::Url;

mod file;
mod telegram;

pub use telegram::{DeleteBackend, TelegramConfig};

const MAX_TELEGRAM_CONCURRENCY: usize = 1024;
const MAX_TIMEOUT_SECS: u64 = 24 * 60 * 60;
const MAX_GC_INTERVAL_SECS: u64 = 365 * 24 * 60 * 60;
const MAX_OBJECT_SIZE: u64 = 5 * 1024 * 1024 * 1024 * 1024;
const MAX_ACTIVE_TRANSFERS: usize = 1024;
const MAX_LIMIT_WAIT_SECS: u64 = 60 * 60;
const MAX_RATE_BPS: u64 = 1024 * 1024 * 1024 * 1024;
pub const MAX_GC_LIMIT: usize = 100_000;
pub const DEFAULT_MULTIPART_TTL_HOURS: u32 = 24;
pub const DEFAULT_BOT_API_CHUNK_SIZE: usize = 16 * 1024 * 1024;
pub const DEFAULT_GRAMMERS_CHUNK_SIZE: usize = 128 * 1024 * 1024;
pub const DEFAULT_MAX_OBJECT_SIZE: i64 = 50 * 1024 * 1024 * 1024;
pub const DEFAULT_MAX_SPOOL_BYTES: u64 = 8 * 1024 * 1024 * 1024;

#[derive(Clone)]
pub struct BucketConfig {
    pub packing: bool,
    pub public_read: bool,
    pub public_prefixes: Vec<String>,
    pub public_max_age: u32,
    pub telegram: Option<TelegramConfig>,
}

impl BucketConfig {
    pub fn allows_public_read(&self, key: &str) -> bool {
        self.public_read
            || self
                .public_prefixes
                .iter()
                .any(|prefix| key.starts_with(prefix))
    }
}

#[derive(Clone)]
pub struct PackingConfig {
    pub enabled: bool,
    pub idle_secs: u64,
    pub max_age_secs: u64,
    pub max_pending_bytes: u64,
}

#[derive(Clone)]
pub struct Config {
    pub data_dir: PathBuf,
    pub db_path: PathBuf,
    pub listen: SocketAddr,
    pub log: String,
    pub telegram: TelegramConfig,
    pub adopt_legacy_storage: bool,
    pub packing: PackingConfig,
    pub upload_concurrency: usize,
    pub download_concurrency: usize,
    pub upload_idle_timeout_secs: u64,
    pub allow_anonymous: bool,
    pub auth: crate::auth::SigV4,
    pub public_host: Option<String>,
    pub buckets: BTreeMap<String, BucketConfig>,
    pub cors: CorsConfiguration,
    pub gc_interval: u64,
    pub gc_limit: usize,
    pub multipart_ttl_hours: u32,
    pub max_object_size: i64,
    pub max_spool_bytes: u64,
    pub max_active_transfers: usize,
    pub limit_wait_secs: u64,
    pub upload_rate_bps: u64,
    pub download_rate_bps: u64,
}

impl Config {
    pub(crate) fn pack_bucket(&self, bucket: &str) -> bool {
        self.buckets
            .get(bucket)
            .map_or(self.packing.enabled, |b| b.packing)
    }

    pub(crate) fn packing_enabled(&self) -> bool {
        self.packing.enabled || self.buckets.values().any(|b| b.packing)
    }

    pub(crate) fn storages(&self) -> impl Iterator<Item = (&str, &TelegramConfig)> {
        let global = (self.buckets.is_empty()
            || self.buckets.values().any(|b| b.telegram.is_none())
            || self.telegram.chat_id != 0 && !self.telegram.bot_token.is_empty())
        .then_some(("", &self.telegram));
        global
            .into_iter()
            .chain(self.buckets.iter().filter_map(|(name, bucket)| {
                bucket
                    .telegram
                    .as_ref()
                    .map(|storage| (name.as_str(), storage))
            }))
    }

    pub fn require_telegram(&self) -> Result<()> {
        for (name, storage) in self.storages() {
            storage
                .require_telegram()
                .with_context(|| format!("Telegram storage {name:?}"))?;
        }
        Ok(())
    }

    fn has_public_reads(&self) -> bool {
        self.buckets
            .values()
            .any(|b| b.public_read || !b.public_prefixes.is_empty())
    }

    pub fn require_access(&self) -> Result<()> {
        if !self.auth.has_keys() && !self.allow_anonymous && !self.has_public_reads() {
            bail!("configure S3 credentials or an explicit anonymous access policy");
        }
        Ok(())
    }

    fn validate(&self) -> Result<()> {
        self.telegram.validate()?;
        let pack = &self.packing;
        if !(1..=MAX_OBJECT_SIZE).contains(&pack.max_pending_bytes) {
            bail!("packing.max_pending_bytes must be between 1 and {MAX_OBJECT_SIZE}");
        }
        if !(1..=MAX_TIMEOUT_SECS).contains(&pack.idle_secs)
            || !(1..=MAX_TIMEOUT_SECS).contains(&pack.max_age_secs)
        {
            bail!("packing.idle_secs and max_age_secs must be between 1 and {MAX_TIMEOUT_SECS}");
        }
        if self.auth.region.is_empty() {
            bail!("s3.region must not be empty");
        }
        if self.upload_concurrency == 0
            || self.download_concurrency == 0
            || self.upload_concurrency > MAX_TELEGRAM_CONCURRENCY
            || self.download_concurrency > MAX_TELEGRAM_CONCURRENCY
        {
            bail!(
                "upload and download concurrency must be between 1 and {MAX_TELEGRAM_CONCURRENCY}"
            );
        }
        if !(1..=MAX_TIMEOUT_SECS).contains(&self.upload_idle_timeout_secs) {
            bail!("limits.upload_idle_timeout_secs must be between 1 and {MAX_TIMEOUT_SECS}");
        }
        if self.gc_interval == 0
            || self.gc_interval > MAX_GC_INTERVAL_SECS
            || self.gc_limit == 0
            || self.gc_limit > MAX_GC_LIMIT
        {
            bail!(
                "GC interval must be between 1 and {MAX_GC_INTERVAL_SECS} seconds and GC limit between 1 and {MAX_GC_LIMIT}"
            );
        }
        if self.multipart_ttl_hours == 0 {
            bail!("gc.multipart_ttl_hours must be greater than zero");
        }
        if !(1..=MAX_OBJECT_SIZE as i64).contains(&self.max_object_size) {
            bail!("limits.max_object_size must be between 1 and {MAX_OBJECT_SIZE} bytes");
        }
        if self.max_spool_bytes > MAX_OBJECT_SIZE {
            bail!("limits.max_spool_bytes exceeds {MAX_OBJECT_SIZE}");
        }
        if self.max_active_transfers == 0 || self.max_active_transfers > MAX_ACTIVE_TRANSFERS {
            bail!("limits.max_active_transfers must be between 1 and {MAX_ACTIVE_TRANSFERS}");
        }
        if self.limit_wait_secs > MAX_LIMIT_WAIT_SECS {
            bail!("limits.limit_wait_secs must be at most {MAX_LIMIT_WAIT_SECS}");
        }
        for (name, value) in [
            ("limits.upload_rate_bps", self.upload_rate_bps),
            ("limits.download_rate_bps", self.download_rate_bps),
        ] {
            if value > MAX_RATE_BPS {
                bail!("{name} must be at most {MAX_RATE_BPS} bytes per second");
            }
        }
        for (name, bucket) in &self.buckets {
            if bucket.public_prefixes.iter().any(|p| p.is_empty()) {
                bail!("empty public prefix for {name}, use public_read = true for a whole bucket");
            }
            if let Some(telegram) = &bucket.telegram {
                telegram
                    .validate()
                    .with_context(|| format!("bucket {name}"))?;
            }
        }
        let mut sessions = HashSet::new();
        let mut auxiliary_dirs = HashSet::new();
        for (_, storage) in self.storages() {
            if !sessions.insert(&storage.grammers_session_path) {
                bail!("independent Telegram storages need distinct grammers session paths");
            }
            if storage.grammers_auxiliary_sessions > 0 {
                auxiliary_dirs.insert(storage.auxiliary_dir());
            }
        }
        if sessions
            .iter()
            .any(|p| p.ancestors().any(|dir| auxiliary_dirs.contains(dir)))
        {
            bail!("grammers session paths must be outside auxiliary session directories");
        }
        if self.allow_anonymous && (self.auth.has_keys() || self.has_public_reads()) {
            bail!(
                "s3.allow_anonymous grants full access and cannot be combined with credentials or scoped public reads"
            );
        }
        validate_cors(&self.cors.rules[0])
    }
}

// Serde's default type errors may quote the supplied value, even when
// the TOML source line is omitted from the diagnostic.
fn secret_string<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Option<String>, D::Error> {
    use serde::Deserialize;
    String::deserialize(de)
        .map(Some)
        .map_err(|_| serde::de::Error::custom("expected a quoted string"))
}

fn normalize_public_host(value: Option<String>) -> Result<Option<String>> {
    let Some(value) = value else {
        return Ok(None);
    };
    let trimmed = value.trim().trim_end_matches('/');
    let url_value = if trimmed.contains("://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    };
    let url = Url::parse(&url_value).context("parse s3.public_host")?;
    if url.path() != "/" || url.query().is_some() || url.fragment().is_some() {
        bail!("s3.public_host must be a host or URL without a path");
    }
    let host = url
        .host_str()
        .ok_or_else(|| anyhow::anyhow!("s3.public_host has no host"))?;
    Ok(Some(match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_string(),
    }))
}

fn normalize_telegram_api_url(value: &str) -> Result<String> {
    let trimmed = value.trim().trim_end_matches('/');
    let url = Url::parse(trimmed).context("parse telegram.api_url")?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        bail!("telegram.api_url must be an HTTP(S) URL without a query or fragment");
    }
    Ok(trimmed.to_string())
}

pub fn validate_bucket_name(bucket: &str) -> Result<()> {
    if bucket.is_empty()
        || bucket.len() > 63
        || !bucket
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'.')
        || !bucket.as_bytes()[0].is_ascii_alphanumeric()
        || !bucket.as_bytes()[bucket.len() - 1].is_ascii_alphanumeric()
    {
        bail!("invalid bucket name: {bucket}");
    }
    Ok(())
}

fn validate_cors(cors: &CorsRule) -> Result<()> {
    if cors.allowed_origins.is_empty()
        || cors.allowed_methods.is_empty()
        || cors.allowed_headers.is_empty()
    {
        bail!("CORS origins, methods and headers must not be empty");
    }
    if cors
        .allowed_origins
        .iter()
        .any(|origin| origin == "*" && cors.allowed_origins.len() > 1)
    {
        bail!("CORS wildcard origin cannot be combined with explicit origins");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_paths_and_scoped_public_access() -> Result<()> {
        let config = Config::parse(
            r#"
            data_dir = "storage"
            [telegram]
            bot_token = "test"
            chat_id = -100
            [buckets.A]
            public_read = true
            [buckets.cloudreve]
            public_prefixes = ["share/"]
            telegram.chat_id = -200
            [cors]
            allowed_methods = ["get", "head"]
        "#,
            Path::new("/srv"),
        )?;
        assert_eq!(config.db_path, Path::new("/srv/storage/tg2s3.sqlite3"));
        let chat = config.buckets["cloudreve"].telegram.as_ref().unwrap();
        assert_eq!(
            (&chat.bot_token, chat.chat_id),
            (&config.telegram.bot_token, -200)
        );
        assert!(config.buckets["A"].telegram.is_none());
        assert_eq!(config.cors.rules[0].allowed_methods, ["GET", "HEAD"]);
        assert_eq!(config.cors.rules[0].allowed_origins, ["*"]);
        config.require_access()?;
        assert!(config.buckets["A"].allows_public_read("any"));
        assert!(config.buckets["cloudreve"].allows_public_read("share/a"));
        assert!(!config.buckets["cloudreve"].allows_public_read("share-private/a"));
        config.require_telegram()?;
        Ok(())
    }

    #[test]
    fn download_concurrency_defaults_to_sixteen_and_respects_explicit_limits() -> Result<()> {
        let config = Config::parse("", Path::new("."))?;
        assert_eq!(config.download_concurrency, 16);
        assert_eq!(config.upload_concurrency, 4);
        let explicit = Config::parse("limits.download_concurrency = 1", Path::new("."))?;
        assert_eq!(explicit.download_concurrency, 1);
        Ok(())
    }

    #[test]
    fn transfer_connections_resolve_locally_before_inheriting() -> Result<()> {
        let parse = |s: &str| Config::parse(s, Path::new("."));
        let limits =
            |t: &TelegramConfig| (t.grammers_media_connections, t.grammers_auxiliary_sessions);
        assert_eq!(limits(&parse("")?.telegram), (3, 3));
        assert_eq!(
            limits(&parse("telegram.grammers.media_connections=0")?.telegram),
            (0, 3)
        );
        let config = parse(
            r#"
            [telegram.grammers]
            extra_connections = 4
            media_connections = 24
            [buckets.A.telegram.grammers]
            auxiliary_sessions = 0
            [buckets.B.telegram.grammers]
            extra_connections = 0
            [buckets.C.telegram.grammers]
            extra_connections = 8
            auxiliary_sessions = 24
            session_path = "private/channel.session.db"
        "#,
        )?;
        let bucket = |name: &str| config.buckets[name].telegram.as_ref().unwrap();
        assert_eq!(limits(&config.telegram), (24, 4));
        assert_eq!(limits(bucket("A")), (24, 0));
        assert_eq!(limits(bucket("B")), (0, 0));
        assert_eq!(limits(bucket("C")), (8, 24));
        assert_eq!(
            bucket("C").auxiliary_dir(),
            Path::new("./private/channel.session.db.aux")
        );
        assert_eq!(
            limits(&parse("telegram.grammers.extra_connections = 32")?.telegram),
            (32, 32)
        );
        for invalid in [
            "telegram.grammers.auxiliary_sessions = -1",
            "telegram.grammers.media_connections = 1025",
            "buckets.A.telegram.grammers.session_path = 'a.db'\nbuckets.B.telegram.grammers.session_path = 'a.db.aux/1.sqlite3'",
        ] {
            assert!(parse(invalid).is_err(), "{invalid}");
        }
        Ok(())
    }

    #[test]
    fn validates_file_settings_and_backend_defaults() -> Result<()> {
        let parse = |s: &str| Config::parse(s, Path::new("."));
        let grammers = parse("telegram.backend = 'grammers'")?;
        assert_eq!(grammers.telegram.delete_backend, DeleteBackend::Original);
        assert_eq!(grammers.multipart_ttl_hours, 24);
        let config = parse(
            "telegram.delete_backend = 'grammers'\ntelegram.grammers.media_connections = 6\n[buckets.A.telegram]\nchat_id = -2\n[buckets.B.telegram]\ngrammers.media_connections = 0\ndelete_backend = 'original'",
        )?;
        assert_eq!(
            config.buckets["A"]
                .telegram
                .as_ref()
                .unwrap()
                .delete_backend,
            DeleteBackend::Grammers
        );
        assert_eq!(
            config.buckets["B"]
                .telegram
                .as_ref()
                .unwrap()
                .delete_backend,
            DeleteBackend::Original
        );
        assert_eq!(grammers.telegram.grammers_media_connections, 3);
        let connections = |bucket: &str| {
            config.buckets[bucket]
                .telegram
                .as_ref()
                .unwrap()
                .grammers_media_connections
        };
        assert_eq!((connections("A"), connections("B")), (6, 0));
        assert_eq!(grammers.telegram.chunk_size, DEFAULT_GRAMMERS_CHUNK_SIZE);
        let large = "telegram.chunk_size = 3221225472";
        assert_eq!(
            parse(&format!("{large}\ntelegram.backend = 'grammers'"))?
                .telegram
                .chunk_size,
            3 * 1024 * 1024 * 1024
        );
        for invalid in [
            large,
            "telegram.timeout_secs = 0",
            "telegram.delete_backend = 'automatic'",
            "gc.multipart_ttl_hours = 0",
            "packing.idle_secs = 0",
            "packing.max_age_secs = 0",
            "packing.max_pending_bytes = 0",
            "s3.region = ' '",
            "s3.public_reed = []",
            "buckets.A.public_prefixes = ['']",
            "s3.allow_anonymous = true\nbuckets.A.public_read = true",
            "s3.access_key = 'missing-secret'",
            "s3.access_key = 'x'\ns3.secret_key = 'y'\n[buckets.A]\naccess_key = 'x'\nsecret_key = 'z'",
        ] {
            assert!(parse(invalid).is_err(), "{invalid}");
        }
        Ok(())
    }

    #[test]
    fn invalid_credentials_report_the_field_without_the_value() {
        let err = Config::parse("buckets.A.secret_key = 12345678", Path::new("."))
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("secret_key") && !err.contains("12345678"));
    }

    #[test]
    fn validates_telegram_api_base_url() -> Result<()> {
        assert_eq!(
            normalize_telegram_api_url("http://telegram-bot-api:8081/")?,
            "http://telegram-bot-api:8081"
        );
        assert!(normalize_telegram_api_url("telegram-bot-api:8081").is_err());
        assert!(normalize_telegram_api_url("https://api.telegram.org?x=1").is_err());
        Ok(())
    }
}

//! The TOML schema is separate from the resolved settings used by the engine.
use super::telegram::Telegram;
use super::*;
use serde::Deserialize;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Settings {
    listen: Option<SocketAddr>,
    log: Option<String>,
    data_dir: Option<PathBuf>,
    db_path: Option<PathBuf>,
    telegram: Telegram,
    buckets: BTreeMap<String, Bucket>,
    s3: S3,
    cors: Cors,
    limits: Limits,
    gc: Gc,
    packing: Packing,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct S3 {
    #[serde(deserialize_with = "secret_string")]
    access_key: Option<String>,
    #[serde(deserialize_with = "secret_string")]
    secret_key: Option<String>,
    allow_anonymous: bool,
    region: Option<String>,
    public_host: Option<String>,
    public_max_age: Option<u32>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Bucket {
    telegram: Option<Telegram>,
    packing: Option<bool>,
    #[serde(deserialize_with = "secret_string")]
    access_key: Option<String>,
    #[serde(deserialize_with = "secret_string")]
    secret_key: Option<String>,
    public_read: bool,
    public_prefixes: Vec<String>,
    public_max_age: Option<u32>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Cors {
    allowed_origins: Option<Vec<String>>,
    allowed_methods: Option<Vec<String>>,
    allowed_headers: Option<Vec<String>>,
    expose_headers: Option<Vec<String>>,
    max_age_seconds: Option<u64>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Limits {
    upload_concurrency: Option<usize>,
    download_concurrency: Option<usize>,
    max_object_size: Option<i64>,
    max_spool_bytes: Option<u64>,
    max_active_transfers: Option<usize>,
    limit_wait_secs: Option<u64>,
    upload_idle_timeout_secs: Option<u64>,
    upload_rate_bps: u64,
    download_rate_bps: u64,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Packing {
    enabled: bool,
    idle_secs: Option<u64>,
    #[serde(alias = "max_wait_secs")]
    max_age_secs: Option<u64>,
    max_pending_bytes: Option<u64>,
    // Accept files based on the previous example during upgrades.
    max_file_size: Option<u64>,
    target_size: Option<u64>,
    max_files: Option<u32>,
}

impl Packing {
    fn resolve(self) -> PackingConfig {
        if self.max_file_size.is_some() || self.target_size.is_some() || self.max_files.is_some() {
            eprintln!(
                "warning: remove max_file_size, target_size and max_files from [packing]. Packs now use telegram.chunk_size and max_pending_bytes."
            );
        }
        PackingConfig {
            enabled: self.enabled,
            idle_secs: self.idle_secs.unwrap_or(10),
            max_age_secs: self.max_age_secs.unwrap_or(60),
            max_pending_bytes: self.max_pending_bytes.unwrap_or(1024 * 1024 * 1024),
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Gc {
    interval_secs: Option<u64>,
    limit: Option<usize>,
    multipart_ttl_hours: Option<u32>,
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let input = std::fs::read_to_string(path)
            .with_context(|| format!("read configuration {}", path.display()))?;
        Self::parse(&input, path.parent().unwrap_or(Path::new(".")))
            .with_context(|| format!("invalid configuration {}", path.display()))
    }

    pub(crate) fn parse(input: &str, base: &Path) -> Result<Self> {
        let settings: Settings = toml::from_str(input).map_err(|mut error| {
            // Keep the location and field name without echoing a line of secrets.
            let line = error.span().map_or(1, |span| {
                1 + input.as_bytes()[..span.start]
                    .iter()
                    .filter(|&&c| c == b'\n')
                    .count()
            });
            error.set_input(None);
            anyhow::anyhow!("line {line}: {error}")
        })?;
        settings.resolve(base)
    }
}

impl Settings {
    fn resolve(self, base: &Path) -> Result<Config> {
        let data_dir = base.join(self.data_dir.unwrap_or_else(|| "data".into()));
        let db_path = self
            .db_path
            .map(|p| base.join(p))
            .unwrap_or_else(|| data_dir.join("tg2s3.sqlite3"));
        let upload_concurrency = self.limits.upload_concurrency.unwrap_or(4);
        let download_concurrency = self.limits.download_concurrency.unwrap_or(16);
        let pool_size = upload_concurrency
            .saturating_add(download_concurrency)
            .max(8);
        let telegram =
            self.telegram
                .resolve(&Telegram::default(), base, &data_dir, "", pool_size)?;
        let mut auth = crate::auth::SigV4::new(
            self.s3
                .region
                .as_deref()
                .unwrap_or("us-east-1")
                .trim()
                .to_owned(),
        );
        auth.add_key(self.s3.access_key, self.s3.secret_key, None)
            .context("s3")?;
        let mut buckets = BTreeMap::new();
        for (name, bucket) in self.buckets {
            validate_bucket_name(&name)?;
            auth.add_key(bucket.access_key, bucket.secret_key, Some(&name))
                .with_context(|| format!("bucket {name}"))?;
            let storage = bucket
                .telegram
                .map(|tg| tg.resolve(&self.telegram, base, &data_dir, &name, pool_size))
                .transpose()
                .with_context(|| format!("bucket {name}"))?;
            buckets.insert(
                name,
                BucketConfig {
                    telegram: storage,
                    packing: bucket.packing.unwrap_or(self.packing.enabled),
                    public_read: bucket.public_read,
                    public_prefixes: bucket.public_prefixes,
                    public_max_age: bucket
                        .public_max_age
                        .or(self.s3.public_max_age)
                        .unwrap_or(300),
                },
            );
        }
        let config = Config {
            data_dir,
            db_path,
            listen: self.listen.unwrap_or(([127, 0, 0, 1], 9000).into()),
            log: self.log.unwrap_or_else(|| "info".into()),
            adopt_legacy_storage: false,
            packing: self.packing.resolve(),
            telegram,
            upload_concurrency,
            download_concurrency,
            buckets,
            auth,
            allow_anonymous: self.s3.allow_anonymous,
            public_host: normalize_public_host(self.s3.public_host)?,
            cors: self.cors.resolve(),
            gc_interval: self.gc.interval_secs.unwrap_or(300),
            gc_limit: self.gc.limit.unwrap_or(100),
            multipart_ttl_hours: self
                .gc
                .multipart_ttl_hours
                .unwrap_or(DEFAULT_MULTIPART_TTL_HOURS),
            max_object_size: self
                .limits
                .max_object_size
                .unwrap_or(DEFAULT_MAX_OBJECT_SIZE),
            max_spool_bytes: self
                .limits
                .max_spool_bytes
                .unwrap_or(DEFAULT_MAX_SPOOL_BYTES),
            max_active_transfers: self.limits.max_active_transfers.unwrap_or(16),
            limit_wait_secs: self.limits.limit_wait_secs.unwrap_or(5),
            upload_idle_timeout_secs: self.limits.upload_idle_timeout_secs.unwrap_or(300),
            upload_rate_bps: self.limits.upload_rate_bps,
            download_rate_bps: self.limits.download_rate_bps,
        };
        config.validate()?;
        Ok(config)
    }
}

impl Cors {
    fn resolve(self) -> CorsConfiguration {
        let mut cors = CorsConfiguration::default();
        let rule = &mut cors.rules[0];
        if let Some(origins) = self.allowed_origins {
            rule.allowed_origins = origins;
        }
        if let Some(methods) = self.allowed_methods {
            rule.allowed_methods = methods
                .into_iter()
                .map(|v| v.to_ascii_uppercase())
                .collect();
        }
        if let Some(headers) = self.allowed_headers {
            rule.allowed_headers = headers;
        }
        if let Some(expose) = self.expose_headers {
            rule.expose_headers = expose;
        }
        if self.max_age_seconds.is_some() {
            rule.max_age_seconds = self.max_age_seconds;
        }
        cors
    }
}

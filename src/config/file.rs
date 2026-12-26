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
    database: database::Settings,
    telegram: Telegram,
    stores: BTreeMap<String, Telegram>,
    routes: BTreeMap<String, Route>,
    buckets: BTreeMap<String, Bucket>,
    s3: S3,
    cors: Cors,
    transfer: Transfer,
    lifecycle: Lifecycle,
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
struct Transfer {
    max_concurrent_uploads: Option<usize>,
    max_concurrent_downloads: Option<usize>,
    max_object_size: Option<i64>,
    upload_spool_limit: Option<u64>,
    max_concurrent_transfers: Option<usize>,
    max_wait_secs: Option<u64>,
    upload_idle_timeout_secs: Option<u64>,
    upload_rate_bps: u64,
    download_rate_bps: u64,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Packing {
    enabled: bool,
    idle_secs: Option<u64>,
    max_age_secs: Option<u64>,
    max_pending_bytes: Option<u64>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Lifecycle {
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
    // Old dedicated bindings and session paths use the bucket name.
    fn import_legacy_routes(&mut self) -> Result<()> {
        for (name, bucket) in &mut self.buckets {
            if bucket.telegram.is_none() && bucket.packing.is_none() {
                continue;
            }
            if self.routes.contains_key(name) {
                bail!("move buckets.{name} storage and packing settings to routes.{name}");
            }
            let mut route = Route {
                store: None,
                packing: bucket.packing,
            };
            if let Some(settings) = bucket.telegram.take() {
                if self.stores.insert(name.clone(), settings).is_some() {
                    bail!("buckets.{name}.telegram conflicts with stores.{name}");
                }
                route.store = Some(name.clone());
            }
            self.routes.insert(name.clone(), route);
        }
        Ok(())
    }

    fn resolve(mut self, base: &Path) -> Result<Config> {
        self.import_legacy_routes()?;
        let data_dir = base.join(self.data_dir.unwrap_or_else(|| "data".into()));
        let database = self.database.resolve(base, &data_dir)?;
        let max_concurrent_uploads = self.transfer.max_concurrent_uploads.unwrap_or(4);
        let max_concurrent_downloads = self.transfer.max_concurrent_downloads.unwrap_or(16);
        let pool_size = max_concurrent_uploads
            .saturating_add(max_concurrent_downloads)
            .max(8);
        let telegram =
            self.telegram
                .resolve(&Telegram::default(), base, &data_dir, "", pool_size)?;
        let mut auth = crate::auth::KeyStore::new(
            self.s3
                .region
                .as_deref()
                .unwrap_or("us-east-1")
                .trim()
                .parse()
                .context("s3.region")?,
        );
        auth.add_key(self.s3.access_key, self.s3.secret_key, None)
            .context("s3")?;
        let mut buckets = BTreeMap::new();
        for (name, bucket) in self.buckets {
            validate_bucket_name(&name)?;
            auth.add_key(bucket.access_key, bucket.secret_key, Some(&name))
                .with_context(|| format!("bucket {name}"))?;
            buckets.insert(
                name,
                BucketConfig {
                    public_read: bucket.public_read,
                    public_prefixes: bucket.public_prefixes,
                    public_max_age: bucket
                        .public_max_age
                        .or(self.s3.public_max_age)
                        .unwrap_or(300),
                },
            );
        }
        let stores = routing::resolve_stores(
            self.stores,
            &self.routes,
            &self.telegram,
            base,
            &data_dir,
            pool_size,
        )?;
        let config = Config {
            data_dir,
            database,
            listen: self.listen.unwrap_or(([127, 0, 0, 1], 9000).into()),
            log: self.log.unwrap_or_else(|| "info".into()),
            packing: PackingConfig {
                enabled: self.packing.enabled,
                idle_secs: self.packing.idle_secs.unwrap_or(10),
                max_age_secs: self.packing.max_age_secs.unwrap_or(60),
                max_pending_bytes: self.packing.max_pending_bytes.unwrap_or(1024 * 1024 * 1024),
            },
            telegram,
            stores,
            routes: self.routes,
            max_concurrent_uploads,
            max_concurrent_downloads,
            buckets,
            auth,
            allow_anonymous: self.s3.allow_anonymous,
            public_host: normalize_public_host(self.s3.public_host)?,
            cors: self.cors.resolve(),
            gc_interval: self.lifecycle.interval_secs.unwrap_or(300),
            gc_limit: self.lifecycle.limit.unwrap_or(100),
            multipart_ttl_hours: self
                .lifecycle
                .multipart_ttl_hours
                .unwrap_or(DEFAULT_MULTIPART_TTL_HOURS),
            max_object_size: self
                .transfer
                .max_object_size
                .unwrap_or(DEFAULT_MAX_OBJECT_SIZE),
            upload_spool_limit: self
                .transfer
                .upload_spool_limit
                .unwrap_or(DEFAULT_MAX_SPOOL_BYTES),
            max_concurrent_transfers: self.transfer.max_concurrent_transfers.unwrap_or(16),
            max_wait_secs: self.transfer.max_wait_secs.unwrap_or(5),
            upload_idle_timeout_secs: self.transfer.upload_idle_timeout_secs.unwrap_or(300),
            upload_rate_bps: self.transfer.upload_rate_bps,
            download_rate_bps: self.transfer.download_rate_bps,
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

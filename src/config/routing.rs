//! Deployment routes choose a write destination. They never create S3 buckets.
use super::telegram::Telegram;
use super::{Config, TelegramConfig, validate_bucket_name};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub store: Option<String>,
    pub packing: Option<bool>,
}

pub(super) fn resolve_stores(
    stores: BTreeMap<String, Telegram>,
    routes: &BTreeMap<String, Route>,
    defaults: &Telegram,
    base: &Path,
    data_dir: &Path,
    pool_size: usize,
) -> Result<BTreeMap<String, TelegramConfig>> {
    for (bucket, route) in routes {
        validate_bucket_name(bucket)?;
        if let Some(name) = &route.store {
            ensure!(
                stores.contains_key(name),
                "routes.{bucket}.store references unknown store {name:?}"
            );
        }
    }
    stores
        .into_iter()
        .map(|(name, settings)| {
            // Store names also appear in the default MTProto session filename.
            ensure!(
                !name.is_empty()
                    && name.len() <= 128
                    && name
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c)),
                "invalid store name {name:?}"
            );
            let store = settings
                .resolve(defaults, base, data_dir, &name, pool_size)
                .with_context(|| format!("stores.{name}"))?;
            Ok((name, store))
        })
        .collect()
}

impl Config {
    pub(crate) fn pack_bucket(&self, bucket: &str) -> bool {
        self.routes
            .get(bucket)
            .and_then(|r| r.packing)
            .unwrap_or(self.packing.enabled)
    }

    pub(crate) fn packing_enabled(&self) -> bool {
        self.packing.enabled || self.routes.values().any(|r| r.packing == Some(true))
    }

    pub(crate) fn default_store(&self) -> Option<&TelegramConfig> {
        (self.telegram.chat_id != 0 && !self.telegram.bot_token.is_empty())
            .then_some(&self.telegram)
    }

    pub(crate) fn storages(&self) -> impl Iterator<Item = (&str, &TelegramConfig)> {
        self.default_store()
            .map(|tg| ("", tg))
            .into_iter()
            .chain(self.stores.iter().map(|(name, tg)| (name.as_str(), tg)))
    }

    pub fn require_telegram(&self) -> Result<()> {
        if self.default_store().is_some()
            || self.stores.is_empty()
            || self.routes.values().any(|r| r.store.is_none())
        {
            self.telegram
                .require_telegram()
                .context("default Telegram storage")?;
        }
        for (name, storage) in &self.stores {
            storage
                .require_telegram()
                .with_context(|| format!("Telegram storage {name:?}"))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn named_stores_inherit_defaults_without_sharing_sessions() -> Result<()> {
        let config = Config::parse(
            r#"
            [telegram]
            chat_id = -1
            bot_token = "fixture"
            [stores.media]
            chat_id = -2
            [routes.images]
            store = "media"
            packing = true
            [routes."video.files"]
            store = "media"
        "#,
            Path::new("/srv"),
        )?;
        config.require_telegram()?;
        assert_eq!(config.storages().count(), 2);
        assert!(config.pack_bucket("images"));
        assert!(!config.pack_bucket("video.files"));
        let media = &config.stores["media"];
        assert_eq!(media.bot_token, "fixture");
        assert_eq!(
            media.mtproto_session_file,
            Path::new("/srv/data/mtproto.media.session.sqlite3")
        );
        Ok(())
    }

    #[test]
    fn unknown_and_conflicting_routes_are_configuration_errors() {
        for input in [
            "routes.photos.store = 'missing'",
            "routes.photos.store = ''",
            "routes.photos.typo = true",
            "stores.'../test'.chat_id = -1",
            "routes.'Bad Name'.packing = true",
            "routes.photos.packing = true\nbuckets.photos.packing = false",
            "stores.photos.chat_id = -1\nbuckets.photos.telegram.chat_id = -2",
        ] {
            assert!(Config::parse(input, Path::new(".")).is_err(), "{input}");
        }
    }
}

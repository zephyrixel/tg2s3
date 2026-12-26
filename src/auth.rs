use anyhow::{Result, bail};
use s3s::auth::{S3Auth, SecretKey};
use std::collections::BTreeMap;

#[derive(Clone)]
struct Credential {
    secret: SecretKey,
    bucket: Option<String>,
}

#[derive(Clone)]
pub struct KeyStore {
    keys: BTreeMap<String, Credential>,
    pub region: s3s::region::Region,
}

impl KeyStore {
    pub(crate) fn new(region: s3s::region::Region) -> Self {
        Self {
            keys: BTreeMap::new(),
            region,
        }
    }

    pub(crate) fn add_key(
        &mut self,
        access: Option<String>,
        secret: Option<String>,
        bucket: Option<&str>,
    ) -> Result<()> {
        let (access, secret) = match (access, secret) {
            (None, None) => return Ok(()),
            (Some(key), Some(secret)) if !key.trim().is_empty() && !secret.trim().is_empty() => {
                (key, secret)
            }
            _ => bail!("access_key and secret_key must be configured together"),
        };
        let credential = Credential {
            secret: SecretKey::from(secret),
            bucket: bucket.map(str::to_owned),
        };
        if self.keys.insert(access, credential).is_some() {
            bail!("S3 access keys must be unique");
        }
        Ok(())
    }

    pub(crate) fn has_keys(&self) -> bool {
        !self.keys.is_empty()
    }

    pub(crate) fn bucket_for_access_key(&self, access_key: &str) -> Option<&str> {
        self.keys
            .get(access_key)
            .and_then(|credential| credential.bucket.as_deref())
    }
}

#[async_trait::async_trait]
impl S3Auth for KeyStore {
    async fn get_secret_key(&self, access_key: &str) -> s3s::S3Result<SecretKey> {
        self.keys
            .get(access_key)
            .map(|key| key.secret.clone())
            .ok_or_else(|| s3s::s3_error!(InvalidAccessKeyId))
    }
}

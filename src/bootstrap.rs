use crate::block_store::Stores;
use crate::config::Config;
use crate::db::Db;
use crate::engine::{Engine, StorageInspection};
use crate::model::TelegramBackend;
use crate::telegram::TelegramClient;
use anyhow::{Context, Result, ensure};
use std::collections::HashMap;
use std::sync::Arc;

pub async fn inspect(config: &Config) -> Result<StorageInspection> {
    Ok(StorageInspection {
        catalog: Db::inspect(&config.db_path).await?,
        spool_bytes: crate::transfer::spool_bytes(&config.data_dir).await?,
    })
}

pub async fn prepare(config: Config) -> Result<Engine> {
    tracing::info!(
        data_dir = %config.data_dir.display(),
        database = %config.db_path.display(),
        buckets = ?config.buckets.keys(),
        upload_concurrency = config.upload_concurrency,
        download_concurrency = config.download_concurrency,
        max_object_size = config.max_object_size,
        max_active_transfers = config.max_active_transfers,
        "configuration validated"
    );
    let db = Db::open(&config.db_path).await?;
    let (stale_spools, retained_spool_bytes) =
        crate::transfer::cleanup_stale_spools(&config.data_dir).await?;
    if stale_spools > 0 || retained_spool_bytes > 0 {
        tracing::info!(
            stale_spools,
            retained_spool_bytes,
            "checked upload spool volume"
        );
    }
    db.verify_integrity().await?;
    let stores = connect_stores(&config, &db).await?;
    for bucket in config.buckets.keys() {
        db.create_bucket(bucket).await?;
    }
    Ok(Engine::new(config, db, stores, retained_spool_bytes))
}

async fn connect_stores(config: &Config, db: &Db) -> Result<Stores> {
    let mut required: HashMap<_, _> = db.required_stores().await?.into_iter().collect();
    let mut identities = Vec::new();
    let mut clients = Vec::new();
    for (name, settings) in config.storages() {
        let has_grammers = required.remove(name).unwrap_or(false);
        let client = TelegramClient::connect(
            settings,
            has_grammers || settings.backend == TelegramBackend::Grammers,
        )
        .await
        .with_context(|| format!("connect Telegram storage {name:?}"))?;
        let check = client
            .verify()
            .await
            .with_context(|| format!("verify Telegram storage {name:?}"))?;
        tracing::info!(storage = name, chat = %check.title, backend = %settings.backend,
            chunk_size = settings.chunk_size, "Telegram storage verified");
        identities.push((name, check.bot_id, settings.chat_id));
        clients.push((name, settings, Arc::new(client)));
    }
    ensure!(
        required.is_empty(),
        "restore Telegram settings for referenced storages {:?} (empty name is global)",
        required.keys()
    );
    let ids = db
        .bind_stores(&identities, config.adopt_legacy_storage)
        .await?;
    let mut stores = Stores::default();
    for ((name, settings, client), id) in clients.into_iter().zip(ids) {
        stores.insert(name, id, settings, client);
    }
    Ok(stores)
}

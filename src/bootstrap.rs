use crate::config::Config;
use crate::db::Db;
use crate::engine::{Engine, StorageInspection};
use crate::model::TelegramBackend;
use crate::telegram::TelegramClient;
use anyhow::Result;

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
        buckets = ?config.init_buckets,
        local_bot_api = config.local_bot_api,
        telegram_backend = %config.telegram_backend,
        chunk_size = config.chunk_size,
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
    let enable_grammers = config.telegram_backend == TelegramBackend::Grammers
        || db.has_backend(TelegramBackend::Grammers).await?;
    let telegram = TelegramClient::connect(&config, enable_grammers).await?;
    let check = telegram.verify().await?;
    db.bind_storage(check.bot_id, config.chat_id, config.adopt_legacy_storage)
        .await?;
    tracing::info!(chat = %check.title, kind = %check.kind, "Telegram storage chat verified");
    for bucket in &config.init_buckets {
        db.create_bucket(bucket).await?;
    }
    Ok(Engine::new(
        config,
        db,
        std::sync::Arc::new(telegram),
        retained_spool_bytes,
    ))
}

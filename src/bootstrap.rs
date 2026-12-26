use crate::block_store::{BlockReason, Stores, deletion_route};
use crate::config::{Config, TelegramConfig};
use crate::db::{CatalogSnapshot, Db, StoreUsage};
use crate::engine::{Engine, StorageInspection};
use crate::model::{GarbageRecord, TelegramBackend};
use crate::telegram::{ChatCheck, TelegramClient};
use anyhow::{Context, Result, ensure};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

pub async fn inspect(snapshot: &CatalogSnapshot) -> Result<StorageInspection> {
    Ok(StorageInspection {
        catalog: snapshot.stats().await?,
        packs: snapshot.pack_stats().await?,
    })
}

/// Preview the same due candidates and local routing decisions as live GC.
/// Verifying credentials or protocol availability would require remote I/O.
pub async fn preview_gc(config: &Config, limit: usize) -> Result<Vec<(GarbageRecord, String)>> {
    let snapshot = CatalogSnapshot::connect(&config.database).await?;
    let mut stores = HashMap::new();
    for (id, name, chat_id) in snapshot.bindings().await? {
        let settings = if name.is_empty() {
            config.default_store()
        } else {
            config.stores.get(&name)
        };
        if let Some(settings) = settings {
            stores.insert(id, (chat_id, settings));
        }
    }
    let now = crate::engine::now();
    let mut result = Vec::new();
    for job in snapshot.due(now, limit).await? {
        let action = match stores.get(&job.message.storage_id) {
            Some((chat, settings)) if *chat == settings.chat_id => {
                match deletion_route(&job, *chat, settings.cleanup_backend, now) {
                    Ok(backend) => format!("delete via {backend}"),
                    Err(reason) => format!("block {}", reason.as_str()),
                }
            }
            Some(_) => "block identity_mismatch".to_string(),
            None => "block backend_unavailable (missing storage configuration)".to_string(),
        };
        result.push((job, action));
    }
    Ok(result)
}

pub async fn prepare(config: Config) -> Result<Engine> {
    config.require_telegram()?;
    tracing::info!(
        data_dir = %config.data_dir.display(),
        database = %config.database,
        routes = ?config.routes.keys(),
        max_concurrent_uploads = config.max_concurrent_uploads,
        max_concurrent_downloads = config.max_concurrent_downloads,
        max_object_size = config.max_object_size,
        max_concurrent_transfers = config.max_concurrent_transfers,
        "configuration validated"
    );
    let db = Db::connect(&config).await?;
    db.verify_integrity().await?;
    let stores = connect_stores(&config, &db).await?;
    Ok(Engine::new(config, db, stores))
}

async fn connect_stores(config: &Config, db: &Db) -> Result<Stores> {
    let mut required = db.required_stores().await?;
    let mut identities = Vec::new();
    let mut clients = Vec::new();
    for (name, settings) in config.storages() {
        let usage = required.remove(name).unwrap_or_default();
        let (mut client, check) = TelegramClient::connect(settings)
            .await
            .with_context(|| format!("verify Telegram storage {name:?}"))?;
        let issues = verify_protocols(name, &mut client, &check, settings, &usage)
            .await
            .with_context(|| format!("verify existing storage {name:?}"))?;
        identities.push((name, check.bot_id, settings.chat_id));
        clients.push((name, settings, check, Arc::new(client), issues));
    }
    // A retired store with only queued deletes can stay offline. Never
    // route its messages through another bucket or the default client.
    let mut stores = Stores::default();
    stores.paced = config.packing_enabled() || db.packs.bytes().await != 0;
    for (name, usage) in required {
        ensure!(
            usage.reads.is_empty() && !usage.has_attempts && !usage.has_uploads,
            "restore Telegram settings for referenced storage {name:?} (empty name is global)"
        );
        tracing::warn!(
            storage = name,
            storage_id = usage.id,
            "missing Telegram cleanup settings"
        );
        stores.offline.insert(usage.id, name);
    }
    let ids = db.bind_stores(&identities).await?;
    let bindings: HashMap<_, _> = identities
        .iter()
        .map(|&(name, _, _)| name)
        .zip(ids.iter().copied())
        .collect();
    for (bucket, route) in &config.routes {
        if let Some(name) = &route.store {
            stores
                .routes
                .insert(bucket.clone(), bindings[name.as_str()]);
        }
    }
    for ((name, settings, check, client, issues), id) in clients.into_iter().zip(ids) {
        tracing::info!(
            storage = name,
            storage_id = id,
            chat = check.title,
            backend = %settings.backend,
            document_size = settings.document_size,
            "Telegram storage verified"
        );
        stores.insert(id, &check, settings, client, issues);
    }
    Ok(stores)
}

async fn verify_protocols(
    storage: &str,
    client: &mut TelegramClient,
    check: &ChatCheck,
    settings: &TelegramConfig,
    usage: &StoreUsage,
) -> Result<HashMap<TelegramBackend, BlockReason>> {
    let other = match settings.backend {
        TelegramBackend::BotApi => TelegramBackend::Grammers,
        TelegramBackend::Grammers => TelegramBackend::BotApi,
    };
    let needs_delete = |backend| {
        usage
            .cleanup
            .iter()
            .copied()
            .chain([settings.backend])
            .any(|original| settings.cleanup_backend.resolve(original) == backend)
    };
    let mut issues = HashMap::new();
    let mut block = |backend, reason: BlockReason, error: Option<anyhow::Error>| {
        tracing::warn!(
            storage, %backend, reason = reason.as_str(),
            error = error.as_ref().map(crate::diagnostic),
            "affected Telegram deletes will be blocked"
        );
        issues.insert(backend, reason);
    };
    if needs_delete(settings.backend) && !check.can_delete {
        block(settings.backend, BlockReason::PermissionDenied, None);
    }
    let read = usage.reads.contains(&other);
    let delete = needs_delete(other);
    if read || delete {
        let verify = client.enable(settings, other, Some(check.bot_id));
        let secondary = if read {
            Ok(verify
                .await
                .with_context(|| format!("verify existing {other} blocks"))?)
        } else {
            // A secondary protocol needed only for cleanup must not stall startup.
            tokio::time::timeout(
                Duration::from_secs(settings.request_timeout_secs.min(15)),
                verify,
            )
            .await
            .context("cleanup protocol verification timed out")
            .and_then(|result| result)
        };
        match secondary {
            Ok(check) if delete && !check.can_delete => {
                block(other, BlockReason::PermissionDenied, None);
            }
            Ok(_) => {}
            Err(error) => block(other, BlockReason::Unavailable, Some(error)),
        }
    }
    Ok(issues)
}

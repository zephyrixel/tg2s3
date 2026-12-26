use super::*;
use crate::bootstrap::prepare;
use crate::model::{
    CompletionRequest, DeleteTarget, ObjectKey, RequestedPart, VersionSelector, Versioning,
};
use crate::request_error::RequestError;

fn body(bytes: &'static [u8]) -> UploadInput {
    UploadInput::new(
        write_bytes(Bytes::from_static(bytes)),
        Some(bytes.len() as i64),
    )
}

#[tokio::test]
async fn routes_do_not_provision_buckets_and_uploads_keep_their_store() -> Result<()> {
    switch_routes(None).await
}

postgres_test!(postgres_switch_routes, switch_routes);

async fn switch_routes(postgres: Option<url::Url>) -> Result<()> {
    let dir = tempdir()?;
    let (a, primary) = mock_server().await?;
    let (b, archive) = mock_server().await?;
    let mut config = Config::parse(
        &format!(
            r#"
        telegram.bot_token = "test"
        [stores.primary]
        chat_id = -100
        bot_api.endpoint = "http://{a}"
        [stores.archive]
        chat_id = -200
        bot_api.endpoint = "http://{b}"
        [routes.photos]
        store = "primary"
        [routes.images]
        store = "primary"
        "#
        ),
        dir.path(),
    )?;
    if let Some(url) = postgres {
        config.database = crate::config::Database::Postgres(url);
    }
    let engine = prepare(config.clone()).await?;
    assert!(engine.list_buckets(None, "", "", 1).await?.is_empty());
    let denied = engine.create_bucket("unmapped").await.unwrap_err();
    assert_eq!(denied.downcast_ref(), Some(&RequestError::AccessDenied));
    assert!(!engine.db.bucket_exists("unmapped").await?);
    engine.create_bucket("photos").await?;
    engine.create_bucket("images").await?;
    assert!(std::ptr::eq(
        engine.stores.for_bucket("photos")?,
        engine.stores.for_bucket("images")?,
    ));
    engine.delete_bucket("images", true).await?;
    engine.set_versioning("photos", Versioning::Enabled).await?;
    let owner = engine.owner_id().to_owned();
    let metadata = UploadMetadata {
        tags: [("origin".into(), "primary".into())].into(),
        ..Default::default()
    };
    let id = engine.create_multipart("photos", "old", metadata).await?;
    engine.db.pool().close().await;
    drop(engine);

    config.routes.get_mut("photos").unwrap().store = Some("archive".into());
    let mut missing = config.clone();
    missing.routes.remove("images");
    missing.stores.remove("primary");
    // Even an upload that has not sent a single part pins its target.
    let error = prepare(missing)
        .await
        .err()
        .context("missing store accepted")?;
    assert!(error.to_string().contains("primary"), "{error}");
    let engine = prepare(config).await?;
    assert_eq!(engine.owner_id(), owner);
    assert!(!engine.db.bucket_exists("images").await?);
    let part = engine
        .upload_part("photos", "old", &id, 1, body(b"first"))
        .await?;
    assert_eq!(part.blocks[0].chat_id, -100);
    let source = engine
        .put_object(
            "photos",
            "new",
            body(b"saved"),
            Default::default(),
            Default::default(),
        )
        .await?;
    assert_eq!(source.blocks[0].chat_id, -200);
    let (replacement, _) = engine
        .copy_part(
            "photos",
            "old",
            &id,
            1,
            crate::model::ObjectKey::current("photos", "new"),
            |h| Ok(0..h.size),
        )
        .await?;
    assert_eq!(replacement.blocks[0].chat_id, -100);
    let request = CompletionRequest {
        parts: vec![RequestedPart {
            number: 1,
            etag: replacement.etag,
            checksum: None,
        }],
        checksum: None,
        kind: None,
        size: None,
    };
    engine
        .complete_multipart("photos", "old", &id, &request, &Default::default())
        .await?;
    let current = ObjectKey::current("photos", "old");
    let (old, tags) = engine.tagged_object(current).await?;
    assert_eq!(tags["origin"], "primary");
    engine
        .delete_object("photos", "old", &Default::default())
        .await?;
    let origin = ObjectKey {
        bucket: "photos",
        key: "old",
        version: VersionSelector::Exact(old.version_id.unwrap()),
    };
    engine
        .copy_object(
            (origin, &old),
            "photos",
            "old",
            UploadMetadata {
                tags,
                ..Default::default()
            },
            &Default::default(),
        )
        .await?;
    let copied = engine.get_object("photos", "old").await?;
    assert_eq!(engine.tagged_object(current).await?.1["origin"], "primary");
    assert_eq!(copied.blocks[0].chat_id, -200);
    assert_eq!(primary.files.lock().unwrap().len(), 2);
    assert_eq!(archive.files.lock().unwrap().len(), 2);
    engine.run_gc(10).await?;
    assert_eq!(
        primary
            .delete_count
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(engine.head_object(origin, None).await?.etag, old.etag);
    engine
        .delete_target(
            "photos",
            DeleteTarget {
                key: "old".into(),
                version: origin.version,
                condition: Default::default(),
            },
        )
        .await?;
    engine.run_gc(10).await?;
    assert_eq!(
        primary
            .delete_count
            .load(std::sync::atomic::Ordering::SeqCst),
        2
    );
    assert_eq!(
        archive
            .delete_count
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    Ok(())
}

#[tokio::test]
async fn expired_upload_does_not_require_a_retired_store() -> Result<()> {
    expired_upload(None).await
}

postgres_test!(postgres_expired_upload, expired_upload);

async fn expired_upload(postgres: Option<url::Url>) -> Result<()> {
    let dir = tempdir()?;
    let (address, telegram) = mock_server().await?;
    let mut config = Config::parse(
        &format!(
            r#"
            telegram.bot_token = "test"
            telegram.bot_api.endpoint = "http://{address}"
            telegram.chat_id = -100
            stores.old.chat_id = -200
            routes.photos.store = "old"
            "#
        ),
        dir.path(),
    )?;
    if let Some(url) = postgres {
        config.database = crate::config::Database::Postgres(url);
    }
    let engine = prepare(config.clone()).await?;
    engine.create_bucket("photos").await?;
    let id = engine
        .create_multipart("photos", "key", Default::default())
        .await?;
    sqlx::query("UPDATE multipart_uploads SET expires_at = unixepoch() WHERE upload_id = $1")
        .bind(&id)
        .execute(engine.db.pool())
        .await?;
    engine.db.pool().close().await;
    drop(engine);

    // The catalog still contains the expired row until the next GC pass.
    config.routes.clear();
    config.stores.clear();
    let engine = prepare(config).await?;
    let error = engine
        .upload_part("photos", "key", &id, 1, body(b"late"))
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref(),
        Some(&RequestError::NoSuchUpload),
        "{error}"
    );
    assert!(telegram.files.lock().unwrap().is_empty());
    assert!(engine.abort_multipart("photos", "key", &id).await?);
    Ok(())
}

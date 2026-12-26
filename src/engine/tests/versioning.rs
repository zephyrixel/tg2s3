//! Data ownership across versions, concurrent writers and bucket recreation.
use super::*;
use crate::model::{DeleteTarget, ObjectKey, VersionId, VersionSelector, Versioning};
use crate::request_error::RequestError;
use s3s::dto::ETagCondition;

async fn setup(
    url: Option<url::Url>,
    packing: bool,
) -> Result<(tempfile::TempDir, Engine, MockState)> {
    let (address, mock) = mock_server().await?;
    let dir = tempdir()?;
    let mut config = Config::parse(
        &format!(
            r#"
        s3.allow_anonymous=true
        packing.enabled={packing}
        [telegram]
        bot_token="test"
        chat_id=-100
        [telegram.bot_api]
        endpoint="http://{address}"
    "#
        ),
        dir.path(),
    )?;
    if let Some(url) = url {
        config.database = crate::config::Database::Postgres(url);
    }
    let engine = crate::bootstrap::prepare(config).await?;
    engine.create_bucket("photos").await?;
    engine.set_versioning("photos", Versioning::Enabled).await?;
    Ok((dir, engine, mock))
}

fn input(bytes: &'static [u8]) -> UploadInput {
    UploadInput::new(
        write_bytes(Bytes::from_static(bytes)),
        Some(bytes.len() as i64),
    )
}

fn exact(version: VersionId) -> ObjectKey<'static> {
    ObjectKey {
        bucket: "photos",
        key: "file",
        version: VersionSelector::Exact(version),
    }
}

async fn remove(engine: &Engine, version: VersionId) -> Result<()> {
    let deleted = engine
        .delete_target(
            "photos",
            DeleteTarget {
                key: "file".into(),
                condition: Default::default(),
                version: VersionSelector::Exact(version),
            },
        )
        .await?;
    assert!(deleted.removed);
    Ok(())
}

#[tokio::test]
async fn sqlite_version_ownership() -> Result<()> {
    version_ownership(None).await
}

postgres_test!(postgres_version_ownership, version_ownership);

async fn version_ownership(url: Option<url::Url>) -> Result<()> {
    let (_dir, engine, mock) = setup(url, false).await?;
    let create = |data| {
        engine.put_object(
            "photos",
            "file",
            input(data),
            Default::default(),
            ObjectCondition {
                if_none_match: Some(ETagCondition::Any),
                ..Default::default()
            },
        )
    };
    let (a, b) = tokio::join!(create(b"payload"), create(b"payload"));
    let (version, err) = match (a, b) {
        (Ok(v), Err(e)) | (Err(e), Ok(v)) => (v.version_id.unwrap(), e),
        _ => panic!("one conditional write must succeed"),
    };
    assert_eq!(err.downcast_ref(), Some(&RequestError::PreconditionFailed));
    let stats = engine.db.stats().await?;
    assert_eq!(
        (
            stats.visible_objects,
            stats.historical_objects,
            stats.version_anomalies
        ),
        (1, 0, 0)
    );
    engine.run_gc(10).await?;
    engine
        .delete_object("photos", "file", &Default::default())
        .await?;
    let origin = exact(version);
    let source = engine.head_object(origin, None).await?;
    let sent = mock.files.lock().unwrap().len();
    let copy = engine
        .copy_object(
            (origin, &source),
            "photos",
            "file",
            UploadMetadata {
                object: source.metadata.clone(),
                ..Default::default()
            },
            &Default::default(),
        )
        .await?;
    assert_eq!(mock.files.lock().unwrap().len(), sent);
    let stats = engine.db.stats().await?;
    assert_eq!(
        (
            stats.visible_objects,
            stats.historical_objects,
            stats.delete_markers,
            stats.shared_blocks
        ),
        (1, 1, 1, 1)
    );
    let read = engine.open_read(origin, None, |h| Ok(0..h.size)).await?;
    remove(&engine, version).await?;
    assert_eq!(engine.db.stats().await?.gc_pending, 0);
    remove(&engine, copy.version_id.unwrap()).await?;
    assert_eq!(engine.run_gc(10).await?.skipped, 1);
    assert_eq!(
        engine
            .range_stream(read)
            .try_collect::<Vec<_>>()
            .await?
            .concat(),
        b"payload"
    );
    assert_eq!(engine.run_gc(10).await?.completed, 1);
    let error = engine.delete_bucket("photos", true).await.unwrap_err();
    assert_eq!(error.downcast_ref(), Some(&RequestError::BucketNotEmpty));
    // A current marker still protects the key. Anonymous access cannot choose a version.
    let app = crate::s3::router(engine.clone());
    use tower::ServiceExt;
    for path in [
        "/photos?versions",
        "/photos?versioning",
        "/photos/file?versionId=null",
    ] {
        let r = app
            .clone()
            .oneshot(Request::get(path).body(Body::empty())?)
            .await?;
        assert_eq!(r.status(), StatusCode::FORBIDDEN);
    }
    let error = engine
        .head_object(ObjectKey::current("photos", "file"), None)
        .await
        .unwrap_err();
    let Some(RequestError::DeleteMarker { id, .. }) = error.downcast_ref() else {
        return Err(error);
    };
    remove(&engine, *id).await?;
    let error = engine.delete_bucket("photos", false).await.unwrap_err();
    assert_eq!(error.downcast_ref(), Some(&RequestError::AccessDenied));
    engine.delete_bucket("photos", true).await?;
    Ok(())
}

#[tokio::test]
async fn sqlite_versioned_packs() -> Result<()> {
    versioned_packs(None).await
}
postgres_test!(postgres_versioned_packs, versioned_packs);

async fn versioned_packs(url: Option<url::Url>) -> Result<()> {
    let (_dir, engine, mock) = setup(url, true).await?;
    let put = |bytes| {
        engine.put_object(
            "photos",
            "file",
            input(bytes),
            Default::default(),
            Default::default(),
        )
    };
    let a = put(b"alpha").await?;
    let b = put(b"beta").await?;
    assert_eq!(a.blocks[0].id, b.blocks[0].id);
    let origin = exact(a.version_id.unwrap());
    let labels = [("status".into(), "draft".into())].into();
    engine.set_object_tags(origin, &labels).await?;
    let (source, tags) = engine.tagged_object(origin).await?;
    assert_eq!(tags, labels);
    assert_eq!(
        engine
            .head_object(exact(b.version_id.unwrap()), None)
            .await?
            .tag_count,
        0
    );
    engine.create_bucket("archive").await?;
    engine
        .copy_object(
            (origin, &source),
            "archive",
            "file",
            UploadMetadata {
                object: source.metadata.clone(),
                tags,
                ..Default::default()
            },
            &Default::default(),
        )
        .await?;
    remove(&engine, b.version_id.unwrap()).await?;
    remove(&engine, a.version_id.unwrap()).await?;
    engine.delete_bucket("photos", true).await?;
    engine.create_bucket("photos").await?;
    assert_eq!(engine.versioning("photos").await?, Versioning::Unversioned);
    let new = put(b"new").await?;
    assert_ne!(new.blocks[0].id, a.blocks[0].id);
    assert!(mock.files.lock().unwrap().is_empty());
    for flush in [false, true] {
        if flush {
            engine.flush_packs().await?;
        }
        assert_eq!(
            engine
                .tagged_object(ObjectKey::current("archive", "file"))
                .await?
                .1,
            labels
        );
        let read = engine
            .open_read(ObjectKey::current("archive", "file"), None, |h| {
                Ok(0..h.size)
            })
            .await?;
        assert_eq!(
            engine
                .range_stream(read)
                .try_collect::<Vec<_>>()
                .await?
                .concat(),
            b"alpha"
        );
    }
    assert_eq!(engine.db.stats().await?.reference_anomalies, 0);
    Ok(())
}

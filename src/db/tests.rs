use super::Db;
use super::support::{now, validate_parts_layout};
use crate::model::{
    BlockRef, ObjectCondition, PartRecord, TelegramBackend, UploadMetadata, UploadRecord,
};
use anyhow::Result;
use sqlx::sqlite::SqliteConnectOptions;
use tempfile::tempdir;

async fn upload_exists(db: &Db, id: &str) -> Result<bool> {
    Ok(sqlx::query_scalar::<_, i32>(
        "SELECT CAST(EXISTS(SELECT 1 FROM multipart_uploads WHERE upload_id = $1) AS INTEGER)",
    )
    .bind(id)
    .fetch_one(&db.catalog.pool)
    .await?
        != 0)
}

fn block(message_id: i64, size: i64) -> BlockRef {
    BlockRef {
        id: 0,
        ordinal: 0,
        offset: 0,
        size,
        document_size: size,
        document_offset: 0,
        storage_id: 0,
        chat_id: -100,
        backend: TelegramBackend::BotApi,
        location: crate::model::BlockLocation::Telegram(crate::model::RemoteDocument {
            message_id,
            document_id: None,
            file_id: format!("file-{message_id}"),
            file_unique_id: format!("unique-{message_id}"),
            message_date: now(),
        }),
    }
}

#[test]
fn rejects_inconsistent_part_layouts() {
    let part = PartRecord {
        checksum: None,
        upload_id: "upload".to_string(),
        part_number: 1,
        size: 4,
        etag: "etag".to_string(),
        blocks: vec![block(1, 3)],
    };
    assert!(validate_parts_layout(&[part]).is_err());
}

#[tokio::test]
async fn loads_public_and_internal_part_blocks() -> Result<()> {
    let dir = tempdir()?;
    let db = Db::open(&dir.path().join("test.sqlite3")).await?;
    db.create_bucket("bucket").await?;
    let upload = UploadRecord {
        upload_id: "multipart-1".to_string(),
        bucket: "bucket".to_string(),
        key: "object".to_string(),
        metadata: UploadMetadata::default(),
        kind: "multipart".to_string(),
        created_at: now(),
    };
    db.create_upload(&upload).await?;

    let internal_source = block(0, 3);
    let internal_id = db.add_staged_block(&internal_source).await?;
    let first = block(1, 3);
    let first_id = db.add_staged_block(&first).await?;
    let second = BlockRef {
        offset: 3,
        ..block(2, 3)
    };
    let second_id = db.add_staged_block(&second).await?;
    let third = block(3, 2);
    let third_id = db.add_staged_block(&third).await?;
    let internal = BlockRef {
        id: internal_id,
        ..internal_source
    };
    db.replace_part(&upload.upload_id, 0, 3, "internal", &[internal])
        .await?;
    db.replace_part(
        &upload.upload_id,
        1,
        6,
        "one",
        &[
            BlockRef {
                id: first_id,
                offset: 0,
                ..block(1, 3)
            },
            BlockRef {
                id: second_id,
                offset: 3,
                ..second
            },
        ],
    )
    .await?;
    db.replace_part(
        &upload.upload_id,
        2,
        2,
        "two",
        &[BlockRef {
            id: third_id,
            ..third
        }],
    )
    .await?;

    let public_parts = db.get_parts(&upload.upload_id, false).await?;
    assert_eq!(public_parts.len(), 2);
    assert_eq!(public_parts[0].blocks.len(), 2);
    assert_eq!(public_parts[1].blocks.len(), 1);
    assert_eq!(db.queue_stale_blocks(now() + 1, 10).await?, 0);
    let all_parts = db.get_parts(&upload.upload_id, true).await?;
    assert_eq!(all_parts.len(), 3);
    assert_eq!(all_parts[0].part_number, 0);
    Ok(())
}

#[tokio::test]
async fn bounds_stale_scan_and_rejects_live_blocks() -> Result<()> {
    let dir = tempdir()?;
    let db = Db::open(&dir.path().join("test.sqlite3")).await?;
    let staged_id = db.add_staged_block(&block(1, 3)).await?;
    let another_staged_id = db.add_staged_block(&block(2, 3)).await?;
    assert_eq!(db.queue_stale_blocks(now() + 1, 1).await?, 1);
    assert_eq!(db.gc_candidates(now(), 10).await?[0].block_id, staged_id);

    let committed_id = db.add_staged_block(&block(3, 3)).await?;
    sqlx::query("UPDATE telegram_blocks SET state = 'committed' WHERE id = $1")
        .bind(committed_id)
        .execute(db.pool())
        .await?;
    assert_eq!(db.queue_stale_blocks(now() + 1, 10).await?, 1);
    assert_eq!(db.queue_stale_blocks(now() + 1, 10).await?, 0);
    let ids: Vec<_> = db
        .gc_candidates(now(), 10)
        .await?
        .into_iter()
        .map(|b| b.block_id)
        .collect();
    assert_eq!(ids, [staged_id, another_staged_id]);
    Ok(())
}

#[tokio::test]
async fn bot_cooldown_survives_restart_and_targeted_recovery() -> Result<()> {
    use super::{BlockedPage, CatalogSnapshot, Recovery};
    let dir = tempdir()?;
    let path = dir.path().join("gc.sqlite3");
    let db = Db::open(&path).await?;
    let stores = db
        .bind_stores(&[("", 7, -100), ("photos", 7, -200)])
        .await?;
    let first = db.add_staged_block(&block(10, 1)).await?;
    let second = db
        .add_staged_block(&BlockRef {
            storage_id: stores[1],
            chat_id: -200,
            ..block(20, 1)
        })
        .await?;
    let t = now() + 60;
    db.queue_stale_blocks(t, 2).await?;
    db.gc_retry(&[first], t, Some((7, t + 90))).await?;
    assert!(db.bot_retry_after(7).is_some());
    db.gc_block(&[second], "permission_denied").await?;
    drop(db);

    let snapshot = CatalogSnapshot::open(&path).await?;
    let mut jobs = snapshot
        .blocked(BlockedPage {
            storage_id: Some(stores[1]),
            reason: Some("permission_denied"),
            after: 0,
            limit: 1,
        })
        .await?;
    let message = jobs.pop().unwrap().message;
    assert_eq!(message.message_id, 20);
    drop(snapshot);
    let retry = |storage_id| Recovery::Retry {
        storage_id,
        reason: "permission_denied".into(),
    };
    assert_eq!(retry(0).apply(&path).await?, 0);
    assert_eq!(retry(stores[1]).apply(&path).await?, 1);
    let db = Db::open(&path).await?;
    // An overlapping upload must use the longer cooldown set by GC.
    assert_eq!(db.pause_bot(7, t + 1).await?, t + 90);
    assert!(db.bot_retry_after(7).is_some_and(|wait| wait > 90));
    assert_eq!(db.bot_retry_after(8), None);
    assert!(db.gc_candidates(t + 89, 2).await?.is_empty());
    assert_eq!(db.next_gc_retry(t).await?, Some(t + 90));
    assert_eq!(db.gc_candidates(t + 90, 2).await?.len(), 2);
    drop(db);
    let wrong = crate::model::MessageLocator {
        chat_id: -100,
        ..message
    };
    assert!(Recovery::AckDeleted(wrong).apply(&path).await.is_err());
    assert_eq!(Recovery::AckDeleted(message).apply(&path).await?, 1);
    Ok(())
}

#[tokio::test]
async fn object_commit_copy_delete_and_gc_preserve_references() -> Result<()> {
    let dir = tempdir()?;
    let db = Db::open(&dir.path().join("test.sqlite3")).await?;
    assert!(db.create_bucket("bucket").await?);

    let upload = UploadRecord {
        upload_id: "upload-1".to_string(),
        bucket: "bucket".to_string(),
        key: "one".to_string(),
        metadata: UploadMetadata::default(),
        kind: "put".to_string(),
        created_at: now(),
    };
    db.create_upload(&upload).await?;
    let staged = BlockRef {
        backend: TelegramBackend::Grammers,
        location: crate::model::BlockLocation::Telegram(crate::model::RemoteDocument {
            document_id: Some(42),
            ..block(1, 3).remote()?.clone()
        }),
        ..block(1, 3)
    };
    let id = db.add_staged_block(&staged).await?;
    let staged = BlockRef { id, ..staged };
    let part = PartRecord {
        checksum: None,
        upload_id: upload.upload_id.clone(),
        part_number: 0,
        size: 3,
        etag: "900150983cd24fb0d6963f7d28e17f72".to_string(),
        blocks: vec![staged.clone()],
    };
    db.replace_part(&upload.upload_id, 0, 3, &part.etag, &part.blocks)
        .await?;
    let etag = part.etag.clone();
    db.commit_upload(
        &upload.upload_id,
        3,
        &etag,
        vec![part],
        &ObjectCondition::default(),
    )
    .await?
    .expect("commit");

    let loaded = db
        .get_object("bucket", "one")
        .await?
        .expect("loaded object");
    assert_eq!(loaded.blocks[0].backend, TelegramBackend::Grammers);
    assert_eq!(loaded.blocks[0].remote()?.document_id, Some(42));

    let source = db
        .object_head(crate::model::ObjectKey::current("bucket", "one"), None)
        .await?;

    let conditional_upload = UploadRecord {
        upload_id: "conditional-upload".to_string(),
        bucket: "bucket".to_string(),
        key: "one".to_string(),
        metadata: UploadMetadata::default(),
        kind: "put".to_string(),
        created_at: now(),
    };
    db.create_upload(&conditional_upload).await?;
    let replacement = block(2, 3);
    let replacement_id = db.add_staged_block(&replacement).await?;
    let replacement = BlockRef {
        id: replacement_id,
        ..replacement
    };
    let replacement_part = PartRecord {
        checksum: None,
        upload_id: conditional_upload.upload_id.clone(),
        part_number: 0,
        size: 3,
        etag: "f561aaf6ef0bf14d4208bb46a22e7d9f".to_string(),
        blocks: vec![replacement],
    };
    db.replace_part(
        &conditional_upload.upload_id,
        0,
        3,
        &replacement_part.etag,
        &replacement_part.blocks,
    )
    .await?;
    let stale_condition = ObjectCondition {
        if_match: Some("\"stale-etag\"".parse()?),
        if_none_match: None,
    };
    assert!(
        db.commit_upload(
            &conditional_upload.upload_id,
            3,
            "replacement-etag",
            vec![replacement_part],
            &stale_condition,
        )
        .await
        .is_err()
    );
    assert!(db.abort_upload(&conditional_upload.upload_id).await?);
    let aborted = db.gc_candidates(now(), 10).await?;
    assert_eq!(aborted.len(), 1);
    db.gc_success(aborted[0].block_id).await?;
    assert_eq!(
        db.get_object("bucket", "one").await?.unwrap().etag,
        source.etag
    );

    assert!(
        db.copy_object(
            &source,
            crate::model::VersionSelector::Current,
            "bucket",
            "two",
            UploadMetadata::default(),
            &stale_condition,
        )
        .await
        .is_err()
    );
    assert!(db.get_object("bucket", "two").await?.is_none());
    assert!(
        db.delete_object("bucket", "one", &stale_condition)
            .await
            .is_err()
    );
    assert!(db.get_object("bucket", "one").await?.is_some());

    let missing = db
        .copy_object(
            &source,
            crate::model::VersionSelector::Current,
            "missing",
            "two",
            UploadMetadata::default(),
            &ObjectCondition::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        missing.downcast_ref(),
        Some(&crate::request_error::RequestError::NoSuchBucket)
    );

    db.copy_object(
        &source,
        crate::model::VersionSelector::Current,
        "bucket",
        "two",
        UploadMetadata::default(),
        &ObjectCondition::default(),
    )
    .await?;
    assert!(
        db.delete_object("bucket", "one", &ObjectCondition::default())
            .await?
    );
    assert!(db.get_object("bucket", "two").await?.is_some());

    // Reusing the SQLite row ID must not resurrect a previously read copy
    // source. The original blocks still exist because "two" holds them.
    sqlx::query(
        "INSERT INTO objects
         (id,bucket_id,object_key,size,etag,metadata_json,created_at,modified_at,generation)
         VALUES($1,(SELECT id FROM buckets WHERE name='bucket'),'one',0,'new','{}',1,1,'new-generation')",
    )
    .bind(source.id)
    .execute(db.pool())
    .await?;
    assert!(
        db.copy_object(
            &source,
            crate::model::VersionSelector::Current,
            "bucket",
            "stale-copy",
            UploadMetadata::default(),
            &ObjectCondition::default(),
        )
        .await
        .is_err()
    );
    assert!(db.gc_candidates(now(), 10).await?.is_empty());

    let read = db
        .pin_object(
            crate::model::ObjectKey::current("bucket", "two"),
            None,
            |h| Ok(0..h.size),
        )
        .await?;
    assert!(
        db.delete_object("bucket", "two", &ObjectCondition::default())
            .await?
    );
    // Force a second page with a tied timestamp and a pinned first row.
    let next = db.add_staged_block(&block(1000, 1)).await?;
    assert_eq!(db.queue_stale_blocks(now() + 1, 1).await?, 1);
    sqlx::query("UPDATE gc_queue SET next_attempt=1")
        .execute(db.pool())
        .await?;
    let (jobs, skipped) = db.select_gc(now(), 1).await?;
    assert_eq!(skipped, 1);
    assert_eq!(jobs[0].block_id, next);
    db.gc_success(next).await?;
    // The first wake is the release. The skipped block must wake the worker
    // a second time when the last download closes.
    use futures_util::FutureExt;
    assert!(db.gc_notified().now_or_never().is_some());
    assert_eq!(db.select_gc(now(), 10).await?.1, 1);
    assert!(db.gc_notified().now_or_never().is_none());
    drop(read);
    assert!(db.gc_notified().now_or_never().is_some());
    let garbage = db.gc_candidates(now(), 10).await?;
    assert_eq!(garbage.len(), 1);
    db.gc_success(garbage[0].block_id).await?;
    assert!(db.gc_candidates(now(), 10).await?.is_empty());
    db.verify_integrity().await?;
    Ok(())
}

#[tokio::test]
async fn bucket_delete_rejects_active_uploads() -> Result<()> {
    let dir = tempdir()?;
    let db = Db::open(&dir.path().join("test.sqlite3")).await?;
    db.create_bucket("bucket").await?;
    db.create_upload(&UploadRecord {
        upload_id: "multipart-1".to_string(),
        bucket: "bucket".to_string(),
        key: "pending".to_string(),
        metadata: UploadMetadata::default(),
        kind: "multipart".to_string(),
        created_at: now(),
    })
    .await?;

    assert_eq!(
        db.delete_bucket("bucket").await.unwrap_err().downcast_ref(),
        Some(&crate::request_error::RequestError::BucketNotEmpty)
    );
    assert!(db.abort_upload("multipart-1").await?);
    db.delete_bucket("bucket").await?;
    Ok(())
}

#[tokio::test]
async fn upload_creation_requires_an_existing_bucket() -> Result<()> {
    let dir = tempdir()?;
    let db = Db::open(&dir.path().join("test.sqlite3")).await?;
    let upload = UploadRecord {
        upload_id: "missing-bucket-upload".to_string(),
        bucket: "missing".to_string(),
        key: "object".to_string(),
        metadata: UploadMetadata::default(),
        kind: "put".to_string(),
        created_at: now(),
    };
    assert!(db.create_upload(&upload).await.is_err());
    assert!(!upload_exists(&db, &upload.upload_id).await?);
    Ok(())
}

#[tokio::test]
async fn queued_stale_block_cannot_be_reused_for_commit() -> Result<()> {
    let dir = tempdir()?;
    let db = Db::open(&dir.path().join("test.sqlite3")).await?;
    db.create_bucket("bucket").await?;
    let upload = UploadRecord {
        upload_id: "upload-stale".to_string(),
        bucket: "bucket".to_string(),
        key: "object".to_string(),
        metadata: UploadMetadata::default(),
        kind: "put".to_string(),
        created_at: now(),
    };
    db.create_upload(&upload).await?;
    let staged = block(1, 3);
    let id = db.add_staged_block(&staged).await?;
    let staged = BlockRef { id, ..staged };
    assert_eq!(db.queue_stale_blocks(now() + 1, 1).await?, 1);
    let part = PartRecord {
        checksum: None,
        upload_id: upload.upload_id.clone(),
        part_number: 0,
        size: 3,
        etag: "900150983cd24fb0d6963f7d28e17f72".to_string(),
        blocks: vec![staged],
    };
    assert!(
        db.replace_part(&upload.upload_id, 0, 3, &part.etag, &part.blocks)
            .await
            .is_err()
    );
    assert!(db.abort_upload(&upload.upload_id).await?);
    assert_eq!(db.gc_candidates(now(), 10).await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn commit_rejects_a_stale_part_snapshot() -> Result<()> {
    let dir = tempdir()?;
    let db = Db::open(&dir.path().join("test.sqlite3")).await?;
    db.create_bucket("bucket").await?;
    let upload = UploadRecord {
        upload_id: "snapshot-upload".to_string(),
        bucket: "bucket".to_string(),
        key: "object".to_string(),
        metadata: UploadMetadata::default(),
        kind: "put".to_string(),
        created_at: now(),
    };
    db.create_upload(&upload).await?;

    let first = block(1, 3);
    let first_id = db.add_staged_block(&first).await?;
    let first = BlockRef {
        id: first_id,
        ..first
    };
    db.replace_part(&upload.upload_id, 0, 3, "first", &[first])
        .await?;
    let snapshot = db.get_parts(&upload.upload_id, true).await?;

    let second = block(2, 3);
    let second_id = db.add_staged_block(&second).await?;
    let second = BlockRef {
        id: second_id,
        ..second
    };
    db.replace_part(&upload.upload_id, 0, 3, "second", &[second])
        .await?;

    assert!(
        db.commit_upload(
            &upload.upload_id,
            3,
            "object-etag",
            snapshot,
            &ObjectCondition::default(),
        )
        .await
        .is_err()
    );
    let current = db.get_parts(&upload.upload_id, true).await?;
    assert_eq!(current[0].etag, "second");
    assert_eq!(current[0].blocks[0].id, second_id);
    assert!(upload_exists(&db, &upload.upload_id).await?);
    assert_eq!(db.gc_candidates(now(), 10).await?.len(), 1);
    assert_eq!(db.gc_candidates(now(), 10).await?[0].block_id, first_id);
    Ok(())
}

#[tokio::test]
async fn replacing_a_part_with_the_same_block_preserves_its_reference() -> Result<()> {
    let dir = tempdir()?;
    let db = Db::open(&dir.path().join("test.sqlite3")).await?;
    db.create_bucket("bucket").await?;
    let upload = UploadRecord {
        upload_id: "same-block-upload".to_string(),
        bucket: "bucket".to_string(),
        key: "object".to_string(),
        metadata: UploadMetadata::default(),
        kind: "put".to_string(),
        created_at: now(),
    };
    db.create_upload(&upload).await?;
    let mut document = block(1, 3);
    document.id = db.add_staged_block(&document).await?;
    let spans = [
        BlockRef {
            size: 2,
            ..document.clone()
        },
        BlockRef {
            ordinal: 1,
            size: 2,
            offset: 2,
            document_offset: 1,
            ..document
        },
    ];
    for _ in 0..2 {
        db.replace_part(&upload.upload_id, 0, 4, "same", &spans)
            .await?;
    }
    assert_eq!(
        db.get_parts(&upload.upload_id, true).await?[0].blocks.len(),
        2
    );
    assert!(db.gc_candidates(now(), 10).await?.is_empty());
    assert!(db.abort_upload(&upload.upload_id).await?);
    let jobs = db.gc_candidates(now(), 10).await?;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].block_id, spans[0].id);
    Ok(())
}

#[tokio::test]
async fn completing_and_aborting_upload_are_serialized() -> Result<()> {
    let dir = tempdir()?;
    let db = Db::open(&dir.path().join("test.sqlite3")).await?;
    db.create_bucket("bucket").await?;
    let upload = UploadRecord {
        upload_id: "racing-upload".to_string(),
        bucket: "bucket".to_string(),
        key: "object".to_string(),
        metadata: UploadMetadata::default(),
        kind: "put".to_string(),
        created_at: now(),
    };
    db.create_upload(&upload).await?;
    let block = block(1, 3);
    let block_id = db.add_staged_block(&block).await?;
    let part = PartRecord {
        checksum: None,
        upload_id: upload.upload_id.clone(),
        part_number: 0,
        size: 3,
        etag: "first".to_string(),
        blocks: vec![BlockRef {
            id: block_id,
            ..block
        }],
    };
    db.replace_part(&upload.upload_id, 0, 3, &part.etag, &part.blocks)
        .await?;

    let commit_db = db.clone();
    let abort_db = db.clone();
    let upload_id = upload.upload_id.clone();
    let part_for_commit = part.clone();
    let (commit, abort) = tokio::join!(
        async move {
            commit_db
                .commit_upload(
                    &upload_id,
                    3,
                    "object-etag",
                    vec![part_for_commit],
                    &ObjectCondition::default(),
                )
                .await
        },
        async move { abort_db.abort_upload("racing-upload").await }
    );
    let commit = commit?;
    let abort = abort?;
    match (commit, abort) {
        (Some(object), false) => {
            assert_eq!(object.key, "object");
            let spans: i64 =
                sqlx::query_scalar("SELECT count(*) FROM object_blocks WHERE block_id = $1")
                    .bind(block_id)
                    .fetch_one(db.pool())
                    .await?;
            assert_eq!(spans, 1);
            assert!(db.gc_candidates(now(), 10).await?.is_empty());
        }
        (None, true) => {
            assert!(db.get_object("bucket", "object").await?.is_none());
            assert_eq!(db.gc_candidates(now(), 10).await?.len(), 1);
        }
        _ => anyhow::bail!("complete and abort did not serialize to one winner"),
    }
    Ok(())
}

#[tokio::test]
async fn a_second_database_owner_cannot_start_gc() -> Result<()> {
    let directory = tempdir()?;
    let path = directory.path().join("lock.sqlite3");
    let owner = Db::open(&path).await?;
    assert!(Db::open(&path).await.is_err());
    drop(owner);
    Db::open(&path).await?;
    Ok(())
}

#[tokio::test]
async fn block_attempts_survive_interruption_and_do_not_expire_live_staging() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("attempts.sqlite3");
    let db = Db::open(&path).await?;
    db.create_bucket("bucket").await?;
    let upload = UploadRecord {
        upload_id: "active".to_string(),
        bucket: "bucket".to_string(),
        key: "object".to_string(),
        metadata: UploadMetadata::default(),
        kind: "multipart".to_string(),
        created_at: now(),
    };
    db.create_upload(&upload).await?;
    let attempt = |ordinal| crate::db::BlockAttempt {
        upload_id: &upload.upload_id,
        part_number: 1,
        ordinal,
        backend: TelegramBackend::BotApi,
        storage_id: 0,
        chat_id: -100,
        size: 4,
    };
    let confirmed = "confirmed";
    db.begin_block_attempt(confirmed, attempt(0)).await?;
    db.begin_block_attempt("uncertain", attempt(1)).await?;
    let message = block(501, 4);
    let id = db.confirm_block_attempt(confirmed, &message).await?;
    assert_eq!(db.unknown_upload_attempts().await?, 1);
    assert_eq!(db.queue_stale_blocks(now() + 7200, 10).await?, 0);
    // A completed part of the same multipart upload must still be resumable.
    let mut retained = block(503, 4);
    retained.id = db.add_staged_block(&retained).await?;
    db.replace_part(&upload.upload_id, 2, 4, "saved", &[retained])
        .await?;
    // The same crash also interrupts an ordinary PUT after part adoption.
    let put = UploadRecord {
        kind: "put".into(),
        upload_id: "put-1".into(),
        ..upload.clone()
    };
    db.create_upload(&put).await?;
    let mut attached = block(502, 4);
    attached.id = db.add_staged_block(&attached).await?;
    db.replace_part(
        &put.upload_id,
        0,
        4,
        "etag",
        std::slice::from_ref(&attached),
    )
    .await?;
    drop(db);

    // Inspection must see the pre-recovery state without aborting the PUT.
    let snapshot = super::CatalogSnapshot::open(&path).await?;
    assert_eq!(snapshot.stats().await?.gc_pending, 0);
    let attempts = snapshot.attempts(0, 10).await?;
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].filename(), "tg2s3-uncertain.part");
    assert_eq!((attempts[0].part_number, attempts[0].ordinal), (1, 1));
    assert!(snapshot.attempts(attempts[0].cursor, 10).await?.is_empty());
    drop(snapshot);
    let db = Db::open(&path).await?;
    assert!(!upload_exists(&db, &put.upload_id).await?);
    let queued = db.gc_candidates(now(), 10).await?;
    assert_eq!(queued.len(), 2);
    assert!(queued.iter().any(|b| b.block_id == attached.id));
    assert!(queued.iter().any(|b| b.block_id == id));
    let saved = db.get_parts(&upload.upload_id, false).await?;
    assert_eq!(saved[0].blocks[0].remote()?.message_id, 503);
    assert!(db.abort_upload(&upload.upload_id).await?);
    assert!(db.begin_block_attempt("missing", attempt(2)).await.is_err());
    assert_eq!(db.unknown_upload_attempts().await?, 1);
    Ok(())
}

#[tokio::test]
async fn expiry_respects_live_operations_deadlines_and_puts() -> Result<()> {
    let dir = tempdir()?;
    let db = Db::open(&dir.path().join("expiry.sqlite3")).await?;
    db.create_bucket("bucket").await?;
    let mut upload = UploadRecord {
        upload_id: "active".into(),
        bucket: "bucket".into(),
        key: "key".into(),
        metadata: UploadMetadata::default(),
        kind: "multipart".into(),
        created_at: 100,
    };
    db.create_upload(&upload).await?;
    upload.upload_id = "other".into();
    db.create_upload_with_ttl(&upload, 25, None).await?;
    upload.upload_id = "put".into();
    upload.kind = "put".into();
    db.create_upload(&upload).await?;
    assert_eq!(db.expire_uploads(100 + 86400 - 1, 10).await?, 0);
    let first = db.pin_upload("active")?;
    let second = db.pin_upload("active")?;
    drop(first);
    assert_eq!(db.expire_uploads(100 + 86400, 10).await?, 0);
    assert_eq!(db.expire_uploads(100 + 25 * 3600, 1).await?, 1);
    assert!(!upload_exists(&db, "other").await?);
    assert!(upload_exists(&db, "active").await?);
    drop(second);
    assert_eq!(db.expire_uploads(100 + 8 * 86400, 10).await?, 1);
    assert!(upload_exists(&db, "put").await?);
    Ok(())
}

#[tokio::test]
async fn storage_bindings_reject_identity_changes() -> Result<()> {
    let directory = tempdir()?;
    let path = directory.path().join("storage.sqlite3");
    let db = Db::open(&path).await?;
    db.bind_stores(&[("", 1, -100)]).await?;
    drop(db);

    let db = Db::open(&path).await?;
    let stores = [("", 1, -100), ("photos", 2, -200)];
    let ids = db.bind_stores(&stores).await?;
    assert_eq!(ids[0], 0);
    let mut other = block(1, 4);
    other.chat_id = -200;
    other.storage_id = ids[1];
    other.backend = TelegramBackend::Grammers;
    db.add_staged_block(&other).await?;
    assert!(
        db.required_stores().await?["photos"]
            .reads
            .contains(&TelegramBackend::Grammers)
    );
    db.queue_stale_blocks(now() + 1, 10).await?;
    let usage = db.required_stores().await?;
    assert!(usage["photos"].reads.is_empty());
    assert_eq!(usage["photos"].cleanup, [TelegramBackend::Grammers]);
    assert_eq!(db.bind_stores(&[stores[1]]).await?, [ids[1]]);
    assert!(db.bind_stores(&[("photos", 1, -200)]).await.is_err());
    assert!(db.bind_stores(&[("", 2, -100)]).await.is_err());
    assert!(db.bind_stores(&[("", 1, -200)]).await.is_err());
    Ok(())
}

#[tokio::test]
async fn compact_upgrades_live_parts_and_preserves_shared_document_ownership() -> Result<()> {
    use sqlx::{ConnectOptions, Connection, migrate::Migrate};

    let dir = tempdir()?;
    let path = dir.path().join("upgrade.sqlite3");
    let mut old = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true)
        .foreign_keys(true)
        .connect()
        .await?;
    old.ensure_migrations_table().await?;
    for migration in super::backend::sqlite::MIGRATOR
        .iter()
        .take_while(|m| m.version <= 20261223030000)
    {
        old.apply(migration).await?;
    }
    sqlx::raw_sql(
        r#"
        INSERT INTO buckets VALUES('b',1);
        INSERT INTO telegram_storage_binding(id,name,bot_id,chat_id) VALUES(0,'',1,-100),(1,'b',1,-200);
        INSERT INTO telegram_blocks(id,chat_id,message_id,file_id,file_unique_id,size,message_date,
                                    state,created_at,backend,document_id)
        VALUES(9,-100,31,'','42',5242882,1,'committed',1,'grammers',42);
        INSERT INTO objects VALUES(7,'b','old',2,'original',
            '{"content_type":null,"user":{"key":"value"},"part_count":1}',1,1,
            '0123456789abcdef0123456789abcdef');
        INSERT INTO object_blocks VALUES(7,0,9,0,2,1);
        INSERT INTO object_parts VALUES(7,1,0,2,'original',NULL);
        INSERT INTO multipart_uploads VALUES('a','b','new','{}','multipart',1,unixepoch()+60);
        INSERT INTO multipart_uploads VALUES('empty','b','empty','{}','multipart',1,unixepoch()+60);
        INSERT INTO multipart_parts VALUES('a',1,5242880,'one',1,NULL),('a',2,2,'two',1,NULL);
        INSERT INTO multipart_part_blocks VALUES('a',1,0,9,0,5242880,0),('a',2,0,9,0,2,5242880);
        INSERT INTO multipart_receipts VALUES('prior','b','old','abcd','receipt',unixepoch(),NULL);
    "#,
    )
    .execute(&mut old)
    .await?;
    old.close().await?;
    Db::compact(&path).await?;
    let db = Db::open(&path).await?;
    assert!(Db::compact(&path).await.is_err());
    // Existing blocks take precedence over the old per-bucket binding.
    assert_eq!(
        db.upload_spec("b", "new", "a", None)
            .await?
            .target_storage_id,
        Some(0)
    );
    assert_eq!(
        db.upload_spec("b", "empty", "empty", None)
            .await?
            .target_storage_id,
        Some(1)
    );
    db.abort_upload("empty").await?;
    let original = db.get_object("b", "old").await?.unwrap();
    assert!(original.version_id.is_none());
    let null = crate::model::ObjectKey::new("b", "old", Some("null"))?;
    let explicit = db.object_head(null, None).await?;
    assert_eq!(explicit.id, original.id);
    assert_eq!(explicit.version_id, Some(crate::model::VersionId::Null));
    assert_eq!(original.generation, "0123456789abcdef0123456789abcdef");
    assert_eq!(original.metadata.user["key"], "value");
    assert_eq!(original.blocks[0].remote()?.file_unique_id, "42");
    assert_eq!(
        db.object_head(crate::model::ObjectKey::current("b", "old"), Some(1))
            .await?
            .size,
        2
    );
    let receipt = || db.multipart_receipt("prior", "b", "old", &[0xab, 0xcd]);
    assert_eq!(receipt().await?.unwrap().etag, "receipt");
    sqlx::query("UPDATE multipart_receipts SET completed_at = 1")
        .execute(db.pool())
        .await?;
    assert!(receipt().await?.is_none());
    assert_eq!(db.expire_receipts(now(), 1).await?, 1);

    let parts = db.get_parts("a", false).await?;
    let new = db
        .publish_upload(
            "a",
            5242882,
            "combined",
            parts,
            &ObjectCondition::default(),
            Some((&[1, 2], None)),
        )
        .await?
        .unwrap();
    assert_eq!(new.blocks.len(), 1);
    let second = db
        .object_head(crate::model::ObjectKey::current("b", "new"), Some(2))
        .await?
        .part
        .unwrap();
    assert_eq!((second.offset, second.size), (5242880, 2));
    db.delete_object("b", "old", &ObjectCondition::default())
        .await?;
    assert!(db.gc_candidates(now(), 1).await?.is_empty());
    db.delete_object("b", "new", &ObjectCondition::default())
        .await?;
    assert_eq!(db.gc_candidates(now(), 1).await?[0].block_id, 9);
    db.verify_integrity().await
}

async fn check_writer_queue(db: &Db) -> Result<()> {
    // Fill the serialized queue with more writers than worker connections.
    // A read must finish before we release the uncommitted writer.
    let mut tx = db.catalog.write().await?;
    sqlx::query("INSERT INTO buckets(name,created_at) VALUES('uncommitted',1)")
        .execute(&mut *tx)
        .await?;
    let pending = futures_util::future::join_all((0..12).map(|i| async move {
        if i % 2 == 0 || db.catalog.is_postgres() {
            db.catalog.write().await?.commit().await?;
        } else {
            db.create_bucket("queued").await?;
        }
        Ok::<_, anyhow::Error>(())
    }));
    tokio::pin!(pending);
    assert!(futures_util::poll!(&mut pending).is_pending());
    let visible = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        db.bucket_exists("uncommitted"),
    )
    .await??;
    assert!(!visible);
    if db.catalog.is_postgres() {
        // An unrelated single statement has no reason to wait on the manifest lock.
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            db.create_bucket("queued"),
        )
        .await??;
    }
    drop(tx);
    for result in pending.await {
        result?;
    }
    assert!(!db.bucket_exists("uncommitted").await?);
    db.delete_bucket("queued").await
}

#[tokio::test]
async fn sqlite_queued_writes_leave_readers_available() -> Result<()> {
    let dir = tempdir()?;
    let db = Db::open(&dir.path().join("catalog.sqlite3")).await?;
    check_writer_queue(&db).await
}

#[tokio::test]
async fn sqlite_pool_always_uses_full_and_foreign_keys() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("catalog ?#%23.sqlite3");
    let db = Db::open(&path).await?;
    let mut held = Vec::new();
    for pool in [&db.catalog.writer, &db.catalog.pool, &db.catalog.pool] {
        let mut conn = pool.acquire().await?;
        let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&mut *conn)
            .await?;
        let sync: i64 = sqlx::query_scalar("PRAGMA synchronous")
            .fetch_one(&mut *conn)
            .await?;
        let fk: i64 = sqlx::query_scalar("PRAGMA foreign_keys")
            .fetch_one(&mut *conn)
            .await?;
        assert_eq!((mode.as_str(), sync, fk), ("wal", 2, 1));
        held.push(conn);
    }
    assert!(path.exists());
    Ok(())
}

#[sqlx::test(migrations = false)]
#[ignore = "requires DATABASE_URL with PostgreSQL CREATEDB"]
async fn postgres_catalog_ownership_and_reopen(
    _: sqlx::postgres::PgPoolOptions,
    options: sqlx::postgres::PgConnectOptions,
) -> Result<()> {
    use super::CatalogSnapshot;
    use crate::config::Config;
    use sqlx::ConnectOptions;

    let dir = tempdir()?;
    let config = Config::parse(
        &format!(
            "[database]\nbackend = 'postgres'\nurl = \"{}\"",
            options.to_url_lossy()
        ),
        dir.path(),
    )?;
    assert_eq!(config.database.to_string(), "PostgreSQL");
    let db = Db::connect(&config).await?;
    check_writer_queue(&db).await?;
    assert!(Db::connect(&config).await.is_err());
    assert!(CatalogSnapshot::connect(&config.database).await.is_err());
    db.create_bucket("test").await?;
    assert!(!db.create_bucket("test").await?);
    for i in 0..12 {
        let bucket = format!("race-{i}");
        db.create_bucket(&bucket).await?;
        let (deleted, reserved) = tokio::join!(
            db.delete_bucket(&bucket),
            db.reserve_put(&bucket, &bucket, "object"),
        );
        match (deleted, reserved) {
            (Ok(()), Err(err)) => assert_eq!(
                err.downcast_ref(),
                Some(&crate::request_error::RequestError::NoSuchBucket)
            ),
            (Err(err), Ok(())) => {
                assert_eq!(
                    err.downcast_ref(),
                    Some(&crate::request_error::RequestError::BucketNotEmpty)
                );
                assert!(db.abort_upload(&bucket).await?);
                db.delete_bucket(&bucket).await?;
            }
            other => panic!("unexpected bucket race outcome: {other:?}"),
        }
    }
    let bindings = db.bind_stores(&[("backup", 2, -2), ("", 1, -1)]).await?;
    assert_eq!(bindings, [1, 0]);
    db.catalog.writer.close().await;
    db.catalog.pool.close().await;
    drop(db);
    let db = Db::connect(&config).await?;
    assert!(db.bucket_exists("test").await?);
    assert_eq!(
        bindings,
        db.bind_stores(&[("backup", 2, -2), ("", 1, -1)]).await?
    );
    db.catalog.writer.close().await;
    db.catalog.pool.close().await;
    drop(db);
    let snapshot = CatalogSnapshot::connect(&config.database).await?;
    assert_eq!(snapshot.stats().await?.buckets, 1);
    assert!(snapshot.packs(0, 10).await?.is_empty());
    assert_eq!(snapshot.pack_stats().await?.bytes, 0);
    assert!(
        snapshot
            .blocked(super::BlockedPage {
                storage_id: None,
                reason: None,
                after: 0,
                limit: 10
            })
            .await?
            .is_empty()
    );
    Ok(())
}

mod batches;
mod versioning;

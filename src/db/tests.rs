use super::Db;
use super::support::{now, validate_parts_layout};
use crate::model::{
    BlockRef, ObjectCondition, ObjectMetadata, PartRecord, TelegramBackend, UploadRecord,
};
use anyhow::Result;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use tempfile::tempdir;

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
        message_id,
        backend: TelegramBackend::BotApi,
        document_id: None,
        file_id: format!("file-{message_id}"),
        file_unique_id: format!("unique-{message_id}"),
        message_date: now(),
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
        metadata: ObjectMetadata::default(),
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
    sqlx::query("UPDATE telegram_blocks SET state = 'committed' WHERE id = ?1")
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
async fn object_commit_copy_delete_and_gc_preserve_references() -> Result<()> {
    let dir = tempdir()?;
    let db = Db::open(&dir.path().join("test.sqlite3")).await?;
    assert!(db.create_bucket("bucket").await?);

    let upload = UploadRecord {
        upload_id: "upload-1".to_string(),
        bucket: "bucket".to_string(),
        key: "one".to_string(),
        metadata: ObjectMetadata::default(),
        kind: "put".to_string(),
        created_at: now(),
    };
    db.create_upload(&upload).await?;
    let staged = BlockRef {
        backend: TelegramBackend::Grammers,
        document_id: Some(42),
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
    assert_eq!(loaded.blocks[0].document_id, Some(42));

    let source = db.object_head("bucket", "one", None).await?;

    let conditional_upload = UploadRecord {
        upload_id: "conditional-upload".to_string(),
        bucket: "bucket".to_string(),
        key: "one".to_string(),
        metadata: ObjectMetadata::default(),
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
        if_match: Some("\"stale-etag\"".to_string()),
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
            "bucket",
            "two",
            &ObjectMetadata::default(),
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
            "missing",
            "two",
            &ObjectMetadata::default(),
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
        "bucket",
        "two",
        &ObjectMetadata::default(),
        &ObjectCondition::default(),
    )
    .await?;
    db.delete_object("bucket", "one", &ObjectCondition::default())
        .await?
        .expect("delete source");
    assert!(db.get_object("bucket", "two").await?.is_some());

    // Reusing the SQLite row ID must not resurrect a previously read copy
    // source. The original blocks still exist because "two" holds them.
    sqlx::query(
        "INSERT INTO objects
         (id,bucket,object_key,size,etag,metadata_json,created_at,modified_at,generation)
         VALUES(?1,'bucket','one',0,'new','{}',1,1,'new-generation')",
    )
    .bind(source.id)
    .execute(db.pool())
    .await?;
    assert!(
        db.copy_object(
            &source,
            "bucket",
            "stale-copy",
            &ObjectMetadata::default(),
            &ObjectCondition::default(),
        )
        .await
        .is_err()
    );
    assert!(db.gc_candidates(now(), 10).await?.is_empty());

    db.delete_object("bucket", "two", &ObjectCondition::default())
        .await?
        .expect("delete copy");
    let garbage = db.gc_candidates(now(), 10).await?;
    assert_eq!(garbage.len(), 1);
    db.gc_success(garbage[0].block_id).await?;
    assert!(db.gc_candidates(now(), 10).await?.is_empty());
    db.verify_integrity().await?;
    Ok(())
}

#[tokio::test]
async fn baseline_adopts_existing_database_without_losing_metadata() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("legacy.sqlite3");
    let options = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true);
    let legacy = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await?;
    sqlx::query("CREATE TABLE buckets(name TEXT PRIMARY KEY, created_at INTEGER NOT NULL)")
        .execute(&legacy)
        .await?;
    sqlx::query(
        "CREATE TABLE objects(
            id INTEGER PRIMARY KEY,
            bucket TEXT NOT NULL,
            object_key TEXT NOT NULL,
            size INTEGER NOT NULL,
            etag TEXT NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at INTEGER NOT NULL,
            modified_at INTEGER NOT NULL,
            UNIQUE(bucket, object_key)
        )",
    )
    .execute(&legacy)
    .await?;
    sqlx::query("INSERT INTO buckets(name, created_at) VALUES('legacy', 1)")
        .execute(&legacy)
        .await?;
    sqlx::query(
        "INSERT INTO objects
         (bucket, object_key, size, etag, metadata_json, created_at, modified_at)
         VALUES('legacy', 'file.txt', 3, 'etag', '{}', 1, 1)",
    )
    .execute(&legacy)
    .await?;
    sqlx::query(include_str!(
        "../../migrations/20260801010000_bucket_cors.sql"
    ))
    .execute(&legacy)
    .await?;
    sqlx::query("INSERT INTO bucket_cors VALUES('legacy', ?1, 1, 1)")
        .bind(r#"{"allowed_origins":["https://client.test"],"allowed_methods":["GET"],"max_age_seconds":42}"#)
        .execute(&legacy).await?;
    legacy.close().await;

    let db = Db::open(&path).await?;
    assert!(db.bucket_exists("legacy").await?);
    let object = db.get_object("legacy", "file.txt").await?.expect("object");
    assert_eq!(object.size, 3);
    assert_eq!(object.etag, "etag");
    assert_eq!(object.generation.len(), 32);
    let cors = db.get_bucket_cors("legacy").await?.expect("legacy rule");
    assert_eq!(cors.rules[0].allowed_origins, ["https://client.test"]);
    assert_eq!(cors.rules[0].max_age_seconds, Some(42));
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
        metadata: ObjectMetadata::default(),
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
        metadata: ObjectMetadata::default(),
        kind: "put".to_string(),
        created_at: now(),
    };
    assert!(db.create_upload(&upload).await.is_err());
    assert!(db.get_upload(&upload.upload_id).await?.is_none());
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
        metadata: ObjectMetadata::default(),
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
        metadata: ObjectMetadata::default(),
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
    assert!(db.get_upload(&upload.upload_id).await?.is_some());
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
        metadata: ObjectMetadata::default(),
        kind: "put".to_string(),
        created_at: now(),
    };
    db.create_upload(&upload).await?;
    let block = block(1, 3);
    let id = db.add_staged_block(&block).await?;
    let block = BlockRef { id, ..block };
    db.replace_part(
        &upload.upload_id,
        0,
        3,
        "same",
        std::slice::from_ref(&block),
    )
    .await?;
    db.replace_part(
        &upload.upload_id,
        0,
        3,
        "same",
        std::slice::from_ref(&block),
    )
    .await?;

    let ref_count: i64 = sqlx::query_scalar("SELECT ref_count FROM telegram_blocks WHERE id = ?1")
        .bind(id)
        .fetch_one(db.pool())
        .await?;
    assert_eq!(ref_count, 1);
    assert!(db.gc_candidates(now(), 10).await?.is_empty());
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
        metadata: ObjectMetadata::default(),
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
            let ref_count: i64 =
                sqlx::query_scalar("SELECT ref_count FROM telegram_blocks WHERE id = ?1")
                    .bind(block_id)
                    .fetch_one(db.pool())
                    .await?;
            assert_eq!(ref_count, 1);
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
        metadata: ObjectMetadata::default(),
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
    let confirmed = db.begin_block_attempt(attempt(0)).await?;
    db.begin_block_attempt(attempt(1)).await?;
    let message = block(501, 4);
    let id = db.confirm_block_attempt(&confirmed, &message).await?;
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
    let stats = Db::inspect(&path).await?;
    assert_eq!(stats.gc_pending, 0);
    let db = Db::open(&path).await?;
    assert!(db.get_upload(&put.upload_id).await?.is_none());
    let queued = db.gc_candidates(now(), 10).await?;
    assert_eq!(queued.len(), 2);
    assert!(queued.iter().any(|b| b.block_id == attached.id));
    assert!(queued.iter().any(|b| b.block_id == id));
    let saved = db.get_parts(&upload.upload_id, false).await?;
    assert_eq!(saved[0].blocks[0].message_id, 503);
    assert!(db.abort_upload(&upload.upload_id).await?);
    assert!(db.begin_block_attempt(attempt(2)).await.is_err());
    assert_eq!(db.unknown_upload_attempts().await?, 1);
    Ok(())
}

#[tokio::test]
async fn legacy_storage_adoption_never_rebinds_a_catalog() -> Result<()> {
    let directory = tempdir()?;
    let path = directory.path().join("storage.sqlite3");
    let db = Db::open(&path).await?;
    db.add_staged_block(&block(1, 4)).await?;
    assert!(db.bind_stores(&[("", 1, -100)], false).await.is_err());
    assert!(db.bind_stores(&[("", 1, -200)], true).await.is_err());
    db.bind_stores(&[("", 1, -100)], true).await?;
    drop(db);

    let db = Db::open(&path).await?;
    let stores = [("", 1, -100), ("photos", 2, -200)];
    let ids = db.bind_stores(&stores, false).await?;
    assert_eq!(ids[0], 0);
    let mut other = block(1, 4);
    other.chat_id = -200;
    other.storage_id = ids[1];
    other.backend = TelegramBackend::Grammers;
    db.add_staged_block(&other).await?;
    assert!(
        db.required_stores()
            .await?
            .contains(&("photos".into(), true))
    );
    assert_eq!(db.bind_stores(&[stores[1]], false).await?, [ids[1]]);
    assert!(db.bind_stores(&[("photos", 1, -200)], true).await.is_err());
    assert!(db.bind_stores(&[("", 2, -100)], true).await.is_err());
    assert!(db.bind_stores(&[("", 1, -200)], true).await.is_err());
    Ok(())
}

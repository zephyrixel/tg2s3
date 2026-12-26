use super::*;
use crate::config::{Config, Database};
use crate::model::{DeleteTarget, VersionId, Versioning};
use sqlx::ConnectOptions;

#[tokio::test]
async fn sqlite_batched_operations() -> Result<()> {
    let dir = tempdir()?;
    let db = Db::open(&dir.path().join("catalog.sqlite3")).await?;
    batch_deletes(&db).await?;
    directory_pages(&db).await
}

#[sqlx::test(migrations = false)]
#[ignore = "requires DATABASE_URL with PostgreSQL CREATEDB"]
async fn postgres_batched_operations(
    _: sqlx::postgres::PgPoolOptions,
    options: sqlx::postgres::PgConnectOptions,
) -> Result<()> {
    let dir = tempdir()?;
    let mut config = Config::parse("s3.allow_anonymous=true", dir.path())?;
    config.database = Database::Postgres(options.to_url_lossy());
    let db = Db::connect(&config).await?;
    batch_deletes(&db).await?;
    directory_pages(&db).await
}

async fn batch_deletes(db: &Db) -> Result<()> {
    let bucket = "photos";
    db.create_bucket(bucket).await?;
    let keys = (0..1000)
        .map(|i| DeleteTarget {
            key: if matches!(i, 0 | 1 | 999) {
                "重复'".into()
            } else {
                format!("key-{i}")
            },
            version: Default::default(),
            condition: Default::default(),
        })
        .collect::<Vec<_>>();
    sqlx::query(
        "INSERT INTO objects(bucket_id,object_key,size,etag,metadata_json,created_at,
        modified_at,generation,numbered,sort_order)
        SELECT id,$1,0,'data','{}',1,1,$2,0,0 FROM buckets",
    )
    .bind(&keys[0].key)
    .bind(vec![1_u8; 16])
    .execute(db.pool())
    .await?;
    let plain = db.delete_targets(bucket, &keys).await?;
    assert!(plain[0].as_ref().unwrap().removed);
    assert!(plain[1..].iter().all(|v| !v.as_ref().unwrap().removed));

    db.set_versioning(bucket, Versioning::Enabled).await?;
    let results = db.delete_targets(bucket, &keys).await?;
    let rows = sqlx::query_as::<_, (Vec<u8>, i64, Option<i64>)>(
        "SELECT generation,sort_order,noncurrent_since FROM objects WHERE object_key=$1 ORDER BY sort_order",
    ).bind(&keys[0].key).fetch_all(db.pool()).await?;
    assert_eq!(rows.len(), 3);
    for ((generation, order, since), index) in rows.into_iter().zip([999, 1, 0]) {
        let deleted = results[index].as_ref().unwrap();
        assert!(deleted.marker && !deleted.removed);
        assert_eq!(deleted.version, Some(VersionId::stored(1, &generation)?));
        assert_eq!(order, -(index as i64) - 1);
        assert_eq!(since.is_none(), index == 999);
    }
    assert_eq!(db.stats().await?.delete_markers, 1000);

    db.set_versioning(bucket, Versioning::Suspended).await?;
    for replacing in [false, true] {
        let results = db.delete_targets(bucket, &keys).await?;
        for (i, deleted) in results.into_iter().enumerate() {
            let deleted = deleted.unwrap();
            assert!(deleted.marker);
            assert_eq!(deleted.version, Some(VersionId::Null));
            assert_eq!(deleted.removed, replacing || matches!(i, 1 | 999));
        }
        let stats = db.stats().await?;
        assert_eq!((stats.delete_markers, stats.version_anomalies), (1998, 0));
    }
    db.verify_integrity().await
}

async fn directory_pages(db: &Db) -> Result<()> {
    use crate::model::{ListEntry, MultipartSearch, VersionEntry, VersionQuery};
    let bucket = "dirs";
    db.create_bucket(bucket).await?;
    let mut tx = db.catalog.write().await?;
    let mut keys = (0..24).map(|n| format!("根/a/{n:02}")).collect::<Vec<_>>();
    keys.extend(
        [
            "根/a0", "根/b/c", "根/b/d", "根/b0", "根/b1", "根/c/1", "根/c/2", "根/z", "越界",
        ]
        .map(String::from),
    );
    for (i, key) in keys.iter().enumerate() {
        sqlx::query(
            "INSERT INTO objects(bucket_id,object_key,size,etag,metadata_json,created_at,
            modified_at,generation,numbered,sort_order)
            SELECT id,$1,0,'data','{}',1,1,$2,0,0 FROM buckets WHERE name='dirs'",
        )
        .bind(key)
        .bind(uuid::Uuid::new_v4().as_bytes().to_vec())
        .execute(&mut *tx)
        .await?;
        sqlx::query("INSERT INTO multipart_uploads(upload_id,bucket_id,object_key,metadata_json,kind,created_at)
            SELECT $1,id,$2,'{}','multipart',1 FROM buckets WHERE name='dirs'")
            .bind(format!("upload-{i}")).bind(key).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    for (inclusive, expected) in [(true, "根/a0"), (false, "根/b/c")] {
        let raw = db
            .list_objects(bucket, "根/", "根/a0", inclusive, 1)
            .await?;
        assert_eq!(raw[0].key, expected);
    }
    for (limit, marker, expected, truncated) in [
        (
            5,
            "",
            vec!["根/a/", "根/a0", "根/b/", "根/b0", "根/b1"],
            true,
        ),
        (
            8,
            "根/a/01",
            vec!["根/a0", "根/b/", "根/b0", "根/b1", "根/c/", "根/z"],
            false,
        ),
        (2, "根/b1", vec!["根/c/", "根/z"], false),
    ] {
        let objects = db.object_page(bucket, "根/", "/", marker, limit).await?;
        assert_eq!(objects.truncated, truncated);
        assert_eq!(
            objects
                .entries
                .into_iter()
                .map(|entry| match entry {
                    ListEntry::Prefix(prefix) => prefix,
                    ListEntry::Value(row) => row.key,
                })
                .collect::<Vec<_>>(),
            expected
        );

        let uploads = db
            .list_uploads(
                bucket,
                MultipartSearch {
                    prefix: "根/",
                    delimiter: "/",
                    marker,
                    upload_id_marker: None,
                    limit,
                },
                None,
            )
            .await?;
        assert_eq!(uploads.truncated, truncated);
        assert_eq!(
            uploads
                .entries
                .into_iter()
                .map(|entry| match entry {
                    ListEntry::Prefix(prefix) => prefix,
                    ListEntry::Value(row) => row.key,
                })
                .collect::<Vec<_>>(),
            expected
        );

        let versions = db
            .list_versions(
                bucket,
                VersionQuery {
                    prefix: "根/",
                    delimiter: "/",
                    key_marker: Some(marker),
                    version_marker: None,
                    limit,
                },
            )
            .await?;
        assert_eq!(versions.truncated, truncated);
        assert_eq!(
            versions
                .entries
                .into_iter()
                .map(|entry| match entry {
                    VersionEntry::Prefix(prefix) => prefix,
                    VersionEntry::Object { key, .. } => key,
                })
                .collect::<Vec<_>>(),
            expected
        );
    }
    // The recursive seek must keep consecutive versions of a plain file,
    // including when its key is the exact successor of the previous directory.
    db.set_versioning(bucket, Versioning::Enabled).await?;
    let targets = ["根/b0", "根/b0"].map(|key| DeleteTarget {
        key: key.into(),
        version: Default::default(),
        condition: Default::default(),
    });
    let deleted = db.delete_targets(bucket, &targets).await?;
    let page = db
        .list_versions(
            bucket,
            VersionQuery {
                prefix: "根/",
                delimiter: "/",
                key_marker: None,
                version_marker: None,
                limit: 6,
            },
        )
        .await?;
    assert!(page.truncated);
    let ids = page
        .entries
        .into_iter()
        .filter_map(|v| match v {
            VersionEntry::Object { key, version, .. } if key == "根/b0" => Some(version),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        ids,
        [
            deleted[1].as_ref().unwrap().version.unwrap(),
            deleted[0].as_ref().unwrap().version.unwrap(),
            VersionId::Null,
        ]
    );
    Ok(())
}

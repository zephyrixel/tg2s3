//! Exercise the last pre-versioning schema and publication failures on both engines.
use super::*;
use crate::config::Config;
use crate::db::CatalogSnapshot;
use crate::model::{DeleteTarget, ObjectKey, VersionId, Versioning};
use sqlx::{ConnectOptions, Connection, migrate::Migrate};

const LEGACY: &str = "
    INSERT INTO buckets(name,created_at) VALUES('photos',unixepoch());
    INSERT INTO multipart_uploads(upload_id,bucket,object_key,metadata_json,kind,created_at)
        VALUES('first','photos','k','{}','multipart',1),('second','photos','k','{}','multipart',3);
    INSERT INTO objects(bucket,object_key,size,etag,metadata_json,created_at,modified_at,generation)
        VALUES('photos','k',0,'empty','{}',1,2,'0123456789abcdef');
    INSERT INTO multipart_receipts(upload_id,bucket,object_key,fingerprint,etag,completed_at)
        VALUES('uncertain','photos','k','abcdef','stale',(SELECT created_at FROM buckets)),
              ('valid','photos','k','abcdef','good',(SELECT created_at+1 FROM buckets));
";

#[tokio::test]
async fn sqlite_upgrade_and_rollback() -> Result<()> {
    let dir = tempdir()?;
    let config = Config::parse("s3.allow_anonymous=true", dir.path())?;
    let crate::config::Database::Sqlite(path) = &config.database else {
        unreachable!()
    };
    std::fs::create_dir_all(&config.data_dir)?;
    let mut old = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .connect()
        .await?;
    old.ensure_migrations_table().await?;
    for migration in crate::db::backend::sqlite::MIGRATOR
        .iter()
        .take_while(|m| m.version < 20261226020000)
    {
        old.apply(migration).await?;
    }
    let seed = LEGACY.replace("'0123456789abcdef'", "CAST('0123456789abcdef' AS BLOB)");
    sqlx::raw_sql(&seed).execute(&mut old).await?;
    old.close().await?;
    upgrade_and_rollback(config, false).await
}

#[sqlx::test(migrations = false)]
#[ignore = "requires DATABASE_URL with PostgreSQL CREATEDB"]
async fn postgres_upgrade_and_rollback(
    _: sqlx::postgres::PgPoolOptions,
    options: sqlx::postgres::PgConnectOptions,
) -> Result<()> {
    let dir = tempdir()?;
    let mut config = Config::parse("s3.allow_anonymous=true", dir.path())?;
    config.database = crate::config::Database::Postgres(options.to_url_lossy());
    let mut old = options.connect().await?;
    sqlx::raw_sql("CREATE SCHEMA tg2s3; SET search_path TO tg2s3")
        .execute(&mut old)
        .await?;
    old.ensure_migrations_table().await?;
    for migration in sqlx::migrate!("./migrations/postgres")
        .iter()
        .take_while(|m| m.version < 20261226020000)
    {
        old.apply(migration).await?;
    }
    sqlx::raw_sql(LEGACY).execute(&mut old).await?;
    old.close().await?;
    upgrade_and_rollback(config, true).await
}

async fn upgrade_and_rollback(config: Config, pg: bool) -> Result<()> {
    {
        let before = CatalogSnapshot::connect(&config.database).await?;
        let stats = before.stats().await?;
        assert_eq!((stats.visible_objects, stats.ambiguous_receipts), (1, 1));
    }
    let db = Db::connect(&config).await?;
    let bucket = "photos";
    assert_eq!(db.versioning(bucket).await?, Versioning::Unversioned);
    let orders: Vec<i64> =
        sqlx::query_scalar("SELECT sort_order FROM multipart_uploads ORDER BY upload_id")
            .fetch_all(db.pool())
            .await?;
    let object_order: i64 = sqlx::query_scalar("SELECT sort_order FROM objects")
        .fetch_one(db.pool())
        .await?;
    assert_eq!(orders, [-1, -3]);
    assert!(orders[0] > object_order && object_order > orders[1]);
    let receipts: Vec<String> = sqlx::query_scalar("SELECT upload_id FROM multipart_receipts")
        .fetch_all(db.pool())
        .await?;
    assert_eq!(receipts, ["valid"]);
    db.set_versioning(bucket, Versioning::Enabled).await?;
    let key = ObjectKey::current(bucket, "k");
    let head = db.object_head(key, None).await?;
    assert_eq!(head.version_id, Some(VersionId::Null));
    assert_eq!(head.tag_count, 0);
    let original = [("state".into(), "draft".into())].into();
    db.set_object_tags(key, &original).await?;
    let reject_tag = if pg {
        "ALTER TABLE object_tags ADD CONSTRAINT fail_tag CHECK (key<>'fail')"
    } else {
        "CREATE TRIGGER fail_tag BEFORE INSERT ON object_tags WHEN NEW.key='fail'
          BEGIN SELECT RAISE(ABORT,'injected tag failure'); END"
    };
    sqlx::query(reject_tag).execute(db.pool()).await?;
    let tags = [("fail".into(), "publish".into())].into();
    assert!(db.set_object_tags(key, &tags).await.is_err());
    // Failing after inserting the version must roll back both the new row
    // and the change to the old version's current status.
    assert!(
        db.copy_object(
            &head,
            key.version,
            bucket,
            key.key,
            UploadMetadata {
                tags,
                ..Default::default()
            },
            &Default::default()
        )
        .await
        .is_err()
    );
    let (restored, tags) = db.tagged_object(key).await?;
    assert_eq!(restored.generation, head.generation);
    assert_eq!(tags, original);
    let failure = if pg {
        "ALTER TABLE objects ADD CONSTRAINT fail_write CHECK (object_key<>'fail')"
    } else {
        "CREATE TRIGGER fail_write BEFORE INSERT ON objects WHEN NEW.object_key='fail'
          BEGIN SELECT RAISE(ABORT,'injected write failure'); END"
    };
    sqlx::query(failure).execute(db.pool()).await?;
    // Fail in the second INSERT so an earlier chunk must roll back as well.
    let targets = (0..201)
        .map(|i| DeleteTarget {
            key: if i == 200 { "fail" } else { "k" }.into(),
            version: Default::default(),
            condition: Default::default(),
        })
        .collect::<Vec<_>>();
    assert!(db.delete_targets(bucket, &targets).await.is_err());
    assert_eq!(db.object_head(key, None).await?.generation, head.generation);
    let stats = db.stats().await?;
    assert_eq!(
        (
            stats.visible_objects,
            stats.historical_objects,
            stats.delete_markers,
            stats.version_anomalies
        ),
        (1, 0, 0, 0)
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT last_order FROM buckets")
            .fetch_one(db.pool())
            .await?,
        -4
    );
    sqlx::query("UPDATE objects SET noncurrent_since=1")
        .execute(db.pool())
        .await?;
    assert_eq!(db.stats().await?.version_anomalies, 1);
    Ok(())
}

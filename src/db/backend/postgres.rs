use super::{Catalog, Lease, Mode};
use anyhow::{Context, Result, bail};
use sqlx::any::AnyPoolOptions;
use sqlx::{AnyConnection, AnyPool, Connection, Executor, PgConnection};
use std::time::Duration;
use url::Url;

static POSTGRES_MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations/postgres");

pub(super) async fn open(url: &Url, mode: Mode) -> Result<Catalog> {
    let mut owner = PgConnection::connect(url.as_str())
        .await
        .context("connect PostgreSQL catalog")?;
    // A new process must acquire an exclusive database-local lock. Downgrade
    // to shared on the same session so worker connections can hold it too.
    // Even if the owner disconnects, active workers still exclude new owners.
    // A just-closed session may still be releasing locks on the server.
    owner
        .execute(
            "SET lock_timeout = '500ms';
             SELECT pg_advisory_lock(1952920371);
             RESET lock_timeout;
             SELECT pg_advisory_lock_shared(1952920371);
             SELECT pg_advisory_unlock(1952920371);
             SET search_path TO tg2s3",
        )
        .await
        .context("cannot lock PostgreSQL catalog, another tg2s3 process may own it")?;
    let (pid, has_schema): (i32, bool) =
        sqlx::query_as("SELECT pg_backend_pid(), to_regnamespace('tg2s3') IS NOT NULL")
            .fetch_one(&mut owner)
            .await?;
    if mode == Mode::Serve {
        // Even CREATE SCHEMA IF NOT EXISTS requires database-level CREATE.
        if !has_schema {
            owner.execute("CREATE SCHEMA tg2s3").await?;
        }
        POSTGRES_MIGRATOR
            .run(&mut owner)
            .await
            .context("run PostgreSQL migrations")?;
    }
    let pool = AnyPoolOptions::new()
        // Do not spend a network round trip pinging a connection just used.
        .test_before_acquire(false)
        .before_acquire(|conn, meta| {
            Box::pin(async move {
                if meta.idle_for >= Duration::from_secs(10) {
                    conn.ping().await?;
                }
                Ok(true)
            })
        })
        .max_connections(if mode == Mode::Serve { 8 } else { 1 })
        .after_connect(move |conn, _| Box::pin(configure_worker(conn, pid, mode)))
        .connect(url.as_str())
        .await?;
    Ok(Catalog {
        pool,
        lease: Lease::Postgres {
            _owner: Box::new(owner),
        },
    })
}

async fn configure_worker(conn: &mut AnyConnection, pid: i32, mode: Mode) -> sqlx::Result<()> {
    conn.execute(
        "SET search_path TO tg2s3;
         SET synchronous_commit=on;
         SELECT pg_advisory_lock_shared(1952920371)",
    )
    .await?;
    // Check *after* acquiring our share. A replacement process may have
    // taken the catalog between losing the last connection and reconnecting.
    let owns: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory'
         AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
         AND classid=0 AND objid=1952920371 AND objsubid=1 AND pid=$1 AND granted)",
    )
    .bind(pid)
    .fetch_one(&mut *conn)
    .await?;
    if !owns {
        return Err(sqlx::Error::Protocol("lost PostgreSQL catalog lock".into()));
    }
    if mode == Mode::Inspect {
        conn.execute("SET default_transaction_read_only=on").await?;
    }
    Ok(())
}

pub(super) async fn check(pool: &AnyPool) -> Result<()> {
    let invalid: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM pg_constraint
             WHERE connamespace='tg2s3'::regnamespace AND NOT convalidated)",
    )
    .fetch_one(pool)
    .await?;
    if invalid {
        bail!("PostgreSQL catalog has unvalidated constraints");
    }
    Ok(())
}

use super::*;
use crate::config::Config;
use crate::db::Db;
use std::sync::Mutex;
use tempfile::{NamedTempFile, tempdir};

#[tokio::test]
async fn logs_final_status_once_and_keeps_authentication_data_out_of_logs() -> Result<()> {
    let dir = tempdir()?;
    let config = Config::parse(
        "cors.allowed_origins=['https://allowed.example']\n[buckets.photos]",
        dir.path(),
    )?;
    let db = Db::open(&config.db_path).await?;
    db.create_bucket("photos").await?;
    let engine = Arc::new(Engine::new(config, db, Default::default(), 0));
    let log = NamedTempFile::new()?;
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_target(false)
        .with_writer(Mutex::new(log.reopen()?))
        .finish();
    let _subscriber = tracing::subscriber::set_default(subscriber);
    let preflight = |origin: &str, headers: &str| {
        Request::builder()
            .method(Method::OPTIONS)
            .uri("/photos/private-name")
            .header(header::ORIGIN, origin)
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "GET")
            .header(header::ACCESS_CONTROL_REQUEST_HEADERS, headers)
    };
    for (request, status, level) in [
        (
            preflight("https://allowed.example", "x-amz-date"),
            204,
            "INFO",
        ),
        (
            preflight("https://other.example", "x-amz-date"),
            403,
            "WARN",
        ),
        (
            preflight("https://allowed.example", "bad header"),
            400,
            "INFO",
        ),
        (
            Request::get("/photos/private-name?X-Amz-Signature=private-signature")
                .header(header::AUTHORIZATION, "SignedHeaders=private-credential")
                .header("x-amz-content-sha256", "private-digest"),
            403,
            "WARN",
        ),
    ] {
        let reply = handle(State(engine.clone()), request.body(Body::empty())?).await;
        assert_eq!(reply.status().as_u16(), status);
        assert!(reply.headers().contains_key(header::VARY));
        let id = reply.headers()["x-amz-request-id"].to_str()?;
        let text = std::fs::read_to_string(log.path())?;
        assert!(!text.contains("private-"), "{text}");
        let mut lines = text.lines().filter(|line| line.contains(id));
        let entry = lines.next().expect("response log");
        assert!(
            entry.contains(&format!("status={status}")) && entry.contains(level),
            "{entry}"
        );
        assert!(lines.next().is_none());
    }
    let (parts, _) = Request::get("/photos/private-name").body(())?.into_parts();
    let error = anyhow!("upstream\nsecond line").context("download block 3");
    let reply = response::finish(
        &engine,
        &parts,
        None,
        "internal-test",
        Instant::now(),
        Err(error),
    )
    .await;
    assert_eq!(reply.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body = String::from_utf8(to_bytes(reply.into_body(), 1024).await?.to_vec())?;
    assert!(body.contains("<Message>Internal server error</Message>"));
    assert!(!body.contains("upstream") && !body.contains("block 3"));
    let logs = std::fs::read_to_string(log.path())?;
    let last = logs.lines().last().unwrap();
    assert!(last.contains("ERROR") && last.contains("request_id=internal-test"));
    assert!(
        last.contains(r"download block 3: upstream\nsecond line"),
        "{last}"
    );
    assert!(!logs.contains("private-name"));
    Ok(())
}

#[tokio::test]
async fn unavailable_cors_policy_denies_preflight_and_preserves_the_operation_result() -> Result<()>
{
    let dir = tempdir()?;
    let config = Config::parse("s3.allow_anonymous=true\n[buckets.data]", dir.path())?;
    let db = Db::open(&config.db_path).await?;
    db.create_bucket("data").await?;
    sqlx::query("INSERT INTO bucket_cors VALUES ('data','invalid',1,1)")
        .execute(db.pool())
        .await?;
    let engine = Arc::new(Engine::new(config, db, Default::default(), 0));
    for (method, expected) in [
        (Method::OPTIONS, StatusCode::INTERNAL_SERVER_ERROR),
        (Method::DELETE, StatusCode::NO_CONTENT),
        (Method::HEAD, StatusCode::NOT_FOUND),
    ] {
        let request = Request::builder()
            .method(method)
            .uri("/data/key")
            .header(header::ORIGIN, "https://client.example")
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "DELETE")
            .body(Body::empty())?;
        let response = handle(State(engine.clone()), request).await;
        assert_eq!(response.status(), expected);
        let headers = response.headers();
        assert!(headers.contains_key("x-amz-request-id") && headers.contains_key(header::VARY));
        assert!(!headers.contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN));
    }
    Ok(())
}

#[tokio::test]
async fn control_body_limits_are_client_errors_even_before_authentication() -> Result<()> {
    let dir = tempdir()?;
    let config = Config::parse("s3.allow_anonymous=true\n[buckets.data]", dir.path())?;
    let db = Db::open(&config.db_path).await?;
    db.create_bucket("data").await?;
    let engine = Arc::new(Engine::new(config, db, Default::default(), 0));
    for (request, limit) in [
        (Request::put("/data?cors"), 1 << 20),
        (Request::post("/data/key?uploadId=id"), 2 << 20),
        (Request::post("/data?delete"), 4 << 20),
    ] {
        let response = handle(
            State(engine.clone()),
            request.body(Body::from(vec![0; limit + 1]))?,
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let id = response.headers()["x-amz-request-id"].to_str()?.to_owned();
        let body = String::from_utf8(to_bytes(response.into_body(), 1024).await?.to_vec())?;
        assert!(body.contains(&format!("<RequestId>{id}</RequestId>")));
        assert!(body.contains("<Code>InvalidRequest</Code><Message>InvalidRequest</Message>"));
        assert!(!body.contains("length limit"));
    }
    Ok(())
}

#[tokio::test]
async fn slow_down_uses_upstream_delay_or_the_local_fallback() -> Result<()> {
    let (parts, _) = Request::put("/photos/object").body(())?.into_parts();
    for (delay, expected) in [(None, "5"), (Some(72), "72")] {
        let kind = RequestError::SlowDown(delay);
        let response = error_response(kind, &parts, "test");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[header::RETRY_AFTER], expected);
        let body = to_bytes(response.into_body(), 1024).await?;
        assert!(std::str::from_utf8(&body)?.contains("<Code>SlowDown</Code>"));
    }
    Ok(())
}

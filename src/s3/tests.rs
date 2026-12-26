use super::read::modified;
use super::response::{classify, error_response};
use super::*;
use crate::model::{ObjectHead, ObjectMetadata};
use anyhow::anyhow;
use axum::body::to_bytes;
use http::{Method, Request};
use tower::ServiceExt;

async fn send_request(app: axum::Router, request: Request<Body>) -> Response {
    app.oneshot(request).await.unwrap()
}

#[test]
fn etag_conditions_take_precedence_over_date_conditions() -> Result<()> {
    let object = ObjectHead {
        tag_count: 0,
        version_id: None,
        generation: String::new(),
        part: None,
        id: 1,
        size: 0,
        etag: "current".to_string(),
        metadata: ObjectMetadata::default(),
        modified_at: 100,
    };
    use s3s::dto::{ETag, ETagCondition};
    let old = ETagCondition::ETag(ETag::Strong("old".into()));
    let weak = ETagCondition::ETag(ETag::Weak("current".into()));
    let current = ETagCondition::ETag(ETag::Strong("current".into()));
    assert!(modified(
        &object,
        None,
        Some(&old),
        Some(&timestamp(200)),
        None
    )?);
    assert!(!modified(&object, None, Some(&weak), None, None)?);
    assert!(modified(&object, Some(&weak), None, None, None).is_err());
    assert!(modified(
        &object,
        Some(&current),
        None,
        None,
        Some(&timestamp(50))
    )?);
    Ok(())
}

#[test]
fn maps_typed_s3_errors_without_exposing_untrusted_diagnostics() {
    let incomplete = anyhow!(RequestError::IncompleteBody).context("length 4, expected 10");
    assert_eq!(classify(&incomplete).status(), StatusCode::BAD_REQUEST);
    assert_eq!(classify(&incomplete).code().as_str(), "IncompleteBody");
    let full = anyhow!(std::io::Error::from(std::io::ErrorKind::StorageFull)).context("write pack");
    assert_eq!(classify(&full).status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(classify(&full).code().as_str(), "SlowDown");
    let untrusted = anyhow!("upstream error: NoSuchKey in /secret/catalog");
    assert_eq!(
        classify(&untrusted).status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!(classify(&untrusted).code(), s3s::S3ErrorCode::InternalError);
}

#[tokio::test]
async fn public_revalidation_respects_prefixes_and_never_retries_bad_signatures() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = crate::config::Config::parse(
        r#"
        s3.public_host = "s3.example.com"
        [buckets.photos]
        public_prefixes = ["img/"]
        public_max_age = 60
        "#,
        dir.path(),
    )?;
    let db = crate::db::Db::connect(&config).await?;
    db.create_bucket("photos").await?;
    db.create_upload(&crate::model::UploadRecord {
        upload_id: "seed".into(),
        bucket: "photos".into(),
        key: "img/a".into(),
        kind: "put".into(),
        metadata: Default::default(),
        created_at: 1,
    })
    .await?;
    db.commit_upload("seed", 0, "tag", vec![], &Default::default())
        .await?;
    let engine = router(Engine::new(config, db, Default::default()));
    let send = |request: http::request::Builder| {
        send_request(engine.clone(), request.body(Body::empty()).unwrap())
    };
    let hosted =
        |path: &str| Request::head(path).header(header::HOST, "photos.S3.EXAMPLE.COM:9000");
    assert_eq!(send(hosted("/img/a")).await.status(), StatusCode::OK);
    for path in ["/healthz", "/readyz"] {
        let reply = send(Request::get(path)).await;
        assert_eq!(reply.status(), StatusCode::OK);
        assert_eq!(reply.headers()[header::CACHE_CONTROL], "no-store");
    }
    let response =
        send(Request::get("/photos/img/a?v=1").header(header::IF_NONE_MATCH, "\"tag\"")).await;
    assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        "public, max-age=60"
    );
    assert_eq!(response.headers()[header::ETAG], "\"tag\"");
    assert!(to_bytes(response.into_body(), 0).await?.is_empty());
    for request in [
        hosted("/readyz"),
        Request::get("/photos/"),
        Request::head("/photos/img-old/a"),
        Request::put("/photos/img/a"),
    ] {
        assert_eq!(send(request).await.status(), StatusCode::FORBIDDEN);
    }
    for (request, code) in [
        (
            Request::get("/photos/img/a?X-Amz-Signature=invalid"),
            "AuthorizationQueryParametersError",
        ),
        (
            Request::get("/photos/img/a").header(header::AUTHORIZATION, "invalid"),
            "InvalidRequest",
        ),
    ] {
        let reply = send(request).await;
        assert_eq!(reply.status(), StatusCode::BAD_REQUEST);
        let xml = to_bytes(reply.into_body(), 4096).await?;
        assert!(std::str::from_utf8(&xml)?.contains(&format!("<Code>{code}</Code>")));
    }
    Ok(())
}

mod diagnostics;

#[test]
fn operation_headers_are_singletons_and_stay_on_the_intended_writes() -> Result<()> {
    for (name, value, allowed, rejected) in [
        (
            "x-amz-copy-source",
            "/bucket/key?versionId=null",
            "CopyObject",
            "PutObject",
        ),
        (
            "x-amz-copy-source-range",
            "bytes=0-1",
            "UploadPartCopy",
            "CopyObject",
        ),
        (
            "x-amz-tagging",
            "a=b",
            "CreateMultipartUpload",
            "UploadPart",
        ),
        ("x-amz-tagging-directive", "COPY", "CopyObject", "PutObject"),
        (
            "x-amz-checksum-type",
            "COMPOSITE",
            "CompleteMultipartUpload",
            "CopyObject",
        ),
        (
            "x-amz-object-ownership",
            "BucketOwnerEnforced",
            "CreateBucket",
            "PutObject",
        ),
    ] {
        let mut headers = HeaderMap::new();
        headers.insert(name, value.parse()?);
        headers::validate(allowed, &headers)?;
        assert!(
            headers::validate(rejected, &headers).is_err(),
            "{name} {rejected}"
        );
        headers.append(name, value.parse()?);
        assert!(
            headers::validate(allowed, &headers).is_err(),
            "duplicate {name}"
        );
    }
    Ok(())
}

use super::read::{modified, parse_range};
use super::response::{classify, error_response};
use super::target::Target;
use super::xml::{BucketLocation, CompleteMultipartResult, InitiateMultipartUpload};
use super::*;
use crate::model::ObjectHead;
use anyhow::anyhow;
use axum::body::to_bytes;
use axum::http::Uri;
use quick_xml::se::to_string;

#[test]
fn parses_full_suffix_and_open_ranges() -> Result<()> {
    assert_eq!(parse_range(None, 10)?, 0..10);
    assert_eq!(parse_range(Some("bytes=2-5"), 10)?, 2..6);
    assert_eq!(parse_range(Some("bytes=7-"), 10)?, 7..10);
    assert_eq!(parse_range(Some("bytes=-3"), 10)?, 7..10);
    assert_eq!(parse_range(Some("bytes=-16"), 10)?, 0..10);
    assert!(parse_range(Some("bytes=-1"), 0).is_err());
    assert!(parse_range(Some("bytes=10-"), 10).is_err());
    Ok(())
}

#[test]
fn etag_conditions_take_precedence_over_date_conditions() -> Result<()> {
    let object = ObjectHead {
        generation: String::new(),
        part: None,
        id: 1,
        size: 0,
        etag: "current".to_string(),
        metadata: ObjectMetadata::default(),
        modified_at: 100,
    };
    let mut headers = HeaderMap::new();
    headers.insert(header::IF_NONE_MATCH, HeaderValue::from_static("\"old\""));
    headers.insert(
        header::IF_MODIFIED_SINCE,
        HeaderValue::from_str(&httpdate::fmt_http_date(
            std::time::UNIX_EPOCH + std::time::Duration::from_secs(200),
        ))?,
    );
    assert!(modified(&object, &headers)?);

    headers.append(header::IF_NONE_MATCH, r#"W/"current""#.parse()?);
    assert!(!modified(&object, &headers)?);

    let mut headers = HeaderMap::new();
    headers.insert(header::IF_MATCH, r#"W/"current""#.parse()?);
    assert!(modified(&object, &headers).is_err());
    headers.insert(header::IF_MATCH, HeaderValue::from_static("\"current\""));
    headers.insert(
        header::IF_UNMODIFIED_SINCE,
        HeaderValue::from_str(&httpdate::fmt_http_date(
            std::time::UNIX_EPOCH + std::time::Duration::from_secs(50),
        ))?,
    );
    assert!(modified(&object, &headers)?);
    Ok(())
}

#[test]
fn parses_path_style_and_validates_bucket_names() -> Result<()> {
    let uri: Uri = "/my-bucket/folder%2Ffile.txt".parse()?;
    let target = Target::parse(&uri, &HeaderMap::new(), None)?;
    assert_eq!(target.bucket.as_deref(), Some("my-bucket"));
    assert_eq!(target.key.as_deref(), Some("folder/file.txt"));
    let key = |path: &str| -> Result<_> {
        Ok(Target::parse(&path.parse()?, &HeaderMap::new(), None)?.key)
    };
    assert_eq!(key("/bucket/")?, None);
    assert_eq!(key("/bucket//folder/")?.as_deref(), Some("/folder/"));
    assert!(validate_bucket("my-bucket").is_ok());
    assert!(validate_bucket("bad_bucket").is_err());
    Ok(())
}

#[tokio::test]
async fn serializes_standard_s3_error_root() -> Result<()> {
    let (parts, _) = Request::get("/A").body(())?.into_parts();
    let response = error_response(RequestError::SignatureDoesNotMatch, &parts, "request-1");
    let body = to_bytes(response.into_body(), 1024 * 1024).await?;
    let body = std::str::from_utf8(&body)?;
    assert!(body.contains("<Error><Code>SignatureDoesNotMatch</Code>"));
    Ok(())
}

#[test]
fn serializes_s3_multipart_and_location_roots() -> Result<()> {
    let initiate = to_string(&InitiateMultipartUpload {
        bucket: "bucket".to_string(),
        key: "key".to_string(),
        upload_id: "upload".to_string(),
    })?;
    assert!(initiate.starts_with("<InitiateMultipartUploadResult>"));

    let complete = to_string(&CompleteMultipartResult {
        checksum: None,
        checksum_type: None,
        location: "/bucket/key".to_string(),
        bucket: "bucket".to_string(),
        key: "key".to_string(),
        etag: "etag".to_string(),
    })?;
    assert!(complete.starts_with("<CompleteMultipartUploadResult>"));

    let location = to_string(&BucketLocation {
        location: "us-east-1".to_string(),
    })?;
    assert_eq!(
        location,
        "<LocationConstraint>us-east-1</LocationConstraint>"
    );
    Ok(())
}

#[test]
fn maps_typed_s3_errors_without_exposing_untrusted_diagnostics() {
    assert_eq!(
        RequestError::InvalidArgument.status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(RequestError::BucketNotEmpty.status(), StatusCode::CONFLICT);
    let incomplete = anyhow!(RequestError::IncompleteBody).context("length 4, expected 10");
    assert_eq!(classify(&incomplete).status(), StatusCode::BAD_REQUEST);
    assert_eq!(classify(&incomplete).code(), "IncompleteBody");
    assert_eq!(RequestError::InvalidPartOrder.code(), "InvalidPartOrder");
    let full = anyhow!(std::io::Error::from(std::io::ErrorKind::StorageFull)).context("write pack");
    assert_eq!(classify(&full).status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(classify(&full).code(), "SlowDown");
    let untrusted = anyhow!("upstream error: NoSuchKey in /secret/catalog");
    assert_eq!(
        classify(&untrusted).status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!(classify(&untrusted).code(), "InternalError");
    assert_eq!(
        classify(&untrusted).public_message(),
        "Internal server error"
    );
}

#[tokio::test]
async fn verifies_fragmented_aws_chunks_through_the_end_of_the_trailer() -> Result<()> {
    use futures_util::{TryStreamExt, stream};
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_ENCODING, "aws-chunked, gzip".parse()?);
    headers.insert(
        "x-amz-content-sha256",
        "STREAMING-UNSIGNED-PAYLOAD-TRAILER".parse()?,
    );
    headers.insert("x-amz-trailer", "x-amz-checksum-crc32".parse()?);
    headers.insert("x-amz-checksum-algorithm", "CRC32".parse()?);
    headers.insert("x-amz-decoded-content-length", "9".parse()?);
    assert_eq!(
        metadata_from_headers(&headers).content_encoding.as_deref(),
        Some("gzip")
    );
    let decode = async |suffix: &str| {
        let framed = format!("3\r\n123\r\n6\r\n456789\r\n0\r\nx-amz-checksum-crc32:{suffix}");
        let frames = framed
            .into_bytes()
            .into_iter()
            .map(|b| Ok::<_, std::io::Error>(vec![b]));
        let mut input =
            body::upload_input(&headers, Body::from_stream(stream::iter(frames)), None)?;
        assert_eq!(input.length, Some(9));
        while let Some(data) = input.stream.try_next().await? {
            input.checksums.update(&data);
        }
        input.checksums.verify(&[])
    };
    for suffix in ["y/Q5Jg==\r\n\r\n", "y/Q5Jg==\n\r\n\r\n"] {
        assert_eq!(decode(suffix).await?.unwrap().value, "y/Q5Jg==");
    }
    assert_eq!(
        classify(&decode("AAAAAA==\r\n\r\n").await.unwrap_err()),
        RequestError::BadDigest
    );
    assert!(decode("y/Q5Jg==\r\n").await.is_err());
    assert!(decode("y/Q5Jg==\n\r\n").await.is_err());
    assert!(decode("y/Q5Jg==\r\n\r\nextra").await.is_err());
    headers.insert("x-amz-checksum-algorithm", "CRC32C".parse()?);
    assert!(body::upload_input(&headers, Body::empty(), None).is_err());
    Ok(())
}

#[test]
fn serializes_per_key_delete_errors() -> Result<()> {
    let xml = to_string(&super::xml::DeleteResult {
        deleted: Some(vec![super::xml::DeletedXml {
            key: "kept".to_string(),
        }]),
        errors: vec![super::xml::DeleteErrorXml {
            key: "failed".to_string(),
            code: "InternalError".to_string(),
            message: "boom".to_string(),
        }],
    })?;
    assert!(xml.contains("<Deleted><Key>kept</Key></Deleted>"));
    assert!(xml.contains("<Error><Key>failed</Key><Code>InternalError</Code>"));
    Ok(())
}

#[test]
fn rejects_invalid_utf8_paths_as_client_errors() -> Result<()> {
    let uri: Uri = "/bucket/%FF".parse()?;
    let error = Target::parse(&uri, &HeaderMap::new(), None)
        .err()
        .ok_or_else(|| anyhow!("expected invalid path error"))?;
    assert_eq!(classify(&error).status(), StatusCode::BAD_REQUEST);
    let error = parse_copy_source("/bucket/%FF")
        .err()
        .ok_or_else(|| anyhow!("expected invalid copy source error"))?;
    assert_eq!(classify(&error).status(), StatusCode::BAD_REQUEST);
    Ok(())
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
    let db = crate::db::Db::open(&config.db_path).await?;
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
    let engine = Arc::new(Engine::new(config, db, Default::default(), 0));
    let send = |request: http::request::Builder| {
        handle(State(engine.clone()), request.body(Body::empty()).unwrap())
    };
    let hosted =
        |path: &str| Request::head(path).header(header::HOST, "photos.S3.EXAMPLE.COM:9000");
    assert_eq!(send(hosted("/img/a")).await.status(), StatusCode::OK);
    assert_eq!(send(Request::get("/readyz")).await.status(), StatusCode::OK);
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
        Request::get("/photos/img/a?X-Amz-Signature=invalid"),
        Request::get("/photos/img/a").header(header::AUTHORIZATION, "invalid"),
    ] {
        assert_eq!(send(request).await.status(), StatusCode::FORBIDDEN);
    }
    Ok(())
}

mod diagnostics;

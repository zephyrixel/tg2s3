use super::object::validate_object_layout;
use super::*;
use crate::config::Config;
use crate::model::{BlockRef, ObjectCondition, ObjectRecord, TelegramBackend, UploadMetadata};
use anyhow::{Context, Result, anyhow};
use axum::body::Body;
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::response::Response;
use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::stream;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use tempfile::tempdir;
use tokio::sync::Notify;

// Run the same gateway scenarios against SQLx's isolated test databases.
macro_rules! postgres_test {
    ($name:ident, $scenario:ident) => {
        #[sqlx::test(migrations = false)]
        #[ignore = "requires DATABASE_URL with PostgreSQL CREATEDB"]
        async fn $name(
            _: sqlx::postgres::PgPoolOptions,
            options: sqlx::postgres::PgConnectOptions,
        ) -> Result<()> {
            use sqlx::ConnectOptions;
            $scenario(Some(options.to_url_lossy())).await
        }
    };
}

#[derive(Clone)]
struct MockState {
    files: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    next_id: Arc<std::sync::atomic::AtomicI64>,
    delete_count: Arc<std::sync::atomic::AtomicUsize>,
    upload_started: Arc<Notify>,
    wrong_range: Arc<std::sync::atomic::AtomicBool>,
}

async fn mock_telegram(State(state): State<MockState>, request: Request<Body>) -> Response {
    let path = request.uri().path().to_string();
    if path.ends_with("/getMe") {
        return json_response(r#"{"ok":true,"result":{"id":1}}"#);
    }
    if path.ends_with("/getChat") {
        let chat = url::form_urlencoded::parse(request.uri().query().unwrap().as_bytes())
            .find(|(key, _)| key == "chat_id")
            .unwrap()
            .1;
        return json_response(&format!(
            r#"{{"ok":true,"result":{{"id":{chat},"type":"supergroup","title":"test"}}}}"#
        ));
    }
    if path.ends_with("/getChatMember") {
        return json_response(
            r#"{"ok":true,"result":{"status":"administrator","can_delete_messages":true,"can_post_messages":true}}"#,
        );
    }
    if path.ends_with("/sendDocument") {
        state.upload_started.notify_one();
        let content_type = request
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let bytes = axum::body::to_bytes(request.into_body(), 32 * 1024 * 1024)
            .await
            .unwrap();
        let data = multipart_document(&bytes, &content_type);
        let id = state
            .next_id
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let file_id = format!("file-{id}");
        state
            .files
            .lock()
            .unwrap()
            .insert(file_id.clone(), data.clone());
        return json_response(&format!(
            r#"{{"ok":true,"result":{{"message_id":{id},"date":{},"document":{{"file_id":"{}","file_unique_id":"unique-{}","file_size":{}}}}}}}"#,
            now(),
            file_id,
            id,
            data.len()
        ));
    }
    if path.ends_with("/getFile") {
        let query: HashMap<String, String> =
            url::form_urlencoded::parse(request.uri().query().unwrap_or_default().as_bytes())
                .into_owned()
                .collect();
        let file_id = query.get("file_id").cloned().unwrap_or_default();
        return json_response(&format!(
            r#"{{"ok":true,"result":{{"file_path":"file/{}"}}}}"#,
            file_id
        ));
    }
    if path.ends_with("/deleteMessage") {
        state
            .delete_count
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        return json_response(r#"{"ok":true,"result":true}"#);
    }
    if path.ends_with("/deleteMessages") {
        let bytes = axum::body::to_bytes(request.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let form: HashMap<String, String> =
            url::form_urlencoded::parse(&bytes).into_owned().collect();
        let ids: Vec<i64> =
            serde_json::from_str(form.get("message_ids").map(String::as_str).unwrap_or("[]"))
                .unwrap();
        state
            .delete_count
            .fetch_add(ids.len(), std::sync::atomic::Ordering::SeqCst);
        return json_response(r#"{"ok":true,"result":true}"#);
    }
    if path.contains("/file/bot") {
        let file_id = path.rsplit('/').next().unwrap_or_default();
        let Some(data) = state.files.lock().unwrap().get(file_id).cloned() else {
            return status_response(StatusCode::NOT_FOUND);
        };
        let (start, end) = request
            .headers()
            .get("range")
            .and_then(|value| value.to_str().ok())
            .and_then(parse_test_range)
            .unwrap_or((0, data.len().saturating_sub(1)));
        let end = end.min(data.len().saturating_sub(1));
        let bytes = if data.is_empty() {
            Vec::new()
        } else {
            data[start.min(data.len())..=end].to_vec()
        };
        let mut response = Response::new(Body::from(bytes));
        *response.status_mut() = StatusCode::PARTIAL_CONTENT;
        let reported_start = if state.wrong_range.load(std::sync::atomic::Ordering::SeqCst) {
            start + 1
        } else {
            start
        };
        response.headers_mut().insert(
            "content-range",
            format!("bytes {reported_start}-{end}/{}", data.len())
                .parse()
                .unwrap(),
        );
        return response;
    }
    status_response(StatusCode::NOT_FOUND)
}

/// Released blocks are reclaimed by a background task; poll until the mock has
/// observed the expected number of Telegram deletions.
async fn wait_for_deletes(
    counter: &Arc<std::sync::atomic::AtomicUsize>,
    expected: usize,
) -> Result<()> {
    for _ in 0..200 {
        if counter.load(std::sync::atomic::Ordering::SeqCst) >= expected {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let value = counter.load(std::sync::atomic::Ordering::SeqCst);
    anyhow::ensure!(
        value == expected,
        "expected {expected} Telegram deletions, observed {value}"
    );
    Ok(())
}

fn json_response(body: &str) -> Response {
    Response::builder()
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}
fn status_response(status: StatusCode) -> Response {
    Response::builder()
        .status(status)
        .body(Body::empty())
        .unwrap()
}
fn parse_test_range(value: &str) -> Option<(usize, usize)> {
    let value = value.strip_prefix("bytes=")?;
    let (start, end) = value.split_once('-')?;
    Some((start.parse().ok()?, end.parse().ok()?))
}
fn multipart_document(body: &[u8], content_type: &str) -> Vec<u8> {
    let boundary = content_type.split("boundary=").nth(1).unwrap_or_default();
    let marker = br#"name="document""#;
    let header_start = body
        .windows(marker.len())
        .position(|window| window == marker)
        .unwrap();
    let data_start = body[header_start..]
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap()
        + header_start
        + 4;
    let end_marker = format!("\r\n--{boundary}");
    let data_end = body[data_start..]
        .windows(end_marker.len())
        .position(|window| window == end_marker.as_bytes())
        .unwrap()
        + data_start;
    body[data_start..data_end].to_vec()
}

#[test]
fn validates_object_block_layout() {
    let object = ObjectRecord {
        version_id: None,
        id: 1,
        generation: "fixture".to_string(),
        bucket: "bucket".to_string(),
        key: "key".to_string(),
        size: 3,
        etag: "etag".to_string(),
        metadata: Default::default(),
        created_at: 0,
        modified_at: 0,
        blocks: vec![BlockRef {
            id: 1,
            ordinal: 0,
            offset: 0,
            size: 3,
            document_size: 3,
            document_offset: 0,
            storage_id: 0,
            chat_id: -100,
            backend: TelegramBackend::BotApi,
            location: crate::model::BlockLocation::Telegram(crate::model::RemoteDocument {
                message_id: 1,
                document_id: None,
                file_id: "file".to_string(),
                file_unique_id: "unique".to_string(),
                message_date: 1,
            }),
        }],
    };
    assert!(validate_object_layout(&object).is_ok());
    let mut duplicate = object.clone();
    duplicate.size = 6;
    duplicate.blocks.push(BlockRef {
        offset: 3,
        ..duplicate.blocks[0].clone()
    });
    assert!(validate_object_layout(&duplicate).is_ok());
    duplicate.blocks[1].document_offset = 1;
    assert!(validate_object_layout(&duplicate).is_err());

    let mut invalid = object;
    invalid.blocks[0].offset = 1;
    assert!(validate_object_layout(&invalid).is_err());
}

async fn mock_server() -> Result<(SocketAddr, MockState)> {
    let state = MockState {
        files: Arc::new(Mutex::new(HashMap::new())),
        next_id: Arc::new(std::sync::atomic::AtomicI64::new(1)),
        delete_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        upload_started: Arc::new(Notify::new()),
        wrong_range: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    let app = axum::Router::new()
        .fallback(mock_telegram)
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .context("bind Telegram mock listener")?;
    let address: SocketAddr = listener
        .local_addr()
        .context("read Telegram mock listener address")?;
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    Ok((address, state))
}

#[tokio::test]
async fn cross_store_copy_streams_to_the_destination_with_one_slot() -> Result<()> {
    cross_store_copy(None).await
}

postgres_test!(postgres_cross_store_copy, cross_store_copy);

async fn cross_store_copy(postgres: Option<url::Url>) -> Result<()> {
    let (source, _) = mock_server().await?;
    let (target, remote) = mock_server().await?;
    let dir = tempdir()?;
    let mut config = Config::parse(
        &format!(
            r#"
        transfer.max_concurrent_transfers = 1
        transfer.max_concurrent_downloads = 1
        transfer.max_wait_secs = 0
        [telegram]
        bot_token = "test"
        chat_id = -100
        document_size = 2
        [telegram.bot_api]
        endpoint = "http://{source}"
        [routes.images]
        store = "media"
        [stores.media]
        chat_id = -200
        document_size = 3
        [stores.media.bot_api]
        endpoint = "http://{target}"
    "#
        ),
        dir.path(),
    )?;
    if let Some(url) = postgres {
        config.database = crate::config::Database::Postgres(url);
    }
    let engine = crate::bootstrap::prepare(config).await?;
    assert!(engine.list_buckets(None, "", "", 1).await?.is_empty());
    engine.create_bucket("source").await?;
    engine.create_bucket("images").await?;
    let scoped = engine.list_buckets(Some("images"), "", "", 1).await?;
    assert_eq!(scoped.len(), 1);
    assert_eq!(scoped[0].name, "images");
    let bytes = Bytes::from_static(b"photo");
    let body = UploadInput::new(write_bytes(bytes.clone()), Some(5));
    engine
        .put_object(
            "source",
            "img",
            body,
            Default::default(),
            Default::default(),
        )
        .await?;
    // Queue a competing reader after the first frame. The copy must
    // finish reading without waiting for a second download slot.
    {
        let read = engine
            .open_read(
                crate::model::ObjectKey::current("source", "img"),
                None,
                |h| Ok(0..h.size),
            )
            .await?;
        let mut input = engine.copy_input(read);
        assert!(input.stream.try_next().await?.is_some());
        tokio::select! {
            biased;
            _ = engine.limits.downloads.acquire() => panic!("copy yielded its download slot"),
            result = input.stream.try_collect::<Vec<_>>() => { result?; }
        }
        // Source EOF can precede the last Telegram upload acknowledgement.
        assert!(engine.limits.admission.acquire().await.is_err());
    }
    let original = engine
        .head_object(crate::model::ObjectKey::current("source", "img"), None)
        .await?;
    engine
        .copy_object(
            (crate::model::ObjectKey::current("source", "img"), &original),
            "images",
            "copy",
            Default::default(),
            &Default::default(),
        )
        .await?;
    let copy = engine.get_object("images", "copy").await?;
    assert_eq!(remote.files.lock().unwrap().len(), 2);
    assert!(
        copy.blocks
            .iter()
            .all(|b| b.chat_id == -200 && b.storage_id != 0)
    );
    engine
        .delete_object("source", "img", &Default::default())
        .await?;
    engine.run_gc(10).await?;
    let read = engine
        .open_read(
            crate::model::ObjectKey::current("images", "copy"),
            None,
            |head| Ok(0..head.size),
        )
        .await?;
    let chunks: Vec<_> = engine.range_stream(read).try_collect().await?;
    assert_eq!(chunks.concat(), bytes);
    Ok(())
}

#[tokio::test]
async fn puts_and_reads_ranges_through_telegram() -> Result<()> {
    object_round_trip(None).await
}

postgres_test!(postgres_object_round_trip, object_round_trip);

async fn object_round_trip(postgres: Option<url::Url>) -> Result<()> {
    let (address, state) = mock_server().await?;
    let wrong_range = state.wrong_range.clone();
    let delete_count = state.delete_count.clone();
    let upload_started = state.upload_started.clone();
    let directory = tempdir()?;
    let mut config = Config::parse(
        &format!(
            r#"
        data_dir = "."
        [s3]
        allow_anonymous = true
        [telegram]
        bot_token = "token"
        chat_id = -100
        document_size = 8
        [telegram.bot_api]
        endpoint = "http://{address}"
        [transfer]
        max_concurrent_uploads = 2
        max_concurrent_downloads = 2
        upload_spool_limit = 64
    "#
        ),
        directory.path(),
    )?;
    if let Some(url) = postgres {
        config.database = crate::config::Database::Postgres(url);
    }
    let engine = crate::bootstrap::prepare(config).await?;
    engine.create_bucket("bucket").await?;
    let gc = tokio::spawn(engine.clone().run_background_gc());

    let source_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let release_source = Arc::new(Notify::new());
    let source_done_for_stream = source_done.clone();
    let release_for_stream = release_source.clone();
    let body_stream = stream::unfold(0_u8, move |state| {
        let source_done = source_done_for_stream.clone();
        let release_source = release_for_stream.clone();
        async move {
            match state {
                0 => Some((
                    Ok::<_, std::convert::Infallible>(Bytes::from_static(b"0123")),
                    1,
                )),
                1 => {
                    release_source.notified().await;
                    source_done.store(true, std::sync::atomic::Ordering::SeqCst);
                    Some((Ok(Bytes::from_static(b"4567")), 2))
                }
                _ => None,
            }
        }
    });
    let streaming_upload = {
        let engine = engine.clone();
        tokio::spawn(async move {
            engine
                .put_object(
                    "bucket",
                    "streamed",
                    UploadInput::new(Box::pin(body_stream.map_err(anyhow::Error::from)), Some(8)),
                    UploadMetadata::default(),
                    ObjectCondition::default(),
                )
                .await
        })
    };
    tokio::time::timeout(std::time::Duration::from_secs(2), upload_started.notified())
        .await
        .context("Telegram upload did not start before request EOF")?;
    assert!(!source_done.load(std::sync::atomic::Ordering::SeqCst));
    release_source.notify_one();
    streaming_upload.await??;

    let spooled = engine
        .put_object(
            "bucket",
            "spooled",
            UploadInput::new(
                write_bytes(Bytes::from_static(b"unknown length body")),
                None,
            ),
            UploadMetadata::default(),
            ObjectCondition::default(),
        )
        .await?;
    assert_eq!(spooled.size, 19);
    let mut spools = tokio::fs::read_dir(engine.config.data_dir.join("upload-spool")).await?;
    assert!(spools.next_entry().await?.is_none());

    let data = b"hello telegram storage";
    let mut source = UploadInput::new(
        write_bytes(Bytes::from_static(data)),
        Some(data.len() as i64),
    );
    source.checksums.select(crate::checksum::Algorithm::Crc32)?;
    let object = engine
        .put_object(
            "bucket",
            "file",
            source,
            UploadMetadata::default(),
            ObjectCondition::default(),
        )
        .await?;
    assert_eq!(object.size, data.len() as i64);
    let read = engine
        .open_read(
            crate::model::ObjectKey::current(&object.bucket, &object.key),
            None,
            |_| Ok(6..14),
        )
        .await?;
    assert_eq!(read.snapshot.blocks.len(), 2);
    assert_eq!(read.snapshot.pin.ids.len(), 2);
    let mut stream = Box::pin(engine.range_stream(read));
    let mut result = Vec::new();
    while let Some(chunk) = stream.next().await {
        result.extend_from_slice(&chunk?);
    }
    assert_eq!(result, b"telegram");

    let s3_app = crate::s3::router(engine.clone());
    let s3_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .context("bind S3 test listener")?;
    let s3_address = s3_listener
        .local_addr()
        .context("read S3 test listener address")?;
    let server = tokio::spawn(async move {
        axum::serve(s3_listener, s3_app).await.unwrap();
    });
    let client = reqwest::Client::new();
    let buckets = client
        .get(format!("http://{s3_address}/"))
        .send()
        .await?
        .text()
        .await?;
    assert!(buckets.contains("<Buckets><Bucket>") && buckets.contains("<Name>bucket</Name>"));
    let excessive = format!("http://{s3_address}/bucket/spool-too-large");
    let chunked = || {
        reqwest::Body::wrap_stream(stream::iter([Ok::<_, std::io::Error>(Bytes::from(
            vec![b'x'; 65],
        ))]))
    };
    // Quota limits live files. An upload can reuse the same capacity many times.
    engine.limits.spool.reserve(64)?;
    let rejected = client.put(&excessive).body(chunked()).send().await?;
    engine.limits.spool.release(64);
    assert_eq!(rejected.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(rejected.text().await?.contains("SlowDown"));
    assert_eq!(
        client.head(&excessive).send().await?.status(),
        StatusCode::NOT_FOUND
    );
    assert!(
        tokio::fs::read_dir(engine.config.data_dir.join("upload-spool"))
            .await?
            .next_entry()
            .await?
            .is_none()
    );
    let rolled = client.put(&excessive).body(chunked()).send().await?;
    assert_eq!(rolled.status(), StatusCode::OK);
    assert_eq!(engine.limits.spool.reserved(), 0);
    assert_eq!(
        client.get(&excessive).send().await?.bytes().await?.as_ref(),
        &[b'x'; 65]
    );
    let endpoint = format!("http://{s3_address}/bucket/http-key");
    let preflight = client
        .request(reqwest::Method::OPTIONS, &endpoint)
        .header("origin", "https://cloudreve.example")
        .header("access-control-request-method", "PUT")
        .header("access-control-request-headers", "content-type")
        .send()
        .await?;
    assert_eq!(preflight.status(), reqwest::StatusCode::NO_CONTENT);
    assert_eq!(
        preflight
            .headers()
            .get("access-control-allow-origin")
            .and_then(|value| value.to_str().ok()),
        Some("*")
    );
    assert!(
        preflight
            .headers()
            .get("access-control-allow-methods")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .contains("PUT")
    );
    let response = client.put(&endpoint).body("abcdef").send().await?;
    assert_eq!(response.status(), reqwest::StatusCode::OK);

    let attributes = client
        .get(format!("{endpoint}?attributes"))
        .header(
            "x-amz-object-attributes",
            "ETag, Checksum, ObjectSize, StorageClass",
        )
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    for field in [
        "<ETag>",
        "<ChecksumCRC64NVME>",
        "<ObjectSize>6</ObjectSize>",
        "<StorageClass>STANDARD</StorageClass>",
    ] {
        assert!(attributes.contains(field), "{attributes}");
    }

    // None of these operations may fall through to replacing or deleting
    // the current object, even when the versioned key is last in a batch.
    assert_eq!(
        client
            .put(format!("{endpoint}?tagging"))
            .body("<Tagging/>")
            .send()
            .await?
            .status(),
        StatusCode::BAD_REQUEST
    );
    for request in [
        client
            .put(format!("{endpoint}?unknown-write"))
            .body("unsafe"),
        client.delete(&endpoint).header("x-amz-if-match-size", "3"),
        client
            .put(&endpoint)
            .header("x-amz-server-side-encryption", "AES256"),
    ] {
        assert_eq!(request.send().await?.status(), StatusCode::NOT_IMPLEMENTED);
    }
    assert_eq!(
        client
            .put(&endpoint)
            .header("x-amz-acl", "public-read")
            .send()
            .await?
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        client
            .delete(format!("{endpoint}?versionId=old"))
            .send()
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    let malformed =
        client.post(format!("http://{s3_address}/bucket/?delete")).body(
            "<Delete><Object><Key>http-key</Key></Object><Object><Key>file</Key><VersionId>v</VersionId></Object></Delete>"
        );
    assert_eq!(malformed.send().await?.status(), StatusCode::BAD_REQUEST);
    let batch = client
        .post(format!("http://{s3_address}/bucket?delete"))
        .body("<Delete><Object><Key>http-key</Key><ETag>stale</ETag></Object></Delete>")
        .send()
        .await?
        .text()
        .await?;
    assert!(batch.contains("<Code>PreconditionFailed</Code>"));
    let kept = client
        .get(format!("{endpoint}?response-content-type=text%2Fplain"))
        .send()
        .await?;
    assert_eq!(kept.status(), StatusCode::FORBIDDEN);
    let current = client
        .get(format!("{endpoint}?v=2"))
        .header("range", "bytes=9-")
        .header("if-range", "\"old\"")
        .send()
        .await?;
    assert_eq!(current.status(), StatusCode::OK);
    let tag = current.headers()["etag"].clone();
    assert_eq!(current.bytes().await?, "abcdef");
    let cached = client
        .get(&endpoint)
        .header("if-none-match", &tag)
        .send()
        .await?;
    assert_eq!(cached.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(cached.headers()["etag"], tag);
    let vary = cached
        .headers()
        .get_all("vary")
        .iter()
        .flat_map(|v| v.to_str().unwrap().split(',').map(str::trim))
        .collect::<Vec<_>>();
    assert!(vary.contains(&"Origin") && vary.contains(&"X-Amz-Checksum-Mode"));
    assert!(cached.bytes().await?.is_empty());
    let invalid = client
        .get(&endpoint)
        .header("range", "bytes=9-")
        .header("if-range", tag)
        .send()
        .await?;
    assert_eq!(invalid.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(invalid.headers()["content-range"], "bytes */6");

    // Signed chunks require an authenticated seed, even on an anonymous server.
    let streaming = client
        .put(format!("http://{s3_address}/bucket/streaming-reject"))
        .header("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD")
        .body("chunk-framing")
        .send()
        .await?;
    assert_eq!(streaming.status(), reqwest::StatusCode::NOT_IMPLEMENTED);
    assert_eq!(
        client
            .get(format!("http://{s3_address}/bucket/streaming-reject"))
            .send()
            .await?
            .status(),
        reqwest::StatusCode::NOT_FOUND
    );

    // A competing write can commit after preflight. The catalog must still
    // reject stale conditions atomically and reclaim the losing upload.
    let raced = format!("http://{s3_address}/bucket/raced-create");
    let source_polled = Arc::new(Notify::new());
    let resume_source = Arc::new(Notify::new());
    let racing_put = {
        let engine = engine.clone();
        let source_polled = source_polled.clone();
        let resume_source = resume_source.clone();
        tokio::spawn(async move {
            let source = stream::once(async move {
                source_polled.notify_one();
                resume_source.notified().await;
                Ok(Bytes::from_static(b"loser"))
            });
            engine
                .put_object(
                    "bucket",
                    "raced-create",
                    UploadInput::new(Box::pin(source), Some(5)),
                    UploadMetadata::default(),
                    ObjectCondition {
                        if_none_match: Some(s3s::dto::ETagCondition::Any),
                        ..ObjectCondition::default()
                    },
                )
                .await
        })
    };
    tokio::time::timeout(std::time::Duration::from_secs(2), source_polled.notified()).await?;
    assert_eq!(
        client.put(&raced).body("winner").send().await?.status(),
        StatusCode::OK
    );
    let before = delete_count.load(std::sync::atomic::Ordering::SeqCst);
    resume_source.notify_one();
    assert!(
        racing_put
            .await?
            .unwrap_err()
            .to_string()
            .starts_with("PreconditionFailed")
    );
    wait_for_deletes(&delete_count, before + 1).await?;
    assert_eq!(client.get(&raced).send().await?.bytes().await?, "winner");

    let response = client
        .put(&endpoint)
        .header("if-match", "\"stale-etag\"")
        .body("replacement")
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::PRECONDITION_FAILED);
    let response = client.get(&endpoint).send().await?;
    assert_eq!(response.bytes().await?, Bytes::from_static(b"abcdef"));
    let response = client
        .delete(&endpoint)
        .header("if-match", "\"stale-etag\"")
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::PRECONDITION_FAILED);
    let response = client
        .get(&endpoint)
        .header("range", "bytes=1-3")
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::PARTIAL_CONTENT);
    assert_eq!(response.bytes().await?, Bytes::from_static(b"bcd"));
    let cross_block = client
        .get(format!("http://{s3_address}/bucket/file"))
        .header("range", "bytes=6-10")
        .send()
        .await?;
    assert_eq!(cross_block.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(cross_block.headers()["content-range"], "bytes 6-10/22");
    assert_eq!(cross_block.headers()["content-length"], "5");
    assert_eq!(cross_block.bytes().await?, "teleg");

    wrong_range.store(true, std::sync::atomic::Ordering::SeqCst);
    let wrong = client
        .get(&endpoint)
        .header("range", "bytes=1-3")
        .send()
        .await?;
    assert_eq!(wrong.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(wrong.text().await?.contains("InternalError"));
    wrong_range.store(false, std::sync::atomic::Ordering::SeqCst);
    let response = client
        .put(format!("http://{s3_address}/bucket/copied"))
        .header("x-amz-copy-source", "/bucket/http-key")
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::OK);

    for key in ["aaa/a", "aaa/b"] {
        let response = client
            .put(format!("http://{s3_address}/bucket/{key}"))
            .body("x")
            .send()
            .await?;
        assert_eq!(response.status(), reqwest::StatusCode::OK);
    }
    let first_page = client
        .get(format!(
            "http://{s3_address}/bucket?list-type=2&delimiter=%2F&max-keys=1"
        ))
        .send()
        .await?
        .text()
        .await?;
    assert!(first_page.contains("<Prefix>aaa/</Prefix>"));
    assert!(first_page.contains("<IsTruncated>true</IsTruncated>"));
    let continuation = first_page
        .split("<NextContinuationToken>")
        .nth(1)
        .and_then(|value| value.split("</NextContinuationToken>").next())
        .ok_or_else(|| anyhow!("missing continuation token"))?;
    let second_page = client
            .get(format!(
                "http://{s3_address}/bucket?list-type=2&delimiter=%2F&max-keys=1&continuation-token={continuation}"
            ))
            .send()
            .await?
            .text()
            .await?;
    assert!(!second_page.contains("<Prefix>aaa/</Prefix>"));
    assert!(second_page.contains("<Key>copied</Key>"));

    // Delimiter listings must seek past collapsed prefixes and resume without
    // re-emitting groups already returned on earlier pages.
    for key in ["lst/a/1", "lst/a/2", "lst/b/1", "lst/c"] {
        assert_eq!(
            client
                .put(format!("http://{s3_address}/bucket/{key}"))
                .body("x")
                .send()
                .await?
                .status(),
            reqwest::StatusCode::OK
        );
    }
    let grouped_page = client
        .get(format!(
            "http://{s3_address}/bucket?list-type=2&prefix=lst%2F&delimiter=%2F&max-keys=2&encoding-type=url"
        ))
        .send()
        .await?
        .text()
        .await?;
    assert!(grouped_page.contains("<EncodingType>url</EncodingType>"));
    assert!(grouped_page.contains("<Prefix>lst%2Fa%2F</Prefix>"));
    assert!(grouped_page.contains("<Prefix>lst%2Fb%2F</Prefix>"));
    assert!(grouped_page.contains("<IsTruncated>true</IsTruncated>"));
    let grouped_token = grouped_page
        .split("<NextContinuationToken>")
        .nth(1)
        .and_then(|value| value.split("</NextContinuationToken>").next())
        .ok_or_else(|| anyhow!("missing grouped continuation token"))?;
    let grouped_second = client
        .get(format!(
            "http://{s3_address}/bucket?list-type=2&prefix=lst%2F&delimiter=%2F&max-keys=2&continuation-token={grouped_token}"
        ))
        .send()
        .await?
        .text()
        .await?;
    assert!(!grouped_second.contains("<CommonPrefixes>"));
    assert!(grouped_second.contains("<Key>lst/c</Key>"));
    assert!(grouped_second.contains("<IsTruncated>false</IsTruncated>"));
    // The v1 flow resumes from NextMarker with the same semantics.
    let v1_page = client
        .get(format!(
            "http://{s3_address}/bucket?prefix=lst%2F&delimiter=%2F&max-keys=2"
        ))
        .send()
        .await?
        .text()
        .await?;
    assert!(v1_page.contains("<NextMarker>lst/b/</NextMarker>"));
    let v1_second = client
        .get(format!(
            "http://{s3_address}/bucket?prefix=lst%2F&delimiter=%2F&max-keys=2&marker=lst%2Fb%2F"
        ))
        .send()
        .await?
        .text()
        .await?;
    assert!(!v1_second.contains("<Prefix>lst/b/</Prefix>"));
    assert!(v1_second.contains("<Key>lst/c</Key>"));
    let delete_count_before_lst_cleanup = delete_count.load(std::sync::atomic::Ordering::SeqCst);
    for key in ["lst/a/1", "lst/a/2", "lst/b/1", "lst/c"] {
        let response = client
            .delete(format!("http://{s3_address}/bucket/{key}"))
            .send()
            .await?;
        assert_eq!(
            response.status(),
            StatusCode::NO_CONTENT,
            "{key}: {}",
            response.text().await?
        );
    }
    wait_for_deletes(&delete_count, delete_count_before_lst_cleanup + 4).await?;

    let delete_count_before_quiet_delete = delete_count.load(std::sync::atomic::Ordering::SeqCst);
    let quiet_delete = client
        .post(format!("http://{s3_address}/bucket?delete"))
        .body("<Delete><Quiet>true</Quiet><Object><Key>aaa/a</Key></Object></Delete>")
        .send()
        .await?;
    assert_eq!(quiet_delete.status(), reqwest::StatusCode::OK);
    assert!(!quiet_delete.text().await?.contains("<Deleted>"));
    wait_for_deletes(&delete_count, delete_count_before_quiet_delete + 1).await?;
    let missing_bucket_delete = client
        .post(format!("http://{s3_address}/missing?delete"))
        .body("<Delete><Object><Key>key</Key></Object></Delete>")
        .send()
        .await?;
    assert_eq!(
        missing_bucket_delete.status(),
        reqwest::StatusCode::NOT_FOUND
    );

    let cors_xml = r#"
            <CORSConfiguration>
              <CORSRule>
                <AllowedOrigin>https://cloudreve.example</AllowedOrigin>
                <AllowedMethod>GET</AllowedMethod>
                <AllowedHeader>*</AllowedHeader>
                <ExposeHeader>ETag</ExposeHeader>
                <MaxAgeSeconds>600</MaxAgeSeconds>
              </CORSRule>
              <CORSRule>
                <AllowedOrigin>https://*.upload.example</AllowedOrigin>
                <AllowedMethod>PUT</AllowedMethod>
                <AllowedHeader>x-amz-*</AllowedHeader>
              </CORSRule>
            </CORSConfiguration>
        "#;
    let response = client
        .put(format!("http://{s3_address}/bucket?cors"))
        .body(cors_xml)
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let response = client
        .get(format!("http://{s3_address}/bucket?cors"))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert_eq!(response.text().await?.matches("<CORSRule>").count(), 2);
    for (origin, status) in [
        ("https://cloudreve.example", StatusCode::FORBIDDEN),
        ("https://app.upload.example", StatusCode::NO_CONTENT),
    ] {
        let response = client
            .request(reqwest::Method::OPTIONS, &endpoint)
            .header("origin", origin)
            .header("access-control-request-method", "PUT")
            .header("access-control-request-headers", "X-Amz-Date")
            .send()
            .await?;
        assert_eq!(response.status(), status);
    }
    let response = client
        .delete(format!("http://{s3_address}/bucket?cors"))
        .send()
        .await?;
    assert_eq!(response.status(), reqwest::StatusCode::NO_CONTENT);
    let listing = client
        .get(format!("http://{s3_address}/bucket?list-type=2"))
        .send()
        .await?
        .text()
        .await?;
    assert!(listing.contains("http-key"));
    assert!(listing.contains("copied"));
    let delete_count_before_object_delete = delete_count.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        client.delete(&endpoint).send().await?.status(),
        reqwest::StatusCode::NO_CONTENT
    );
    // The object's blocks are still referenced by "copied": give the background
    // reclaim task time to run, then verify it deleted nothing.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(
        delete_count.load(std::sync::atomic::Ordering::SeqCst),
        delete_count_before_object_delete
    );

    let multipart_base = format!("http://{s3_address}/bucket/multipart");
    let initiate = client
        .post(format!("{multipart_base}?uploads"))
        .send()
        .await?;
    assert_eq!(initiate.status(), reqwest::StatusCode::OK);
    let initiate_xml = initiate.text().await?;
    let upload_id = initiate_xml
        .split("<UploadId>")
        .nth(1)
        .and_then(|value| value.split("</UploadId>").next())
        .ok_or_else(|| anyhow!("missing multipart upload id"))?;
    // Copy a slice straddling two Telegram documents without re-uploading.
    let copy = client
        .put(format!(
            "{multipart_base}?partNumber=1&uploadId={upload_id}"
        ))
        .header("x-amz-copy-source", "/bucket/file")
        .header("x-amz-copy-source-range", "bytes=6-13")
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    let part_etag = format!("{:x}", <md5::Md5 as md5::Digest>::digest(b"telegram"));
    assert!(copy.contains(&part_etag));
    assert!(copy.contains("<ChecksumCRC32>"));
    // Upload a second part that the completion below does not reference: S3
    // allows completing with a subset, and the unused part must be reclaimed.
    let extra = client
        .put(format!(
            "{multipart_base}?partNumber=2&uploadId={upload_id}"
        ))
        .body("extra-part")
        .send()
        .await?
        .error_for_status()?;
    let extra_etag = extra.headers()["etag"].to_str()?;
    let extra_crc = extra.headers()["x-amz-checksum-crc32"].to_str()?;
    assert_eq!(
        client
            .put(&multipart_base)
            .body("old")
            .send()
            .await?
            .status(),
        reqwest::StatusCode::OK
    );
    let first_parts = client
        .get(format!("{multipart_base}?uploadId={upload_id}&max-parts=1"))
        .send()
        .await?
        .text()
        .await?;
    assert!(first_parts.contains("<NextPartNumberMarker>1</NextPartNumberMarker>"));
    assert!(!first_parts.contains("<PartNumber>2</PartNumber>"));
    let second_parts = client
        .get(format!(
            "{multipart_base}?uploadId={upload_id}&max-parts=1&part-number-marker=1"
        ))
        .send()
        .await?
        .text()
        .await?;
    assert!(second_parts.contains("<PartNumber>2</PartNumber>"));
    assert!(second_parts.contains("<IsTruncated>false</IsTruncated>"));
    let delete_count_before_complete = delete_count.load(std::sync::atomic::Ordering::SeqCst);
    let complete_xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{part_etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let complete_url = format!("{multipart_base}?uploadId={upload_id}");
    // An inferred composite checksum also requires consecutive part numbers.
    let gap = client
        .post(&complete_url)
        .body(format!(
            "<CompleteMultipartUpload><Part><PartNumber>2</PartNumber><ETag>{extra_etag}</ETag>\
         <ChecksumCRC32>{extra_crc}</ChecksumCRC32></Part></CompleteMultipartUpload>"
        ))
        .send()
        .await?;
    assert_eq!(gap.status(), StatusCode::BAD_REQUEST);
    assert!(gap.text().await?.contains("<Code>InvalidPartOrder</Code>"));
    for (header, value) in [("if-none-match", "*"), ("if-match", "\"stale\"")] {
        let response = client
            .post(&complete_url)
            .header(header, value)
            .body(complete_xml.clone())
            .send()
            .await?;
        assert_eq!(response.status(), reqwest::StatusCode::PRECONDITION_FAILED);
    }
    let old = client.get(&multipart_base).send().await?;
    let etag = old
        .headers()
        .get("etag")
        .cloned()
        .context("missing prior ETag")?;
    assert_eq!(old.bytes().await?, Bytes::from_static(b"old"));
    let complete = client
        .post(&complete_url)
        .header("content-type", "application/xml")
        .header("if-match", etag.clone())
        .body(complete_xml.clone())
        .send()
        .await?;
    assert_eq!(complete.status(), reqwest::StatusCode::OK);
    let original_receipt = complete.bytes().await?;
    let retry = client
        .post(&complete_url)
        .header("if-match", etag)
        .body(complete_xml.clone())
        .send()
        .await?;
    assert_eq!(retry.status(), StatusCode::OK);
    assert_eq!(retry.bytes().await?, original_receipt);
    // Changed precondition or another key must not match the old receipt.
    assert_eq!(
        client
            .post(&complete_url)
            .body(complete_xml.clone())
            .send()
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        client
            .post(format!(
                "http://{s3_address}/bucket/other?uploadId={upload_id}"
            ))
            .body(complete_xml)
            .send()
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    let copied = engine.get_object("bucket", "multipart").await?;
    assert_eq!(copied.blocks[0].id, object.blocks[0].id);
    assert_eq!(copied.blocks[1].id, object.blocks[1].id);
    let part = client
        .get(format!("{multipart_base}?partNumber=1"))
        .send()
        .await?;
    assert_eq!(part.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(part.headers()["x-amz-mp-parts-count"], "1");
    assert_eq!(part.bytes().await?, "telegram");
    // Reclaim the two unused part chunks and the previous object.
    wait_for_deletes(&delete_count, delete_count_before_complete + 3).await?;

    let mutable_base = format!("http://{s3_address}/bucket/mutable");
    let initiate = client
        .post(format!("{mutable_base}?uploads"))
        .send()
        .await?;
    assert_eq!(initiate.status(), reqwest::StatusCode::OK);
    let mutable_upload_id = initiate
        .text()
        .await?
        .split("<UploadId>")
        .nth(1)
        .and_then(|value| value.split("</UploadId>").next())
        .ok_or_else(|| anyhow!("missing mutable multipart upload id"))?
        .to_string();
    assert_eq!(
        client
            .put(format!(
                "{mutable_base}?partNumber=1&uploadId={mutable_upload_id}"
            ))
            .body("first")
            .send()
            .await?
            .status(),
        reqwest::StatusCode::OK
    );
    let delete_count_before_part_replace = delete_count.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        client
            .put(format!(
                "{mutable_base}?partNumber=1&uploadId={mutable_upload_id}"
            ))
            .body("second")
            .send()
            .await?
            .status(),
        reqwest::StatusCode::OK
    );
    wait_for_deletes(&delete_count, delete_count_before_part_replace + 1).await?;
    let delete_count_before_abort = delete_count.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        client
            .delete(format!("{mutable_base}?uploadId={mutable_upload_id}"))
            .send()
            .await?
            .status(),
        reqwest::StatusCode::NO_CONTENT
    );
    wait_for_deletes(&delete_count, delete_count_before_abort + 1).await?;

    let delete_count_before_shared_copy_delete =
        delete_count.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        client
            .delete(format!("http://{s3_address}/bucket/copied"))
            .send()
            .await?
            .status(),
        reqwest::StatusCode::NO_CONTENT
    );
    wait_for_deletes(&delete_count, delete_count_before_shared_copy_delete + 1).await?;

    // Only the source's last document is unreferenced after deletion.
    let before = delete_count.load(std::sync::atomic::Ordering::SeqCst);
    engine
        .delete_object("bucket", "file", &ObjectCondition::default())
        .await?;
    wait_for_deletes(&delete_count, before + 1).await?;
    assert_eq!(
        client.get(&multipart_base).send().await?.bytes().await?,
        "telegram"
    );

    // From here on the test drives the GC explicitly.
    gc.abort();
    let _ = gc.await;

    // A different chat can have the same numeric message ID. Never let the
    // current adapter issue a download or a physical GC for that locator.
    let mut foreign = BlockRef {
        id: 0,
        ordinal: 0,
        offset: 0,
        size: 1,
        document_size: 1,
        document_offset: 0,
        storage_id: 0,
        chat_id: -200,
        backend: TelegramBackend::BotApi,
        location: crate::model::BlockLocation::Telegram(crate::model::RemoteDocument {
            message_id: 1,
            document_id: None,
            file_id: "file-1".to_string(),
            file_unique_id: "foreign".to_string(),
            message_date: now(),
        }),
    };
    foreign.id = engine.db.add_staged_block(&foreign).await?;
    assert_eq!(engine.db.queue_stale_blocks(now() + 1, 1).await?, 1);
    use crate::block_store::DocumentReader;
    assert!(
        engine
            .stores
            .read(
                foreign.document()?,
                0..1,
                engine
                    .limits
                    .downloads
                    .window(engine.limits.downloads.acquire().await?, false)
            )
            .await
            .is_err()
    );
    let before_foreign_gc = delete_count.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(engine.run_gc(100).await?.blocked, 1);
    assert_eq!(
        delete_count.load(std::sync::atomic::Ordering::SeqCst),
        before_foreign_gc
    );
    let retained = engine.db.gc_candidates(now() + 301, 10).await?;
    assert!(retained.is_empty());
    let reason: String =
        sqlx::query_scalar("SELECT reason FROM gc_queue WHERE block_id = $1 AND state = 'blocked'")
            .bind(foreign.id)
            .fetch_one(engine.db.pool())
            .await?;
    assert_eq!(reason, "identity_mismatch");

    use sha2::{Digest, Sha256};
    let digest = hex::encode(Sha256::digest(b"expected"));
    let signed_endpoint = format!("http://{s3_address}/bucket/content-check");
    let put = |body| {
        client
            .put(&signed_endpoint)
            .header("x-amz-content-sha256", &digest)
            .body(body)
            .send()
    };
    assert_eq!(put("expected").await?.status(), StatusCode::OK);
    let mismatch = put("not-same").await?;
    assert_eq!(mismatch.status(), StatusCode::BAD_REQUEST);
    assert!(mismatch.text().await?.contains("BadDigest"));
    for (name, value) in [
        ("content-md5", "AAAAAAAAAAAAAAAAAAAAAA=="),
        ("x-amz-checksum-crc32", "AAAAAA=="),
    ] {
        let mismatch = client
            .put(&signed_endpoint)
            .header(name, value)
            .body("changed")
            .send()
            .await?;
        assert_eq!(mismatch.status(), StatusCode::BAD_REQUEST);
        assert!(mismatch.text().await?.contains("<Code>BadDigest</Code>"));
    }
    assert_eq!(
        client
            .delete(&signed_endpoint)
            .header("x-amz-content-sha256", &digest)
            .send()
            .await?
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        client.get(&signed_endpoint).send().await?.bytes().await?,
        "expected"
    );

    // Digest failure can leave confirmed blocks queued for collection.
    engine.run_gc(100).await?;
    let pinned = engine
        .open_read(
            crate::model::ObjectKey::current("bucket", "content-check"),
            None,
            |head| Ok(0..head.size),
        )
        .await?;
    let before = delete_count.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        engine
            .delete_object("bucket", "content-check", &ObjectCondition::default())
            .await?
    );
    assert!(engine.get_object("bucket", "content-check").await.is_err());
    assert_eq!(engine.run_gc(100).await?.skipped, 1);
    let mut stream = Box::pin(engine.range_stream(pinned));
    let bytes = stream.next().await.expect("pinned bytes")?;
    assert_eq!(bytes, "expected");
    drop(stream);
    engine.run_gc(100).await?;
    wait_for_deletes(&delete_count, before + 1).await?;

    let older = engine
        .db
        .add_staged_block(&BlockRef {
            storage_id: 0,
            chat_id: -100,
            location: crate::model::BlockLocation::Telegram(crate::model::RemoteDocument {
                message_id: 901,
                ..foreign.remote()?.clone()
            }),
            ..foreign.clone()
        })
        .await?;
    let newer = engine
        .db
        .add_staged_block(&BlockRef {
            storage_id: 0,
            chat_id: -100,
            location: crate::model::BlockLocation::Telegram(crate::model::RemoteDocument {
                message_id: 902,
                ..foreign.remote()?.clone()
            }),
            ..foreign
        })
        .await?;
    sqlx::query("UPDATE telegram_blocks SET created_at=0 WHERE id IN ($1,$2)")
        .bind(older)
        .bind(newer)
        .execute(engine.db.pool())
        .await?;
    assert_eq!(engine.db.queue_stale_blocks(now(), 1).await?, 1);
    let before = delete_count.load(std::sync::atomic::Ordering::SeqCst);
    let report = engine.run_gc(1).await?;
    assert_eq!((report.completed, report.queued), (1, 1));
    assert_eq!(
        delete_count.load(std::sync::atomic::Ordering::SeqCst),
        before + 1
    );
    assert_eq!(engine.db.queue_stale_blocks(now(), 10).await?, 0);
    assert_eq!(engine.db.gc_candidates(now(), 1).await?[0].block_id, newer);

    let mut ids = Vec::new();
    for key in [
        "page/folder/a",
        "page/folder/b",
        "page/item%20a",
        "page/item%20a",
    ] {
        let xml = client
            .post(format!("http://{s3_address}/bucket/{key}?uploads"))
            .send()
            .await?
            .text()
            .await?;
        if key.contains("item") {
            let id = xml
                .split("<UploadId>")
                .nth(1)
                .and_then(|part| part.split("</UploadId>").next())
                .context("missing upload ID")?
                .to_string();
            ids.push(id);
        }
    }
    let listing = format!(
        "http://{s3_address}/bucket?uploads&prefix=page%2F&delimiter=%2F&max-uploads=1&encoding-type=url"
    );
    let first = client.get(&listing).send().await?.text().await?;
    assert!(first.contains("<NextKeyMarker>page%2Ffolder%2F</NextKeyMarker>"));
    assert!(!first.contains("<Upload>"));
    let second = client
        .get(format!("{listing}&key-marker=page%2Ffolder%2F"))
        .send()
        .await?
        .text()
        .await?;
    assert!(second.contains(&format!(
        "<NextUploadIdMarker>{}</NextUploadIdMarker>",
        ids[0]
    )));
    assert!(second.contains(&format!("<UploadId>{}</UploadId>", ids[0])));
    assert!(!second.contains(&format!("<UploadId>{}</UploadId>", ids[1])));
    assert!(second.contains("<Key>page%2Fitem%20a</Key>"));
    let aborted = client
        .delete(format!(
            "http://{s3_address}/bucket/page/item%20a?uploadId={}",
            ids[0]
        ))
        .send()
        .await?;
    assert_eq!(aborted.status(), StatusCode::NO_CONTENT);
    let third = client
        .get(format!(
            "{listing}&key-marker=page%2Fitem%20a&upload-id-marker={}",
            ids[0]
        ))
        .send()
        .await?
        .text()
        .await?;
    assert!(third.contains(&format!("<UploadId>{}</UploadId>", ids[1])));
    assert!(!third.contains(&format!("<UploadId>{}</UploadId>", ids[0])));
    assert!(third.contains("<IsTruncated>false</IsTruncated>"));
    server.abort();
    let _ = server.await;
    engine.db.pool().close().await;
    Ok(())
}

fn write_bytes(bytes: Bytes) -> WriteStream {
    Box::pin(stream::iter([Ok(bytes)]))
}

mod packing;
mod routing;
mod signed;
mod versioning;

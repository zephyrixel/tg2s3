use super::{DownloadStream, SentMessage, StoredDocument, UploadReader};
use crate::block_store::{BlockReason, DeleteError, DeleteResult};
use crate::config::TelegramConfig;
use crate::transfer::exact_range_stream;
use anyhow::{Result, anyhow};
use futures_util::{StreamExt, TryStreamExt, stream};
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};
use tokio_util::io::ReaderStream;

#[derive(Clone)]
pub struct BotApiClient {
    token: String,
    chat_id: i64,
    api_url: String,
    local_files_root: Option<PathBuf>,
    client: Client,
    timeout: Duration,
}

#[derive(Clone, Debug)]
pub struct ChatCheck {
    pub bot_id: i64,
    pub title: String,
    pub kind: String,
    pub can_post: bool,
    pub can_delete: bool,
}

#[derive(Debug, Deserialize)]
struct ApiEnvelope<T> {
    ok: bool,
    error_code: Option<u16>,
    result: Option<T>,
    description: Option<String>,
    parameters: Option<ApiParameters>,
}

#[derive(Debug, Deserialize)]
struct ApiParameters {
    retry_after: Option<u64>,
}

pub(super) struct TelegramFailure {
    method: &'static str,
    pub(super) status: StatusCode,
    description: String,
    retry_after: Option<Duration>,
}

fn retry_policy(error: &anyhow::Error, idempotent: bool) -> (bool, Option<Duration>) {
    if let Some(failure) = error.downcast_ref::<TelegramFailure>() {
        return (
            idempotent
                && (failure.status == StatusCode::TOO_MANY_REQUESTS
                    || failure.status == StatusCode::REQUEST_TIMEOUT
                    || failure.status.is_server_error()),
            failure.retry_after,
        );
    }
    (
        idempotent && (error.is::<reqwest::Error>() || error.is::<tokio::time::error::Elapsed>()),
        None,
    )
}

fn delete_failure(error: &anyhow::Error, batch: bool) -> DeleteResult {
    let Some(failure) = error.downcast_ref::<TelegramFailure>() else {
        return Err(DeleteError::Transient);
    };
    let status = failure.status;
    if status == StatusCode::TOO_MANY_REQUESTS {
        return Err(DeleteError::RateLimited(
            failure.retry_after.map_or(30, |d| d.as_secs()),
        ));
    }
    if status == StatusCode::REQUEST_TIMEOUT || status.is_server_error() {
        return Err(DeleteError::Transient);
    }
    let description = failure.description.to_ascii_lowercase();
    let detail = description
        .strip_prefix("bad request: ")
        .unwrap_or(&description);
    match (status, detail) {
        (StatusCode::BAD_REQUEST, "message to delete not found") if !batch => Ok(()),
        (
            StatusCode::BAD_REQUEST | StatusCode::NOT_FOUND,
            "method not found" | "unknown method",
        ) if batch => Err(DeleteError::Split),
        (
            StatusCode::BAD_REQUEST,
            "message to delete not found"
            | "message identifier is not specified"
            | "message_id_invalid"
            | "message can't be deleted"
            | "message can't be deleted for everyone",
        ) => Err(if batch {
            DeleteError::Split
        } else {
            DeleteError::Blocked(BlockReason::InvalidMessage)
        }),
        (StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED, _)
        | (
            StatusCode::BAD_REQUEST,
            "not enough rights to delete messages" | "chat_admin_required",
        ) => Err(DeleteError::Blocked(BlockReason::PermissionDenied)),
        _ => Err(DeleteError::Blocked(BlockReason::Rejected)),
    }
}

impl std::fmt::Display for TelegramFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // A proxy can echo the request URL (including the token) in its reply.
        write!(f, "Telegram {} failed with {}", self.method, self.status)
    }
}

impl std::fmt::Debug for TelegramFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

impl std::error::Error for TelegramFailure {}

#[derive(Debug, Deserialize)]
struct Chat {
    id: i64,
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    title: String,
    message_auto_delete_time: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct ChatMember {
    status: String,
    can_post_messages: Option<bool>,
    can_delete_messages: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct Message {
    message_id: i64,
    chat: Option<MessageChat>,
    #[serde(default)]
    date: serde_json::Value,
    // Decode media only after recovering the message locator. A malformed
    // document must not turn a known send into an unknown outcome.
    document: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct MessageChat {
    id: i64,
}

#[derive(Debug, Deserialize)]
struct Document {
    #[serde(default)]
    file_id: String,
    #[serde(default)]
    file_unique_id: String,
    file_size: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct FileInfo {
    file_path: Option<String>,
}

impl BotApiClient {
    pub fn new(config: &TelegramConfig) -> Result<Self> {
        let mut builder = Client::builder()
            .no_proxy()
            .retry(reqwest::retry::never())
            .pool_max_idle_per_host(config.pool_size)
            .connect_timeout(Duration::from_secs(20));
        if let Some(proxy) = &config.proxy_url {
            builder = builder.proxy(reqwest::Proxy::all(proxy)?);
        }
        let client = builder.build()?;
        Ok(Self {
            token: config.bot_token.clone(),
            chat_id: config.chat_id,
            api_url: config.api_url.clone(),
            local_files_root: config
                .local_bot_api
                .then(|| config.local_files_root.clone()),
            client,
            timeout: Duration::from_secs(config.timeout_secs),
        })
    }

    pub async fn verify(&self) -> Result<ChatCheck> {
        let chat: Chat = self
            .call_get("getChat", &[("chat_id", self.chat_id.to_string())])
            .await?;
        if chat.id != self.chat_id {
            return Err(anyhow!("Telegram returned a different storage chat"));
        }
        if chat.kind != "supergroup" && chat.kind != "channel" {
            return Err(anyhow!(
                "storage chat must be a supergroup or channel, got {}",
                chat.kind
            ));
        }
        let bot_id = self.get_me_id().await?;
        let member: ChatMember = self
            .call_get(
                "getChatMember",
                &[
                    ("chat_id", self.chat_id.to_string()),
                    ("user_id", bot_id.to_string()),
                ],
            )
            .await?;
        if member.status != "administrator" && member.status != "creator" {
            return Err(anyhow!("bot must be an administrator of the storage chat"));
        }
        if chat.message_auto_delete_time.unwrap_or(0) > 0 {
            return Err(anyhow!(
                "storage chat has automatic message deletion enabled"
            ));
        }
        Ok(ChatCheck {
            bot_id,
            title: chat.title,
            can_post: chat.kind != "channel"
                || has_admin_permission(&member, member.can_post_messages),
            can_delete: has_admin_permission(&member, member.can_delete_messages),
            kind: chat.kind,
        })
    }

    async fn get_me_id(&self) -> Result<i64> {
        #[derive(Deserialize)]
        struct User {
            id: i64,
        }
        Ok(self.call_get::<User>("getMe", &[]).await?.id)
    }

    pub async fn upload_stream(
        &self,
        reader: UploadReader,
        size: u64,
        filename: &str,
    ) -> Result<SentMessage> {
        let api_url = self.method_url("sendDocument");
        let progress = Arc::new(Notify::new());
        let signal = progress.clone();
        let source = ReaderStream::with_capacity(reader, crate::transfer::STREAM_BUFFER_SIZE)
            .inspect_ok(move |_| signal.notify_one());
        let document =
            reqwest::multipart::Part::stream_with_length(reqwest::Body::wrap_stream(source), size)
                .file_name(filename.to_string());
        let form = reqwest::multipart::Form::new()
            .text("chat_id", self.chat_id.to_string())
            .text("disable_notification", "true")
            .part("document", document);
        // A document can take longer than the timeout while making steady
        // progress. Bound idle time, including the wait for the final reply.
        let send = async {
            let response = self
                .client
                .post(&api_url)
                .multipart(form)
                .send()
                .await
                .map_err(reqwest::Error::without_url)?;
            self.decode(response, "sendDocument").await
        };
        tokio::pin!(send);
        let message: Message = loop {
            tokio::select! {
                result = &mut send => break result?,
                _ = progress.notified() => {}
                _ = sleep(self.timeout) => return Err(anyhow!("Telegram upload stalled")),
            }
        };
        if message.chat.is_some_and(|chat| chat.id != self.chat_id) {
            return Err(anyhow!("Telegram returned a message from another chat"));
        }
        let document = message
            .document
            .and_then(|value| serde_json::from_value::<Document>(value).ok())
            .filter(|d| !d.file_id.is_empty())
            .map(|doc| StoredDocument {
                document_id: None,
                file_id: doc.file_id,
                file_unique_id: doc.file_unique_id,
                file_size: doc.file_size,
            })
            .ok_or_else(|| anyhow!("Telegram sendDocument returned no usable document"));
        Ok(SentMessage {
            message_id: message.message_id,
            message_date: message.date.as_i64().unwrap_or_default(),
            document,
        })
    }

    pub async fn download_stream(
        &self,
        file_id: &str,
        block_size: i64,
        start: i64,
        end: i64,
    ) -> Result<DownloadStream> {
        if start < 0 || end < start || end >= block_size {
            return Err(anyhow!("invalid Telegram range"));
        }
        let info: FileInfo = self
            .call_get("getFile", &[("file_id", file_id.to_string())])
            .await?;
        let path = info
            .file_path
            .ok_or_else(|| anyhow!("Telegram getFile returned no file_path"))?;
        let expected = u64::try_from(
            end.checked_sub(start)
                .and_then(|length| length.checked_add(1))
                .ok_or_else(|| anyhow!("Telegram range is too large"))?,
        )
        .map_err(|_| anyhow!("Telegram range is too large"))?;
        if Path::new(&path).is_absolute() {
            let root = self
                .local_files_root
                .as_deref()
                .ok_or_else(|| anyhow!("Telegram returned a local file path in public API mode"))?;
            let path = confined_local_path(root, Path::new(&path)).await?;
            let mut file = tokio::fs::File::open(path).await?;
            let metadata = file.metadata().await?;
            if !metadata.is_file() || metadata.len() != block_size as u64 {
                return Err(anyhow!(
                    "local Telegram document size does not match the block"
                ));
            }
            file.seek(std::io::SeekFrom::Start(start as u64)).await?;
            let source = ReaderStream::with_capacity(
                file.take(expected),
                crate::transfer::STREAM_BUFFER_SIZE,
            )
            .map(|result| result.map_err(anyhow::Error::new));
            return Ok(exact_range_stream(source, 0, expected));
        }
        let mut url = reqwest::Url::parse(&format!("{}/file/bot{}/", self.api_url, self.token))
            .map_err(|_| anyhow!("invalid Telegram file endpoint"))?;
        let segments = path.split('/').collect::<Vec<_>>();
        if segments.iter().any(|segment| {
            segment.is_empty() || *segment == "." || *segment == ".." || segment.contains('\\')
        }) {
            return Err(anyhow!("invalid Telegram file path"));
        }
        url.path_segments_mut()
            .map_err(|_| anyhow!("invalid Telegram file endpoint"))?
            .pop_if_empty()
            .extend(segments);
        let response = self
            .retry("file download", true, || async {
                let request = self
                    .client
                    .get(url.clone())
                    .header(reqwest::header::RANGE, format!("bytes={start}-{end}"));
                let response = timeout(self.timeout, request.send()).await??;
                let status = response.status();
                if !matches!(status, StatusCode::OK | StatusCode::PARTIAL_CONTENT) {
                    return Err(anyhow!(TelegramFailure {
                        method: "file download",
                        status,
                        description: status.to_string(),
                        retry_after: None
                    }));
                }
                Ok(response)
            })
            .await?;
        let skip = if response.status() == StatusCode::PARTIAL_CONTENT {
            let content_range = response
                .headers()
                .get(reqwest::header::CONTENT_RANGE)
                .and_then(|value| value.to_str().ok());
            if parse_content_range(content_range) != Some((start, end, block_size))
                || response
                    .content_length()
                    .is_some_and(|length| length != expected)
            {
                return Err(anyhow!(
                    "Telegram returned a different Content-Range than requested"
                ));
            }
            0
        } else {
            if response
                .content_length()
                .is_some_and(|length| length != block_size as u64)
            {
                return Err(anyhow!(
                    "Telegram full response size does not match the block"
                ));
            }
            start as u64
        };
        // Start each timer only when the consumer requests more bytes.
        // Backpressure from an S3 client never counts as Telegram inactivity.
        let idle = self.timeout;
        let source = stream::try_unfold(response, move |mut response| async move {
            let chunk = timeout(idle, response.chunk())
                .await?
                .map_err(reqwest::Error::without_url)?;
            Ok::<_, anyhow::Error>(chunk.map(|bytes| (bytes, response)))
        });
        Ok(exact_range_stream(source, skip, expected))
    }

    /// One attempt per batch. GC owns the durable retry schedule.
    pub(super) async fn delete_messages(&self, ids: &[i64]) -> DeleteResult {
        let (method, field, value) = match ids {
            [id] => ("deleteMessage", "message_id", id.to_string()),
            _ => (
                "deleteMessages",
                "message_ids",
                serde_json::to_string(ids).expect("integer array"),
            ),
        };
        let form = [("chat_id", self.chat_id.to_string()), (field, value)];
        let response = self
            .client
            .post(self.method_url(method))
            .timeout(self.timeout)
            .form(&form)
            .send()
            .await
            .map_err(|_| DeleteError::Transient)?;
        match self.decode::<bool>(response, method).await {
            Ok(true) => Ok(()),
            Ok(false) => Err(DeleteError::Blocked(BlockReason::Rejected)),
            Err(error) => delete_failure(&error, ids.len() > 1),
        }
    }

    async fn call_get<T: DeserializeOwned>(
        &self,
        method: &'static str,
        params: &[(&str, String)],
    ) -> Result<T> {
        let url = self.method_url(method);
        self.retry(method, true, || async {
            let mut request = self.client.get(&url).timeout(self.timeout);
            let query: Vec<(&str, &str)> = params
                .iter()
                .map(|(key, value)| (*key, value.as_str()))
                .collect();
            request = request.query(&query);
            let response = request.send().await?;
            self.decode(response, method).await
        })
        .await
    }

    async fn decode<T: DeserializeOwned>(
        &self,
        response: reqwest::Response,
        method: &'static str,
    ) -> Result<T> {
        let status = response.status();
        let body = response
            .bytes()
            .await
            .map_err(reqwest::Error::without_url)?;
        let envelope: ApiEnvelope<T> = match serde_json::from_slice(&body) {
            Ok(envelope) => envelope,
            Err(error) if !status.is_success() => {
                return Err(anyhow!(TelegramFailure {
                    method,
                    status,
                    description: format!("invalid Telegram error response: {error}"),
                    retry_after: None,
                }));
            }
            Err(error) => {
                return Err(anyhow!(
                    "Telegram {method} invalid response at line {}, column {}",
                    error.line(),
                    error.column()
                ));
            }
        };
        if !status.is_success() || !envelope.ok {
            let failure = TelegramFailure {
                method,
                status: if status.is_success() {
                    envelope
                        .error_code
                        .and_then(|code| StatusCode::from_u16(code).ok())
                        .unwrap_or(status)
                } else {
                    status
                },
                description: envelope
                    .description
                    .unwrap_or_else(|| "unknown Telegram error".to_string()),
                retry_after: envelope
                    .parameters
                    .and_then(|p| p.retry_after)
                    .map(Duration::from_secs),
            };
            if method == "sendDocument"
                && !envelope.ok
                && failure.status.is_client_error()
                && failure.status != StatusCode::REQUEST_TIMEOUT
            {
                let reason = if failure.status == StatusCode::TOO_MANY_REQUESTS {
                    super::Rejection::RateLimited(failure.retry_after.map_or(30, |d| d.as_secs()))
                } else {
                    super::Rejection::Refused
                };
                return Err(anyhow!(failure).context(reason));
            }
            return Err(anyhow!(failure));
        }
        envelope
            .result
            .ok_or_else(|| anyhow!("Telegram {method} returned no result"))
    }

    async fn retry<T, F, Fut>(&self, method: &str, idempotent: bool, mut operation: F) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let mut delay = Duration::from_millis(500);
        let mut last_error = None;
        for attempt in 0..5 {
            match operation().await {
                Ok(value) => return Ok(value),
                Err(error) => {
                    let (retryable, retry_after) = retry_policy(&error, idempotent);
                    let error = if error.downcast_ref::<reqwest::Error>().is_some() {
                        anyhow!("Telegram {method} request transport error")
                    } else {
                        error
                    };
                    if !retryable {
                        return Err(error);
                    }
                    if attempt == 4 {
                        last_error = Some(error);
                        break;
                    }
                    let wait = retry_after.unwrap_or(delay);
                    tracing::warn!(
                        method,
                        attempt = attempt + 1,
                        ?wait,
                        error = crate::diagnostic(&error),
                        "retrying Telegram request"
                    );
                    sleep(wait).await;
                    delay = (delay * 2).min(Duration::from_secs(30));
                }
            }
        }
        Err(last_error.unwrap_or_else(|| anyhow!("Telegram {method} failed")))
    }

    fn method_url(&self, method: &str) -> String {
        format!("{}/bot{}/{}", self.api_url, self.token, method)
    }
}

fn parse_content_range(header: Option<&str>) -> Option<(i64, i64, i64)> {
    let (range, total) = header?.strip_prefix("bytes ")?.split_once('/')?;
    let (start, end) = range.split_once('-')?;
    Some((start.parse().ok()?, end.parse().ok()?, total.parse().ok()?))
}

async fn confined_local_path(root: &Path, path: &Path) -> Result<PathBuf> {
    let root = root.canonicalize()?;
    let file = tokio::fs::canonicalize(path).await?;
    if file == root || !file.starts_with(&root) {
        return Err(anyhow!(
            "Telegram file is outside the configured local files root"
        ));
    }
    Ok(file)
}

fn has_admin_permission(member: &ChatMember, permission: Option<bool>) -> bool {
    member.status == "creator" || permission == Some(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::extract::State;
    use axum::http::Request;
    use axum::response::Response;
    use bytes::Bytes;
    use futures_util::stream;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    fn failure(status: StatusCode) -> anyhow::Error {
        anyhow::Error::new(TelegramFailure {
            method: "getFile",
            status,
            description: "test".to_string(),
            retry_after: Some(Duration::from_secs(3)),
        })
    }

    #[test]
    fn upload_failure_preserves_the_status_without_logging_the_response_body() {
        let failure = TelegramFailure {
            method: "sendDocument",
            status: StatusCode::FORBIDDEN,
            description: "proxy echoed a private URL".into(),
            retry_after: None,
        };
        assert!(!format!("{failure:?}").contains("private"));
        let error = anyhow!(failure).context(crate::telegram::Rejection::Refused);
        let detail = format!("{error:#}");
        assert!(detail.contains("sendDocument") && detail.contains("403"));
        assert!(!detail.contains("private"));
        assert_eq!(
            crate::telegram::failure_code(&error).as_deref(),
            Some("403")
        );
    }

    #[test]
    fn retries_only_transient_telegram_failures() {
        assert_eq!(
            retry_policy(&failure(StatusCode::BAD_REQUEST), true),
            (false, Some(Duration::from_secs(3)))
        );
        assert_eq!(
            retry_policy(&failure(StatusCode::TOO_MANY_REQUESTS), false),
            (false, Some(Duration::from_secs(3)))
        );
        assert_eq!(
            retry_policy(&failure(StatusCode::INTERNAL_SERVER_ERROR), true),
            (true, Some(Duration::from_secs(3)))
        );
        assert_eq!(
            retry_policy(&failure(StatusCode::INTERNAL_SERVER_ERROR), false),
            (false, Some(Duration::from_secs(3)))
        );
    }

    #[test]
    fn creator_has_implicit_storage_permissions() {
        let creator = ChatMember {
            status: "creator".to_string(),
            can_post_messages: None,
            can_delete_messages: None,
        };
        assert!(has_admin_permission(&creator, None));

        let administrator = ChatMember {
            status: "administrator".to_string(),
            can_post_messages: None,
            can_delete_messages: None,
        };
        assert!(!has_admin_permission(&administrator, None));
        assert!(has_admin_permission(&administrator, Some(true)));
    }

    #[test]
    fn recognizes_already_deleted_messages() {
        let error = anyhow::Error::new(TelegramFailure {
            method: "deleteMessage",
            status: StatusCode::BAD_REQUEST,
            description: "Bad Request: message to delete not found".to_string(),
            retry_after: None,
        });
        assert_eq!(delete_failure(&error, false), Ok(()));
        assert_eq!(delete_failure(&error, true), Err(DeleteError::Split));
        assert_eq!(
            delete_failure(&failure(StatusCode::BAD_REQUEST), false),
            Err(DeleteError::Blocked(BlockReason::Rejected))
        );
        assert_eq!(
            delete_failure(&failure(StatusCode::TOO_MANY_REQUESTS), true),
            Err(DeleteError::RateLimited(3))
        );
        assert_eq!(
            delete_failure(&failure(StatusCode::BAD_GATEWAY), true),
            Err(DeleteError::Transient)
        );
        assert_eq!(
            delete_failure(&failure(StatusCode::FORBIDDEN), true),
            Err(DeleteError::Blocked(BlockReason::PermissionDenied))
        );
    }

    #[tokio::test]
    async fn classifies_non_json_server_errors_as_retryable() -> Result<()> {
        use axum::response::IntoResponse;

        async fn gateway_error() -> impl IntoResponse {
            (StatusCode::BAD_GATEWAY, "upstream gateway error")
        }

        let app = axum::Router::new().route("/", axum::routing::get(gateway_error));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = BotApiClient {
            token: String::new(),
            chat_id: 0,
            api_url: String::new(),
            local_files_root: None,
            client: reqwest::Client::new(),
            timeout: Duration::from_secs(5),
        };
        let response = client
            .client
            .get(format!("http://{address}/"))
            .send()
            .await?;
        let error = client
            .decode::<serde_json::Value>(response, "test")
            .await
            .expect_err("gateway error should fail");
        assert!(retry_policy(&error, true).0);
        assert!(!retry_policy(&error, false).0);
        Ok(())
    }

    #[tokio::test]
    async fn reports_a_confirmed_message_with_unusable_media_to_the_catalog() -> Result<()> {
        async fn handler(
            State(deleted): State<Arc<AtomicUsize>>,
            request: Request<Body>,
        ) -> Response {
            let response = if request.uri().path().ends_with("/sendDocument") {
                r#"{"ok":true,"result":{"message_id":7,"date":1}}"#
            } else if request.uri().path().ends_with("/deleteMessage") {
                deleted.fetch_add(1, Ordering::SeqCst);
                r#"{"ok":true,"result":true}"#
            } else {
                r#"{"ok":false,"description":"unknown method"}"#
            };
            Response::builder()
                .header("content-type", "application/json")
                .body(Body::from(response.to_string()))
                .expect("test response builder")
        }

        let deleted = Arc::new(AtomicUsize::new(0));
        let app = axum::Router::new()
            .fallback(handler)
            .with_state(deleted.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = BotApiClient {
            token: "token".to_string(),
            chat_id: -100,
            api_url: format!("http://{address}"),
            local_files_root: None,
            client: reqwest::Client::new(),
            timeout: Duration::from_secs(5),
        };
        let reader: UploadReader =
            Box::pin(tokio_util::io::StreamReader::new(stream::iter(vec![Ok::<
                _,
                std::io::Error,
            >(
                Bytes::from_static(b"abc"),
            )])));
        let sent = client.upload_stream(reader, 3, "test.bin").await?;
        assert_eq!(sent.message_id, 7);
        assert!(sent.document.is_err());
        assert_eq!(deleted.load(Ordering::SeqCst), 0);
        Ok(())
    }
}

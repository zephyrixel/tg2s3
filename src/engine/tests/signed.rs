//! Sign requests as a client and exercise the same router used by serve.
mod access;
mod listing;
mod post;
mod tagging;
mod versioning;

use super::*;
use s3s_sigv4::{self as sig, AmzDate, Payload};
use tower::ServiceExt;

const HOST: &str = "s3.example.com";
const SECRET: &str = "example-secret";
const REGION: &str = "us-east-1";

use axum::http::{HeaderMap, request::Builder};

const KEY: &str = "/photos/public/report";
const CONFIG: &str = "/photos?versioning";
const VERSION: &str = "x-amz-version-id";
const MARKER: &str = "x-amz-delete-marker";

struct Client<'a>(&'a axum::Router, &'static str, &'static str);

struct Reply {
    headers: HeaderMap,
    body: String,
}

impl Reply {
    fn version(&self) -> &str {
        self.headers[VERSION].to_str().unwrap()
    }
}

impl Client<'_> {
    async fn call(&self, builder: Builder, body: &str, status: u16) -> Result<Reply> {
        let mut request = builder
            .header("content-length", body.len())
            .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
            .body(Body::from(body.to_owned()))?;
        sign_as(&mut request, &date(), Payload::Unsigned, self.1, self.2);
        let uri = request.uri().clone();
        let response = self.0.clone().oneshot(request).await?;
        let (parts, body) = response.into_parts();
        let body = String::from_utf8(axum::body::to_bytes(body, 65536).await?.to_vec())?;
        assert_eq!(parts.status, status, "{uri}: {body}");
        Ok(Reply {
            headers: parts.headers,
            body,
        })
    }

    async fn get(&self, path: &str, status: u16) -> Result<Reply> {
        self.call(Request::get(path), "", status).await
    }

    async fn state(&self, value: &str, status: u16) -> Result<()> {
        self.call(
            Request::put(CONFIG),
            &format!("<VersioningConfiguration><Status>{value}</Status></VersioningConfiguration>"),
            status,
        )
        .await?;
        Ok(())
    }
}

fn field<'a>(xml: &'a str, name: &str) -> &'a str {
    xml.split_once(&format!("<{name}>"))
        .unwrap()
        .1
        .split_once(&format!("</{name}>"))
        .unwrap()
        .0
}

impl Client<'_> {
    async fn upload(&self, key: &str) -> Result<String> {
        let xml = self
            .call(Request::post(format!("{key}?uploads")), "", 200)
            .await?
            .body;
        Ok(format!("{key}?uploadId={}", field(&xml, "UploadId")))
    }

    async fn finish(&self, url: &str, etag: &str, status: u16) -> Result<Reply> {
        let xml = format!(
            "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>\
             <ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
        );
        self.call(Request::post(url), &xml, status).await
    }
}

async fn app() -> Result<(tempfile::TempDir, axum::Router)> {
    signed_app(None).await
}

async fn signed_app(url: Option<url::Url>) -> Result<(tempfile::TempDir, axum::Router)> {
    let (temp, engine) = signed_engine(url).await?;
    Ok((temp, crate::s3::router(engine)))
}

async fn signed_engine(url: Option<url::Url>) -> Result<(tempfile::TempDir, Engine)> {
    let (address, _) = mock_server().await?;
    let temp = tempdir()?;
    let mut config = Config::parse(
        &format!(
            r#"
        s3.public_host="{HOST}"
        s3.access_key="admin"
        s3.secret_key="admin-secret"
        [buckets.photos]
        public_prefixes=["public/"]
        access_key="example"
        secret_key="{SECRET}"
        [telegram]
        bot_token="test"
        chat_id=-100
        document_size=8
        [telegram.bot_api]
        endpoint="http://{address}"
    "#
        ),
        temp.path(),
    )?;
    if let Some(url) = url {
        config.database = crate::config::Database::Postgres(url);
    }
    let engine = crate::bootstrap::prepare(config).await?;
    engine.create_bucket("photos").await?;
    engine.create_bucket("other").await?;
    Ok((temp, engine))
}

fn date() -> AmzDate {
    let format = time::macros::format_description!("[year][month][day]T[hour][minute][second]Z");
    AmzDate::parse(&time::OffsetDateTime::now_utc().format(format).unwrap()).unwrap()
}

fn sign(request: &mut Request<Body>, date: &AmzDate, payload: Payload<'_>) -> String {
    sign_as(request, date, payload, "example", SECRET)
}

fn sign_as(
    request: &mut Request<Body>,
    date: &AmzDate,
    payload: Payload<'_>,
    key: &str,
    secret: &str,
) -> String {
    let headers = request.headers_mut();
    headers.entry("host").or_insert(HOST.parse().unwrap());
    headers.insert("x-amz-date", date.fmt_iso8601().as_str().parse().unwrap());
    let mut fields: Vec<_> = request
        .headers()
        .iter()
        .map(|(k, v)| (k.as_str(), v.to_str().unwrap()))
        .collect();
    fields.sort_unstable();
    let names = fields
        .iter()
        .map(|(name, _)| *name)
        .collect::<Vec<_>>()
        .join(";");
    let path = percent_encoding::percent_decode_str(request.uri().path())
        .decode_utf8()
        .unwrap();
    let query: Vec<_> =
        url::form_urlencoded::parse(request.uri().query().unwrap_or_default().as_bytes()).collect();
    let canonical =
        sig::create_canonical_request(request.method().as_str(), &path, &query, fields, payload);
    let text = sig::create_string_to_sign(&canonical, date, REGION, "s3");
    let signature = sig::calculate_signature(&text, secret, date, REGION, "s3");
    let auth = format!(
        "AWS4-HMAC-SHA256 Credential={key}/{}/{REGION}/s3/aws4_request, SignedHeaders={names}, Signature={signature}",
        date.fmt_date()
    );
    request
        .headers_mut()
        .insert("authorization", auth.parse().unwrap());
    signature
}

async fn send(app: &axum::Router, req: Request<Body>, status: StatusCode) -> Result<Bytes> {
    let reply = app.clone().oneshot(req).await?;
    let actual = reply.status();
    assert!(reply.headers().contains_key("x-amz-request-id"));
    let bytes = axum::body::to_bytes(reply.into_body(), 65536).await?;
    assert_eq!(actual, status, "{bytes:?}");
    Ok(bytes)
}

#[tokio::test]
async fn scoped_credentials_cover_listing_destination_and_copy_source() -> Result<()> {
    let (_temp, app) = app().await?;
    let date = date();
    for (builder, status) in [
        (Request::get("/"), StatusCode::OK),
        (Request::head("/other"), StatusCode::FORBIDDEN),
        (
            Request::head("/").header("host", "other.s3.example.com"),
            StatusCode::FORBIDDEN,
        ),
        (
            Request::put("/photos/dst").header("x-amz-copy-source", "/other/key"),
            StatusCode::FORBIDDEN,
        ),
    ] {
        let mut request = builder
            .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
            .body(Body::empty())?;
        sign(&mut request, &date, Payload::Unsigned);
        let bytes = send(&app, request, status).await?;
        if status == StatusCode::OK {
            let xml = std::str::from_utf8(&bytes)?;
            assert!(xml.contains("<Name>photos</Name>") && !xml.contains("<Name>other</Name>"));
        }
    }
    Ok(())
}

#[tokio::test]
async fn signed_payload_and_presigned_url_preserve_encoded_keys_and_reject_tampering() -> Result<()>
{
    use sha2::{Digest, Sha256};
    let (_temp, app) = app().await?;
    let date = date();
    let hash = hex::encode(Sha256::digest(b"payload"));
    for (data, status) in [
        ("payload", StatusCode::OK),
        ("changed", StatusCode::BAD_REQUEST),
    ] {
        let mut req = Request::put("/%E7%8C%AB//a%20%252F")
            .header("host", "photos.s3.example.com")
            .header("content-length", "7")
            .header("x-amz-content-sha256", &hash)
            .body(Body::from(data))?;
        sign(&mut req, &date, Payload::SingleChunk(&hash));
        send(&app, req, status).await?;
    }
    let credential = format!("example/{}/{REGION}/s3/aws4_request", date.fmt_date());
    let time = date.fmt_iso8601();
    let fields = [
        ("X-Amz-Algorithm", "AWS4-HMAC-SHA256"),
        ("X-Amz-Credential", &credential),
        ("X-Amz-Date", time.as_str()),
        ("X-Amz-Expires", "60"),
        ("X-Amz-SignedHeaders", "host"),
        ("response-content-type", "text/plain"),
    ];
    let canonical = sig::create_presigned_canonical_request(
        "GET",
        "/photos/猫//a %2F",
        &fields,
        [("host", HOST)],
    );
    let text = sig::create_string_to_sign(&canonical, &date, REGION, "s3");
    let signature = sig::calculate_signature(&text, SECRET, &date, REGION, "s3");
    let query = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(fields)
        .finish();
    let url = format!("/photos/%E7%8C%AB//a%20%252F?{query}&X-Amz-Signature={signature}");
    let get = |url: &str| Request::get(url).header("host", HOST).body(Body::empty());
    let reply = app.clone().oneshot(get(&url)?).await?;
    assert_eq!(reply.status(), StatusCode::OK);
    assert_eq!(reply.headers()["cache-control"], "private, no-store");
    assert_eq!(reply.headers()["content-type"], "text/plain");
    assert_eq!(
        axum::body::to_bytes(reply.into_body(), 32).await?,
        "payload"
    );
    send(&app, get(&format!("{url}&v=1"))?, StatusCode::FORBIDDEN).await?;
    Ok(())
}

#[tokio::test]
async fn authenticated_chunks_are_decoded_once_and_verified_before_publication() -> Result<()> {
    let (_temp, app) = app().await?;
    let date = date();
    for (data, checksum, status) in [
        ("123456789", "x-amz-checksum-crc32:y/Q5Jg==", StatusCode::OK),
        (
            "123456788",
            "x-amz-checksum-crc32:y/Q5Jg==",
            StatusCode::FORBIDDEN,
        ),
        (
            "123456789",
            "x-amz-checksum-crc32:AAAAAA==",
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let mut req = Request::put("/photos/stream")
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", "9")
            .header(
                "x-amz-content-sha256",
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
            )
            .header("x-amz-trailer", "x-amz-checksum-crc32")
            .body(Body::empty())?;
        let seed = sign(&mut req, &date, Payload::MultipleChunksWithTrailer);
        let signature = |text: String| sig::calculate_signature(&text, SECRET, &date, REGION, "s3");
        let chunk = signature(sig::create_chunk_string_to_sign(
            &date,
            REGION,
            "s3",
            &seed,
            &[b"123456789"],
        ));
        let end = signature(sig::create_chunk_string_to_sign(
            &date,
            REGION,
            "s3",
            &chunk,
            &[b""],
        ));
        let trailer = signature(sig::create_trailer_string_to_sign(
            &date,
            REGION,
            "s3",
            &end,
            format!("{checksum}\n").as_bytes(),
        ));
        let wire = format!(
            "9;chunk-signature={chunk}\r\n{data}\r\n0;chunk-signature={end}\r\n{checksum}\r\nx-amz-trailer-signature:{trailer}\r\n\r\n"
        );
        *req.body_mut() = Body::from(wire);
        send(&app, req, status).await?;
    }
    let mut get = Request::get("/photos/stream")
        .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
        .body(Body::empty())?;
    sign(&mut get, &date, Payload::Unsigned);
    assert_eq!(send(&app, get, StatusCode::OK).await?, "123456789");
    Ok(())
}

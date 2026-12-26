use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const ORIGIN: &str = "https://app.example.org";
const CONTENT: &str = "multipart/form-data; boundary=\"post-boundary\"";
const END: &str = "\r\n--post-boundary--\r\n";

struct Form {
    fields: Vec<(String, String)>,
    conditions: Vec<Value>,
    date: AmzDate,
    expires: String,
}

impl Form {
    fn new() -> Self {
        let date = date();
        let mut form = Self {
            fields: vec![("key".into(), "public/${filename}".into())],
            conditions: vec![
                json!({"bucket": "photos"}),
                json!(["starts-with", "$key", "public/"]),
                json!(["content-length-range", 3, 18]),
            ],
            date,
            expires: "2099-01-01T00:00:00Z".into(),
        };
        form.exact("X-Amz-Algorithm", "AWS4-HMAC-SHA256");
        form.exact(
            "x-amz-credential",
            &format!("example/{}/{REGION}/s3/aws4_request", form.date.fmt_date()),
        );
        form.exact("X-Amz-Date", form.date.fmt_iso8601().as_str());
        form
    }

    fn exact(&mut self, name: &str, value: &str) {
        self.fields.push((name.into(), value.into()));
        self.conditions.push(json!({(name): value}));
    }

    fn body(&self, data: &str) -> String {
        let policy = STANDARD
            .encode(json!({"expiration":self.expires,"conditions":self.conditions}).to_string());
        let signature = sig::calculate_signature(&policy, SECRET, &self.date, REGION, "s3");
        let mut body = String::new();
        for (name, value) in self
            .fields
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .chain([
                ("policy", policy.as_str()),
                ("x-amz-signature", signature.as_str()),
            ])
        {
            body.push_str(&format!("--post-boundary\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n"));
        }
        body + "--post-boundary\r\nContent-Disposition: form-data; name=\"file\"; filename=\"C:\\fakepath\\report\"\r\nContent-Type: text/plain\r\n\r\n"
            + data
            + END
    }
}

fn request(builder: Builder, body: String, length: bool) -> Result<Request<Body>> {
    let builder = builder
        .header("origin", ORIGIN)
        .header("content-type", CONTENT);
    if length {
        Ok(builder
            .header("content-length", body.len())
            .body(Body::from(body))?)
    } else {
        // Split inside every kind of delimiter, header and file segment.
        let bytes = body
            .as_bytes()
            .chunks(7)
            .map(|chunk| Ok::<_, std::io::Error>(Bytes::copy_from_slice(chunk)))
            .collect::<Vec<_>>();
        Ok(builder.body(Body::from_stream(stream::iter(bytes)))?)
    }
}

async fn submit(app: &axum::Router, req: Request<Body>, expected: u16) -> Result<Reply> {
    let (parts, body) = app.clone().oneshot(req).await?.into_parts();
    let body = String::from_utf8(axum::body::to_bytes(body, 65536).await?.to_vec())?;
    assert_eq!(parts.status, expected, "{body}");
    assert_eq!(parts.headers["access-control-allow-origin"], "*");
    assert!(parts.headers.contains_key("x-amz-request-id"));
    Ok(Reply {
        headers: parts.headers,
        body,
    })
}

#[tokio::test]
async fn sqlite_browser_post() -> Result<()> {
    browser_post(None).await
}

postgres_test!(postgres_browser_post, browser_post);

async fn browser_post(url: Option<url::Url>) -> Result<()> {
    let (_temp, engine) = signed_engine(url).await?;
    let app = crate::s3::router(engine.clone());
    let admin = Client(&app, "admin", "admin-secret");
    let user = Client(&app, "example", SECRET);
    interrupted(&app, &engine).await?;
    // An internal PUT reservation would prevent deletion.
    admin.call(Request::delete("/photos"), "", 204).await?;
    admin.call(Request::put("/photos"), "", 200).await?;
    admin.state("Enabled", 200).await?;
    let restrict = "<PublicAccessBlockConfiguration>\
        <RestrictPublicBuckets>true</RestrictPublicBuckets>\
        </PublicAccessBlockConfiguration>";
    admin
        .call(Request::put("/photos?publicAccessBlock"), restrict, 200)
        .await?;
    send(
        &app,
        Request::builder()
            .method("OPTIONS")
            .uri("/photos")
            .header("origin", ORIGIN)
            .header("access-control-request-method", "POST")
            .body(Body::empty())?,
        StatusCode::NO_CONTENT,
    )
    .await?;

    let post = || Request::post("/photos");
    let mut form = Form::new();
    let data = "hello multipart";
    let digest = STANDARD.encode(Sha256::digest(data));
    form.exact("success_action_status", "201");
    form.exact("acl", "private");
    form.exact("Content-Type", "text/plain");
    form.exact("x-amz-meta-source", "browser");
    form.exact("x-amz-checksum-algorithm", "SHA256");
    form.exact("x-amz-checksum-sha256", &digest);
    form.exact(
        "tagging",
        "<Tagging><TagSet><Tag><Key>kind</Key><Value>form</Value></Tag></TagSet></Tagging>",
    );
    let first = submit(&app, request(post(), form.body(data), true)?, 201).await?;
    assert_eq!(field(&first.body, "Bucket"), "photos");
    assert_eq!(field(&first.body, "Key"), "public/report");
    assert_eq!(field(&first.body, "ETag"), first.headers["etag"]);
    assert_eq!(field(&first.body, "Location"), first.headers["location"]);
    assert_eq!(first.headers["x-amz-checksum-sha256"], digest);
    let object = user.get(KEY, 200).await?;
    assert_eq!(object.version(), first.version());
    assert_eq!(object.body, data);
    assert_eq!(object.headers["content-type"], "text/plain");
    assert_eq!(object.headers["x-amz-meta-source"], "browser");
    assert_eq!(
        field(
            &user.get(&format!("{KEY}?tagging"), 200).await?.body,
            "Value"
        ),
        "form"
    );
    send(
        &app,
        Request::get(KEY).body(Body::empty())?,
        StatusCode::FORBIDDEN,
    )
    .await?;

    let hosted = Request::post("/").header("host", "photos.s3.example.com");
    let second = submit(&app, request(hosted, Form::new().body("two"), false)?, 204).await?;
    assert!(second.body.is_empty());
    assert_ne!(first.version(), second.version());
    assert_eq!(
        user.get(&format!("{KEY}?versionId={}", first.version()), 200)
            .await?
            .body,
        data
    );
    let mut redirect = Form::new();
    redirect.exact(
        "success_action_redirect",
        "https://app.example.org/done?id=1",
    );
    redirect.fields[0].1 = "public/a+b &猫".into();
    let reply = submit(&app, request(post(), redirect.body("yes"), false)?, 303).await?;
    let location = url::Url::parse(reply.headers["location"].to_str()?)?;
    let params = location.query_pairs().collect::<HashMap<_, _>>();
    assert_eq!(params["id"], "1");
    assert_eq!(params["bucket"], "photos");
    assert_eq!(params["key"], "public/a+b &猫");
    assert_eq!(params["etag"], reply.headers["etag"].to_str()?);
    let mut ok = Form::new();
    ok.exact("success_action_status", "200");
    ok.exact("x-amz-tagging", "source=test");
    let current = submit(
        &app,
        request(Request::post("/photos/"), ok.body("current"), true)?,
        200,
    )
    .await?;
    assert!(current.body.is_empty());

    // The following failures must leave both the current version and its
    // tags intact, even after the first Telegram block has been accepted.
    let versions = user.get("/photos?versions", 200).await?.body;
    let valid = Form::new().body("abcdefghijk");
    let mut other = Form::new();
    other.conditions[0] = json!({"bucket": "other"});
    submit(
        &app,
        request(Request::post("/other"), other.body("data"), true)?,
        403,
    )
    .await?;
    let mut large = Form::new();
    large
        .fields
        .push(("x-ignore-padding".into(), "x".repeat(20 * 1024)));
    submit(&app, request(post(), large.body("data"), false)?, 400).await?;
    for (builder, status) in [
        (Request::post("/other"), 403),
        (Request::post(KEY), 400),
        (Request::post("/photos?uploads"), 400),
        (post().header("authorization", "mixed"), 400),
        (post().header("if-none-match", "*"), 400),
        (post().header("if-match", "\"other\""), 400),
        (
            post().header("content-md5", "AAAAAAAAAAAAAAAAAAAAAA=="),
            400,
        ),
        (post().header("x-amz-acl", "public-read"), 400),
    ] {
        submit(&app, request(builder, valid.clone(), true)?, status).await?;
    }
    for (name, value, status) in [
        ("acl", "public-read", 400),
        ("bucket", "other", 403),
        ("success_action_redirect", "javascript:alert(1)", 400),
        ("success_action_status", "301", 400),
        ("tagging", "<Tagging><Bad/></Tagging>", 400),
        ("x-amz-server-side-encryption", "AES256", 501),
        ("x-amz-meta-injection", "line\r\nsecond", 400),
        ("Content-MD5", "AAAAAAAAAAAAAAAAAAAAAA==", 400),
    ] {
        let mut bad = Form::new();
        bad.exact(name, value);
        submit(
            &app,
            request(post(), bad.body("abcdefghijk"), false)?,
            status,
        )
        .await?;
    }
    let mut expired = Form::new();
    expired.expires = "2000-01-01T00:00:00Z".into();
    let mut unbound = Form::new();
    unbound.conditions.remove(0);
    let mut no_key = Form::new();
    no_key.conditions.remove(1);
    let mut unsigned = Form::new();
    unsigned
        .fields
        .push(("x-amz-meta-foo".into(), "added".into()));
    let mut duplicate = Form::new();
    duplicate
        .fields
        .push(("KEY".into(), "public/report".into()));
    let mut wrong_type = Form::new();
    wrong_type
        .fields
        .push(("Content-Type".into(), "image/png,text/plain".into()));
    wrong_type
        .conditions
        .push(json!(["starts-with", "$Content-Type", "image/"]));
    let mut restricted = Form::new();
    restricted
        .conditions
        .push(json!(["content-length-range", 5, 6]));
    let extra =
        "\r\n--post-boundary\r\nContent-Disposition: form-data; name=\"extra\"\r\n\r\nignored";
    let signature = "name=\"x-amz-signature\"\r\n\r\n";
    for (body, status) in [
        (expired.body("data"), 403),
        (unbound.body("data"), 403),
        (no_key.body("data"), 403),
        (unsigned.body("data"), 403),
        (duplicate.body("data"), 400),
        (wrong_type.body("data"), 403),
        (restricted.body("data"), 400),
        (valid.replace("public/", "private/"), 403),
        (valid.replace(signature, &format!("{signature}0")), 403),
        (form.body("bad digest"), 400),
        (Form::new().body("hi"), 400),
        (Form::new().body("1234567890123456789"), 400),
        (valid.replace(END, ""), 400),
        (valid.replace(END, &format!("{extra}{END}")), 400),
    ] {
        for length in [true, false] {
            submit(&app, request(post(), body.clone(), length)?, status).await?;
        }
    }
    assert_eq!(user.get(KEY, 200).await?.version(), current.version());
    assert_eq!(
        field(
            &user.get(&format!("{KEY}?tagging"), 200).await?.body,
            "Value"
        ),
        "test"
    );
    assert_eq!(user.get("/photos?versions", 200).await?.body, versions);
    Ok(())
}

async fn interrupted(app: &axum::Router, engine: &Engine) -> Result<()> {
    // Interrupt the closing boundary after the parser has emitted file bytes.
    let body = Form::new().body("abcd");
    let prefix = Bytes::copy_from_slice(body.strip_suffix("--\r\n").unwrap().as_bytes());
    let mut req = request(Request::post("/photos"), body, true)?;
    let budget = engine.limits.spool.clone();
    *req.body_mut() =
        Body::from_stream(stream::iter([Ok(prefix)]).chain(stream::once(async move {
            // A partial Bot API document must not start a Telegram send.
            assert_eq!(budget.reserved(), 4);
            Err(std::io::Error::from(std::io::ErrorKind::ConnectionReset))
        })));
    let reply = submit(app, req, 400).await?;
    assert_eq!(field(&reply.body, "Code"), "IncompleteBody");
    assert_eq!(engine.limits.spool.reserved(), 0);
    let catalog = engine.inspect().await?.catalog;
    assert_eq!(catalog.unknown_upload_attempts, 0);
    assert_eq!(catalog.visible_objects, 0);
    Ok(())
}

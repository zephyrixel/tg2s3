use super::*;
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

postgres_test!(postgres_versioning, versioning);

#[tokio::test]
async fn sqlite_versioning() -> Result<()> {
    versioning(None).await
}

async fn versioning(url: Option<url::Url>) -> Result<()> {
    let (_temp, app) = signed_app(url).await?;
    let admin = Client(&app, "admin", "admin-secret");
    let user = Client(&app, "example", SECRET);
    assert!(!user.get(CONFIG, 200).await?.body.contains("<Status>"));
    admin.get("/missing?versioning", 404).await?;
    user.get("/other?versions", 403).await?;
    user.state("Enabled", 403).await?;
    admin.state("Disabled", 400).await?;
    admin
        .call(Request::put(CONFIG), "<VersioningConfiguration/>", 400)
        .await?;
    for (tag, status) in [("MfaDelete", 501), ("MFADelete", 400)] {
        let xml = format!(
            "<VersioningConfiguration><Status>Enabled</Status>\
             <{tag}>Enabled</{tag}></VersioningConfiguration>"
        );
        admin.call(Request::put(CONFIG), &xml, status).await?;
    }
    let old = user.call(Request::put(KEY), "legacy", 200).await?;
    assert!(!old.headers.contains_key(VERSION));
    admin.state("Enabled", 200).await?;
    let config = user
        .call(
            Request::get("/?versioning").header("host", "photos.s3.example.com"),
            "",
            200,
        )
        .await?;
    assert!(config.body.contains("<Status>Enabled</Status>"));
    assert_eq!(user.get(KEY, 200).await?.version(), "null");
    let b = user.call(Request::put(KEY), "second", 200).await?;
    let c = user.call(Request::put(KEY), "third", 200).await?;
    let old = format!("{KEY}?versionId={}", b.version());
    user.call(Request::delete(&old), "", 403).await?;
    user.call(Request::delete(format!("{KEY}?versionId=null")), "", 403)
        .await?;
    for suffix in [
        "versionId=",
        "versionId=null&versionId=null",
        "versionId=bad",
    ] {
        admin
            .call(Request::delete(format!("{KEY}?{suffix}")), "", 400)
            .await?;
    }
    assert_eq!(user.get(KEY, 200).await?.body, "third");
    let v1 = user.call(Request::delete(KEY), "", 204).await?;
    let v2 = user.call(Request::delete(KEY), "", 204).await?;
    assert_eq!(v1.headers[MARKER], "true");
    assert_ne!(v1.version(), v2.version());
    user.call(Request::delete(KEY).header("if-match", "*"), "", 412)
        .await?;
    let deleted = user.get(KEY, 404).await?;
    assert_eq!(deleted.version(), v2.version());
    assert_eq!(deleted.headers[MARKER], "true");
    let exact = format!("{KEY}?versionId={}", v2.version());
    for request in [Request::get(&exact), Request::head(&exact)] {
        let marker = user.call(request, "", 405).await?;
        assert_eq!(marker.headers[MARKER], "true");
        assert_eq!(marker.version(), v2.version());
        assert!(marker.headers.contains_key("last-modified"));
    }
    assert!(
        !user
            .get("/photos?list-type=2", 200)
            .await?
            .body
            .contains("<Contents>")
    );
    assert_eq!(user.get(&old, 200).await?.body, "second");
    send(
        &app,
        Request::get(&old).body(Body::empty())?,
        StatusCode::FORBIDDEN,
    )
    .await?;
    let range = user
        .call(Request::get(&old).header("range", "bytes=2-4"), "", 206)
        .await?;
    assert_eq!(range.version(), b.version());
    assert_eq!(range.body, "con");
    let attrs = user
        .call(
            Request::get(format!("{old}&attributes"))
                .header("x-amz-object-attributes", "ETag,ObjectSize"),
            "",
            200,
        )
        .await?;
    assert_eq!(attrs.version(), b.version());
    assert!(attrs.body.contains("<ObjectSize>6</ObjectSize>"));

    let history = user.get("/photos?versions", 200).await?;
    assert_eq!(
        history.headers["content-length"],
        history.body.len().to_string()
    );
    assert_eq!(history.body.matches("<IsLatest>true</IsLatest>").count(), 1);
    let mut cursor = String::new();
    let mut tail = history.body.as_str();
    for (n, id) in [v2.version(), v1.version(), c.version(), b.version(), "null"]
        .into_iter()
        .enumerate()
    {
        let tag = format!("<VersionId>{id}</VersionId>");
        tail = tail
            .split_once(&tag)
            .context("out of order version list")?
            .1;
        let page = user
            .get(&format!("/photos?versions&max-keys=1{cursor}"), 200)
            .await?
            .body;
        assert!(
            page.contains(&tag) && page.contains(&format!("<IsLatest>{}</IsLatest>", n == 0)),
            "{page}"
        );
        if n == 4 {
            assert!(page.contains("<IsTruncated>false</IsTruncated>"));
        } else {
            assert!(page.contains(&format!("<NextVersionIdMarker>{id}</NextVersionIdMarker>")));
            cursor = format!("&key-marker=public%2Freport&version-id-marker={id}");
        }
    }
    user.call(
        Request::put(KEY).header("if-match", "\"missing\""),
        "fail",
        404,
    )
    .await?;
    user.call(
        Request::put(KEY).header("x-amz-copy-source", &exact),
        "",
        400,
    )
    .await?;
    admin.call(Request::delete(&exact), "", 204).await?;
    assert_eq!(user.get(KEY, 404).await?.version(), v1.version());
    assert!(
        user.get(&exact, 404)
            .await?
            .body
            .contains("<Code>NoSuchVersion</Code>")
    );
    let restored = user
        .call(
            Request::put(KEY)
                .header("x-amz-copy-source", &old)
                .header("if-none-match", "*"),
            "",
            200,
        )
        .await?;
    assert_eq!(
        restored.headers["x-amz-copy-source-version-id"],
        b.version()
    );
    assert_ne!(restored.version(), b.version());
    assert_eq!(user.get(KEY, 200).await?.body, "second");
    user.call(Request::put(KEY).header("if-none-match", "*"), "fail", 412)
        .await?;
    admin.call(Request::delete("/photos"), "", 409).await?;
    user.state("Suspended", 403).await?;
    admin.state("Suspended", 200).await?;
    let null = format!("{KEY}?versionId=null");
    assert_eq!(user.get(&null, 200).await?.body, "legacy");
    assert_eq!(
        user.call(Request::put(KEY), "paused", 200).await?.version(),
        "null"
    );
    assert_eq!(user.get(&null, 200).await?.body, "paused");
    assert_eq!(
        user.call(Request::delete(KEY), "", 204).await?.version(),
        "null"
    );
    user.get(&null, 405).await?;
    assert_eq!(user.get(&old, 200).await?.body, "second");
    let rm = admin.call(Request::delete(&null), "", 204).await?;
    assert_eq!(rm.headers[MARKER], "true");
    assert_eq!(user.get(KEY, 200).await?.version(), restored.version());
    admin.state("Enabled", 200).await?;
    user.get(&null, 404).await?;
    Ok(())
}

#[tokio::test]
async fn sqlite_version_pagination_and_batch_deletes() -> Result<()> {
    pagination_and_delete(None).await
}

postgres_test!(
    postgres_version_pagination_and_batch_deletes,
    pagination_and_delete
);

async fn pagination_and_delete(url: Option<url::Url>) -> Result<()> {
    let (_temp, app) = signed_app(url).await?;
    let user = Client(&app, "example", SECRET);
    let admin = Client(&app, "admin", "admin-secret");
    user.call(Request::put("/photos/a"), "", 200).await?;
    admin.state("Enabled", 200).await?;
    for key in ["b/f", "b/g", "b/h", "b/i", "c", "%E7%8C%AB%2B%25"] {
        user.call(Request::put(format!("/photos/{key}")), "file", 200)
            .await?;
    }
    let url = "/photos?versions&delimiter=%2F&encoding-type=url";
    let zero = user.get(&format!("{url}&max-keys=0"), 200).await?.body;
    assert!(!zero.contains("<Version>") && zero.contains("<IsTruncated>false"));
    let page = user.get(&format!("{url}&max-keys=2"), 200).await?.body;
    assert!(
        page.contains("<NextKeyMarker>b%2F</NextKeyMarker>")
            && !page.contains("NextVersionIdMarker"),
        "{page}"
    );
    assert!(page.contains("<VersionId>null</VersionId>") && page.contains("<Prefix>b%2F</Prefix>"));
    for marker in ["b%2F", "b%2Fg"] {
        let page = user
            .get(&format!("{url}&key-marker={marker}&max-keys=2"), 200)
            .await?
            .body;
        assert!(
            !page.contains("CommonPrefixes")
                && page.contains("<Key>c</Key>")
                && page.contains("<Key>%E7%8C%AB%2B%25</Key>"),
            "{page}"
        );
    }
    let page = user
        .get(
            &format!("{url}&key-marker=a&version-id-marker=null&max-keys=1"),
            200,
        )
        .await?
        .body;
    assert!(page.contains("CommonPrefixes") && !page.contains("<Version>"));
    user.get("/photos?versions&version-id-marker=null", 400)
        .await?;
    user.get("/photos?versions&key-marker=c&version-id-marker=null", 400)
        .await?;
    user.get("/photos?versions&versions", 400).await?;
    user.get("/photos?versions&versionId=null", 400).await?;

    let path = "/photos?delete";
    let conditional = "<Delete><Object><Key>b/f</Key><ETag>*</ETag></Object><Object><Key>b/f</Key><ETag>*</ETag></Object></Delete>";
    let result = user.call(Request::post(path), conditional, 200).await?.body;
    assert_eq!(result.matches("<Deleted>").count(), 1, "{result}");
    assert_eq!(result.matches("<Code>PreconditionFailed</Code>").count(), 1);
    let batch = "<Delete><Object><Key>a</Key><VersionId>null</VersionId></Object>\
                 <Object><Key>c</Key></Object><Object><Key>c</Key></Object></Delete>";
    let reply = user.call(Request::post(path), batch, 200).await?.body;
    assert_eq!(
        reply.matches("<DeleteMarkerVersionId>").count(),
        2,
        "{reply}"
    );
    assert_eq!(reply.matches("<Deleted>").count(), 2);
    assert!(
        reply.contains("<Code>AccessDenied</Code>")
            && reply.contains("<VersionId>null</VersionId>")
    );
    let quiet = batch.replace("</Delete>", "<Quiet>true</Quiet></Delete>");
    let reply = user.call(Request::post(path), &quiet, 200).await?.body;
    assert!(!reply.contains("<Deleted>") && reply.contains("AccessDenied"));
    // XML keys do not go through the path validator. Invalid entries must
    // never create an unaddressable marker or delete earlier items.
    for invalid in [String::new(), "x".repeat(1025)] {
        let xml = format!(
            "<Delete><Object><Key>a</Key></Object><Object><Key>{invalid}</Key></Object></Delete>"
        );
        admin.call(Request::post(path), &xml, 400).await?;
    }
    let bad = "<Delete><Object><Key>a</Key></Object><Object><Key>c</Key><VersionId>bad</VersionId></Object></Delete>";
    admin.call(Request::post(path), bad, 400).await?;
    assert_eq!(user.get("/photos/a", 200).await?.version(), "null");
    let first = user.call(Request::delete("/photos/a"), "", 204).await?;
    let restored = user
        .call(
            Request::put("/photos/a").header("if-none-match", "*"),
            "A",
            200,
        )
        .await?;
    let listing = user.get("/photos?versions&prefix=a", 200).await?.body;
    assert!(
        listing.find("<Version>") < listing.find("<DeleteMarker>")
            && listing.find("<DeleteMarker>") < listing.rfind("<Version>"),
        "{listing}"
    );
    let body = format!(
        "<Delete><Object><Key>a</Key><VersionId>{}</VersionId></Object><Object><Key>a</Key><VersionId>null</VersionId></Object></Delete>",
        first.version()
    );
    let result = admin.call(Request::post(path), &body, 200).await?.body;
    assert!(result.contains(&format!(
        "<DeleteMarkerVersionId>{}</DeleteMarkerVersionId>",
        first.version()
    )));
    assert_eq!(
        user.get("/photos/a", 200).await?.version(),
        restored.version()
    );
    user.get("/photos/a?versionId=null", 404).await?;
    Ok(())
}

#[tokio::test]
async fn sqlite_versioned_multipart() -> Result<()> {
    versioned_multipart(None).await
}
postgres_test!(postgres_versioned_multipart, versioned_multipart);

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

async fn versioned_multipart(url: Option<url::Url>) -> Result<()> {
    let (_temp, app) = signed_app(url).await?;
    let root = Client(&app, "admin", "admin-secret");
    let user = Client(&app, "example", SECRET);
    let first = user.upload(KEY).await?;
    let pending = user.upload("/photos/before").await?;
    user.call(Request::put("/photos/before"), "newer", 200)
        .await?;
    root.state("Enabled", 200).await?;
    // Enabling versioning must preserve the order of an in-flight upload
    // relative to a later PUT made before the switch.
    let part = user
        .call(
            Request::put(format!("{pending}&partNumber=1")),
            "older",
            200,
        )
        .await?;
    let historical = user
        .finish(&pending, part.headers["etag"].to_str()?, 200)
        .await?;
    assert_eq!(user.get("/photos/before", 200).await?.body, "newer");
    let older = format!("/photos/before?versionId={}", historical.version());
    assert_eq!(user.get(&older, 200).await?.body, "older");
    let second = user.upload(KEY).await?;
    let a = user
        .call(Request::put(format!("{first}&partNumber=1")), "early", 200)
        .await?;
    let b = user
        .call(Request::put(format!("{second}&partNumber=1")), "later", 200)
        .await?;
    let va = a.headers["etag"].to_str()?;
    let vb = b.headers["etag"].to_str()?;
    let newest = user.finish(&second, vb, 200).await?;
    let old = user.finish(&first, va, 200).await?;
    assert_ne!(old.version(), newest.version());
    assert_eq!(user.get(KEY, 200).await?.version(), newest.version());
    let src = format!("{KEY}?versionId={}", old.version());
    assert_eq!(
        user.get(&format!("{src}&partNumber=1"), 206).await?.body,
        "early"
    );
    let third = user.upload(KEY).await?;
    let marker = user.call(Request::delete(KEY), "", 204).await?;
    let part = format!("{third}&partNumber=1");
    for (source, status) in [
        (KEY.to_owned(), 404),
        (format!("{KEY}?versionId={}", marker.version()), 400),
    ] {
        user.call(
            Request::put(&part).header("x-amz-copy-source", source),
            "",
            status,
        )
        .await?;
    }
    let copied = user
        .call(
            Request::put(&part)
                .header("x-amz-copy-source", &src)
                .header("x-amz-copy-source-range", "bytes=1-3"),
            "",
            200,
        )
        .await?;
    assert_eq!(
        copied.headers["x-amz-copy-source-version-id"],
        old.version()
    );
    let late = user
        .finish(&third, field(&copied.body, "ETag"), 200)
        .await?;
    assert_eq!(user.get(KEY, 404).await?.version(), marker.version());
    assert_eq!(
        user.get(&format!("{KEY}?versionId={}", late.version()), 200)
            .await?
            .body,
        "arl"
    );
    root.call(Request::delete(&src), "", 204).await?;
    let replay = user.finish(&first, va, 200).await?;
    assert_eq!(replay.version(), old.version());
    user.get(&src, 404).await?;

    let during = user.upload(KEY).await?;
    let part = user
        .call(
            Request::put(format!("{during}&partNumber=1")),
            "paused",
            200,
        )
        .await?;
    root.state("Suspended", 200).await?;
    assert_eq!(
        user.finish(&during, part.headers["etag"].to_str()?, 200)
            .await?
            .version(),
        "null"
    );
    let only = root.upload("/other/item").await?;
    root.call(Request::delete("/other"), "", 409).await?;
    let part = root
        .call(Request::put(format!("{only}&partNumber=1")), "one", 200)
        .await?;
    let etag = part.headers["etag"].to_str()?;
    root.finish(&only, etag, 200).await?;
    root.call(Request::delete("/other/item"), "", 204).await?;
    root.call(Request::delete("/other"), "", 204).await?;
    root.call(Request::put("/other"), "", 200).await?;
    root.finish(&only, etag, 404).await?;
    Ok(())
}

use super::*;

const TAGS: &str = "/photos/public/report?tagging";
const TAG_COUNT: &str = "x-amz-tagging-count";
const TAG_HEADER: &str = "x-amz-tagging";
const TAG_DIRECTIVE: &str = "x-amz-tagging-directive";
const COPY: &str = "x-amz-copy-source";

fn xml(tags: &[(&str, &str)]) -> String {
    let mut body = String::from("<Tagging><TagSet>");
    for (key, value) in tags {
        body.push_str(&format!(
            "<Tag><Key>{key}</Key><Value>{value}</Value></Tag>"
        ));
    }
    body + "</TagSet></Tagging>"
}

#[tokio::test]
async fn sqlite_tagging() -> Result<()> {
    tagging(None).await
}

postgres_test!(postgres_tagging, tagging);

async fn tagging(url: Option<url::Url>) -> Result<()> {
    let (_temp, app) = signed_app(url).await?;
    let admin = Client(&app, "admin", "admin-secret");
    let user = Client(&app, "example", SECRET);
    let bucket = "/photos?tagging";
    assert_eq!(
        field(&user.get(bucket, 404).await?.body, "Code"),
        "NoSuchTagSet"
    );
    admin.get("/missing?tagging", 404).await?;
    user.get("/other?tagging", 403).await?;
    let labels = xml(&[("env", "prod"), ("语言", "中文")]);
    user.call(Request::put(bucket), &labels, 200).await?;
    let tags = admin.get(bucket, 200).await?.body;
    assert!(tags.contains("<Value>中文</Value>") && tags.contains("<Key>env</Key>"));
    admin.call(Request::delete(bucket), "", 204).await?;
    user.get(bucket, 404).await?;
    admin
        .call(Request::put("/other?tagging"), &labels, 200)
        .await?;
    admin.call(Request::delete("/other"), "", 204).await?;
    admin.call(Request::put("/other"), "", 200).await?;
    admin.get("/other?tagging", 404).await?;

    user.get(TAGS, 404).await?;
    let first = user
        .call(
            Request::put(KEY).header(TAG_HEADER, "a=hello+world&b=%E7%8C%AB%2B"),
            "one",
            200,
        )
        .await?;
    assert!(!first.headers.contains_key(VERSION));
    let original = user.get(TAGS, 200).await?;
    assert!(!original.headers.contains_key(VERSION));
    assert!(original.body.contains("hello world") && original.body.contains("猫+"));
    for request in [Request::get(KEY), Request::head(KEY)] {
        let object = user.call(request, "", 200).await?;
        assert_eq!(object.headers[TAG_COUNT], "2");
    }
    let public = app
        .clone()
        .oneshot(Request::get(KEY).body(Body::empty())?)
        .await?;
    assert_eq!(public.status(), 200);
    assert!(!public.headers().contains_key(TAG_COUNT));
    send(
        &app,
        Request::get(TAGS).body(Body::empty())?,
        StatusCode::FORBIDDEN,
    )
    .await?;

    admin.state("Enabled", 200).await?;
    let second = user.call(Request::put(KEY), "two", 200).await?;
    let current = format!("{TAGS}&versionId={}", second.version());
    assert!(!user.get(TAGS, 200).await?.body.contains("<Tag>"));
    let updated = user.call(Request::put(&current), &labels, 200).await?;
    assert_eq!(updated.version(), second.version());
    let after = user.get(KEY, 200).await?;
    assert_eq!(after.headers["etag"], second.headers["etag"]);
    assert_eq!(after.version(), second.version());
    assert_eq!(after.body, "two");
    assert_eq!(user.get(TAGS, 200).await?.version(), second.version());
    let legacy = format!("{TAGS}&versionId=null");
    assert_eq!(user.get(&legacy, 200).await?.body, original.body);
    let cleared = user.call(Request::delete(legacy), "", 204).await?;
    assert_eq!(cleared.version(), "null");
    assert_eq!(user.get(TAGS, 200).await?.body, tags);
    assert_eq!(
        user.get("/photos?versions", 200)
            .await?
            .body
            .matches("<Version>")
            .count(),
        2
    );

    let marker = user.call(Request::delete(KEY), "", 204).await?;
    let explicit = format!("{TAGS}&versionId={}", marker.version());
    for (path, status) in [(TAGS, 404), (&explicit, 405)] {
        let denied = user.get(path, status).await?;
        assert_eq!(denied.headers[MARKER], "true");
        user.call(Request::put(path), &labels, status).await?;
        user.call(Request::delete(path), "", status).await?;
    }
    assert_eq!(user.get(&current, 200).await?.body, tags);
    admin
        .call(
            Request::delete(format!("{KEY}?versionId={}", second.version())),
            "",
            204,
        )
        .await?;
    assert_eq!(
        field(&user.get(&current, 404).await?.body, "Code"),
        "NoSuchVersion"
    );
    Ok(())
}

#[tokio::test]
async fn sqlite_tagged_upload_and_copy() -> Result<()> {
    tagged_upload_and_copy(None).await
}

postgres_test!(postgres_tagged_upload_and_copy, tagged_upload_and_copy);

async fn tagged_upload_and_copy(url: Option<url::Url>) -> Result<()> {
    let (_temp, app) = signed_app(url).await?;
    let admin = Client(&app, "admin", "admin-secret");
    let user = Client(&app, "example", SECRET);
    admin.state("Enabled", 200).await?;
    let upload = user
        .call(
            Request::post(format!("{KEY}?uploads"))
                .header(TAG_HEADER, "stage=one")
                .header("x-amz-meta-name", "original"),
            "",
            200,
        )
        .await?;
    let url = format!("{KEY}?uploadId={}", field(&upload.body, "UploadId"));
    let part = user
        .call(Request::put(format!("{url}&partNumber=1")), "content", 200)
        .await?;
    user.get(TAGS, 404).await?;
    let etag = part.headers["etag"].to_str()?;
    let completed = user.finish(&url, etag, 200).await?;
    assert_eq!(field(&user.get(TAGS, 200).await?.body, "Value"), "one");
    user.call(Request::put(TAGS), &xml(&[("stage", "two")]), 200)
        .await?;
    assert_eq!(
        user.finish(&url, etag, 200).await?.version(),
        completed.version()
    );

    user.call(Request::put(KEY), "another", 200).await?;
    let origin = format!("{KEY}?versionId={}", completed.version());
    let copy = Request::put(KEY)
        .header(COPY, &origin)
        .header("x-amz-metadata-directive", "REPLACE")
        .header("x-amz-meta-name", "changed");
    user.call(copy, "", 200).await?;
    assert_eq!(field(&user.get(TAGS, 200).await?.body, "Value"), "two");
    assert_eq!(
        user.get(KEY, 200).await?.headers["x-amz-meta-name"],
        "changed"
    );

    admin.state("Suspended", 200).await?;
    let replace = Request::put(KEY)
        .header(COPY, &origin)
        .header(TAG_DIRECTIVE, "REPLACE")
        .header(TAG_HEADER, "stage=three");
    assert_eq!(user.call(replace, "", 200).await?.version(), "null");
    assert_eq!(field(&user.get(TAGS, 200).await?.body, "Value"), "three");
    assert_eq!(
        user.get(KEY, 200).await?.headers["x-amz-meta-name"],
        "original"
    );
    let clear = Request::put(KEY)
        .header(COPY, KEY)
        .header(TAG_DIRECTIVE, "REPLACE");
    user.call(clear, "", 200).await?;
    assert!(!user.get(KEY, 200).await?.headers.contains_key(TAG_COUNT));
    assert!(!user.get(TAGS, 200).await?.body.contains("<Tag>"));
    let old = user.get(&format!("{origin}&tagging"), 200).await?;
    assert_eq!(field(&old.body, "Value"), "two");
    Ok(())
}

#[tokio::test]
async fn invalid_tags_leave_object_and_tags_untouched() -> Result<()> {
    let (_temp, app) = app().await?;
    let user = Client(&app, "example", SECRET);
    user.call(
        Request::put(KEY).header(TAG_HEADER, "keep=yes"),
        "original",
        200,
    )
    .await?;
    for value in [
        "missing",
        "=blank",
        "bad=%FF",
        "bad=%GG",
        "x=1&%78=2",
        "AWS%3Aid=no",
        "x=y&&z=s",
    ] {
        let error = user
            .call(
                Request::put(KEY).header(TAG_HEADER, value),
                "overwritten",
                400,
            )
            .await?;
        assert_eq!(field(&error.body, "Code"), "InvalidTag");
    }
    for builder in [
        Request::post(format!("{KEY}?uploads")).header(TAG_HEADER, "bad=%23"),
        Request::put(KEY).header(TAG_DIRECTIVE, "COPY"),
        Request::put(KEY)
            .header(COPY, KEY)
            .header(TAG_DIRECTIVE, "MERGE"),
        Request::put(KEY)
            .header(COPY, KEY)
            .header(TAG_HEADER, "k=v"),
        Request::delete(KEY).header(TAG_HEADER, "k=v"),
        Request::delete(format!("{TAGS}=true")),
        Request::delete(format!("{TAGS}&tagging")),
        Request::delete(format!("{TAGS}&versionId=null&versionId=null")),
    ] {
        user.call(builder, "", 400).await?;
    }
    let good = xml(&[("a", "1")]);
    user.call(
        Request::put(TAGS).header("content-md5", "1B2M2Y8AsgTpgAmY7PhCfg=="),
        &good,
        400,
    )
    .await?;
    for invalid in [
        xml(&[("a", "one"), ("a", "two")]),
        xml(&[("", "empty")]),
        xml(&[("accent", "x#")]),
        xml(&[(&"𠀀".repeat(65), "")]),
        xml(&[("a", &"一".repeat(257))]),
        "<Tagging><TagSet><Tag><Key>no value</Key></Tag></TagSet></Tagging>".into(),
        "<Tagging><TagSet><Tags><Key>typo</Key></Tags></TagSet></Tagging>".into(),
        "<Tagging><TagSet>not a tag</TagSet></Tagging>".into(),
        "<Tagging><TagSet/></Tagging>trailing data".into(),
        xml(&[("color", "<![CDATA[red]]>")]),
    ] {
        user.call(Request::put(TAGS), &invalid, 400).await?;
    }
    assert_eq!(user.get(KEY, 200).await?.body, "original");
    assert_eq!(field(&user.get(TAGS, 200).await?.body, "Value"), "yes");
    // XML formatting is insignificant, but spaces in a value must round-trip.
    let formatted = "<Tagging>\n  <TagSet>\n    <Tag><Key>k</Key><Value>  a&#43;b  </Value></Tag>\n  </TagSet>\n</Tagging>";
    user.call(Request::put(TAGS), formatted, 200).await?;
    assert_eq!(field(&user.get(TAGS, 200).await?.body, "Value"), "  a+b  ");
    for (path, limit) in [(TAGS, 10), ("/photos?tagging", 50)] {
        let names: Vec<_> = (0..=limit).map(|n| n.to_string()).collect();
        let tags: Vec<_> = names.iter().map(|name| (name.as_str(), "")).collect();
        user.call(Request::put(path), &xml(&tags[..limit]), 200)
            .await?;
        user.call(Request::put(path), &xml(&tags), 400).await?;
        assert_eq!(
            user.get(path, 200).await?.body.matches("<Tag>").count(),
            limit
        );
    }
    user.call(Request::put(TAGS), &xml(&[]), 200).await?;
    assert!(!user.get(KEY, 200).await?.headers.contains_key(TAG_COUNT));
    Ok(())
}

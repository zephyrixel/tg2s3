use super::*;

const ACL: &str = "/photos?acl";
const OWNERSHIP: &str = "/photos?ownershipControls";
const BLOCK: &str = "/photos?publicAccessBlock";
const RESTRICT: &str = "<PublicAccessBlockConfiguration>\
    <BlockPublicAcls>true</BlockPublicAcls>\
    <IgnorePublicAcls>false</IgnorePublicAcls>\
    <BlockPublicPolicy>true</BlockPublicPolicy>\
    <RestrictPublicBuckets>true</RestrictPublicBuckets>\
    </PublicAccessBlockConfiguration>";

#[tokio::test]
async fn sqlite_access_controls() -> Result<()> {
    access_controls(None).await
}

postgres_test!(postgres_access_controls, access_controls);

async fn access_controls(url: Option<url::Url>) -> Result<()> {
    let (temp, app) = signed_app(url.clone()).await?;
    let admin = Client(&app, "admin", "admin-secret");
    let user = Client(&app, "example", SECRET);

    let acl = user.get(ACL, 200).await?.body;
    let owner = field(&acl, "ID");
    assert_eq!(owner, field(&admin.get("/", 200).await?.body, "ID"));
    assert_eq!(acl.matches("<Grant>").count(), 1);
    assert_eq!(field(&acl, "Permission"), "FULL_CONTROL");
    assert_eq!(field(field(&acl, "Grant"), "ID"), owner);
    assert!(acl.contains("xsi:type=\"CanonicalUser\""));
    user.call(Request::put(ACL), &acl, 200).await?;
    user.call(Request::put(ACL).header("x-amz-acl", "private"), "", 200)
        .await?;
    user.call(Request::put(ACL), &acl.replace(owner, "foreign"), 400)
        .await?;
    user.call(Request::put(ACL).header("x-amz-acl", "private"), &acl, 400)
        .await?;
    user.get("/other?acl", 403).await?;
    admin.get("/missing?acl", 404).await?;
    for feature in ["policy", "policyStatus", "lifecycle", "encryption"] {
        let probe = user.get(&format!("/photos?{feature}"), 501).await?;
        assert_eq!(field(&probe.body, "Code"), "NotImplemented");
    }

    let rules = user.get(OWNERSHIP, 200).await?.body;
    assert_eq!(field(&rules, "ObjectOwnership"), "BucketOwnerEnforced");
    user.call(Request::put(OWNERSHIP), &rules, 403).await?;
    admin.call(Request::put(OWNERSHIP), &rules, 200).await?;
    admin
        .call(
            Request::put(OWNERSHIP),
            &rules.replace("BucketOwnerEnforced", "ObjectWriter"),
            501,
        )
        .await?;
    admin.call(Request::delete(OWNERSHIP), "", 501).await?;
    admin
        .call(
            Request::put("/new-bucket").header("x-amz-object-ownership", "ObjectWriter"),
            "",
            501,
        )
        .await?;
    admin.get("/new-bucket?acl", 404).await?;
    admin
        .call(
            Request::put("/new-bucket")
                .header("x-amz-object-ownership", "BucketOwnerEnforced")
                .header("x-amz-acl", "private"),
            "",
            200,
        )
        .await?;

    assert_eq!(
        field(&user.get(BLOCK, 404).await?.body, "Code"),
        "NoSuchPublicAccessBlockConfiguration"
    );
    assert_eq!(
        field(
            &admin.get("/missing?publicAccessBlock", 404).await?.body,
            "Code"
        ),
        "NoSuchBucket"
    );
    user.get("/other?publicAccessBlock", 403).await?;
    user.call(Request::put(BLOCK), RESTRICT, 403).await?;
    admin
        .call(Request::put(BLOCK), &RESTRICT.replace("true", "false"), 200)
        .await?;
    assert_eq!(
        field(&user.get(BLOCK, 200).await?.body, "RestrictPublicBuckets"),
        "false"
    );
    user.call(Request::delete("/photos"), "", 403).await?;
    admin.call(Request::delete("/photos"), "", 204).await?;
    admin.call(Request::put("/photos"), "", 200).await?;
    user.get(BLOCK, 404).await?;

    admin.state("Enabled", 200).await?;
    let object = user
        .call(
            Request::put(KEY).header("x-amz-acl", "private"),
            "original",
            200,
        )
        .await?;
    let object_acl = format!("{KEY}?acl&versionId={}", object.version());
    user.call(
        Request::put(&object_acl).header("x-amz-acl", "bucket-owner-full-control"),
        "",
        200,
    )
    .await?;
    for builder in [
        Request::put(KEY).header("x-amz-acl", "public-read"),
        Request::put(KEY).header("x-amz-grant-read", "id=other"),
        Request::put(&object_acl).header("x-amz-acl", "authenticated-read"),
        Request::post(format!("{KEY}?uploads")).header("x-amz-acl", "public-read-write"),
        Request::put(KEY)
            .header("x-amz-copy-source", KEY)
            .header("x-amz-acl", "public-read"),
    ] {
        let response = user.call(builder, "", 400).await?;
        assert_eq!(
            field(&response.body, "Code"),
            "AccessControlListNotSupported"
        );
    }
    for builder in [
        Request::put(format!("{KEY}?acl=ignored")),
        Request::put(format!("{KEY}?ownershipControls")),
        Request::delete(format!("{KEY}?publicAccessBlock")),
        Request::delete(format!("{KEY}?acl")),
        Request::put(format!("{KEY}?acl&acl")),
    ] {
        user.call(builder, "", 400).await?;
    }
    assert_eq!(user.get(KEY, 200).await?.version(), object.version());
    let marker = user.call(Request::delete(KEY), "", 204).await?;
    user.get(&format!("{KEY}?acl"), 404).await?;
    user.get(&format!("{KEY}?acl&versionId={}", marker.version()), 405)
        .await?;
    assert_eq!(user.get(&object_acl, 200).await?.body, acl);
    user.call(
        Request::put(KEY).header("x-amz-acl", "bucket-owner-full-control"),
        "live",
        200,
    )
    .await?;
    let public = || Request::get(KEY).body(Body::empty());
    send(&app, public()?, StatusCode::OK).await?;
    admin.call(Request::put(BLOCK), RESTRICT, 200).await?;
    user.call(Request::delete(BLOCK), "", 403).await?;
    for bad in [
        RESTRICT.replace("RestrictPublicBuckets", "RestrictPublicBucket"),
        "<PublicAccessBlockConfiguration/>".into(),
        RESTRICT.replace(
            "</PublicAccessBlockConfiguration>",
            "<RestrictPublicBuckets>false</RestrictPublicBuckets></PublicAccessBlockConfiguration>",
        ),
    ] {
        admin.call(Request::put(BLOCK), &bad, 400).await?;
    }
    let read = user.get(BLOCK, 200).await?.body;
    assert_eq!(field(&read, "RestrictPublicBuckets"), "true");
    assert_eq!(field(&read, "BlockPublicAcls"), "true");
    assert_eq!(field(&read, "BlockPublicPolicy"), "true");
    assert_eq!(field(&read, "IgnorePublicAcls"), "false");
    send(&app, public()?, StatusCode::FORBIDDEN).await?;
    assert_eq!(user.get(KEY, 200).await?.body, "live");
    assert_eq!(user.get(&object_acl, 200).await?.body, acl);
    for _ in 0..2 {
        admin.call(Request::delete(BLOCK), "", 204).await?;
    }
    send(&app, public()?, StatusCode::OK).await?;
    admin.call(Request::put(BLOCK), RESTRICT, 200).await?;
    drop(app);

    // Reopen the same catalog in development mode. Unauthenticated copy
    // must authorize the source as well as the destination.
    let (address, _) = mock_server().await?;
    let mut config = Config::parse(
        &format!(
            r#"
        s3.allow_anonymous=true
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
    let anonymous = crate::s3::router(crate::bootstrap::prepare(config).await?);
    let listing = send(
        &anonymous,
        Request::get("/").body(Body::empty())?,
        StatusCode::OK,
    )
    .await?;
    let listing = std::str::from_utf8(&listing)?;
    assert!(listing.contains("<Name>other</Name>") && !listing.contains("<Name>photos</Name>"));
    for builder in [
        Request::get(KEY),
        Request::put(KEY),
        Request::head("/photos"),
        Request::get(BLOCK),
        Request::delete(BLOCK),
        Request::put("/other/copy").header("x-amz-copy-source", KEY),
        Request::put("/other/copy?uploadId=abc&partNumber=1").header("x-amz-copy-source", KEY),
    ] {
        send(
            &anonymous,
            builder.body(Body::empty())?,
            StatusCode::FORBIDDEN,
        )
        .await?;
    }
    Ok(())
}

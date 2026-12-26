use super::*;

#[tokio::test]
async fn sqlite_bucket_pages_and_owners() -> Result<()> {
    bucket_pages_and_owners(None).await
}

postgres_test!(postgres_bucket_pages_and_owners, bucket_pages_and_owners);

async fn bucket_pages_and_owners(url: Option<url::Url>) -> Result<()> {
    let (_temp, app) = signed_app(url).await?;
    let admin = Client(&app, "admin", "admin-secret");
    let user = Client(&app, "example", SECRET);
    for bucket in ["photob", "photos-archive", "pictures"] {
        admin
            .call(Request::put(format!("/{bucket}")), "", 200)
            .await?;
    }
    let page = "/?prefix=photo&bucket-region=us-east-1&max-buckets=1";
    let first = admin.get(page, 200).await?.body;
    let id = field(&first, "ID");
    assert_eq!(id.len(), 64);
    assert!(id.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_eq!(field(&first, "Prefix"), "photo");
    assert_eq!(field(&first, "BucketRegion"), REGION);
    assert_eq!(field(&first, "Name"), "photob");
    assert_eq!(first.matches("<Bucket>").count(), 1);
    let next = format!(
        "{page}&continuation-token={}",
        field(&first, "ContinuationToken")
    );

    // Removing the previous entry and inserting earlier names cannot shift a cursor.
    admin.call(Request::delete("/photob"), "", 204).await?;
    admin.call(Request::put("/photo-new"), "", 200).await?;
    let scoped = user.get(&next, 200).await?.body;
    assert_eq!(field(&scoped, "Name"), "photos");
    assert_eq!(field(&scoped, "ID"), id);
    assert!(!scoped.contains("ContinuationToken"));
    let second = admin.get(&next, 200).await?.body;
    assert_eq!(field(&second, "Name"), "photos");
    let end = format!(
        "{page}&continuation-token={}",
        field(&second, "ContinuationToken")
    );
    let last = admin.get(&end, 200).await?.body;
    assert_eq!(field(&last, "Name"), "photos-archive");
    assert!(!last.contains("ContinuationToken"));
    for path in [&end, "/?prefix=other", "/?bucket-region=eu-west-2"] {
        assert!(!user.get(path, 200).await?.body.contains("<Bucket>"));
    }
    assert!(
        !admin
            .get("/?bucket-region=eu-west-2", 200)
            .await?
            .body
            .contains("<Bucket>")
    );
    for query in [
        "max-buckets=-1",
        "max-buckets=0",
        "max-buckets=10001",
        "prefix=%00",
        "prefix=%01",
        "prefix=%EF%BF%BF",
        "continuation-token=bad!",
        "continuation-token=AA",
    ] {
        admin.get(&format!("/?{query}"), 400).await?;
    }

    admin.state("Enabled", 200).await?;
    user.call(Request::put(KEY), "file", 200).await?;
    for path in ["/photos", "/photos?list-type=2&fetch-owner=true"] {
        assert_eq!(field(&user.get(path, 200).await?.body, "ID"), id);
    }
    for path in [
        "/photos?list-type=2",
        "/photos?list-type=2&fetch-owner=false",
    ] {
        assert!(!user.get(path, 200).await?.body.contains("<Owner>"));
    }
    user.call(Request::delete(KEY), "", 204).await?;
    let versions = user.get("/photos?versions", 200).await?.body;
    for entry in ["Version", "DeleteMarker"] {
        assert_eq!(field(field(&versions, entry), "ID"), id);
    }
    Ok(())
}

use super::{Engine, Reply, RequestError, S3Request, S3Response, access, timestamp};
use anyhow::ensure;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use s3s::dto::*;

pub(super) fn owner(engine: &Engine) -> Owner {
    Owner {
        id: Some(engine.owner_id().to_owned()),
        display_name: None,
    }
}

pub(super) async fn list(
    engine: &Engine,
    req: S3Request<ListBucketsInput>,
) -> Reply<ListBucketsOutput> {
    let scope = access::scope(&engine.config, &req);
    let i = req.input;
    let limit = i.max_buckets.unwrap_or(10_000);
    ensure!((1..=10_000).contains(&limit), RequestError::InvalidArgument);
    let limit = limit as usize;
    let prefix = i.prefix.as_deref().unwrap_or("");
    // ListBuckets echoes the raw prefix in XML and has no URL encoding mode.
    ensure!(
        prefix
            .chars()
            .all(|c| matches!(c, '\t' | '\n' | '\r' | ' '..='\u{fffd}' | '\u{10000}'..)),
        RequestError::InvalidArgument
    );
    let after = match i.continuation_token {
        Some(token) => URL_SAFE_NO_PAD
            .decode(token)
            .ok()
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .filter(|name| s3s::path::check_bucket_name(name))
            .ok_or(RequestError::InvalidArgument)?,
        None => String::new(),
    };
    let mut buckets = if i
        .bucket_region
        .as_deref()
        .is_none_or(|r| r == engine.region())
    {
        engine
            .list_buckets(scope, prefix, &after, limit + 1)
            .await?
    } else {
        Vec::new()
    };
    let continuation_token =
        (buckets.len() > limit).then(|| URL_SAFE_NO_PAD.encode(&buckets[limit - 1].name));
    buckets.truncate(limit);
    Ok(S3Response::new(ListBucketsOutput {
        owner: Some(owner(engine)),
        prefix: i.prefix,
        continuation_token,
        buckets: Some(
            buckets
                .into_iter()
                .map(|bucket| Bucket {
                    name: Some(bucket.name),
                    bucket_region: Some(engine.region().to_owned()),
                    creation_date: Some(timestamp(bucket.created_at)),
                    ..Default::default()
                })
                .collect(),
        ),
    }))
}

pub(super) async fn create(
    engine: &Engine,
    req: S3Request<CreateBucketInput>,
) -> Reply<CreateBucketOutput> {
    let bucket = req.input.bucket;
    engine.create_bucket(&bucket).await?;
    Ok(S3Response::new(CreateBucketOutput {
        location: Some(format!("/{bucket}")),
        ..Default::default()
    }))
}
pub(super) async fn head(
    engine: &Engine,
    req: S3Request<HeadBucketInput>,
) -> Reply<HeadBucketOutput> {
    engine.require_bucket(&req.input.bucket).await?;
    Ok(S3Response::new(HeadBucketOutput {
        bucket_region: Some(engine.region().into()),
        ..Default::default()
    }))
}
pub(super) async fn delete(
    engine: &Engine,
    req: S3Request<DeleteBucketInput>,
) -> Reply<DeleteBucketOutput> {
    engine
        .delete_bucket(&req.input.bucket, access::is_admin(&engine.config, &req))
        .await?;
    Ok(S3Response::new(DeleteBucketOutput {}))
}
pub(super) async fn location(
    engine: &Engine,
    req: S3Request<GetBucketLocationInput>,
) -> Reply<GetBucketLocationOutput> {
    engine.require_bucket(&req.input.bucket).await?;
    Ok(S3Response::new(GetBucketLocationOutput {
        location_constraint: Some(BucketLocationConstraint::from(
            engine.bucket_location().to_owned(),
        )),
    }))
}

pub(super) async fn get_versioning(
    engine: &Engine,
    req: S3Request<GetBucketVersioningInput>,
) -> Reply<GetBucketVersioningOutput> {
    let state = engine.versioning(&req.input.bucket).await?;
    Ok(S3Response::new(GetBucketVersioningOutput {
        status: state.status().map(BucketVersioningStatus::from_static),
        mfa_delete: None,
    }))
}

pub(super) async fn put_versioning(
    engine: &Engine,
    req: S3Request<PutBucketVersioningInput>,
) -> Reply<PutBucketVersioningOutput> {
    anyhow::ensure!(
        access::is_admin(&engine.config, &req),
        RequestError::AccessDenied
    );
    let config = req.input.versioning_configuration;
    anyhow::ensure!(
        config.mfa_delete.is_none() && req.input.mfa.is_none(),
        RequestError::NotImplemented
    );
    let state = crate::model::Versioning::from_status(config.status.as_ref().map(|s| s.as_str()))?;
    engine.set_versioning(&req.input.bucket, state).await?;
    Ok(S3Response::new(PutBucketVersioningOutput {}))
}

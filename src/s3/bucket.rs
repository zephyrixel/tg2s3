use super::{Engine, Reply, S3Request, S3Response, access, timestamp};
use s3s::dto::*;

pub(super) async fn list(
    engine: &Engine,
    req: S3Request<ListBucketsInput>,
) -> Reply<ListBucketsOutput> {
    let buckets = engine
        .list_buckets(access::scope(&engine.config, &req))
        .await?;
    Ok(S3Response::new(ListBucketsOutput {
        buckets: Some(
            buckets
                .into_iter()
                .map(|bucket| Bucket {
                    name: Some(bucket.name),
                    creation_date: Some(timestamp(bucket.created_at)),
                    ..Default::default()
                })
                .collect(),
        ),
        ..Default::default()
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
    use crate::request_error::RequestError;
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

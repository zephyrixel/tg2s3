use super::{Engine, Reply, RequestError, S3Request, S3Response, access};
use crate::model::PublicAccessBlock;
use anyhow::ensure;
use s3s::dto::*;

pub(super) async fn get(
    engine: &Engine,
    req: S3Request<GetPublicAccessBlockInput>,
) -> Reply<GetPublicAccessBlockOutput> {
    let block = engine.public_access_block(&req.input.bucket).await?;
    Ok(S3Response::new(GetPublicAccessBlockOutput {
        public_access_block_configuration: Some(PublicAccessBlockConfiguration {
            block_public_acls: Some(block.block_public_acls),
            ignore_public_acls: Some(block.ignore_public_acls),
            block_public_policy: Some(block.block_public_policy),
            restrict_public_buckets: Some(block.restrict_public_buckets),
        }),
    }))
}

pub(super) async fn put(
    engine: &Engine,
    req: S3Request<PutPublicAccessBlockInput>,
) -> Reply<PutPublicAccessBlockOutput> {
    ensure!(
        access::is_admin(&engine.config, &req),
        RequestError::AccessDenied
    );
    let config = req.input.public_access_block_configuration;
    ensure!(
        config != PublicAccessBlockConfiguration::default(),
        RequestError::MalformedXML
    );
    let block = PublicAccessBlock {
        block_public_acls: config.block_public_acls.unwrap_or_default(),
        ignore_public_acls: config.ignore_public_acls.unwrap_or_default(),
        block_public_policy: config.block_public_policy.unwrap_or_default(),
        restrict_public_buckets: config.restrict_public_buckets.unwrap_or_default(),
    };
    engine
        .set_public_access_block(&req.input.bucket, Some(block))
        .await?;
    Ok(S3Response::new(PutPublicAccessBlockOutput {}))
}

pub(super) async fn delete(
    engine: &Engine,
    req: S3Request<DeletePublicAccessBlockInput>,
) -> Reply<DeletePublicAccessBlockOutput> {
    ensure!(
        access::is_admin(&engine.config, &req),
        RequestError::AccessDenied
    );
    engine
        .set_public_access_block(&req.input.bucket, None)
        .await?;
    Ok(S3Response::new(DeletePublicAccessBlockOutput {}))
}

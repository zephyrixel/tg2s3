//! A catalog has one canonical owner. Accepted ACL writes are assertions of
//! that invariant and never create grants or change public-read permissions.
use super::{Engine, Reply, RequestError, S3Request, S3Response, access, bucket};
use crate::model::ObjectKey;
use anyhow::{Result, ensure};
use s3s::dto::*;

pub(super) fn check_canned(value: &str) -> Result<()> {
    // Older rclone releases always send private, even with ACLs disabled.
    ensure!(
        matches!(value, "private" | "bucket-owner-full-control"),
        RequestError::AccessControlListNotSupported
    );
    Ok(())
}

pub(super) fn check_ownership(value: &str) -> Result<()> {
    ensure!(
        value == ObjectOwnership::BUCKET_OWNER_ENFORCED,
        RequestError::NotImplemented
    );
    Ok(())
}

fn policy(engine: &Engine) -> AccessControlPolicy {
    let owner = bucket::owner(engine);
    let grant = Grant {
        grantee: Some(Grantee {
            id: owner.id.clone(),
            type_: Type::from_static(Type::CANONICAL_USER),
            display_name: None,
            email_address: None,
            uri: None,
        }),
        permission: Some(Permission::from_static(Permission::FULL_CONTROL)),
    };
    AccessControlPolicy {
        owner: Some(owner),
        grants: Some(vec![grant]),
    }
}

fn check_policy(
    engine: &Engine,
    canned: bool,
    explicit: Option<AccessControlPolicy>,
) -> Result<()> {
    // Canned values have already been checked alongside the inline upload ACLs.
    ensure!(canned != explicit.is_some(), RequestError::InvalidRequest);
    if let Some(acl) = explicit {
        ensure!(
            acl == policy(engine),
            RequestError::AccessControlListNotSupported
        );
    }
    Ok(())
}

pub(super) async fn get_bucket(
    engine: &Engine,
    req: S3Request<GetBucketAclInput>,
) -> Reply<GetBucketAclOutput> {
    engine.require_bucket(&req.input.bucket).await?;
    let AccessControlPolicy { grants, owner } = policy(engine);
    Ok(S3Response::new(GetBucketAclOutput { grants, owner }))
}

pub(super) async fn put_bucket(
    engine: &Engine,
    req: S3Request<PutBucketAclInput>,
) -> Reply<PutBucketAclOutput> {
    let i = req.input;
    check_policy(engine, i.acl.is_some(), i.access_control_policy)?;
    engine.require_bucket(&i.bucket).await?;
    Ok(S3Response::new(PutBucketAclOutput {}))
}

pub(super) async fn get_object(
    engine: &Engine,
    req: S3Request<GetObjectAclInput>,
) -> Reply<GetObjectAclOutput> {
    let i = req.input;
    engine
        .head_object(
            ObjectKey::new(&i.bucket, &i.key, i.version_id.as_deref())?,
            None,
        )
        .await?;
    let AccessControlPolicy { grants, owner } = policy(engine);
    Ok(S3Response::new(GetObjectAclOutput {
        grants,
        owner,
        request_charged: None,
    }))
}

pub(super) async fn put_object(
    engine: &Engine,
    req: S3Request<PutObjectAclInput>,
) -> Reply<PutObjectAclOutput> {
    let i = req.input;
    check_policy(engine, i.acl.is_some(), i.access_control_policy)?;
    engine
        .head_object(
            ObjectKey::new(&i.bucket, &i.key, i.version_id.as_deref())?,
            None,
        )
        .await?;
    Ok(S3Response::new(PutObjectAclOutput {
        request_charged: None,
    }))
}

pub(super) async fn get_ownership(
    engine: &Engine,
    req: S3Request<GetBucketOwnershipControlsInput>,
) -> Reply<GetBucketOwnershipControlsOutput> {
    engine.require_bucket(&req.input.bucket).await?;
    Ok(S3Response::new(GetBucketOwnershipControlsOutput {
        ownership_controls: Some(OwnershipControls {
            rules: vec![OwnershipControlsRule {
                object_ownership: ObjectOwnership::from_static(
                    ObjectOwnership::BUCKET_OWNER_ENFORCED,
                ),
            }],
        }),
    }))
}

pub(super) async fn put_ownership(
    engine: &Engine,
    req: S3Request<PutBucketOwnershipControlsInput>,
) -> Reply<PutBucketOwnershipControlsOutput> {
    ensure!(
        access::is_admin(&engine.config, &req),
        RequestError::AccessDenied
    );
    let [rule] = req.input.ownership_controls.rules.as_slice() else {
        return Err(RequestError::MalformedXML.into());
    };
    check_ownership(rule.object_ownership.as_str())?;
    engine.require_bucket(&req.input.bucket).await?;
    Ok(S3Response::new(PutBucketOwnershipControlsOutput {}))
}

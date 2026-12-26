//! Bind the SigV4 policy to the URL bucket and to every effective form field.
use super::{Engine, Fields, RequestError, access};
use anyhow::{Result, ensure};
use s3s::auth::S3Auth;
use s3s::post_policy::{PostPolicy, PostPolicyCondition};
use s3s_sigv4::{AmzDate, CredentialV4, calculate_signature};
use std::collections::HashSet;
use std::ops::RangeInclusive;
use subtle::ConstantTimeEq;
use time::OffsetDateTime;

const DENIED: RequestError = RequestError::AccessDenied;
const INVALID: RequestError = RequestError::InvalidPolicyDocument;

pub(super) async fn verify(
    engine: &Engine,
    bucket: &str,
    fields: &Fields,
) -> Result<RangeInclusive<u64>> {
    let required = |name: &str| fields.get(name).map(String::as_str).ok_or(DENIED);
    let encoded = required("policy")?;
    let signature = required("x-amz-signature")?;
    ensure!(required("x-amz-algorithm")? == "AWS4-HMAC-SHA256", DENIED);
    let credential = CredentialV4::parse(required("x-amz-credential")?).map_err(|_| DENIED)?;
    let date = AmzDate::parse(required("x-amz-date")?).map_err(|_| DENIED)?;
    let now = OffsetDateTime::now_utc();
    ensure!(
        credential.aws_region == engine.region()
            && credential.aws_service == "s3"
            && credential.date == date.fmt_date().as_str()
            && date
                .to_time()
                .is_some_and(|t| t.as_second() <= now.unix_timestamp() + 900),
        DENIED
    );
    let secret = engine
        .config
        .auth
        .get_secret_key(credential.access_key_id)
        .await
        .map_err(|_| RequestError::InvalidAccessKeyId)?;
    let expected = calculate_signature(encoded, secret.expose(), &date, engine.region(), "s3");
    ensure!(
        bool::from(expected.as_bytes().ct_eq(signature.as_bytes())),
        RequestError::SignatureDoesNotMatch
    );
    access::check_scope(&engine.config, credential.access_key_id, bucket)?;

    let policy = PostPolicy::from_base64(encoded).map_err(|_| INVALID)?;
    ensure!(OffsetDateTime::from(policy.expiration) > now, DENIED);
    conditions(
        &policy.conditions,
        fields,
        engine.config.max_object_size as u64,
    )
}

fn conditions(
    conditions: &[PostPolicyCondition],
    fields: &Fields,
    limit: u64,
) -> Result<RangeInclusive<u64>> {
    let mut covered = HashSet::new();
    let (mut min, mut max) = (0, limit);
    for condition in conditions {
        match condition {
            PostPolicyCondition::Eq { field, value } => {
                ensure!(fields.get(field) == Some(value), DENIED);
                covered.insert(field.as_str());
            }
            PostPolicyCondition::StartsWith { field, prefix } => {
                // An unconstrained redirect would turn a valid upload into an
                // open redirect. Identity and target bucket are exact too.
                ensure!(
                    !matches!(
                        field.as_str(),
                        "bucket"
                            | "x-amz-algorithm"
                            | "x-amz-date"
                            | "x-amz-credential"
                            | "success_action_redirect"
                    ),
                    INVALID
                );
                let value = fields.get(field).ok_or(DENIED)?;
                let matches = if field == "content-type" {
                    value.split(',').all(|v| v.trim().starts_with(prefix))
                } else {
                    value.starts_with(prefix)
                };
                ensure!(matches, DENIED);
                covered.insert(field.as_str());
            }
            PostPolicyCondition::ContentLengthRange { min: lo, max: hi } => {
                min = min.max(*lo);
                max = max.min(*hi);
            }
        }
    }
    for field in fields.keys() {
        ensure!(
            covered.contains(field.as_str())
                || matches!(field.as_str(), "policy" | "x-amz-signature" | "submit")
                || field.starts_with("x-ignore-"),
            DENIED
        );
    }
    ensure!(min <= max, RequestError::EntityTooLarge);
    Ok(min..=max)
}

//! Both the XML subresource and x-amz-tagging use the same S3 tag rules.
use super::{Engine, Reply, RequestError, S3Request, S3Response};
use crate::model::{ObjectKey, Tags};
use anyhow::{Result, ensure};
use regex::Regex;
use s3s::dto::*;
use std::sync::LazyLock;

const OBJECT_LIMIT: usize = 10;
const BUCKET_LIMIT: usize = 50;
static VALID_TEXT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\A[\p{L}\p{N}\p{Z}_.:/=+@-]*\z").unwrap());

fn validate(input: impl IntoIterator<Item = Tag>, limit: usize) -> Result<Tags> {
    let mut tags = Tags::new();
    for tag in input {
        let key = tag.key.ok_or(RequestError::MalformedXML)?;
        let value = tag.value.ok_or(RequestError::MalformedXML)?;
        ensure!(
            tags.len() < limit
                && !key.is_empty()
                && !key.get(..4).is_some_and(|p| p.eq_ignore_ascii_case("aws:"))
                && key.encode_utf16().count() <= 128
                && value.encode_utf16().count() <= 256
                && VALID_TEXT.is_match(&key)
                && VALID_TEXT.is_match(&value),
            RequestError::InvalidTag
        );
        ensure!(tags.insert(key, value).is_none(), RequestError::InvalidTag);
    }
    Ok(tags)
}

pub(super) fn from_xml(bytes: &[u8]) -> Result<Tags> {
    super::control::validate_xml(bytes, "Tagging")?;
    let tags = s3s::xml::Deserializer::new(bytes)
        .named_element("Tagging", |xml| xml.content::<Tagging>())
        .map_err(|_| RequestError::MalformedXML)?;
    validate(tags.tag_set, OBJECT_LIMIT)
}

pub(super) fn from_header(header: Option<&str>) -> Result<Tags> {
    let Some(header) = header.filter(|s| !s.is_empty()) else {
        return Ok(Tags::new());
    };
    ensure!(
        header.split('&').all(|pair| pair.contains('=')),
        RequestError::InvalidTag
    );
    // Invalid escapes leave '%' or U+FFFD in the text, both outside VALID_TEXT.
    let tags = url::form_urlencoded::parse(header.as_bytes()).map(|(key, value)| Tag {
        key: Some(key.into_owned()),
        value: Some(value.into_owned()),
    });
    validate(tags, OBJECT_LIMIT)
}

fn tag_set(tags: Tags) -> TagSet {
    tags.into_iter()
        .map(|(key, value)| Tag {
            key: Some(key),
            value: Some(value),
        })
        .collect()
}

pub(super) async fn get_bucket(
    engine: &Engine,
    req: S3Request<GetBucketTaggingInput>,
) -> Reply<GetBucketTaggingOutput> {
    let tags = engine.bucket_tags(&req.input.bucket).await?;
    ensure!(!tags.is_empty(), RequestError::NoSuchTagSet);
    Ok(S3Response::new(GetBucketTaggingOutput {
        tag_set: tag_set(tags),
    }))
}

pub(super) async fn put_bucket(
    engine: &Engine,
    req: S3Request<PutBucketTaggingInput>,
) -> Reply<PutBucketTaggingOutput> {
    let tags = validate(req.input.tagging.tag_set, BUCKET_LIMIT)?;
    ensure!(!tags.is_empty(), RequestError::InvalidTag);
    engine.set_bucket_tags(&req.input.bucket, &tags).await?;
    Ok(S3Response::new(PutBucketTaggingOutput {}))
}

pub(super) async fn delete_bucket(
    engine: &Engine,
    req: S3Request<DeleteBucketTaggingInput>,
) -> Reply<DeleteBucketTaggingOutput> {
    engine
        .set_bucket_tags(&req.input.bucket, &Tags::new())
        .await?;
    Ok(S3Response::new(DeleteBucketTaggingOutput {}))
}

pub(super) async fn get_object(
    engine: &Engine,
    req: S3Request<GetObjectTaggingInput>,
) -> Reply<GetObjectTaggingOutput> {
    let i = req.input;
    let object = ObjectKey::new(&i.bucket, &i.key, i.version_id.as_deref())?;
    let (head, tags) = engine.tagged_object(object).await?;
    Ok(S3Response::new(GetObjectTaggingOutput {
        tag_set: tag_set(tags),
        version_id: head.version_id.map(|id| id.to_string()),
    }))
}

pub(super) async fn put_object(
    engine: &Engine,
    req: S3Request<PutObjectTaggingInput>,
) -> Reply<PutObjectTaggingOutput> {
    let i = req.input;
    let object = ObjectKey::new(&i.bucket, &i.key, i.version_id.as_deref())?;
    let tags = validate(i.tagging.tag_set, OBJECT_LIMIT)?;
    let version = engine.set_object_tags(object, &tags).await?;
    Ok(S3Response::new(PutObjectTaggingOutput {
        version_id: version.map(|id| id.to_string()),
    }))
}

pub(super) async fn delete_object(
    engine: &Engine,
    req: S3Request<DeleteObjectTaggingInput>,
) -> Reply<DeleteObjectTaggingOutput> {
    let i = req.input;
    let object = ObjectKey::new(&i.bucket, &i.key, i.version_id.as_deref())?;
    let version = engine.set_object_tags(object, &Tags::new()).await?;
    Ok(S3Response::new(DeleteObjectTaggingOutput {
        version_id: version.map(|id| id.to_string()),
    }))
}

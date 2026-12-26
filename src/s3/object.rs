use super::{
    Engine, Reply, RequestError, S3Request, S3Response, access, body, headers, metadata, read,
    timestamp,
};
use crate::model::ObjectCondition;
use anyhow::{Result, bail, ensure};
use s3s::dto::*;

pub(super) async fn put(engine: &Engine, req: S3Request<PutObjectInput>) -> Reply<PutObjectOutput> {
    let i = req.input;
    let input = body::upload_input(&req.headers, i.body, i.content_length, req.trailing_headers)?;
    let object = engine
        .put_object(
            &i.bucket,
            &i.key,
            input,
            metadata!(i),
            ObjectCondition {
                if_match: i.if_match,
                if_none_match: i.if_none_match,
            },
        )
        .await?;
    let mut output = PutObjectOutput {
        e_tag: Some(ETag::Strong(object.etag)),
        ..Default::default()
    };
    if let Some(c) = object.metadata.checksum {
        output.checksum_type = Some(ChecksumType::from_static(c.spec.kind.name()));
        headers::set_checksum!(output, Some(c));
    }
    Ok(S3Response::new(output))
}

pub(super) async fn delete(
    engine: &Engine,
    req: S3Request<DeleteObjectInput>,
) -> Reply<DeleteObjectOutput> {
    ensure!(
        !req.headers.contains_key(http::header::IF_NONE_MATCH),
        RequestError::NotImplemented
    );
    let i = req.input;
    let condition = ObjectCondition {
        if_match: i.if_match,
        ..Default::default()
    };
    engine.delete_object(&i.bucket, &i.key, &condition).await?;
    Ok(S3Response::new(DeleteObjectOutput::default()))
}

pub(super) async fn multi_delete(
    engine: &Engine,
    req: S3Request<DeleteObjectsInput>,
) -> Reply<DeleteObjectsOutput> {
    let i = req.input;
    engine.require_bucket(&i.bucket).await?;
    let objects = i.delete.objects;
    ensure!(
        (1..=1000).contains(&objects.len()),
        RequestError::InvalidRequest
    );
    // Reject the entire batch before deleting its first unversioned key.
    ensure!(
        objects
            .iter()
            .all(|o| o.version_id.is_none() && o.size.is_none() && o.last_modified_time.is_none()),
        RequestError::NotImplemented
    );
    let quiet = i.delete.quiet.unwrap_or_default();
    let mut deleted = Vec::new();
    let mut errors = Vec::new();
    let mut internal = None;
    for object in objects {
        let key = object.key;
        let condition = ObjectCondition {
            if_match: object.e_tag.map(ETagCondition::ETag),
            ..Default::default()
        };
        match engine.delete_object(&i.bucket, &key, &condition).await {
            Ok(_) if !quiet => deleted.push(DeletedObject {
                key: Some(key),
                ..Default::default()
            }),
            Ok(_) => {}
            Err(error) => {
                let kind = super::response::classify(&error);
                if kind == RequestError::InternalError && internal.is_none() {
                    internal = Some(error);
                }
                errors.push(Error {
                    key: Some(key),
                    code: Some(kind.code().as_str().into()),
                    message: kind.code().default_message().map(str::to_owned),
                    ..Default::default()
                });
            }
        }
    }
    if let Some(error) = internal {
        tracing::error!(
            request_id = %super::RequestLog::get(&req.extensions).id,
            failed = errors.len(),
            error = crate::diagnostic(&error),
            "S3 batch deletion failed for some objects"
        );
    }
    Ok(S3Response::new(DeleteObjectsOutput {
        deleted: (!quiet).then_some(deleted),
        errors: Some(errors),
        ..Default::default()
    }))
}

fn source<'a>(scope: Option<&str>, source: &'a CopySource) -> Result<(&'a str, &'a str)> {
    let CopySource::Bucket {
        bucket,
        key,
        version_id: None,
    } = source
    else {
        bail!(RequestError::NotImplemented)
    };
    ensure!(
        scope.is_none_or(|scope| scope == bucket.as_ref()),
        RequestError::AccessDenied
    );
    Ok((bucket, key))
}

pub(super) async fn copy(
    engine: &Engine,
    req: S3Request<CopyObjectInput>,
) -> Reply<CopyObjectOutput> {
    let scope = access::scope(&engine.config, &req);
    let i = req.input;
    let (bucket, key) = source(scope, &i.copy_source)?;
    let head = engine.head_object(bucket, key, None).await?;
    ensure!(
        read::modified(
            &head,
            i.copy_source_if_match.as_ref(),
            i.copy_source_if_none_match.as_ref(),
            i.copy_source_if_modified_since.as_ref(),
            i.copy_source_if_unmodified_since.as_ref()
        )?,
        RequestError::PreconditionFailed
    );
    if let Some(name) = i.checksum_algorithm {
        ensure!(
            head.metadata
                .checksum
                .as_ref()
                .is_some_and(|c| c.spec.algorithm.name() == name.as_str()),
            RequestError::NotImplemented
        );
    }
    let metadata = match i.metadata_directive.as_ref().map(MetadataDirective::as_str) {
        Some("REPLACE") => metadata!(i),
        Some("COPY") | None => head.metadata.clone(),
        _ => bail!(RequestError::InvalidArgument),
    };
    let object = engine
        .copy_object(
            (bucket, key, &head),
            &i.bucket,
            &i.key,
            metadata,
            &ObjectCondition {
                if_match: i.if_match,
                if_none_match: i.if_none_match,
            },
        )
        .await?;
    let mut result = CopyObjectResult {
        e_tag: Some(ETag::Strong(object.etag)),
        last_modified: Some(timestamp(object.modified_at)),
        ..Default::default()
    };
    headers::set_checksum!(result, object.metadata.checksum);
    Ok(S3Response::new(CopyObjectOutput {
        copy_object_result: Some(result),
        ..Default::default()
    }))
}

pub(super) async fn copy_part(
    engine: &Engine,
    req: S3Request<UploadPartCopyInput>,
) -> Reply<UploadPartCopyOutput> {
    let i = &req.input;
    let source = source(access::scope(&engine.config, &req), &i.copy_source)?;
    let part = engine
        .copy_part(
            &i.bucket,
            &i.key,
            &i.upload_id,
            i.part_number,
            source,
            |head| {
                ensure!(
                    read::modified(
                        head,
                        i.copy_source_if_match.as_ref(),
                        i.copy_source_if_none_match.as_ref(),
                        i.copy_source_if_modified_since.as_ref(),
                        i.copy_source_if_unmodified_since.as_ref()
                    )?,
                    RequestError::PreconditionFailed
                );
                let Some(value) = &i.copy_source_range else {
                    return Ok(0..head.size);
                };
                let invalid = RequestError::InvalidRange(head.size);
                let Range::Int {
                    first,
                    last: Some(last),
                } = Range::parse(value).map_err(|_| invalid)?
                else {
                    bail!(invalid)
                };
                ensure!(first <= last && last < head.size as u64, invalid);
                Ok(first as i64..last as i64 + 1)
            },
        )
        .await?;
    let mut result = CopyPartResult {
        e_tag: Some(ETag::Strong(part.etag)),
        last_modified: Some(std::time::SystemTime::now().into()),
        ..Default::default()
    };
    headers::set_checksum!(result, part.checksum);
    Ok(S3Response::new(UploadPartCopyOutput {
        copy_part_result: Some(result),
        ..Default::default()
    }))
}

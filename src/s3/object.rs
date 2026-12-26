use super::{
    Engine, Reply, RequestError, S3Request, S3Response, access, body, headers, metadata, read,
    tagging, timestamp,
};
use crate::model::{
    DeleteTarget, ObjectCondition, ObjectKey as Key, UploadMetadata, VersionSelector,
};
use anyhow::{Result, bail, ensure};
use s3s::dto::*;

pub(super) async fn put(engine: &Engine, req: S3Request<PutObjectInput>) -> Reply<PutObjectOutput> {
    let i = req.input;
    let metadata = UploadMetadata {
        object: metadata!(i),
        tags: tagging::from_header(i.tagging.as_deref())?,
        checksum_spec: None,
    };
    let input = body::upload_input(&req.headers, i.body, i.content_length, req.trailing_headers)?;
    let object = engine
        .put_object(
            &i.bucket,
            &i.key,
            input,
            metadata,
            ObjectCondition {
                if_match: i.if_match,
                if_none_match: i.if_none_match,
            },
        )
        .await?;
    let mut output = PutObjectOutput {
        version_id: object.version_id.map(|id| id.to_string()),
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
    ensure!(
        req.input.version_id.is_none() || access::is_admin(&engine.config, &req),
        RequestError::AccessDenied
    );
    let i = req.input;
    let result = engine
        .delete_target(
            &i.bucket,
            DeleteTarget {
                key: i.key,
                version: VersionSelector::parse(i.version_id.as_deref())?,
                condition: ObjectCondition {
                    if_match: i.if_match,
                    ..Default::default()
                },
            },
        )
        .await?;
    Ok(S3Response::new(DeleteObjectOutput {
        version_id: result.version.map(|id| id.to_string()),
        delete_marker: result.marker.then_some(true),
        ..Default::default()
    }))
}

fn delete_error(key: String, version_id: Option<String>, kind: RequestError) -> Error {
    Error {
        key: Some(key),
        version_id,
        code: Some(kind.code().as_str().into()),
        message: kind.code().default_message().map(str::to_owned),
    }
}

pub(super) async fn multi_delete(
    engine: &Engine,
    req: S3Request<DeleteObjectsInput>,
) -> Reply<DeleteObjectsOutput> {
    let admin = access::is_admin(&engine.config, &req);
    let i = req.input;
    let objects = i.delete.objects;
    ensure!(
        (1..=1000).contains(&objects.len()),
        RequestError::InvalidRequest
    );
    let quiet = i.delete.quiet.unwrap_or_default();
    let mut targets = Vec::with_capacity(objects.len());
    let mut errors = Vec::new();
    // Validate the entire request before the first mutation. Unauthorized
    // exact deletes are per-item errors and must never become current deletes.
    for object in objects {
        // The XML body bypasses the path checks for single-object requests.
        ensure!(
            !object.key.is_empty() && s3s::path::check_key(&object.key),
            RequestError::InvalidArgument
        );
        ensure!(
            object.size.is_none() && object.last_modified_time.is_none(),
            RequestError::NotImplemented
        );
        let version = VersionSelector::parse(object.version_id.as_deref())?;
        if object.version_id.is_some() && !admin {
            errors.push(delete_error(
                object.key,
                object.version_id,
                RequestError::AccessDenied,
            ));
            continue;
        }
        targets.push(DeleteTarget {
            key: object.key,
            version,
            condition: ObjectCondition {
                if_match: object.e_tag.map(|tag| match tag.as_strong() {
                    Some("*") => ETagCondition::Any,
                    _ => ETagCondition::ETag(tag),
                }),
                ..Default::default()
            },
        });
    }
    let results = engine.delete_targets(&i.bucket, &targets).await?;
    let mut deleted = Vec::new();
    for (target, result) in targets.into_iter().zip(results) {
        let version_id = match target.version {
            VersionSelector::Current => None,
            VersionSelector::Exact(id) => Some(id.to_string()),
        };
        match result {
            Ok(d) if !quiet => deleted.push(DeletedObject {
                key: Some(target.key),
                version_id,
                delete_marker: d.marker.then_some(true),
                delete_marker_version_id: d.version.filter(|_| d.marker).map(|id| id.to_string()),
            }),
            Ok(_) => {}
            Err(kind) => errors.push(delete_error(target.key, version_id, kind)),
        }
    }
    Ok(S3Response::new(DeleteObjectsOutput {
        deleted: (!quiet).then_some(deleted),
        errors: Some(errors),
        ..Default::default()
    }))
}

async fn source<'a>(
    engine: &Engine,
    scope: Option<&str>,
    signed: bool,
    source: &'a CopySource,
) -> Result<Key<'a>> {
    let CopySource::Bucket {
        bucket,
        key,
        version_id,
    } = source
    else {
        bail!(RequestError::NotImplemented)
    };
    ensure!(
        scope.is_none_or(|scope| scope == bucket.as_ref()) && (version_id.is_none() || signed),
        RequestError::AccessDenied
    );
    if !signed {
        engine.require_public_access(bucket).await?;
    }
    Key::new(bucket, key, version_id.as_deref())
}

fn copy_error(error: anyhow::Error) -> anyhow::Error {
    match error.downcast_ref::<RequestError>() {
        Some(RequestError::DeleteMarker { explicit: true, .. }) => {
            RequestError::InvalidRequest.into()
        }
        Some(RequestError::DeleteMarker {
            explicit: false, ..
        }) => RequestError::NoSuchKey.into(),
        _ => error,
    }
}

pub(super) async fn copy(
    engine: &Engine,
    req: S3Request<CopyObjectInput>,
) -> Reply<CopyObjectOutput> {
    let scope = access::scope(&engine.config, &req);
    let i = req.input;
    let origin = source(engine, scope, req.credentials.is_some(), &i.copy_source).await?;
    let (head, tags) = match i.tagging_directive.as_ref().map(TaggingDirective::as_str) {
        Some("COPY") | None => {
            ensure!(i.tagging.is_none(), RequestError::InvalidRequest);
            engine.tagged_object(origin).await.map_err(copy_error)?
        }
        Some("REPLACE") => {
            let tags = tagging::from_header(i.tagging.as_deref())?;
            (
                engine.head_object(origin, None).await.map_err(copy_error)?,
                tags,
            )
        }
        _ => bail!(RequestError::InvalidArgument),
    };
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
            (origin, &head),
            &i.bucket,
            &i.key,
            UploadMetadata {
                object: metadata,
                tags,
                checksum_spec: None,
            },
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
        version_id: object.version_id.map(|id| id.to_string()),
        copy_source_version_id: head.version_id.map(|id| id.to_string()),
        copy_object_result: Some(result),
        ..Default::default()
    }))
}

pub(super) async fn copy_part(
    engine: &Engine,
    req: S3Request<UploadPartCopyInput>,
) -> Reply<UploadPartCopyOutput> {
    let i = &req.input;
    let source = source(
        engine,
        access::scope(&engine.config, &req),
        req.credentials.is_some(),
        &i.copy_source,
    )
    .await?;
    let (part, source_version) = engine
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
        .await
        .map_err(copy_error)?;
    let mut result = CopyPartResult {
        e_tag: Some(ETag::Strong(part.etag)),
        last_modified: Some(std::time::SystemTime::now().into()),
        ..Default::default()
    };
    headers::set_checksum!(result, part.checksum);
    Ok(S3Response::new(UploadPartCopyOutput {
        copy_source_version_id: source_version.map(|id| id.to_string()),
        copy_part_result: Some(result),
        ..Default::default()
    }))
}

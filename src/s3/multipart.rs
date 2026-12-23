use super::list::ListEncoding;
use super::xml::{
    CommonPrefix, CompleteMultipartRequest, CompleteMultipartResult, DeleteErrorXml, DeleteRequest,
    DeleteResult, DeletedXml, ListMultipartUploadsResult, ListPartsResult, PartXml, UploadXml,
    xml_response,
};
use super::{body, headers};
use super::{format_time, query_value, quoted};
use crate::engine::Engine;
use crate::model::{CompletionRequest, RequestedPart};
use crate::model::{MultipartSearch, ObjectCondition, normalize_etag};
use crate::request_error::RequestError;
use anyhow::{Result, anyhow, bail};
use axum::body::Body;
use axum::http::HeaderMap;
use axum::response::Response;
use quick_xml::de::from_str;

pub(super) async fn complete_multipart(
    engine: &Engine,
    bucket: &str,
    key: &str,
    upload_id: &str,
    body: Body,
    headers: &HeaderMap,
    condition: &ObjectCondition,
) -> Result<Response> {
    let bytes = body::control_bytes(body, 2 * 1024 * 1024).await?;
    let request: CompleteMultipartRequest =
        from_str(std::str::from_utf8(&bytes).map_err(|_| RequestError::MalformedXML)?)
            .map_err(|_| RequestError::MalformedXML)?;
    let requested = request
        .parts
        .into_iter()
        .map(|part| RequestedPart {
            number: part.part_number,
            etag: normalize_etag(&part.etag),
            checksum: part.checksum.map(|c| c.into_pair()),
        })
        .collect::<Vec<_>>();
    let request = CompletionRequest {
        parts: requested,
        checksum: body::checksum_value(headers)?,
        kind: headers::checksum_kind(headers)?,
        size: headers::single(headers, "x-amz-mp-object-size")?
            .map(|s| s.parse().map_err(|_| RequestError::InvalidArgument))
            .transpose()?,
    };
    let object = engine
        .complete_multipart(bucket, key, upload_id, &request, condition)
        .await?;
    let location = format!("/{}/{}", object.bucket, object.key);
    xml_response(CompleteMultipartResult {
        checksum_type: object.checksum.as_ref().map(|c| c.spec.kind.name()),
        checksum: object.checksum.map(Into::into),
        bucket: object.bucket,
        key: object.key,
        etag: quoted(&object.etag),
        location,
    })
}

pub(super) async fn list_parts(
    engine: &Engine,
    bucket: &str,
    key: &str,
    upload_id: &str,
    query: &[(String, String)],
) -> Result<Response> {
    let marker = query_value(query, "part-number-marker")
        .map(|value| {
            value
                .parse::<i32>()
                .ok()
                .filter(|marker| *marker >= 0)
                .ok_or_else(|| {
                    anyhow!(RequestError::InvalidArgument).context("invalid part-number-marker")
                })
        })
        .transpose()?
        .unwrap_or_default();
    let max_parts = page_limit(query, "max-parts")?;
    let (spec, mut parts) = engine
        .list_parts(bucket, key, upload_id, marker, max_parts)
        .await?;
    let is_truncated = parts.len() > max_parts;
    parts.truncate(max_parts);
    xml_response(ListPartsResult {
        checksum_algorithm: spec.map(|s| s.algorithm.name()),
        checksum_type: spec.map(|s| s.kind.name()),
        bucket: bucket.to_string(),
        key: key.to_string(),
        upload_id: upload_id.to_string(),
        marker,
        next_marker: is_truncated
            .then(|| parts.last().map(|part| part.number))
            .flatten(),
        max_parts,
        is_truncated,
        parts: parts
            .into_iter()
            .map(|part| PartXml {
                checksum: part.checksum.map(Into::into),
                part_number: part.number,
                etag: quoted(&part.etag),
                size: part.size,
                last_modified: format_time(part.modified_at),
            })
            .collect(),
    })
}

pub(super) async fn list_multipart_uploads(
    engine: &Engine,
    bucket: &str,
    query: &[(String, String)],
) -> Result<Response> {
    let prefix = query_value(query, "prefix").unwrap_or_default();
    let delimiter = query_value(query, "delimiter").unwrap_or_default();
    let key_marker = query_value(query, "key-marker").unwrap_or_default();
    let upload_id_marker = query_value(query, "upload-id-marker")
        .filter(|id| !key_marker.is_empty() && !id.is_empty());
    let max_uploads = page_limit(query, "max-uploads")?;
    let encoding = ListEncoding::parse(query)?;
    let page = engine
        .list_uploads(
            bucket,
            MultipartSearch {
                prefix: &prefix,
                delimiter: &delimiter,
                marker: &key_marker,
                upload_id_marker: upload_id_marker.as_deref(),
                limit: max_uploads,
            },
        )
        .await?;
    let is_truncated = page.next.is_some();
    let (next_key_marker, next_upload_id_marker) = match page.next {
        Some((key, id)) => (Some(encoding.encode(key)), id),
        None => (None, None),
    };
    xml_response(ListMultipartUploadsResult {
        bucket: bucket.to_string(),
        prefix: encoding.encode(prefix),
        delimiter: (!delimiter.is_empty()).then(|| encoding.encode(delimiter)),
        encoding_type: encoding.name(),
        key_marker: encoding.encode(key_marker),
        upload_id_marker: upload_id_marker.unwrap_or_default(),
        next_key_marker,
        next_upload_id_marker,
        max_uploads,
        is_truncated,
        common_prefixes: page
            .common_prefixes
            .into_iter()
            .map(|prefix| CommonPrefix {
                prefix: encoding.encode(prefix),
            })
            .collect(),
        uploads: page
            .uploads
            .into_iter()
            .map(|upload| UploadXml {
                key: encoding.encode(upload.key),
                upload_id: upload.upload_id,
                initiated: format_time(upload.created_at),
            })
            .collect(),
    })
}

fn page_limit(query: &[(String, String)], name: &str) -> Result<usize> {
    query_value(query, name)
        .map(|value| {
            value
                .parse::<usize>()
                .map(|limit| limit.min(1000))
                .map_err(|_| {
                    anyhow!(RequestError::InvalidArgument).context(format!("invalid {name}"))
                })
        })
        .transpose()
        .map(|limit| limit.unwrap_or(1000))
}

pub(super) async fn multi_delete(
    engine: &Engine,
    bucket: &str,
    body: Body,
    request_id: &str,
) -> Result<Response> {
    engine.require_bucket(bucket).await?;
    let bytes = body::control_bytes(body, 4 * 1024 * 1024).await?;
    let request: DeleteRequest =
        from_str(std::str::from_utf8(&bytes).map_err(|_| RequestError::MalformedXML)?)
            .map_err(|_| RequestError::MalformedXML)?;
    let DeleteRequest { objects, quiet } = request;
    if objects.is_empty() || objects.len() > 1000 {
        bail!(RequestError::InvalidRequest);
    }
    // Reject the whole batch before deleting its first unversioned key.
    if objects.iter().any(|object| object.version_id.is_some()) {
        bail!(RequestError::NotImplemented);
    }
    let mut deleted = Vec::new();
    let mut errors = Vec::new();
    let mut internal = None;
    for object in objects {
        let key = object.key;
        let condition = ObjectCondition {
            if_match: object.etag,
            ..Default::default()
        };
        match engine.delete_object(bucket, &key, &condition).await {
            Ok(_) => deleted.push(DeletedXml { key }),
            Err(error) => {
                let kind = super::response::classify(&error);
                if kind == RequestError::InternalError && internal.is_none() {
                    internal = Some(error);
                }
                errors.push(DeleteErrorXml {
                    key,
                    code: kind.code().into(),
                    message: kind.public_message().into(),
                });
            }
        }
    }
    // The HTTP status is 200 even for partial failures. Report one summary
    // per batch, without printing object keys or up to 1000 identical errors.
    let failed = errors.len();
    if let Some(error) = internal {
        tracing::error!(%request_id, failed, error = crate::diagnostic(&error), "S3 batch deletion failed for some objects");
    } else if let Some(first) = errors.first() {
        tracing::info!(
            %request_id,
            failed,
            code = first.code,
            "S3 batch deletion failed for some objects"
        );
    }
    xml_response(DeleteResult {
        deleted: (!quiet).then_some(deleted),
        errors,
    })
}

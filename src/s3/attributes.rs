use super::headers::single;
use super::xml::{ChecksumXml, xml_response};
use crate::engine::Engine;
use crate::request_error::RequestError;
use anyhow::{Result, ensure};
use axum::http::{HeaderMap, HeaderValue, header};
use axum::response::Response;
use serde::Serialize;

#[derive(Serialize)]
#[serde(rename = "GetObjectAttributesResponse", rename_all = "PascalCase")]
struct Attributes {
    #[serde(rename = "ETag", skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    object_size: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    storage_class: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    checksum: Option<ObjectChecksum>,
    #[serde(skip_serializing_if = "Option::is_none")]
    object_parts: Option<Parts>,
}

#[derive(Serialize)]
struct ObjectChecksum {
    #[serde(rename = "$value")]
    checksum: ChecksumXml,
    #[serde(rename = "ChecksumType")]
    kind: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Parts {
    parts_count: usize,
    max_parts: usize,
    part_number_marker: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_part_number_marker: Option<i32>,
    is_truncated: bool,
    part: Vec<Part>,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Part {
    part_number: i32,
    size: i64,
    #[serde(rename = "$value", skip_serializing_if = "Option::is_none")]
    checksum: Option<ChecksumXml>,
}

pub(super) async fn get(
    engine: &Engine,
    bucket: &str,
    key: &str,
    headers: &HeaderMap,
) -> Result<Response> {
    let mut fields = Vec::new();
    for value in headers.get_all("x-amz-object-attributes") {
        for field in value
            .to_str()
            .map_err(|_| RequestError::InvalidArgument)?
            .split(',')
            .map(str::trim)
        {
            ensure!(
                matches!(
                    field,
                    "ETag" | "ObjectSize" | "StorageClass" | "Checksum" | "ObjectParts"
                ),
                RequestError::InvalidArgument
            );
            fields.push(field);
        }
    }
    ensure!(!fields.is_empty(), RequestError::InvalidArgument);
    let marker = single(headers, "x-amz-part-number-marker")?
        .unwrap_or("0")
        .parse::<i32>()
        .map_err(|_| RequestError::InvalidArgument)?;
    let max = single(headers, "x-amz-max-parts")?
        .unwrap_or("1000")
        .parse::<usize>()
        .map_err(|_| RequestError::InvalidArgument)?
        .min(1000);
    ensure!(marker >= 0 && max > 0, RequestError::InvalidArgument);
    let want_parts = fields.contains(&"ObjectParts");
    let (head, mut parts) = engine
        .object_attributes(bucket, key, marker, if want_parts { max + 1 } else { 0 })
        .await?;
    let object_parts = head
        .metadata
        .part_count
        .filter(|_| want_parts)
        .map(|count| {
            let truncated = parts.len() > max;
            parts.truncate(max);
            Parts {
                parts_count: count,
                max_parts: max,
                part_number_marker: marker,
                next_part_number_marker: parts.last().filter(|_| truncated).map(|p| p.number),
                is_truncated: truncated,
                part: parts
                    .into_iter()
                    .map(|part| Part {
                        part_number: part.number,
                        size: part.size,
                        checksum: part.checksum.map(Into::into),
                    })
                    .collect(),
            }
        });
    let mut response = xml_response(Attributes {
        etag: fields.contains(&"ETag").then_some(head.etag),
        object_size: fields.contains(&"ObjectSize").then_some(head.size),
        storage_class: fields.contains(&"StorageClass").then_some("STANDARD"),
        checksum: head
            .metadata
            .checksum
            .filter(|_| fields.contains(&"Checksum"))
            .map(|c| ObjectChecksum {
                kind: c.spec.kind.name(),
                checksum: c.into(),
            }),
        object_parts,
    })?;
    let modified =
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(head.modified_at.max(0) as u64);
    response.headers_mut().insert(
        header::LAST_MODIFIED,
        HeaderValue::from_str(&httpdate::fmt_http_date(modified))?,
    );
    Ok(response)
}

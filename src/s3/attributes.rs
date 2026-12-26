use super::{
    Engine, Reply, RequestError, S3Request, S3Response, headers, list::page_limit, timestamp,
};
use anyhow::ensure;
use s3s::dto::*;

pub(super) async fn get(
    engine: &Engine,
    req: S3Request<GetObjectAttributesInput>,
) -> Reply<GetObjectAttributesOutput> {
    let i = req.input;
    let fields = i
        .object_attributes
        .iter()
        .flat_map(|v| v.as_str().split(','))
        .map(str::trim)
        .collect::<Vec<_>>();
    ensure!(
        !fields.is_empty()
            && fields.iter().all(|field| matches!(
                *field,
                "ETag" | "ObjectSize" | "StorageClass" | "Checksum" | "ObjectParts"
            )),
        RequestError::InvalidArgument
    );
    let marker = i.part_number_marker.unwrap_or_default();
    let max = page_limit(i.max_parts)?;
    ensure!(marker >= 0 && max > 0, RequestError::InvalidArgument);
    let want_parts = fields.contains(&"ObjectParts");
    let (head, mut parts) = engine
        .object_attributes(
            crate::model::ObjectKey::new(&i.bucket, &i.key, i.version_id.as_deref())?,
            marker,
            if want_parts { max + 1 } else { 0 },
        )
        .await?;
    let object_parts = head
        .metadata
        .part_count
        .filter(|_| want_parts)
        .map(|count| {
            let truncated = parts.len() > max;
            parts.truncate(max);
            GetObjectAttributesParts {
                total_parts_count: Some(count as i32),
                max_parts: Some(max as i32),
                part_number_marker: Some(marker),
                next_part_number_marker: parts.last().filter(|_| truncated).map(|p| p.number),
                is_truncated: Some(truncated),
                parts: Some(
                    parts
                        .into_iter()
                        .map(|p| {
                            let mut part = ObjectPart {
                                part_number: Some(p.number),
                                size: Some(p.size),
                                ..Default::default()
                            };
                            headers::set_checksum!(part, p.checksum);
                            part
                        })
                        .collect(),
                ),
            }
        });
    let checksum = head
        .metadata
        .checksum
        .filter(|_| fields.contains(&"Checksum"))
        .map(|c| {
            let mut output = Checksum {
                checksum_type: Some(ChecksumType::from_static(c.spec.kind.name())),
                ..Default::default()
            };
            headers::set_checksum!(output, Some(c));
            output
        });
    Ok(S3Response::new(GetObjectAttributesOutput {
        version_id: head.version_id.map(|id| id.to_string()),
        e_tag: fields.contains(&"ETag").then_some(ETag::Strong(head.etag)),
        object_size: fields.contains(&"ObjectSize").then_some(head.size),
        storage_class: fields
            .contains(&"StorageClass")
            .then(|| StorageClass::from_static("STANDARD")),
        checksum,
        object_parts,
        last_modified: Some(timestamp(head.modified_at)),
        ..Default::default()
    }))
}

use super::list::{ListEncoding, page_limit};
use super::{Engine, Reply, RequestError, S3Request, S3Response, timestamp};
use crate::model::{VersionEntry, VersionId, VersionQuery};
use anyhow::ensure;
use bytes::Bytes;
use s3s::dto::*;
use s3s::xml::{SerializeContent, Serializer};

// The generated DTO groups all delete markers before all data versions.
// Preserve the catalog's interleaving while reusing s3s for every XML field.
#[derive(Clone)]
pub(super) struct OrderedVersions(pub Bytes);

pub(super) async fn list(
    engine: &Engine,
    req: S3Request<ListObjectVersionsInput>,
) -> Reply<ListObjectVersionsOutput> {
    let i = req.input;
    ensure!(
        i.optional_object_attributes.is_none(),
        RequestError::NotImplemented
    );
    ensure!(
        i.version_id_marker.is_none() || i.key_marker.as_deref().is_some_and(|k| !k.is_empty()),
        RequestError::InvalidArgument
    );
    let encoding = ListEncoding::new(i.encoding_type.as_ref())?;
    let limit = page_limit(i.max_keys)?;
    let prefix = i.prefix.unwrap_or_default();
    let delimiter = i.delimiter.unwrap_or_default();
    let page = engine
        .list_versions(
            &i.bucket,
            VersionQuery {
                prefix: &prefix,
                delimiter: &delimiter,
                key_marker: i.key_marker.as_deref(),
                version_marker: i
                    .version_id_marker
                    .as_deref()
                    .map(VersionId::parse)
                    .transpose()?,
                limit,
            },
        )
        .await?;
    let mut header = ListObjectVersionsOutput {
        name: Some(i.bucket),
        encoding_type: i.encoding_type,
        prefix: Some(encoding.encode(prefix)),
        delimiter: (!delimiter.is_empty()).then(|| encoding.encode(delimiter)),
        key_marker: i.key_marker.map(|key| encoding.encode(key)),
        version_id_marker: i.version_id_marker,
        max_keys: Some(limit as i32),
        is_truncated: Some(page.truncated),
        ..Default::default()
    };
    if page.truncated
        && let Some(last) = page.entries.last()
    {
        match last {
            VersionEntry::Prefix(dir) => {
                header.next_key_marker = Some(encoding.encode(dir.clone()))
            }
            VersionEntry::Object { key, version, .. } => {
                header.next_key_marker = Some(encoding.encode(key.clone()));
                header.next_version_id_marker = Some(version.to_string());
            }
        }
    }
    let mut buf = Vec::new();
    let mut xml = Serializer::new(&mut buf);
    xml.decl()?;
    xml.element_with_ns(
        "ListVersionsResult",
        "http://s3.amazonaws.com/doc/2006-03-01/",
        |s| {
            header.serialize_content(s)?;
            for entry in page.entries {
                match entry {
                    VersionEntry::Prefix(dir) => s.content(
                        "CommonPrefixes",
                        &CommonPrefix {
                            prefix: Some(encoding.encode(dir)),
                        },
                    )?,
                    VersionEntry::Object {
                        key,
                        version,
                        latest,
                        modified_at,
                        size,
                        etag,
                    } => {
                        let key = Some(encoding.encode(key));
                        let version_id = Some(version.to_string());
                        let is_latest = Some(latest);
                        let last_modified = Some(timestamp(modified_at));
                        if let Some(etag) = etag {
                            s.content(
                                "Version",
                                &ObjectVersion {
                                    owner: Some(super::bucket::owner(engine)),
                                    key,
                                    version_id,
                                    is_latest,
                                    last_modified,
                                    size: Some(size),
                                    e_tag: Some(ETag::Strong(etag)),
                                    storage_class: Some(ObjectVersionStorageClass::from_static(
                                        "STANDARD",
                                    )),
                                    ..Default::default()
                                },
                            )?;
                        } else {
                            s.content(
                                "DeleteMarker",
                                &DeleteMarkerEntry {
                                    owner: Some(super::bucket::owner(engine)),
                                    key,
                                    version_id,
                                    is_latest,
                                    last_modified,
                                },
                            )?;
                        }
                    }
                }
            }
            Ok(())
        },
    )?;
    let mut response = S3Response::new(ListObjectVersionsOutput::default());
    response.extensions.insert(OrderedVersions(buf.into()));
    Ok(response)
}

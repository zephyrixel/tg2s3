use super::{Engine, Reply, S3Request, S3Response, timestamp};
use crate::model::{common_prefix, key_successor};
use crate::request_error::RequestError;
use anyhow::{Result, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use s3s::dto::*;

pub(super) fn page_limit(limit: Option<i32>) -> Result<usize> {
    usize::try_from(limit.unwrap_or(1000).min(1000))
        .map_err(|_| RequestError::InvalidArgument.into())
}

// Encode only at the XML boundary. Database bounds and opaque tokens use raw keys.
pub(super) struct ListEncoding(bool);

impl ListEncoding {
    pub(super) fn new(encoding: Option<&EncodingType>) -> Result<Self> {
        ensure!(
            encoding.is_none_or(|v| v.as_str() == "url"),
            RequestError::InvalidArgument
        );
        Ok(Self(encoding.is_some()))
    }
    pub(super) fn encode(&self, value: String) -> String {
        if self.0 { encode_key(&value) } else { value }
    }
}

pub(super) fn encode_key(value: &str) -> String {
    const KEY_ENCODE_SET: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'_')
        .remove(b'.')
        .remove(b'~');
    percent_encoding::utf8_percent_encode(value, KEY_ENCODE_SET).to_string()
}

pub(super) async fn v1(
    engine: &Engine,
    req: S3Request<ListObjectsInput>,
) -> Reply<ListObjectsOutput> {
    let i = req.input;
    let encoding = ListEncoding::new(i.encoding_type.as_ref())?;
    let limit = page_limit(i.max_keys)?;
    let prefix = i.prefix.unwrap_or_default();
    let delimiter = i.delimiter.unwrap_or_default();
    let mut page = scan(
        engine,
        &i.bucket,
        &prefix,
        &delimiter,
        i.marker.clone().unwrap_or_default(),
        limit,
        &encoding,
    )
    .await?;
    page.set_owner(engine);
    Ok(S3Response::new(ListObjectsOutput {
        name: Some(i.bucket),
        encoding_type: i.encoding_type,
        prefix: Some(encoding.encode(prefix)),
        delimiter: (!delimiter.is_empty()).then(|| encoding.encode(delimiter)),
        max_keys: Some(limit as i32),
        is_truncated: Some(page.next.is_some()),
        marker: i.marker.map(|key| encoding.encode(key)),
        next_marker: page.next.map(|key| encoding.encode(key)),
        contents: Some(page.contents),
        common_prefixes: Some(page.prefixes),
        ..Default::default()
    }))
}

pub(super) async fn v2(
    engine: &Engine,
    req: S3Request<ListObjectsV2Input>,
) -> Reply<ListObjectsV2Output> {
    let i = req.input;
    let encoding = ListEncoding::new(i.encoding_type.as_ref())?;
    let limit = page_limit(i.max_keys)?;
    let prefix = i.prefix.unwrap_or_default();
    let delimiter = i.delimiter.unwrap_or_default();
    let after = match &i.continuation_token {
        Some(token) => String::from_utf8(
            STANDARD
                .decode(token)
                .map_err(|_| RequestError::InvalidArgument)?,
        )
        .map_err(|_| RequestError::InvalidArgument)?,
        None => i.start_after.clone().unwrap_or_default(),
    };
    let mut page = scan(
        engine, &i.bucket, &prefix, &delimiter, after, limit, &encoding,
    )
    .await?;
    if i.fetch_owner.unwrap_or_default() {
        page.set_owner(engine);
    }
    Ok(S3Response::new(ListObjectsV2Output {
        name: Some(i.bucket),
        encoding_type: i.encoding_type,
        prefix: Some(encoding.encode(prefix)),
        delimiter: (!delimiter.is_empty()).then(|| encoding.encode(delimiter)),
        max_keys: Some(limit as i32),
        is_truncated: Some(page.next.is_some()),
        start_after: i.start_after.map(|key| encoding.encode(key)),
        continuation_token: i.continuation_token,
        next_continuation_token: page.next.map(|key| STANDARD.encode(key)),
        key_count: Some((page.contents.len() + page.prefixes.len()) as i32),
        contents: Some(page.contents),
        common_prefixes: Some(page.prefixes),
        ..Default::default()
    }))
}

#[derive(Default)]
struct Page {
    contents: Vec<Object>,
    prefixes: Vec<CommonPrefix>,
    next: Option<String>,
}

impl Page {
    fn set_owner(&mut self, engine: &Engine) {
        for object in &mut self.contents {
            object.owner = Some(super::bucket::owner(engine));
        }
    }
}

async fn scan(
    engine: &Engine,
    bucket: &str,
    prefix: &str,
    delimiter: &str,
    floor: String,
    limit: usize,
    encoding: &ListEncoding,
) -> Result<Page> {
    engine.require_bucket(bucket).await?;
    let mut page = Page::default();
    if limit == 0 {
        return Ok(page);
    }
    let mut lower = floor.clone();
    let mut inclusive = false;
    let mut cursor = None;
    loop {
        // Fetch one extra entry to determine truncation without a second
        // query for ordinary pages. Prefix seeks may still need another batch.
        let batch = limit + 1 - page.contents.len() - page.prefixes.len();
        let entries = engine
            .scan_objects(bucket, prefix, &lower, inclusive, batch)
            .await?;
        let done = entries.len() < batch;
        for entry in entries {
            if entry.key < lower || (!inclusive && entry.key == lower) {
                continue;
            }
            if page.contents.len() + page.prefixes.len() == limit {
                page.next = cursor;
                return Ok(page);
            }
            if let Some(common) = common_prefix(&entry.key, prefix, delimiter) {
                // Ordered keys make each group contiguous. Seek past it even
                // when the group's prefix is at or below the page marker.
                if common > floor {
                    page.prefixes.push(CommonPrefix {
                        prefix: Some(encoding.encode(common.clone())),
                    });
                    cursor = Some(common.clone());
                }
                let Some(bound) = key_successor(&common) else {
                    return Ok(page);
                };
                lower = bound;
                inclusive = true;
            } else {
                lower = entry.key.clone();
                inclusive = false;
                page.contents.push(Object {
                    key: Some(encoding.encode(entry.key)),
                    last_modified: Some(timestamp(entry.modified_at)),
                    e_tag: Some(ETag::Strong(entry.etag)),
                    size: Some(entry.size),
                    storage_class: Some(ObjectStorageClass::from_static("STANDARD")),
                    ..Default::default()
                });
                cursor = Some(lower.clone());
            }
        }
        if done {
            return Ok(page);
        }
    }
}

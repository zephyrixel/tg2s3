use super::xml::{
    BucketXml, Buckets, CommonPrefix, ListAllMyBuckets, ListBucketResult, ObjectXml, xml_response,
};
use super::{format_time, query_value, quoted};
use crate::engine::Engine;
use crate::model::{common_prefix, key_successor};
use crate::request_error::RequestError;
use anyhow::{Result, anyhow};
use axum::response::Response;
use base64::Engine as _;
use std::collections::HashSet;

/// Apply encoding at the XML boundary only. Database bounds and opaque
/// continuation tokens always use the original keys.
pub(super) struct ListEncoding(Option<&'static str>);

impl ListEncoding {
    pub(super) fn parse(query: &[(String, String)]) -> Result<Self> {
        match query_value(query, "encoding-type").as_deref() {
            None => Ok(Self(None)),
            Some("url") => Ok(Self(Some("url"))),
            _ => Err(anyhow!(RequestError::InvalidArgument).context("invalid encoding-type")),
        }
    }

    pub(super) fn name(&self) -> Option<&'static str> {
        self.0
    }

    pub(super) fn encode(&self, value: String) -> String {
        const KEY_ENCODE_SET: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
            .remove(b'-')
            .remove(b'_')
            .remove(b'.')
            .remove(b'~');
        if self.0.is_some() {
            percent_encoding::utf8_percent_encode(&value, KEY_ENCODE_SET).to_string()
        } else {
            value
        }
    }
}

pub(super) async fn list_buckets(engine: &Engine, scope: Option<&str>) -> Result<Response> {
    let buckets = engine.list_buckets(scope).await?;
    let response = ListAllMyBuckets {
        buckets: Buckets {
            bucket: buckets
                .into_iter()
                .map(|bucket| BucketXml {
                    name: bucket.name,
                    creation_date: format_time(bucket.created_at),
                })
                .collect(),
        },
    };
    xml_response(response)
}

pub(super) async fn list_objects(
    engine: &Engine,
    bucket: &str,
    query: &[(String, String)],
) -> Result<Response> {
    engine.require_bucket(bucket).await?;
    let encoding = ListEncoding::parse(query)?;
    let prefix = query_value(query, "prefix").unwrap_or_default();
    let delimiter = query_value(query, "delimiter").unwrap_or_default();
    let max_keys = match query_value(query, "max-keys") {
        Some(value) => value
            .parse::<usize>()
            .map_err(|_| anyhow!(RequestError::InvalidArgument))?
            .min(1000),
        None => 1000,
    };
    let is_v2 = query_value(query, "list-type").as_deref() == Some("2");
    let start_after = if is_v2 {
        query_value(query, "start-after")
    } else {
        None
    };
    let mut after = if is_v2 {
        start_after.clone().unwrap_or_default()
    } else {
        query_value(query, "marker").unwrap_or_default()
    };
    if is_v2 && let Some(token) = query_value(query, "continuation-token") {
        after = String::from_utf8(
            base64::engine::general_purpose::STANDARD
                .decode(token)
                .map_err(|_| anyhow!(RequestError::InvalidArgument))?,
        )
        .map_err(|_| anyhow!(RequestError::InvalidArgument))?;
    }
    let mut contents = Vec::new();
    let mut common_prefixes = Vec::new();
    let mut seen = HashSet::new();
    let mut truncated = false;
    let mut next_cursor: Option<String> = None;
    // The request marker: keys and prefix groups at or below it were already
    // returned on earlier pages, so a group whose prefix is <= floor is seeked
    // past without being emitted again.
    let floor = after.clone();
    let mut lower = after;
    let mut lower_inclusive = false;
    const SCAN_BATCH_SIZE: usize = 1000;

    if max_keys > 0 {
        'scan: loop {
            let entries = engine
                .scan_objects(bucket, &prefix, &lower, lower_inclusive, SCAN_BATCH_SIZE)
                .await?;
            let page_len = entries.len();
            if page_len == 0 {
                break;
            }
            for entry in entries {
                // Skip entries already covered by an in-batch seek.
                let in_bound = if lower_inclusive {
                    entry.key >= lower
                } else {
                    entry.key > lower
                };
                if !in_bound {
                    continue;
                }
                if let Some(common) = common_prefix(&entry.key, &prefix, &delimiter) {
                    let emitted = common > floor && seen.insert(common.clone());
                    if emitted {
                        common_prefixes.push(CommonPrefix {
                            prefix: encoding.encode(common.clone()),
                        });
                    }
                    // Seek past every key in this group instead of scanning
                    // them one by one.
                    match key_successor(&common) {
                        Some(bound) => {
                            lower = bound;
                            lower_inclusive = true;
                        }
                        None => {
                            lower = entry.key;
                            lower_inclusive = false;
                        }
                    }
                    if contents.len() + common_prefixes.len() >= max_keys {
                        truncated = !engine
                            .scan_objects(bucket, &prefix, &lower, lower_inclusive, 1)
                            .await?
                            .is_empty();
                        if truncated {
                            next_cursor = Some(common);
                        }
                        break 'scan;
                    }
                } else {
                    lower = entry.key.clone();
                    lower_inclusive = false;
                    contents.push(ObjectXml {
                        key: encoding.encode(entry.key),
                        last_modified: format_time(entry.modified_at),
                        etag: quoted(&entry.etag),
                        size: entry.size,
                        storage_class: "STANDARD".to_string(),
                    });
                    if contents.len() + common_prefixes.len() >= max_keys {
                        truncated = !engine
                            .scan_objects(bucket, &prefix, &lower, false, 1)
                            .await?
                            .is_empty();
                        if truncated {
                            next_cursor = Some(lower.clone());
                        }
                        break 'scan;
                    }
                }
            }
            if page_len < SCAN_BATCH_SIZE {
                break;
            }
        }
    }
    let next = next_cursor
        .as_deref()
        .map(|cursor| base64::engine::general_purpose::STANDARD.encode(cursor.as_bytes()));
    xml_response(ListBucketResult {
        name: bucket.to_string(),
        encoding_type: encoding.name(),
        prefix: encoding.encode(prefix),
        delimiter: (!delimiter.is_empty()).then(|| encoding.encode(delimiter)),
        max_keys: max_keys as i32,
        key_count: (contents.len() + common_prefixes.len()) as i32,
        is_truncated: truncated,
        marker: if is_v2 {
            None
        } else {
            query_value(query, "marker").map(|key| encoding.encode(key))
        },
        start_after: start_after.map(|key| encoding.encode(key)),
        continuation_token: query_value(query, "continuation-token"),
        next_marker: if truncated && !is_v2 {
            next_cursor.map(|key| encoding.encode(key))
        } else {
            None
        },
        next_continuation_token: if is_v2 { next } else { None },
        contents,
        common_prefixes,
    })
}

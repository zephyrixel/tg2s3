mod version;

use crate::checksum::{Algorithm, Checksum, ChecksumSpec, Kind};
use anyhow::{Result, anyhow, ensure};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::ops::Range;
pub(crate) use version::{
    DeleteTarget, Deleted, ObjectKey, VersionEntry, VersionPage, VersionQuery, VersionSelector,
};
pub use version::{VersionId, Versioning};

/// Recovery must reconstruct the same Telegram filename as the sender.
pub(crate) enum DocumentKind {
    Part,
    Pack,
}

impl DocumentKind {
    pub fn filename(self, attempt_id: &str) -> String {
        let suffix = match self {
            Self::Part => "part",
            Self::Pack => "pack",
        };
        format!("tg2s3-{attempt_id}.{suffix}")
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Deserialize)]
#[serde(try_from = "String")]
pub enum TelegramBackend {
    #[default]
    BotApi,
    Grammers,
}

impl TelegramBackend {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::BotApi => "bot_api",
            Self::Grammers => "grammers",
        }
    }
}

impl fmt::Display for TelegramBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl TryFrom<String> for TelegramBackend {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl std::str::FromStr for TelegramBackend {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "bot_api" => Ok(Self::BotApi),
            "grammers" | "mtproto" => Ok(Self::Grammers),
            _ => Err("expected bot_api or mtproto"),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ObjectCondition {
    pub if_match: Option<s3s::dto::ETagCondition>,
    pub if_none_match: Option<s3s::dto::ETagCondition>,
}

impl ObjectCondition {
    pub(crate) fn is_unconditional(&self) -> bool {
        self.if_match.is_none() && self.if_none_match.is_none()
    }

    pub fn allows(&self, etag: Option<&str>) -> bool {
        self.if_match
            .as_ref()
            .is_none_or(|tag| matches_etag(tag, etag, false))
            && self
                .if_none_match
                .as_ref()
                .is_none_or(|tag| !matches_etag(tag, etag, true))
    }
}

pub(crate) fn matches_etag(
    condition: &s3s::dto::ETagCondition,
    etag: Option<&str>,
    weak: bool,
) -> bool {
    use s3s::dto::ETagCondition;
    let Some(etag) = etag else { return false };
    match condition {
        ETagCondition::Any => true,
        ETagCondition::ETag(tag) if weak => tag.value() == etag,
        ETagCondition::ETag(tag) => tag.as_strong() == Some(etag),
    }
}

/// Returns the smallest valid UTF-8 string that is greater than every string
/// starting with `value`, or `None` when no such string exists. Rust string
/// ordering matches SQLite BINARY collation (both compare UTF-8 bytes), so the
/// result can seek listing queries past an entire key prefix.
pub fn key_successor(value: &str) -> Option<String> {
    let mut characters: Vec<char> = value.chars().collect();
    while let Some(last) = characters.pop() {
        let mut next = last as u32 + 1;
        if (0xD800..=0xDFFF).contains(&next) {
            next = 0xE000;
        }
        if let Some(character) = char::from_u32(next) {
            characters.push(character);
            return Some(characters.into_iter().collect());
        }
        // `last` was char::MAX: carry into the previous character.
    }
    None
}

pub type Tags = BTreeMap<String, String>;

/// Only pending multipart uploads serialize this envelope. Flattening keeps
/// existing uploads and the checksum_spec SQL projection compatible.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct UploadMetadata {
    #[serde(flatten)]
    pub object: ObjectMetadata,
    #[serde(default, skip_serializing_if = "Tags::is_empty")]
    pub tags: Tags,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checksum_spec: Option<ChecksumSpec>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ObjectMetadata {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_language: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checksum: Option<Checksum>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub part_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_disposition: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_encoding: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_control: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires: Option<String>,
    #[serde(default, skip_serializing_if = "std::collections::HashMap::is_empty")]
    pub user: std::collections::HashMap<String, String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct PublicAccessBlock {
    pub block_public_acls: bool,
    pub ignore_public_acls: bool,
    pub block_public_policy: bool,
    pub restrict_public_buckets: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct CorsConfiguration {
    #[serde(rename = "CORSRule")]
    pub rules: Vec<CorsRule>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct CorsRule {
    #[serde(rename = "ID", skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(rename = "AllowedOrigin")]
    pub allowed_origins: Vec<String>,
    #[serde(rename = "AllowedMethod")]
    pub allowed_methods: Vec<String>,
    #[serde(rename = "AllowedHeader", default)]
    pub allowed_headers: Vec<String>,
    #[serde(rename = "ExposeHeader", default)]
    pub expose_headers: Vec<String>,
    #[serde(rename = "MaxAgeSeconds", skip_serializing_if = "Option::is_none")]
    pub max_age_seconds: Option<u64>,
}

impl Default for CorsConfiguration {
    fn default() -> Self {
        Self {
            rules: vec![CorsRule {
                id: None,
                allowed_origins: vec!["*".to_string()],
                allowed_methods: ["GET", "POST", "PUT", "DELETE", "HEAD"]
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
                allowed_headers: vec!["*".to_string()],
                expose_headers: [
                    "ETag",
                    "Content-Disposition",
                    "Content-Range",
                    "Accept-Ranges",
                ]
                .into_iter()
                .map(str::to_owned)
                .collect(),
                max_age_seconds: Some(3600),
            }],
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct StoredPart {
    pub number: i32,
    pub offset: i64,
    pub size: i64,
    pub etag: String,
    pub checksum: Option<Checksum>,
}

#[derive(Clone, Debug)]
pub(crate) struct ObjectHead {
    pub tag_count: i32,
    pub version_id: Option<VersionId>,
    pub generation: String,
    pub part: Option<StoredPart>,
    pub id: i64,
    pub size: i64,
    pub etag: String,
    pub metadata: ObjectMetadata,
    pub modified_at: i64,
}

#[derive(Clone, Debug)]
pub struct BlockRef {
    pub document_offset: i64,
    pub document_size: i64,
    pub id: i64,
    pub ordinal: i64,
    pub offset: i64,
    pub size: i64,
    pub storage_id: i64,
    pub chat_id: i64,
    pub backend: TelegramBackend,
    pub location: BlockLocation,
}

#[derive(Clone, Debug)]
pub enum BlockLocation {
    Local(uuid::Uuid),
    Telegram(RemoteDocument),
}

#[derive(Clone, Debug)]
pub struct RemoteDocument {
    pub message_id: i64,
    pub document_id: Option<i64>,
    pub file_id: String,
    pub file_unique_id: String,
    pub message_date: i64,
}

impl RemoteDocument {
    pub(crate) fn stored_unique_id(&self) -> &str {
        if self
            .document_id
            .is_some_and(|id| self.file_unique_id == id.to_string())
        {
            ""
        } else {
            &self.file_unique_id
        }
    }
}

/// A published document is immutable. Its identity and byte coordinates
/// are shared by all object generations and parts that refer to it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct DocumentRef<'a> {
    pub key: MessageLocator,
    pub size: i64,
    pub backend: TelegramBackend,
    pub document_id: Option<i64>,
    pub file_id: &'a str,
}

impl BlockRef {
    pub(crate) fn document(&self) -> Result<DocumentRef<'_>> {
        let remote = self.remote()?;
        Ok(DocumentRef {
            key: MessageLocator {
                storage_id: self.storage_id,
                chat_id: self.chat_id,
                message_id: remote.message_id,
            },
            size: self.document_size,
            backend: self.backend,
            document_id: remote.document_id,
            file_id: &remote.file_id,
        })
    }

    pub(crate) fn remote(&self) -> Result<&RemoteDocument> {
        match &self.location {
            BlockLocation::Telegram(document) => Ok(document),
            BlockLocation::Local(_) => anyhow::bail!("block is still local"),
        }
    }

    pub(crate) fn valid_span(&self) -> bool {
        self.size > 0
            && self.document_offset >= 0
            && self.document_size >= self.size
            && self.document_offset <= self.document_size - self.size
    }

    /// The same document can appear repeatedly, including overlapping copies.
    /// Merge only consecutive ranges in both coordinate systems.
    pub(crate) fn append_contiguous(&mut self, next: &Self) -> bool {
        if self.id != next.id
            || self.offset + self.size != next.offset
            || self.document_offset + self.size != next.document_offset
        {
            return false;
        }
        self.size += next.size;
        true
    }

    pub(crate) fn clip(&mut self, range: &Range<i64>) {
        let start = self.offset.max(range.start);
        let end = (self.offset + self.size).min(range.end);
        self.document_offset += start - self.offset;
        self.offset = start - range.start;
        self.size = end - start;
    }
}

/// Validate just the bytes in this snapshot. The ID set doubles as its lease.
pub(crate) fn validate_coverage(
    blocks: &[BlockRef],
    range: &Range<i64>,
    size: i64,
) -> Result<HashSet<i64>> {
    if range.is_empty()
        && range.start >= 0
        && range.start == range.end
        && range.end <= size
        && blocks.is_empty()
    {
        return Ok(HashSet::new());
    }
    let mut ids = HashSet::with_capacity(blocks.len());
    let mut offset = blocks.first().map_or(0, |b| b.offset);
    ensure!(
        offset >= 0 && offset <= range.start && range.start <= range.end && range.end <= size,
        "object storage layout is invalid"
    );
    for block in blocks {
        ensure!(
            block.offset == offset && block.valid_span(),
            "object storage layout is invalid"
        );
        ids.insert(block.id);
        offset = offset
            .checked_add(block.size)
            .ok_or_else(|| anyhow!("object storage layout is invalid"))?;
        ensure!(
            offset > range.start && offset <= size,
            "object storage layout is invalid"
        );
    }
    ensure!(offset >= range.end, "object storage layout is invalid");
    Ok(ids)
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub struct ObjectRecord {
    pub version_id: Option<VersionId>,
    pub id: i64,
    pub generation: String,
    pub bucket: String,
    pub key: String,
    pub size: i64,
    pub etag: String,
    pub metadata: ObjectMetadata,
    pub created_at: i64,
    pub modified_at: i64,
    pub blocks: Vec<BlockRef>,
}

#[derive(Serialize)]
pub struct RequestedPart {
    pub number: i32,
    pub etag: String,
    pub checksum: Option<(Algorithm, String)>,
}

#[derive(Serialize)]
pub struct CompletionRequest {
    pub parts: Vec<RequestedPart>,
    pub checksum: Option<(Algorithm, String)>,
    pub kind: Option<Kind>,
    pub size: Option<i64>,
}

#[derive(Debug)]
pub struct MultipartCompletion {
    pub version_id: Option<VersionId>,
    pub checksum: Option<Checksum>,
    pub bucket: String,
    pub key: String,
    pub etag: String,
}

#[derive(Clone, Debug)]
pub struct UploadRecord {
    pub upload_id: String,
    pub bucket: String,
    pub key: String,
    pub metadata: UploadMetadata,
    pub kind: String,
    pub created_at: i64,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub struct PartRecord {
    pub checksum: Option<Checksum>,
    pub upload_id: String,
    pub part_number: i32,
    pub size: i64,
    pub etag: String,
    pub blocks: Vec<BlockRef>,
}

pub(crate) struct PartListing {
    pub checksum: Option<Checksum>,
    pub number: i32,
    pub size: i64,
    pub etag: String,
    pub modified_at: i64,
}

pub(crate) struct MultipartSearch<'a> {
    pub prefix: &'a str,
    pub delimiter: &'a str,
    pub marker: &'a str,
    pub upload_id_marker: Option<&'a str>,
    pub limit: usize,
}

pub(crate) enum ListEntry<T> {
    Prefix(String),
    Value(T),
}

pub(crate) struct ListPage<T> {
    pub entries: Vec<ListEntry<T>>,
    pub truncated: bool,
}

#[derive(sqlx::FromRow)]
pub(crate) struct UploadListing {
    #[sqlx(rename = "object_key")]
    pub key: String,
    pub upload_id: String,
    pub created_at: i64,
}

pub(crate) struct MultipartPage {
    pub uploads: Vec<UploadListing>,
    pub common_prefixes: Vec<String>,
    pub next: Option<(String, Option<String>)>,
}

pub(crate) fn common_prefix(key: &str, prefix: &str, delimiter: &str) -> Option<String> {
    if delimiter.is_empty() {
        return None;
    }
    let tail = key.strip_prefix(prefix)?;
    tail.find(delimiter)
        .map(|index| format!("{}{}", prefix, &tail[..index + delimiter.len()]))
}

#[derive(Clone, Debug, sqlx::FromRow)]
pub struct BucketRecord {
    pub name: String,
    pub created_at: i64,
}

#[derive(Clone, Debug, serde::Deserialize, sqlx::FromRow)]
pub struct ListingRecord {
    #[sqlx(rename = "object_key")]
    pub key: String,
    pub size: i64,
    pub etag: String,
    pub modified_at: i64,
}

/// Message identity is scoped by the immutable store and the actual chat.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, sqlx::FromRow)]
pub struct MessageLocator {
    pub storage_id: i64,
    pub chat_id: i64,
    pub message_id: i64,
}

#[derive(Debug, sqlx::FromRow)]
pub struct GarbageRecord {
    pub block_id: i64,
    #[sqlx(flatten)]
    pub message: MessageLocator,
    #[sqlx(try_from = "String")]
    pub backend: TelegramBackend,
    pub message_date: i64,
    pub attempts: i64,
    pub reason: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_successor_bounds_every_prefixed_key() {
        assert_eq!(key_successor("aaa/").as_deref(), Some("aaa0"));
        assert_eq!(key_successor("a").as_deref(), Some("b"));
        // Successor of a surrogate-boundary character skips the surrogate gap.
        assert_eq!(key_successor("\u{D7FF}").as_deref(), Some("\u{E000}"));
        // char::MAX carries into the previous character.
        assert_eq!(
            key_successor(&format!("a{}", char::MAX)).as_deref(),
            Some("b")
        );
        assert_eq!(key_successor(&char::MAX.to_string()), None);
        assert_eq!(key_successor(""), None);
        for (prefix, key) in [("aaa/", "aaa/zzz"), ("aaa/", "aaa/\u{10FFFF}")] {
            let bound = key_successor(prefix).expect("prefix has a successor");
            assert!(key > prefix && *key < *bound);
        }
    }
}

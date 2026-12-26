use super::ObjectCondition;
use crate::request_error::RequestError;
use anyhow::{Result, bail, ensure};
use std::fmt;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Versioning {
    Unversioned,
    Enabled,
    Suspended,
}

impl Versioning {
    pub(crate) fn from_status(value: Option<&str>) -> Result<Self> {
        match value {
            Some("Enabled") => Ok(Self::Enabled),
            Some("Suspended") => Ok(Self::Suspended),
            None => Ok(Self::Unversioned),
            _ => bail!(RequestError::MalformedXML),
        }
    }

    pub(crate) fn status(self) -> Option<&'static str> {
        match self {
            Self::Unversioned => None,
            Self::Enabled => Some("Enabled"),
            Self::Suspended => Some("Suspended"),
        }
    }
}

/// The literal S3 "null" version is addressable just like any numbered one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VersionId {
    Null,
    Numbered(Uuid),
}

impl VersionId {
    pub(crate) fn parse(s: &str) -> Result<Self> {
        if s == "null" {
            return Ok(Self::Null);
        }
        ensure!(
            s.len() == 32 && !s.bytes().any(|b| b.is_ascii_uppercase()),
            RequestError::InvalidArgument
        );
        Ok(Self::Numbered(
            Uuid::parse_str(s).map_err(|_| RequestError::InvalidArgument)?,
        ))
    }

    pub(crate) fn stored(numbered: i32, generation: &[u8]) -> Result<Self> {
        Ok(if numbered == 0 {
            Self::Null
        } else {
            Self::Numbered(Uuid::from_slice(generation)?)
        })
    }
}

impl fmt::Display for VersionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("null"),
            Self::Numbered(id) => id.simple().fmt(f),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum VersionSelector {
    #[default]
    Current,
    Exact(VersionId),
}

impl VersionSelector {
    pub fn parse(value: Option<&str>) -> Result<Self> {
        match value {
            None => Ok(Self::Current),
            Some(v) => Ok(Self::Exact(VersionId::parse(v)?)),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct ObjectKey<'a> {
    pub bucket: &'a str,
    pub key: &'a str,
    pub version: VersionSelector,
}

impl<'a> ObjectKey<'a> {
    pub fn new(bucket: &'a str, key: &'a str, version: Option<&str>) -> Result<Self> {
        Ok(Self {
            bucket,
            key,
            version: VersionSelector::parse(version)?,
        })
    }

    #[cfg(test)]
    pub fn current(bucket: &'a str, key: &'a str) -> Self {
        Self {
            bucket,
            key,
            version: VersionSelector::Current,
        }
    }
}

pub(crate) struct DeleteTarget {
    pub key: String,
    pub version: VersionSelector,
    pub condition: ObjectCondition,
}

#[derive(Default, Debug)]
pub(crate) struct Deleted {
    pub version: Option<VersionId>,
    pub marker: bool,
    pub removed: bool,
}

pub(crate) struct VersionQuery<'a> {
    pub prefix: &'a str,
    pub delimiter: &'a str,
    pub key_marker: Option<&'a str>,
    pub version_marker: Option<VersionId>,
    pub limit: usize,
}

#[derive(Debug)]
pub(crate) enum VersionEntry {
    Prefix(String),
    Object {
        key: String,
        version: VersionId,
        latest: bool,
        modified_at: i64,
        size: i64,
        // Markers have no ETag. An empty object still has one.
        etag: Option<String>,
    },
}

pub(crate) struct VersionPage {
    pub entries: Vec<VersionEntry>,
    pub truncated: bool,
}

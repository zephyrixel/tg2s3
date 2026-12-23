//! Streaming checksums shared by HTTP uploads, part copies and completion.
use crate::request_error::RequestError;
use anyhow::{Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use crc_fast::CrcAlgorithm;
use serde::{Deserialize, Serialize};
use sha1::Sha1;
use sha2::{Digest, Sha256};
use std::sync::{Arc, OnceLock};

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
pub enum Algorithm {
    Crc32,
    Crc32c,
    Crc64nvme,
    Sha1,
    Sha256,
}

impl Algorithm {
    pub const ALL: [Self; 5] = [
        Self::Crc32,
        Self::Crc32c,
        Self::Crc64nvme,
        Self::Sha1,
        Self::Sha256,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Crc32 => "CRC32",
            Self::Crc32c => "CRC32C",
            Self::Crc64nvme => "CRC64NVME",
            Self::Sha1 => "SHA1",
            Self::Sha256 => "SHA256",
        }
    }

    pub fn parse(value: &str) -> Result<Self> {
        Self::ALL
            .into_iter()
            .find(|a| a.name().eq_ignore_ascii_case(value))
            .ok_or_else(|| RequestError::NotImplemented.into())
    }

    fn crc(self) -> Option<CrcAlgorithm> {
        match self {
            Self::Crc32 => Some(CrcAlgorithm::Crc32IsoHdlc),
            Self::Crc32c => Some(CrcAlgorithm::Crc32Iscsi),
            Self::Crc64nvme => Some(CrcAlgorithm::Crc64Nvme),
            _ => None,
        }
    }

    pub fn size(self) -> usize {
        match self {
            Self::Crc32 | Self::Crc32c => 4,
            Self::Crc64nvme => 8,
            Self::Sha1 => 20,
            Self::Sha256 => 32,
        }
    }

    pub fn decode(self, value: &str) -> Result<Vec<u8>> {
        let bytes = STANDARD
            .decode(value)
            .map_err(|_| RequestError::InvalidArgument)?;
        ensure!(bytes.len() == self.size(), RequestError::InvalidArgument);
        Ok(bytes)
    }

    fn crc_bytes(self, value: u64) -> Vec<u8> {
        value.to_be_bytes()[8 - self.size()..].to_vec()
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Kind {
    FullObject,
    Composite,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Self::FullObject => "FULL_OBJECT",
            Self::Composite => "COMPOSITE",
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ChecksumSpec {
    pub algorithm: Algorithm,
    pub kind: Kind,
}

impl ChecksumSpec {
    pub fn multipart(algorithm: Algorithm, kind: Option<Kind>) -> Result<Self> {
        let kind = kind.unwrap_or(if algorithm == Algorithm::Crc64nvme {
            Kind::FullObject
        } else {
            Kind::Composite
        });
        match kind {
            Kind::FullObject => ensure!(algorithm.crc().is_some(), RequestError::InvalidRequest),
            Kind::Composite => ensure!(
                algorithm != Algorithm::Crc64nvme,
                RequestError::InvalidRequest
            ),
        }
        Ok(Self { algorithm, kind })
    }

    /// Combine recorded part checksums without downloading any documents.
    pub(crate) fn combine<'a>(
        self,
        parts: impl ExactSizeIterator<Item = (i64, Option<&'a Checksum>)>,
    ) -> Result<Checksum> {
        let count = parts.len();
        let mut combined = 0;
        let mut composite = Hasher::new(self.algorithm);
        for (size, part) in parts {
            let checksum = part
                .filter(|c| c.spec.algorithm == self.algorithm)
                .ok_or(RequestError::InvalidPart)?;
            let digest = self.algorithm.decode(&checksum.value)?;
            match self.kind {
                Kind::FullObject => {
                    let crc = self.algorithm.crc().ok_or(RequestError::InvalidRequest)?;
                    let mut bytes = [0; 8];
                    bytes[8 - digest.len()..].copy_from_slice(&digest);
                    combined = crc_fast::checksum_combine(
                        crc,
                        combined,
                        u64::from_be_bytes(bytes),
                        size as u64,
                    );
                }
                Kind::Composite => composite.update(&digest),
            }
        }
        let value = match self.kind {
            Kind::FullObject => STANDARD.encode(self.algorithm.crc_bytes(combined)),
            Kind::Composite => format!("{}-{count}", STANDARD.encode(composite.finish())),
        };
        Ok(Checksum { spec: self, value })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Checksum {
    pub spec: ChecksumSpec,
    pub value: String,
}

enum Hasher {
    Crc(Algorithm, Box<crc_fast::Digest>),
    Sha1(Sha1),
    Sha256(Sha256),
}

impl Hasher {
    fn new(algorithm: Algorithm) -> Self {
        match algorithm {
            Algorithm::Sha1 => Self::Sha1(Sha1::new()),
            Algorithm::Sha256 => Self::Sha256(Sha256::new()),
            _ => Self::Crc(
                algorithm,
                Box::new(crc_fast::Digest::new(algorithm.crc().unwrap())),
            ),
        }
    }

    fn update(&mut self, bytes: &[u8]) {
        match self {
            Self::Crc(_, hash) => hash.update(bytes),
            Self::Sha1(hash) => hash.update(bytes),
            Self::Sha256(hash) => hash.update(bytes),
        }
    }

    fn finish(self) -> Vec<u8> {
        match self {
            Self::Crc(algorithm, hash) => algorithm.crc_bytes(hash.finalize()),
            Self::Sha1(hash) => hash.finalize().to_vec(),
            Self::Sha256(hash) => hash.finalize().to_vec(),
        }
    }
}

pub(crate) type Trailer = Arc<OnceLock<Vec<u8>>>;

pub(crate) enum Expected {
    Compute,
    Header(Vec<u8>),
    Trailer(Trailer),
}

#[derive(Default)]
pub(crate) struct Checksums {
    pub md5: Option<[u8; 16]>,
    pub signed: Option<[u8; 32]>,
    extra: Vec<(Algorithm, Hasher, Expected)>,
}

impl Checksums {
    pub fn add(&mut self, algorithm: Algorithm, expected: Expected) {
        self.extra
            .push((algorithm, Hasher::new(algorithm), expected));
    }

    pub fn algorithm(&self) -> Option<Algorithm> {
        self.extra.first().map(|item| item.0)
    }

    pub fn select(&mut self, algorithm: Algorithm) -> Result<()> {
        if let Some(requested) = self.algorithm() {
            ensure!(requested == algorithm, RequestError::InvalidRequest);
        } else {
            self.add(algorithm, Expected::Compute);
        }
        Ok(())
    }

    pub fn prepare(&mut self, algorithm: Option<Algorithm>) -> Result<()> {
        let selected = algorithm
            .or_else(|| self.algorithm())
            .unwrap_or(Algorithm::Crc64nvme);
        self.select(selected)?;
        self.prepare_signature();
        Ok(())
    }

    fn prepare_signature(&mut self) {
        if self.signed.is_some() && !self.extra.iter().any(|item| item.0 == Algorithm::Sha256) {
            self.add(Algorithm::Sha256, Expected::Compute);
        }
    }

    pub fn update(&mut self, bytes: &[u8]) {
        for (_, hash, _) in &mut self.extra {
            hash.update(bytes);
        }
    }

    pub fn verify(self, md5: &[u8]) -> Result<Option<Checksum>> {
        if self.md5.is_some_and(|expected| expected != md5) {
            bail!(RequestError::BadDigest);
        }
        let mut result = None;
        for (algorithm, hash, expected) in self.extra {
            let digest = hash.finish();
            if algorithm == Algorithm::Sha256
                && self.signed.is_some_and(|value| value[..] != digest)
            {
                bail!(RequestError::XAmzContentSHA256Mismatch);
            }
            match expected {
                Expected::Compute => {}
                Expected::Header(value) => ensure!(value == digest, RequestError::BadDigest),
                Expected::Trailer(value) => {
                    ensure!(value.get() == Some(&digest), RequestError::BadDigest)
                }
            }
            result.get_or_insert_with(|| Checksum {
                spec: ChecksumSpec {
                    algorithm,
                    kind: Kind::FullObject,
                },
                value: STANDARD.encode(digest),
            });
        }
        Ok(result)
    }

    pub fn verify_bytes(mut self, bytes: &[u8]) -> Result<()> {
        self.prepare_signature();
        self.update(bytes);
        let md5 = self.md5.map(|_| md5::Md5::digest(bytes));
        self.verify(md5.as_deref().unwrap_or_default()).map(drop)
    }
}

#[test]
fn combines_part_checksums_using_their_raw_bytes_and_lengths() -> Result<()> {
    use Algorithm::*;
    use Kind::*;
    for (algorithm, kind, expected) in [
        (Crc32, FullObject, "y/Q5Jg=="),
        (Crc32c, FullObject, "4waSgw=="),
        (Crc64nvme, FullObject, "rosUhgp5mIg="),
        (
            Sha256,
            Composite,
            "DexpLC4Bh2HCnZHIZ1962EzxCIjdbx1ce2as88c0QIg=-2",
        ),
    ] {
        let mut parts = Vec::new();
        for bytes in [b"123".as_slice(), b"456789"] {
            let mut checks = Checksums::default();
            checks.prepare(Some(algorithm))?;
            checks.update(bytes);
            parts.push((bytes.len() as i64, checks.verify(&[])?));
        }
        let spec = ChecksumSpec::multipart(algorithm, Some(kind))?;
        let combined = spec.combine(parts.iter().map(|(size, c)| (*size, c.as_ref())))?;
        assert_eq!(combined.value, expected, "{algorithm:?}");
    }
    Ok(())
}

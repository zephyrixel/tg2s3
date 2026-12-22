use crate::request_error::RequestError;
use anyhow::{Result, bail, ensure};
use md5::{Digest, Md5};
use sha1::Sha1;
use sha2::Sha256;

// Each optional checksum owns its expected value and incremental state.
// MD5 is also the ETag, so an upload always computes it exactly once.
pub(crate) enum Checksum {
    Sha256(Sha256, [u8; 32], RequestError),
    Sha1(Sha1, [u8; 20]),
    Crc32(crc::Digest<'static, u32>, [u8; 4]),
    Crc64(crc::Digest<'static, u64>, [u8; 8]),
}

#[derive(Default)]
pub(crate) struct Checksums {
    pub md5: Option<[u8; 16]>,
    pub extra: Vec<Checksum>,
}

impl Checksums {
    pub fn update(&mut self, bytes: &[u8]) {
        for checksum in &mut self.extra {
            match checksum {
                Checksum::Sha256(hash, ..) => hash.update(bytes),
                Checksum::Sha1(hash, _) => hash.update(bytes),
                Checksum::Crc32(hash, _) => hash.update(bytes),
                Checksum::Crc64(hash, _) => hash.update(bytes),
            }
        }
    }

    pub fn verify(self, md5: &[u8]) -> Result<()> {
        if self.md5.is_some_and(|expected| expected != md5) {
            bail!(RequestError::BadDigest);
        }
        for checksum in self.extra {
            let (valid, error) = match checksum {
                Checksum::Sha256(hash, expected, error) => (hash.finalize()[..] == expected, error),
                Checksum::Sha1(hash, expected) => {
                    (hash.finalize()[..] == expected, RequestError::BadDigest)
                }
                Checksum::Crc32(hash, expected) => (
                    hash.finalize().to_be_bytes() == expected,
                    RequestError::BadDigest,
                ),
                Checksum::Crc64(hash, expected) => (
                    hash.finalize().to_be_bytes() == expected,
                    RequestError::BadDigest,
                ),
            };
            ensure!(valid, error);
        }
        Ok(())
    }

    pub fn verify_bytes(mut self, bytes: &[u8]) -> Result<()> {
        self.update(bytes);
        let md5 = self.md5.map(|_| Md5::digest(bytes));
        self.verify(md5.as_deref().unwrap_or_default())
    }
}

use super::{Engine, UploadInput, download::OpenRead};
use crate::checksum::Checksums;
use crate::limits::check_size;
use crate::model::{ObjectCondition, ObjectHead, ObjectMetadata, PartRecord};
use crate::request_error::RequestError;
use anyhow::{Result, ensure};
use futures_util::TryStreamExt;
use md5::{Digest, Md5};
use std::ops::Range;

impl Engine {
    pub(crate) async fn copy_object(
        &self,
        (source_bucket, source_key, source): (&str, &str, &ObjectHead),
        bucket: &str,
        key: &str,
        mut metadata: ObjectMetadata,
        condition: &ObjectCondition,
    ) -> Result<ObjectHead> {
        let destination = self.stores.for_bucket(bucket)?;
        if source_bucket == bucket && source_key == key
            || self.stores.is_single()
            || !self
                .db
                .has_foreign_blocks(source.id, destination.id)
                .await?
        {
            return self
                .db
                .copy_object(source, bucket, key, &metadata, condition)
                .await;
        }
        self.require_bucket(bucket).await?;
        check_size(Some(source.size), self.config.max_object_size)?;
        ensure!(
            condition.allows(self.db.etag(bucket, key).await?.as_deref()),
            RequestError::PreconditionFailed
        );
        let read = self
            .open_read(source_bucket, source_key, None, |head| {
                ensure!(
                    head.generation == source.generation,
                    RequestError::PreconditionFailed
                );
                Ok(0..head.size)
            })
            .await?;
        let algorithm = source.metadata.checksum.as_ref().map(|c| c.spec.algorithm);
        let mut body = self.copy_input(read);
        body.checksums.prepare(algorithm)?;
        // A physical copy writes a new single-part representation.
        metadata.part_count = None;
        let object = self
            .put_admitted(bucket, key, body, metadata, condition)
            .await?;
        Ok(ObjectHead {
            id: object.id,
            generation: object.generation,
            size: object.size,
            etag: object.etag,
            metadata: object.metadata,
            modified_at: object.modified_at,
            part: None,
        })
    }

    // The source stream owns the transfer permit. Never acquire another
    // slot for the destination, even if only one active transfer is allowed.
    fn copy_input(&self, read: OpenRead) -> UploadInput {
        let range = &read.snapshot.range;
        let size = range.end - range.start;
        let stream = self.range_stream(read).map_err(anyhow::Error::from);
        UploadInput::new(Box::pin(stream), Some(size))
    }

    pub(crate) async fn copy_part(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        part_number: i32,
        source: (&str, &str),
        select: impl FnOnce(&ObjectHead) -> Result<Range<i64>>,
    ) -> Result<PartRecord> {
        let algorithm = self
            .part_algorithm(bucket, key, upload_id, part_number)
            .await?;
        let mut read = self.open_read(source.0, source.1, None, select).await?;
        let range = read.snapshot.range.clone();
        let size = range.end - range.start;
        check_size(Some(size), self.config.max_object_size)?;
        let head = &read.snapshot.head;
        let generation = head.generation.clone();
        // Concurrent copies of the same source must choose the same algorithm
        // even when only some ranges align with cached source parts.
        let algorithm =
            algorithm.or_else(|| head.metadata.checksum.as_ref().map(|c| c.spec.algorithm));

        let destination = self.stores.for_bucket(bucket)?;
        if read
            .snapshot
            .blocks
            .iter()
            .any(|block| block.storage_id != destination.id)
        {
            let mut body = self.copy_input(read);
            body.checksums.prepare(algorithm)?;
            return self.store_part(bucket, upload_id, part_number, body).await;
        }

        // A matching source part already has the exact MD5 and checksum.
        // Arbitrary cuts need a bounded read to hash the bytes, never a send.
        let cached = if head.metadata.part_count.is_some() {
            self.db
                .matching_part(head.id, range.start, size)
                .await?
                .map(|part| (part.etag, part.checksum))
        } else if size == head.size && !head.etag.contains('-') {
            Some((head.etag.clone(), head.metadata.checksum.clone()))
        } else {
            None
        };
        let mut blocks = std::mem::take(&mut read.snapshot.blocks);
        for (ordinal, block) in blocks.iter_mut().enumerate() {
            block.clip(&range);
            block.ordinal = ordinal as i64;
        }
        let (etag, checksum) = match cached {
            Some((etag, Some(checksum)))
                if algorithm.is_none_or(|a| a == checksum.spec.algorithm) =>
            {
                (etag, Some(checksum))
            }
            _ => {
                read.snapshot.blocks = blocks.clone();
                read.snapshot.range = 0..size;
                let mut stream = Box::pin(self.range_stream(read));
                let mut md5 = Md5::new();
                let mut checksums = Checksums::default();
                checksums.prepare(algorithm)?;
                let mut received = 0;
                while let Some(bytes) = stream.try_next().await? {
                    received += bytes.len() as i64;
                    md5.update(&bytes);
                    checksums.update(&bytes);
                }
                ensure!(received == size, "incomplete copy source");
                let digest = md5.finalize();
                (format!("{digest:x}"), checksums.verify(&digest)?)
            }
        };
        let part = PartRecord {
            upload_id: upload_id.to_owned(),
            part_number,
            etag,
            checksum,
            size,
            blocks,
        };
        self.db.save_part(&part, Some(&generation)).await?;
        Ok(part)
    }
}

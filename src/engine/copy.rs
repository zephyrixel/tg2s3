use super::Engine;
use crate::checksum::Checksums;
use crate::limits::check_size;
use crate::model::{ObjectCondition, ObjectHead, ObjectKey, PartRecord, UploadMetadata, VersionId};
use crate::request_error::RequestError;
use anyhow::{Result, ensure};
use futures_util::TryStreamExt;
use md5::{Digest, Md5};
use std::ops::Range;

impl Engine {
    pub(crate) async fn copy_object(
        &self,
        (origin, source): (ObjectKey<'_>, &ObjectHead),
        bucket: &str,
        key: &str,
        mut metadata: UploadMetadata,
        condition: &ObjectCondition,
    ) -> Result<ObjectHead> {
        let destination = self.stores.for_bucket(bucket)?;
        if self.stores.is_single()
            || !self
                .db
                .has_foreign_blocks(source.id, destination.id)
                .await?
        {
            return self
                .db
                .copy_object(source, origin.version, bucket, key, metadata, condition)
                .await;
        }
        check_size(Some(source.size), self.config.max_object_size)?;
        self.db.check_write(bucket, key, condition).await?;
        let read = self
            .open_read(origin, None, |head| {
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
        metadata.object.part_count = None;
        let tag_count = metadata.tags.len() as i32;
        let object = self
            .put_admitted(bucket, key, body, metadata, condition)
            .await?;
        Ok(ObjectHead {
            tag_count,
            id: object.id,
            generation: object.generation,
            version_id: object.version_id,
            size: object.size,
            etag: object.etag,
            metadata: object.metadata,
            modified_at: object.modified_at,
            part: None,
        })
    }

    pub(crate) async fn copy_part(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        part_number: i32,
        source: ObjectKey<'_>,
        select: impl FnOnce(&ObjectHead) -> Result<Range<i64>>,
    ) -> Result<(PartRecord, Option<VersionId>)> {
        let _lease = self.db.pin_upload(upload_id)?;
        let (destination, algorithm) = self
            .part_destination(bucket, key, upload_id, part_number)
            .await?;
        let mut read = self.open_read(source, None, select).await?;
        let range = read.snapshot.range.clone();
        let size = range.end - range.start;
        check_size(Some(size), self.config.max_object_size)?;
        let head = &read.snapshot.head;
        let source_version = head.version_id;
        let source_id = head.id;
        let generation = head.generation.clone();
        // Concurrent copies of the same source must choose the same algorithm
        // even when only some ranges align with cached source parts.
        let algorithm =
            algorithm.or_else(|| head.metadata.checksum.as_ref().map(|c| c.spec.algorithm));

        if read
            .snapshot
            .blocks
            .iter()
            .any(|block| block.storage_id != destination.id)
        {
            let mut body = self.copy_input(read);
            body.checksums.prepare(algorithm)?;
            let part = self
                .store_upload(
                    destination,
                    bucket,
                    upload_id,
                    crate::db::Part(part_number),
                    body,
                )
                .await?;
            return Ok((part, source_version));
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
        self.db
            .save_part(&part, Some((source_id, &generation)))
            .await?;
        Ok((part, source_version))
    }
}

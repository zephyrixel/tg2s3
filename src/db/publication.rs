//! Publication is the final step of the same transaction that advances any
//! local pack cursors. Only resumable parts need an intermediate manifest.
use super::Db;
use super::parts::record_object_parts;
use super::support::{insert_object_blocks, now, remove_existing_object, validate_parts_layout};
use crate::checksum::Checksum;
use crate::model::{
    BlockRef, ObjectCondition, ObjectMetadata, ObjectRecord, PartRecord, UploadRecord,
};
use crate::request_error::RequestError;
use anyhow::{Result, ensure};
use sqlx::{Any, Transaction};
use uuid::Uuid;

pub(crate) trait UploadTarget: Send + 'static {
    type Output: Send + 'static;
    fn number(&self) -> i32;
    fn publish(
        self,
        tx: &mut Transaction<'_, Any>,
        part: PartRecord,
    ) -> impl Future<Output = Result<(Self::Output, bool)>> + Send;
}

pub(crate) struct Part(pub i32);
pub(crate) struct Put {
    pub metadata: ObjectMetadata,
    pub condition: ObjectCondition,
}

impl UploadTarget for Part {
    type Output = PartRecord;

    fn number(&self) -> i32 {
        self.0
    }

    async fn publish(
        self,
        tx: &mut Transaction<'_, Any>,
        part: PartRecord,
    ) -> Result<(PartRecord, bool)> {
        let released = Db::save_part_tx(tx, &part, None).await?;
        Ok((part, released))
    }
}

impl UploadTarget for Put {
    type Output = ObjectRecord;

    fn number(&self) -> i32 {
        0
    }

    async fn publish(
        self,
        tx: &mut Transaction<'_, Any>,
        part: PartRecord,
    ) -> Result<(ObjectRecord, bool)> {
        ensure!(
            validate_parts_layout(std::slice::from_ref(&part))? == part.size,
            "invalid PUT layout"
        );
        let (bucket, key, created_at) = sqlx::query_as(
            "DELETE FROM multipart_uploads WHERE upload_id=$1 AND kind='put'
             RETURNING bucket, object_key, created_at",
        )
        .bind(&part.upload_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(RequestError::NoSuchUpload)?;

        // Only this PUT owns these staged sends. Shared pack documents have
        // already been adopted and are left alone. A failed publish rolls back both.
        if !part.blocks.is_empty() {
            sqlx::query(
                "UPDATE telegram_blocks SET staging_upload_id=NULL, state='committed'
                 WHERE staging_upload_id=$1",
            )
            .bind(&part.upload_id)
            .execute(&mut **tx)
            .await?;
        }
        let upload = UploadRecord {
            upload_id: part.upload_id.clone(),
            bucket,
            key,
            metadata: self.metadata,
            kind: "put".into(),
            created_at,
        };
        let etag = part.etag.clone();
        publish(
            tx,
            upload,
            part.size,
            &etag,
            vec![part],
            &self.condition,
            None,
        )
        .await
    }
}

impl Db {
    /// The small reservation pins the bucket and owns confirmed sends until
    /// publication. PUT metadata is only needed if the whole body succeeds.
    pub(crate) async fn reserve_put(&self, id: &str, bucket: &str, key: &str) -> Result<()> {
        let result = sqlx::query(
            "INSERT INTO multipart_uploads(upload_id,bucket,object_key,metadata_json,kind,created_at)
             SELECT $1, name, $3, '{}', 'put', unixepoch() FROM buckets WHERE name=$2",
        )
        .bind(id)
        .bind(bucket)
        .bind(key)
        .execute(&self.catalog.pool)
        .await
        .map_err(|err| super::bucket::bucket_conflict(err, RequestError::NoSuchBucket))?;
        ensure!(result.rows_affected() == 1, RequestError::NoSuchBucket);
        Ok(())
    }

    pub(crate) async fn finish_upload<T: UploadTarget>(
        &self,
        target: T,
        part: PartRecord,
        mut tx: Transaction<'_, Any>,
    ) -> Result<T::Output> {
        let (result, released) = target.publish(&mut tx, part).await?;
        tx.commit().await?;
        self.released(released);
        Ok(result)
    }

    pub(crate) async fn finish_remote<T: UploadTarget>(
        &self,
        target: T,
        part: PartRecord,
    ) -> Result<T::Output> {
        let tx = self.catalog.write().await?;
        self.finish_upload(target, part, tx).await
    }
}

pub(super) async fn publish(
    tx: &mut Transaction<'_, Any>,
    upload: UploadRecord,
    size: i64,
    etag: &str,
    parts: Vec<PartRecord>,
    condition: &ObjectCondition,
    completion: Option<(&[u8], Option<Checksum>)>,
) -> Result<(ObjectRecord, bool)> {
    let UploadRecord {
        upload_id,
        bucket,
        key,
        mut metadata,
        created_at,
        ..
    } = upload;
    metadata.checksum_spec = None;
    if let Some((_, checksum)) = &completion {
        metadata.part_count = Some(parts.len());
        metadata.checksum = checksum.clone();
    } else {
        metadata.checksum = parts.first().and_then(|part| part.checksum.clone());
    }
    let generation = Uuid::new_v4().simple().to_string();
    let released = remove_existing_object(tx, &bucket, &key, condition).await?;
    let modified_at = now();
    let object_id: i64 = sqlx::query_scalar(
        "INSERT INTO objects
             (bucket, object_key, size, etag, metadata_json, created_at, modified_at, generation)
             VALUES($1, $2, $3, $4, $5, $6, $7, $8)
             RETURNING id",
    )
    .bind(&bucket)
    .bind(&key)
    .bind(size)
    .bind(etag)
    .bind(serde_json::to_string(&metadata)?)
    .bind(created_at)
    .bind(modified_at)
    .bind(hex::decode(&generation)?)
    .fetch_one(&mut **tx)
    .await?;
    if completion.is_some() {
        record_object_parts(tx, object_id, &parts).await?;
    }
    let blocks = manifest(parts);
    insert_object_blocks(tx, object_id, &blocks).await?;
    if let Some((fingerprint, ref checksum)) = completion {
        sqlx::query(
            "INSERT INTO multipart_receipts
                 (upload_id,bucket,object_key,fingerprint,etag,completed_at,checksum_json)
                 VALUES($1,$2,$3,$4,$5,$6,$7)",
        )
        .bind(upload_id)
        .bind(&bucket)
        .bind(&key)
        .bind(fingerprint)
        .bind(etag)
        .bind(modified_at)
        .bind(checksum.as_ref().map(serde_json::to_string).transpose()?)
        .execute(&mut **tx)
        .await?;
    }
    let object = ObjectRecord {
        id: object_id,
        generation,
        bucket,
        key,
        size,
        etag: etag.to_string(),
        metadata,
        created_at,
        modified_at,
        blocks,
    };
    Ok((object, released))
}

// Logical S3 part boundaries are preserved in object_parts. Consecutive
// slices of one document only need one physical span, including for copies.
fn manifest(mut parts: Vec<PartRecord>) -> Vec<BlockRef> {
    if let [only] = parts.as_mut_slice() {
        return std::mem::take(&mut only.blocks);
    }
    let mut blocks: Vec<BlockRef> = Vec::new();
    let mut offset = 0;
    for mut block in parts.into_iter().flat_map(|part| part.blocks) {
        block.offset = offset;
        offset += block.size;
        if !blocks
            .last_mut()
            .is_some_and(|last| last.append_contiguous(&block))
        {
            block.ordinal = blocks.len() as i64;
            blocks.push(block);
        }
    }
    blocks
}

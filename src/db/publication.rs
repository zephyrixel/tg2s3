//! Publication is the final step of the same transaction that advances any
//! local pack cursors. Only resumable parts need an intermediate manifest.
use super::Db;
use super::bucket::Bucket;
use super::parts::record_object_parts;
use super::support::{insert_object_blocks, validate_parts_layout};
use super::version::NewVersion;
use crate::checksum::Checksum;
use crate::model::{
    BlockRef, ObjectCondition, ObjectRecord, PartRecord, UploadMetadata, Versioning,
};
use crate::request_error::RequestError;
use anyhow::{Context, Result, ensure};
use sqlx::{Any, Row, Transaction};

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
    pub metadata: UploadMetadata,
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
        let upload = Pending::claim(tx, &part.upload_id, Some(self.metadata))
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
            "INSERT INTO multipart_uploads(upload_id,bucket_id,object_key,metadata_json,kind,created_at)
             SELECT $1, id, $3, '{}', 'put', unixepoch() FROM buckets WHERE name=$2",
        )
        .bind(id)
        .bind(bucket)
        .bind(key)
        .execute(self.catalog.autocommit())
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

/// The upload FK pins the bucket identity. Read its *current* versioning
/// state under the same writer lock that publishes the manifest.
pub(super) struct Pending {
    upload_id: String,
    bucket: Bucket,
    name: String,
    key: String,
    metadata: UploadMetadata,
    created_at: i64,
    order: Option<i64>,
}

impl Pending {
    // A PUT owns no part spans. Consume its reservation and read the bucket
    // state in one statement, rolling both back if publication fails.
    // Multipart spans must stay live until the object manifest references them.
    pub(super) async fn claim(
        tx: &mut Transaction<'_, Any>,
        id: &str,
        put_metadata: Option<UploadMetadata>,
    ) -> Result<Option<Self>> {
        let sql = if put_metadata.is_some() {
            "DELETE FROM multipart_uploads WHERE upload_id=$1 AND kind='put'
             RETURNING bucket_id, object_key, created_at, sort_order,
                 (SELECT name FROM buckets WHERE id=bucket_id) AS name,
                 (SELECT versioning FROM buckets WHERE id=bucket_id) AS versioning,
                 (SELECT last_order FROM buckets WHERE id=bucket_id) AS last_order"
        } else {
            "SELECT u.bucket_id, b.name, b.versioning, b.last_order, u.object_key,
                    u.metadata_json, u.created_at, u.sort_order
             FROM multipart_uploads u JOIN buckets b ON b.id=u.bucket_id
             WHERE u.upload_id=$1"
        };
        let row = sqlx::query(sql).bind(id).fetch_optional(&mut **tx).await?;
        row.map(|r| {
            Ok(Self {
                upload_id: id.to_owned(),
                bucket: Bucket {
                    id: r.get("bucket_id"),
                    last_order: r.get("last_order"),
                    versioning: Versioning::from_status(r.try_get("versioning")?)?,
                },
                name: r.get("name"),
                key: r.get("object_key"),
                metadata: match put_metadata {
                    Some(metadata) => metadata,
                    None => serde_json::from_str(r.get("metadata_json"))
                        .context("decode upload metadata")?,
                },
                created_at: r.get("created_at"),
                order: r.get("sort_order"),
            })
        })
        .transpose()
    }
}

pub(super) async fn publish(
    tx: &mut Transaction<'_, Any>,
    upload: Pending,
    size: i64,
    etag: &str,
    parts: Vec<PartRecord>,
    condition: &ObjectCondition,
    completion: Option<(&[u8], Option<Checksum>)>,
) -> Result<(ObjectRecord, bool)> {
    let Pending {
        upload_id,
        bucket,
        name,
        key,
        mut metadata,
        created_at,
        order,
    } = upload;
    if let Some((_, checksum)) = &completion {
        metadata.object.part_count = Some(parts.len());
        metadata.object.checksum = checksum.clone();
    } else {
        metadata.object.checksum = parts.first().and_then(|part| part.checksum.clone());
    }
    let published = bucket
        .publish(
            tx,
            NewVersion {
                key: &key,
                created_at,
                size,
                etag: Some(etag),
                metadata: &metadata,
                condition,
                upload_order: order,
                reuse_null: None,
            },
        )
        .await?;
    let object_id = published.id;
    let modified_at = published.modified_at;
    if completion.is_some() {
        record_object_parts(tx, object_id, &parts).await?;
    }
    let blocks = manifest(parts);
    insert_object_blocks(tx, object_id, &blocks).await?;
    if let Some((fingerprint, ref checksum)) = completion {
        sqlx::query(
            "INSERT INTO multipart_receipts
                 (upload_id,bucket_id,object_key,fingerprint,etag,completed_at,checksum_json,version_id)
                 VALUES($1,$2,$3,$4,$5,$6,$7,$8)",
        )
        .bind(&upload_id)
        .bind(bucket.id)
        .bind(&key)
        .bind(fingerprint)
        .bind(etag)
        .bind(modified_at)
        .bind(checksum.as_ref().map(serde_json::to_string).transpose()?)
        .bind(published.version_id.map(|id| id.to_string()))
        .execute(&mut **tx)
        .await?;
    }
    let object = ObjectRecord {
        id: object_id,
        generation: published.generation,
        version_id: published.version_id,
        bucket: name,
        key,
        size,
        etag: etag.to_string(),
        metadata: metadata.object,
        created_at,
        modified_at,
        blocks,
    };
    Ok((object, published.released))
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

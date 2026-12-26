use super::Db;
use crate::request_error::RequestError;
use anyhow::Result;
use std::collections::HashMap;
use std::sync::Mutex;

pub(super) const RECEIPT_TTL: i64 = 7 * 86400;

/// Shared leases count in-flight part uploads, copies and completions.
/// A zero count reserves an idle upload for the expiry transaction.
#[derive(Default)]
pub(super) struct UploadLeases(Mutex<HashMap<String, usize>>);

pub(crate) struct UploadLease<'a> {
    leases: &'a UploadLeases,
    id: &'a str,
}

impl Drop for UploadLease<'_> {
    fn drop(&mut self) {
        let mut active = self.leases.0.lock().expect("upload leases poisoned");
        let count = active.get_mut(self.id).expect("registered upload");
        if *count > 1 {
            *count -= 1;
        } else {
            active.remove(self.id);
        }
    }
}

impl Db {
    pub(crate) fn pin_upload<'a>(&'a self, id: &'a str) -> Result<UploadLease<'a>> {
        let mut active = self.uploads.0.lock().expect("upload leases poisoned");
        match active.get_mut(id) {
            Some(0) => return Err(RequestError::NoSuchUpload.into()),
            Some(count) => *count += 1,
            None => {
                active.insert(id.to_owned(), 1);
            }
        }
        Ok(UploadLease {
            leases: &self.uploads,
            id,
        })
    }

    fn reserve_expiry<'a>(&'a self, id: &'a str) -> Option<UploadLease<'a>> {
        let mut active = self.uploads.0.lock().expect("upload leases poisoned");
        if active.contains_key(id) {
            return None;
        }
        active.insert(id.to_owned(), 0);
        Some(UploadLease {
            leases: &self.uploads,
            id,
        })
    }

    pub(crate) async fn expire_receipts(&self, now: i64, limit: usize) -> Result<usize> {
        let deleted = sqlx::query(
            "DELETE FROM multipart_receipts WHERE upload_id IN (
                 SELECT upload_id FROM multipart_receipts WHERE completed_at <= $1
                 ORDER BY completed_at LIMIT $2)",
        )
        .bind(now - RECEIPT_TTL)
        .bind(limit as i64)
        .execute(self.catalog.autocommit())
        .await?;
        Ok(deleted.rows_affected() as usize)
    }

    pub(crate) async fn expire_uploads(&self, now: i64, limit: usize) -> Result<usize> {
        // Look past busy uploads even with a one-item maintenance budget.
        let busy = self.uploads.0.lock().expect("upload leases poisoned").len();
        let ids = sqlx::query_scalar::<_, String>(
            "SELECT upload_id FROM multipart_uploads
             WHERE kind = 'multipart' AND expires_at <= $1
             ORDER BY expires_at, upload_id LIMIT $2",
        )
        .bind(now)
        .bind((limit + busy) as i64)
        .fetch_all(&self.catalog.pool)
        .await?;
        let mut count = 0;
        for id in ids {
            if let Some(_lease) = self.reserve_expiry(&id)
                && self.remove_upload(&id, Some(now)).await?
            {
                count += 1;
                if count == limit {
                    break;
                }
            }
        }
        Ok(count)
    }
}

DROP INDEX idx_live_multipart_listing;

CREATE INDEX idx_live_multipart_listing
    ON multipart_uploads(bucket, object_key, created_at, upload_id)
    WHERE kind = 'multipart';

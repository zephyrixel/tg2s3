ALTER TABLE multipart_parts ADD COLUMN modified_at INTEGER;

CREATE INDEX idx_live_multipart_listing
    ON multipart_uploads(bucket, object_key, upload_id)
    WHERE kind = 'multipart';

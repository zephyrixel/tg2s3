-- The UNIQUE(bucket, object_key) and PRIMARY KEY(object_id, ordinal)
-- constraints already provide these ordering indexes.
DROP INDEX IF EXISTS idx_objects_listing;
DROP INDEX IF EXISTS idx_object_blocks;

-- Seek to the block containing the first requested byte.
CREATE INDEX idx_object_block_offsets ON object_blocks(object_id, byte_offset);
CREATE INDEX idx_upload_expiry ON multipart_uploads(created_at);
CREATE INDEX idx_staging_owner ON telegram_blocks(staging_upload_id)
    WHERE staging_upload_id IS NOT NULL;

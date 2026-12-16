-- No foreign key to multipart_uploads: an unknown remote write must remain
-- visible even if its S3 request is aborted or expires.
CREATE TABLE telegram_upload_attempts (
    attempt_id TEXT PRIMARY KEY,
    upload_id TEXT NOT NULL,
    part_number INTEGER NOT NULL,
    ordinal INTEGER NOT NULL,
    backend TEXT NOT NULL,
    chat_id INTEGER NOT NULL,
    size INTEGER NOT NULL CHECK (size > 0),
    created_at INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('sending', 'unknown'))
);

ALTER TABLE telegram_blocks ADD COLUMN staging_upload_id TEXT;

CREATE TABLE multipart_receipts (
    upload_id TEXT PRIMARY KEY,
    bucket TEXT NOT NULL,
    object_key TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    etag TEXT NOT NULL,
    completed_at INTEGER NOT NULL
);

CREATE INDEX idx_multipart_receipts_expiry ON multipart_receipts(completed_at);

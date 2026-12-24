-- Rebuild each parent with its children. Keep foreign keys enabled and keep
-- the ownership triggers out of the data copy (no spurious GC jobs).
DROP VIEW readable_blocks;
DROP VIEW reclaimable_blocks;
DROP VIEW unowned_blocks;
DROP TRIGGER part_span_added;
DROP TRIGGER part_span_removed;
DROP TRIGGER object_span_added;
DROP TRIGGER object_span_removed;

-- Reuse pages from obsolete indexes during the rebuild. A copy source is
-- verified by (id, generation), so generation needs no independent index.
DROP INDEX idx_objects_generation;
DROP INDEX idx_object_block_offsets;
DROP INDEX idx_object_blocks_block;
DROP INDEX idx_object_part_offsets;
DROP INDEX idx_multipart_part_blocks_block;
DROP INDEX idx_multipart_receipts_expiry;

CREATE TABLE new_objects (
    id INTEGER PRIMARY KEY,
    bucket TEXT NOT NULL,
    object_key TEXT NOT NULL,
    size INTEGER NOT NULL,
    etag TEXT NOT NULL,
    metadata_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    modified_at INTEGER NOT NULL,
    generation BLOB NOT NULL,
    UNIQUE(bucket, object_key)
);
-- Metadata contains optional fields and a string-to-string user map.
-- Merging into {} omits null fields without altering the actual strings.
INSERT INTO new_objects
SELECT id, bucket, object_key, size, etag,
       CASE WHEN json_extract(metadata_json, '$.user') = '{}'
            THEN json_remove(json_patch('{}', metadata_json), '$.user')
            ELSE json_patch('{}', metadata_json) END,
       created_at, modified_at, unhex(generation)
FROM objects;

-- A nonempty span has a unique byte position. One tree serves ordered
-- reads and range seeks. The reverse index is needed for last-owner GC.
CREATE TABLE new_object_blocks (
    object_id INTEGER NOT NULL REFERENCES new_objects(id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL,
    block_id INTEGER NOT NULL REFERENCES telegram_blocks(id),
    byte_offset INTEGER NOT NULL,
    size INTEGER NOT NULL,
    document_offset INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(object_id, byte_offset)
) WITHOUT ROWID;
INSERT INTO new_object_blocks
SELECT object_id, ordinal, block_id, byte_offset, size, document_offset FROM object_blocks;

CREATE TABLE new_object_parts (
    object_id INTEGER NOT NULL REFERENCES new_objects(id) ON DELETE CASCADE,
    part_number INTEGER NOT NULL,
    byte_offset INTEGER NOT NULL,
    size INTEGER NOT NULL,
    etag TEXT NOT NULL,
    checksum_json TEXT,
    PRIMARY KEY(object_id, part_number)
) WITHOUT ROWID;
INSERT INTO new_object_parts
SELECT object_id, part_number, byte_offset, size, etag, checksum_json FROM object_parts;

DROP TABLE object_blocks;
DROP TABLE object_parts;
DROP TABLE objects;
ALTER TABLE new_objects RENAME TO objects;
ALTER TABLE new_object_blocks RENAME TO object_blocks;
ALTER TABLE new_object_parts RENAME TO object_parts;
CREATE INDEX idx_object_blocks_block ON object_blocks(block_id);
CREATE INDEX idx_object_part_offsets ON object_parts(object_id, byte_offset);

-- Only the parent needs the S3 upload ID. Spans and their reverse index
-- use a small local part ID, including when a part spans many documents.
CREATE TABLE new_multipart_parts (
    id INTEGER PRIMARY KEY,
    upload_id TEXT NOT NULL REFERENCES multipart_uploads(upload_id) ON DELETE CASCADE,
    part_number INTEGER NOT NULL,
    size INTEGER NOT NULL,
    etag TEXT NOT NULL,
    modified_at INTEGER,
    checksum_json TEXT,
    UNIQUE(upload_id, part_number)
);
INSERT INTO new_multipart_parts
SELECT rowid, upload_id, part_number, size, etag, modified_at, checksum_json FROM multipart_parts;

CREATE TABLE new_multipart_part_blocks (
    part_id INTEGER NOT NULL REFERENCES new_multipart_parts(id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL,
    block_id INTEGER NOT NULL REFERENCES telegram_blocks(id),
    byte_offset INTEGER NOT NULL,
    size INTEGER NOT NULL,
    document_offset INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(part_id, ordinal)
) WITHOUT ROWID;
INSERT INTO new_multipart_part_blocks
SELECT (SELECT m.rowid FROM multipart_parts m
        WHERE m.upload_id = b.upload_id AND m.part_number = b.part_number),
       ordinal, block_id, byte_offset, size, document_offset
FROM multipart_part_blocks b;

DROP TABLE multipart_part_blocks;
DROP TABLE multipart_parts;
ALTER TABLE new_multipart_parts RENAME TO multipart_parts;
ALTER TABLE new_multipart_part_blocks RENAME TO multipart_part_blocks;
CREATE INDEX idx_multipart_part_blocks_block ON multipart_part_blocks(block_id);

CREATE TABLE new_multipart_receipts (
    upload_id TEXT PRIMARY KEY,
    bucket TEXT NOT NULL,
    object_key TEXT NOT NULL,
    fingerprint BLOB NOT NULL,
    etag TEXT NOT NULL,
    completed_at INTEGER NOT NULL,
    checksum_json TEXT
) WITHOUT ROWID;
INSERT INTO new_multipart_receipts
SELECT upload_id, bucket, object_key, unhex(fingerprint), etag, completed_at, checksum_json
FROM multipart_receipts;
DROP TABLE multipart_receipts;
ALTER TABLE new_multipart_receipts RENAME TO multipart_receipts;
CREATE INDEX idx_multipart_receipts_expiry ON multipart_receipts(completed_at);

-- Grammers uses the decimal document ID as its public unique ID. Preserve
-- any other form (especially opaque Bot API IDs) exactly as supplied.
UPDATE telegram_blocks SET file_unique_id=''
WHERE backend='grammers' AND file_unique_id=CAST(document_id AS TEXT);

-- Committed documents rarely change. Keep them out of staging scans.
DROP INDEX idx_staged_blocks;
CREATE INDEX idx_staged_blocks ON telegram_blocks(created_at) WHERE state = 'staged';
DROP INDEX idx_multipart_bucket;
CREATE INDEX idx_multipart_bucket ON multipart_uploads(bucket);
DROP INDEX idx_pack_due;
CREATE INDEX idx_pack_due ON local_packs(status, retry_at);
-- Pending work is ordered by deadline, blocked work by block_id (existing
-- idx_gc_blocked). A local job cannot enter the remote retry loop.
DROP INDEX idx_gc_queue;
CREATE INDEX idx_gc_pending ON gc_queue(next_attempt) WHERE state = 'pending';
CREATE INDEX idx_gc_local ON gc_queue(block_id) WHERE state = 'local';

-- A remote read should never need a lookup in the pack directory.
CREATE VIEW readable_blocks AS
SELECT b.*, CASE WHEN b.message_id IS NULL
    THEN (SELECT token FROM local_packs WHERE block_id=b.id) END AS local_token
FROM telegram_blocks b;

CREATE VIEW unowned_blocks AS
SELECT b.* FROM telegram_blocks b
WHERE b.staging_upload_id IS NULL
  AND NOT EXISTS (SELECT 1 FROM object_blocks WHERE block_id = b.id)
  AND NOT EXISTS (SELECT 1 FROM multipart_part_blocks WHERE block_id = b.id);

CREATE VIEW reclaimable_blocks AS
SELECT b.* FROM unowned_blocks b
WHERE b.message_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM local_packs p WHERE p.block_id = b.id);

CREATE TRIGGER part_span_added AFTER INSERT ON multipart_part_blocks BEGIN
    UPDATE telegram_blocks SET staging_upload_id =
        CASE WHEN staging_upload_id = (SELECT upload_id FROM multipart_parts WHERE id = NEW.part_id)
             THEN NULL ELSE RAISE(ABORT, 'block belongs to another upload') END
        WHERE id = NEW.block_id AND staging_upload_id IS NOT NULL;
    DELETE FROM gc_queue WHERE block_id = NEW.block_id;
END;

CREATE TRIGGER object_span_added AFTER INSERT ON object_blocks BEGIN
    SELECT RAISE(ABORT, 'cannot publish a queued block')
        WHERE EXISTS (SELECT 1 FROM gc_queue WHERE block_id = NEW.block_id);
    UPDATE telegram_blocks SET state =
        CASE WHEN staging_upload_id IS NULL THEN 'committed'
             ELSE RAISE(ABORT, 'block belongs to another upload') END
        WHERE id = NEW.block_id AND state = 'staged';
END;

CREATE TRIGGER part_span_removed AFTER DELETE ON multipart_part_blocks BEGIN
    INSERT OR IGNORE INTO gc_queue(block_id, next_attempt, state)
        SELECT id, unixepoch(), CASE WHEN message_id IS NULL THEN 'local' ELSE 'pending' END
        FROM unowned_blocks WHERE id = OLD.block_id;
END;

CREATE TRIGGER object_span_removed AFTER DELETE ON object_blocks BEGIN
    INSERT OR IGNORE INTO gc_queue(block_id, next_attempt, state)
        SELECT id, unixepoch(), CASE WHEN message_id IS NULL THEN 'local' ELSE 'pending' END
        FROM unowned_blocks WHERE id = OLD.block_id;
END;

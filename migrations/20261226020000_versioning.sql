-- Rebuild the foreign-key trees with ownership triggers disabled during
-- the copy. A migration must never enqueue or send a Telegram message.
DROP VIEW readable_blocks;
DROP VIEW reclaimable_blocks;
DROP VIEW unowned_blocks;
DROP TRIGGER part_span_added;
DROP TRIGGER part_span_removed;
DROP TRIGGER object_span_added;
DROP TRIGGER object_span_removed;
DROP TRIGGER release_multipart_pack;

ALTER TABLE buckets RENAME TO old_buckets;
CREATE TABLE buckets (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL UNIQUE,
    created_at INTEGER NOT NULL,
    versioning TEXT CHECK (versioning IN ('Enabled','Suspended')),
    last_order INTEGER NOT NULL DEFAULT 0
);
INSERT INTO buckets(name, created_at) SELECT name, created_at FROM old_buckets;

CREATE TABLE new_objects (
    id INTEGER PRIMARY KEY,
    bucket_id INTEGER NOT NULL REFERENCES buckets(id),
    object_key TEXT NOT NULL,
    size INTEGER NOT NULL,
    etag TEXT,
    metadata_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    modified_at INTEGER NOT NULL,
    generation BLOB NOT NULL,
    numbered INTEGER NOT NULL DEFAULT 0 CHECK (numbered IN (0,1)),
    is_marker INTEGER NOT NULL DEFAULT 0 CHECK (is_marker IN (0,1)),
    sort_order INTEGER NOT NULL DEFAULT 0,
    noncurrent_since INTEGER,
    CHECK ((is_marker=1 AND size=0 AND etag IS NULL) OR (is_marker=0 AND etag IS NOT NULL))
);
INSERT INTO new_objects(id, bucket_id, object_key, size, etag, metadata_json, created_at, modified_at, generation)
SELECT id, (SELECT id FROM buckets WHERE name=objects.bucket), object_key,
       size, etag, metadata_json, created_at, modified_at, generation FROM objects;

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

CREATE TABLE new_multipart_uploads (
    upload_id TEXT PRIMARY KEY,
    bucket_id INTEGER NOT NULL REFERENCES buckets(id),
    object_key TEXT NOT NULL,
    metadata_json TEXT NOT NULL,
    kind TEXT NOT NULL DEFAULT 'multipart',
    created_at INTEGER NOT NULL,
    expires_at INTEGER,
    target_storage_id INTEGER REFERENCES telegram_storage_binding(id),
    sort_order INTEGER
);
INSERT INTO new_multipart_uploads
SELECT upload_id, (SELECT id FROM buckets WHERE name=multipart_uploads.bucket), object_key,
       metadata_json, kind, created_at, expires_at, target_storage_id, NULL FROM multipart_uploads;

CREATE TABLE new_multipart_parts (
    id INTEGER PRIMARY KEY,
    upload_id TEXT NOT NULL REFERENCES new_multipart_uploads(upload_id) ON DELETE CASCADE,
    part_number INTEGER NOT NULL,
    size INTEGER NOT NULL,
    etag TEXT NOT NULL,
    modified_at INTEGER,
    checksum_json TEXT,
    UNIQUE(upload_id, part_number)
);
INSERT INTO new_multipart_parts SELECT * FROM multipart_parts;
CREATE TABLE new_multipart_part_blocks (
    part_id INTEGER NOT NULL REFERENCES new_multipart_parts(id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL,
    block_id INTEGER NOT NULL REFERENCES telegram_blocks(id),
    byte_offset INTEGER NOT NULL,
    size INTEGER NOT NULL,
    document_offset INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(part_id, ordinal)
) WITHOUT ROWID;
INSERT INTO new_multipart_part_blocks SELECT * FROM multipart_part_blocks;

DROP TABLE multipart_part_blocks;
DROP TABLE multipart_parts;
DROP TABLE multipart_uploads;
ALTER TABLE new_multipart_uploads RENAME TO multipart_uploads;
ALTER TABLE new_multipart_parts RENAME TO multipart_parts;
ALTER TABLE new_multipart_part_blocks RENAME TO multipart_part_blocks;
CREATE INDEX idx_multipart_part_blocks_block ON multipart_part_blocks(block_id);
CREATE INDEX idx_upload_expiry ON multipart_uploads(expires_at, upload_id) WHERE kind='multipart';
CREATE INDEX idx_upload_target ON multipart_uploads(target_storage_id, expires_at) WHERE target_storage_id IS NOT NULL;

CREATE TABLE new_bucket_cors (
    bucket_id INTEGER PRIMARY KEY REFERENCES buckets(id) ON DELETE CASCADE,
    configuration_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
INSERT INTO new_bucket_cors
SELECT b.id, c.configuration_json, c.created_at, c.updated_at FROM bucket_cors c JOIN buckets b ON b.name=c.bucket;
DROP TABLE bucket_cors;
ALTER TABLE new_bucket_cors RENAME TO bucket_cors;

CREATE TABLE new_multipart_receipts (
    upload_id TEXT PRIMARY KEY,
    bucket_id INTEGER NOT NULL REFERENCES buckets(id) ON DELETE CASCADE,
    object_key TEXT NOT NULL,
    fingerprint BLOB NOT NULL,
    etag TEXT NOT NULL,
    completed_at INTEGER NOT NULL,
    checksum_json TEXT,
    version_id TEXT
) WITHOUT ROWID;
-- Legacy receipts carry only a name. Same-second ownership is ambiguous.
INSERT INTO new_multipart_receipts
SELECT r.upload_id, b.id, r.object_key, r.fingerprint, r.etag, r.completed_at, r.checksum_json, NULL
FROM multipart_receipts r JOIN buckets b ON b.name=r.bucket AND r.completed_at>b.created_at
    AND r.completed_at>unixepoch()-604800;
DROP TABLE multipart_receipts;
ALTER TABLE new_multipart_receipts RENAME TO multipart_receipts;
CREATE INDEX idx_multipart_receipts_expiry ON multipart_receipts(completed_at);

CREATE TABLE new_local_packs (
    block_id INTEGER PRIMARY KEY REFERENCES telegram_blocks(id),
    token TEXT NOT NULL UNIQUE,
    bucket_id INTEGER REFERENCES buckets(id) ON DELETE SET NULL,
    lane TEXT NOT NULL,
    entries INTEGER NOT NULL,
    deadline_ms INTEGER NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('open','ready','unknown','failed','retired')),
    attempts INTEGER NOT NULL DEFAULT 0,
    retry_at INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    attempt_id TEXT,
    expires_ms INTEGER
);
INSERT INTO new_local_packs
SELECT p.block_id, p.token, b.id, p.lane, p.entries, p.deadline_ms, p.status, p.attempts,
       p.retry_at, p.last_error, p.attempt_id, p.expires_ms
FROM local_packs p LEFT JOIN buckets b ON b.name=p.bucket;
DROP TABLE local_packs;
ALTER TABLE new_local_packs RENAME TO local_packs;
CREATE UNIQUE INDEX idx_pack_attempt ON local_packs(attempt_id) WHERE attempt_id IS NOT NULL;
CREATE INDEX idx_pack_deadline ON local_packs(deadline_ms) WHERE status = 'open';
CREATE INDEX idx_pack_due ON local_packs(status, retry_at);
DROP TABLE old_buckets;

-- One current row (which can be a marker), and at most one null version.
-- The immutable generation of a numbered version doubles as its public ID.
CREATE UNIQUE INDEX current_version ON objects(bucket_id, object_key) WHERE noncurrent_since IS NULL;
-- Avoid scanning a deleted namespace when listing only live keys.
CREATE INDEX visible_keys ON objects(bucket_id, object_key) WHERE noncurrent_since IS NULL AND is_marker=0;
CREATE UNIQUE INDEX null_version ON objects(bucket_id, object_key) WHERE numbered = 0;
CREATE UNIQUE INDEX numbered_id ON objects(generation) WHERE numbered = 1;
CREATE UNIQUE INDEX version_listing ON objects(bucket_id, object_key, sort_order);

CREATE INDEX idx_multipart_bucket ON multipart_uploads(bucket_id);
CREATE INDEX idx_live_multipart_listing ON multipart_uploads(bucket_id, object_key, created_at, upload_id)
    WHERE kind = 'multipart';
CREATE INDEX idx_receipt_bucket ON multipart_receipts(bucket_id);
CREATE UNIQUE INDEX idx_pack_owner ON local_packs(bucket_id, lane) WHERE status = 'open' AND lane <> '';
CREATE INDEX idx_pack_bucket ON local_packs(bucket_id) WHERE bucket_id IS NOT NULL;

-- Leave a position after each initiation for subsequent unversioned writes.
WITH ordered AS (
    SELECT upload_id, 1 - 2 * row_number() OVER (PARTITION BY bucket_id ORDER BY created_at, upload_id) AS pos
    FROM multipart_uploads WHERE kind = 'multipart'
)
UPDATE multipart_uploads SET sort_order = ordered.pos
FROM ordered WHERE multipart_uploads.upload_id = ordered.upload_id;
UPDATE buckets SET last_order = r.pos - 1 FROM (
    SELECT bucket_id, min(sort_order) AS pos FROM multipart_uploads
    WHERE kind = 'multipart' GROUP BY bucket_id
) r WHERE buckets.id = r.bucket_id;

-- A legacy PUT can be newer than an upload that is still in flight.
-- If timestamps tie, preserve the existing null version as the baseline.
UPDATE objects SET sort_order = prior.pos FROM (
    SELECT o.id, min(u.sort_order) - 1 AS pos
    FROM multipart_uploads u JOIN objects o
      ON o.bucket_id=u.bucket_id AND o.object_key=u.object_key
    WHERE u.kind='multipart' AND u.created_at<o.modified_at
    GROUP BY o.id
) prior WHERE objects.id=prior.id;

-- An orphaned pack may predate a same-name bucket. Only reuse a pack
-- whose ownership is confirmed by a live object or part in this bucket.
UPDATE local_packs AS p SET bucket_id = NULL
WHERE p.bucket_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM object_blocks ob JOIN objects o ON o.id=ob.object_id
                  WHERE ob.block_id=p.block_id AND o.bucket_id=p.bucket_id)
  AND NOT EXISTS (SELECT 1 FROM multipart_part_blocks pb JOIN multipart_parts m ON m.id=pb.part_id
                  JOIN multipart_uploads u ON u.upload_id=m.upload_id
                  WHERE pb.block_id=p.block_id AND u.bucket_id=p.bucket_id);

CREATE TRIGGER release_multipart_pack AFTER DELETE ON multipart_uploads
WHEN OLD.kind = 'multipart' BEGIN
    UPDATE local_packs SET lane = ''
    WHERE bucket_id = OLD.bucket_id AND lane = OLD.upload_id AND status = 'open';
END;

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

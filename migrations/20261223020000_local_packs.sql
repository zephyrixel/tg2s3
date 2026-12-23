-- Keep the original block IDs and every referencing span. SQLite cannot
-- make a column nullable in place. Rebuild dependent tables with FKs on.
DROP VIEW reclaimable_blocks;
DROP TRIGGER part_span_added;
DROP TRIGGER object_span_added;
DROP TRIGGER part_span_removed;
DROP TRIGGER object_span_removed;

CREATE TABLE new_telegram_blocks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id INTEGER NOT NULL,
    message_id INTEGER,
    file_id TEXT,
    file_unique_id TEXT NOT NULL DEFAULT '',
    size INTEGER NOT NULL,
    message_date INTEGER,
    state TEXT NOT NULL DEFAULT 'staged',
    created_at INTEGER NOT NULL,
    backend TEXT NOT NULL DEFAULT 'bot_api',
    document_id INTEGER,
    staging_upload_id TEXT,
    storage_id INTEGER NOT NULL DEFAULT 0,
    UNIQUE(chat_id, message_id),
    CHECK ((message_id IS NULL) = (file_id IS NULL) AND (message_id IS NULL) = (message_date IS NULL))
);
INSERT INTO new_telegram_blocks
SELECT id, chat_id, message_id, file_id, file_unique_id, size, message_date,
       state, created_at, backend, document_id, staging_upload_id, storage_id
FROM telegram_blocks;

CREATE TABLE new_object_blocks (
    object_id INTEGER NOT NULL REFERENCES objects(id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL,
    block_id INTEGER NOT NULL REFERENCES new_telegram_blocks(id),
    byte_offset INTEGER NOT NULL,
    size INTEGER NOT NULL,
    document_offset INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(object_id, ordinal)
);
INSERT INTO new_object_blocks
SELECT object_id, ordinal, block_id, byte_offset, size, document_offset
FROM object_blocks;

CREATE TABLE new_multipart_part_blocks (
    upload_id TEXT NOT NULL,
    part_number INTEGER NOT NULL,
    ordinal INTEGER NOT NULL,
    block_id INTEGER NOT NULL REFERENCES new_telegram_blocks(id),
    byte_offset INTEGER NOT NULL,
    size INTEGER NOT NULL,
    document_offset INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(upload_id, part_number, ordinal),
    FOREIGN KEY(upload_id, part_number) REFERENCES multipart_parts(upload_id, part_number) ON DELETE CASCADE
);
INSERT INTO new_multipart_part_blocks
SELECT upload_id, part_number, ordinal, block_id, byte_offset, size, document_offset
FROM multipart_part_blocks;

CREATE TABLE new_gc_queue (
    block_id INTEGER PRIMARY KEY REFERENCES new_telegram_blocks(id) ON DELETE CASCADE,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt INTEGER NOT NULL,
    last_error TEXT,
    state TEXT NOT NULL DEFAULT 'pending',
    reason TEXT
);
INSERT INTO new_gc_queue
SELECT block_id, attempts, next_attempt, last_error, state, reason
FROM gc_queue;

DROP TABLE gc_queue;
DROP TABLE multipart_part_blocks;
DROP TABLE object_blocks;
DROP TABLE telegram_blocks;
ALTER TABLE new_telegram_blocks RENAME TO telegram_blocks;
ALTER TABLE new_object_blocks RENAME TO object_blocks;
ALTER TABLE new_multipart_part_blocks RENAME TO multipart_part_blocks;
ALTER TABLE new_gc_queue RENAME TO gc_queue;
CREATE INDEX idx_staged_blocks ON telegram_blocks(state, created_at);
CREATE INDEX idx_staging_owner ON telegram_blocks(staging_upload_id)
    WHERE staging_upload_id IS NOT NULL;
CREATE INDEX idx_block_storage ON telegram_blocks(storage_id, backend);
CREATE INDEX idx_object_blocks_block
    ON object_blocks(block_id);
CREATE INDEX idx_object_block_offsets ON object_blocks(object_id, byte_offset);
CREATE INDEX idx_multipart_part_blocks_block
    ON multipart_part_blocks(block_id);
CREATE INDEX idx_gc_queue ON gc_queue(state, next_attempt);
CREATE INDEX idx_gc_blocked ON gc_queue(block_id) WHERE state = 'blocked';

-- A pack is an append-only physical document. The catalog size is the
-- durable prefix. Retired files may still be pinned by local snapshots.
CREATE INDEX idx_local_blocks ON telegram_blocks(id) WHERE message_id IS NULL;
CREATE TABLE local_packs (
    block_id INTEGER PRIMARY KEY REFERENCES telegram_blocks(id),
    token TEXT NOT NULL UNIQUE,
    bucket TEXT NOT NULL,
    lane TEXT NOT NULL,
    entries INTEGER NOT NULL,
    deadline_ms INTEGER NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('open','ready','unknown','failed','retired')),
    attempts INTEGER NOT NULL DEFAULT 0,
    retry_at INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    attempt_id TEXT
);
CREATE UNIQUE INDEX idx_open_pack ON local_packs(bucket, lane) WHERE status = 'open';
CREATE UNIQUE INDEX idx_pack_attempt ON local_packs(attempt_id) WHERE attempt_id IS NOT NULL;
CREATE INDEX idx_pack_due ON local_packs(status, retry_at, block_id);
CREATE INDEX idx_pack_deadline ON local_packs(deadline_ms) WHERE status = 'open';

CREATE VIEW readable_blocks AS
SELECT b.*, CASE WHEN b.message_id IS NULL THEN p.token END AS local_token
FROM telegram_blocks b LEFT JOIN local_packs p ON p.block_id = b.id;

CREATE VIEW unowned_blocks AS
SELECT b.* FROM telegram_blocks b
WHERE b.staging_upload_id IS NULL
  AND NOT EXISTS (SELECT 1 FROM object_blocks WHERE block_id = b.id)
  AND NOT EXISTS (SELECT 1 FROM multipart_part_blocks WHERE block_id = b.id);

-- Only the pack worker can discard a local file. Telegram GC takes over
-- after the last local lease and file have been released.
CREATE VIEW reclaimable_blocks AS
SELECT b.* FROM unowned_blocks b
WHERE b.message_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM local_packs p WHERE p.block_id = b.id);

CREATE TRIGGER part_span_added AFTER INSERT ON multipart_part_blocks BEGIN
    UPDATE telegram_blocks SET staging_upload_id =
        CASE WHEN staging_upload_id = NEW.upload_id THEN NULL
             ELSE RAISE(ABORT, 'block belongs to another upload') END
        WHERE id = NEW.block_id AND staging_upload_id IS NOT NULL;
    DELETE FROM gc_queue WHERE block_id = NEW.block_id;
END;

CREATE TRIGGER object_span_added AFTER INSERT ON object_blocks BEGIN
    SELECT RAISE(ABORT, 'cannot publish a queued block')
        WHERE EXISTS (SELECT 1 FROM gc_queue WHERE block_id = NEW.block_id);
    UPDATE telegram_blocks SET state = 'committed'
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

-- No more parts can arrive after Complete, Abort or expiry. The bucket
-- lane remains open when a single-part upload is published.
CREATE TRIGGER close_multipart_pack AFTER DELETE ON multipart_uploads
WHEN OLD.kind = 'multipart' BEGIN
    UPDATE local_packs SET status = 'ready'
    WHERE bucket = OLD.bucket AND lane = OLD.upload_id AND status = 'open';
END;

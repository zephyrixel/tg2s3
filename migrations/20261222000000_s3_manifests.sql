-- Logical spans may refer to overlapping portions of one Telegram document.
ALTER TABLE object_blocks ADD COLUMN document_offset INTEGER NOT NULL DEFAULT 0;
ALTER TABLE multipart_part_blocks ADD COLUMN document_offset INTEGER NOT NULL DEFAULT 0;
ALTER TABLE multipart_parts ADD COLUMN checksum_json TEXT;
ALTER TABLE multipart_receipts ADD COLUMN checksum_json TEXT;

-- A completed S3 part and a Telegram document have independent boundaries.
CREATE TABLE object_parts (
    object_id INTEGER NOT NULL REFERENCES objects(id) ON DELETE CASCADE,
    part_number INTEGER NOT NULL,
    byte_offset INTEGER NOT NULL,
    size INTEGER NOT NULL,
    etag TEXT NOT NULL,
    checksum_json TEXT,
    PRIMARY KEY (object_id, part_number)
) WITHOUT ROWID;
CREATE INDEX idx_object_part_offsets ON object_parts(object_id, byte_offset);

-- Count live manifest rows, including repeated spans of one document.
-- Unattached sends are protected by staging_upload_id until adoption.
UPDATE telegram_blocks SET ref_count = 0
WHERE state = 'staged' AND ref_count > 0
  AND NOT EXISTS(SELECT 1 FROM multipart_part_blocks WHERE block_id = telegram_blocks.id)
  AND NOT EXISTS(SELECT 1 FROM object_blocks WHERE block_id = telegram_blocks.id);

CREATE TRIGGER part_span_added AFTER INSERT ON multipart_part_blocks BEGIN
    UPDATE telegram_blocks SET ref_count = ref_count + 1, staging_upload_id = NULL
    WHERE id = NEW.block_id;
    DELETE FROM gc_queue WHERE block_id = NEW.block_id;
END;

CREATE TRIGGER object_span_added AFTER INSERT ON object_blocks BEGIN
    UPDATE telegram_blocks SET ref_count = ref_count + 1, state = 'committed'
    WHERE id = NEW.block_id;
    DELETE FROM gc_queue WHERE block_id = NEW.block_id;
END;

-- Cascading deletions and the resulting GC intent share the writer transaction.
CREATE TRIGGER part_span_removed AFTER DELETE ON multipart_part_blocks BEGIN
    UPDATE telegram_blocks SET ref_count = ref_count - 1 WHERE id = OLD.block_id;
    INSERT OR IGNORE INTO gc_queue(block_id, next_attempt)
        SELECT id, unixepoch() FROM telegram_blocks WHERE id = OLD.block_id AND ref_count = 0;
END;

CREATE TRIGGER object_span_removed AFTER DELETE ON object_blocks BEGIN
    UPDATE telegram_blocks SET ref_count = ref_count - 1 WHERE id = OLD.block_id;
    INSERT OR IGNORE INTO gc_queue(block_id, next_attempt)
        SELECT id, unixepoch() FROM telegram_blocks WHERE id = OLD.block_id AND ref_count = 0;
END;

-- Preserve the old single-rule bucket override as the first and only rule.
UPDATE bucket_cors SET configuration_json =
    json_object('CORSRule', json_array(json(configuration_json)));

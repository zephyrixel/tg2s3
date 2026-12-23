-- Manifest rows are the source of truth. Both block_id lookups are indexed.
DROP TRIGGER part_span_added;
DROP TRIGGER object_span_added;
DROP TRIGGER part_span_removed;
DROP TRIGGER object_span_removed;
ALTER TABLE telegram_blocks DROP COLUMN ref_count;

CREATE VIEW reclaimable_blocks AS
SELECT b.* FROM telegram_blocks b
WHERE b.staging_upload_id IS NULL
  AND NOT EXISTS (SELECT 1 FROM object_blocks WHERE block_id = b.id)
  AND NOT EXISTS (SELECT 1 FROM multipart_part_blocks WHERE block_id = b.id);

-- A replacement can remove and reinsert the same span within one transaction.
-- The writer checks for pre-existing GC work before replacing any rows.
CREATE TRIGGER part_span_added AFTER INSERT ON multipart_part_blocks BEGIN
    UPDATE telegram_blocks SET staging_upload_id =
        CASE WHEN staging_upload_id = NEW.upload_id THEN NULL
             ELSE RAISE(ABORT, 'block belongs to another upload') END
        WHERE id = NEW.block_id AND staging_upload_id IS NOT NULL;
    DELETE FROM gc_queue WHERE block_id = NEW.block_id;
END;

-- Both publication and SQL copies retain their source spans until the
-- destination is installed. A queued source is never valid here.
CREATE TRIGGER object_span_added AFTER INSERT ON object_blocks BEGIN
    SELECT RAISE(ABORT, 'cannot publish a queued block')
        WHERE EXISTS (SELECT 1 FROM gc_queue WHERE block_id = NEW.block_id);
    UPDATE telegram_blocks SET state = 'committed'
        WHERE id = NEW.block_id AND state = 'staged';
END;

CREATE TRIGGER part_span_removed AFTER DELETE ON multipart_part_blocks BEGIN
    INSERT OR IGNORE INTO gc_queue(block_id, next_attempt)
        SELECT id, unixepoch() FROM reclaimable_blocks WHERE id = OLD.block_id;
END;

CREATE TRIGGER object_span_removed AFTER DELETE ON object_blocks BEGIN
    INSERT OR IGNORE INTO gc_queue(block_id, next_attempt)
        SELECT id, unixepoch() FROM reclaimable_blocks WHERE id = OLD.block_id;
END;

ALTER TABLE gc_queue ADD COLUMN reason TEXT;
UPDATE gc_queue SET state = 'blocked',
    reason = CASE WHEN last_error = 'Telegram deleteMessage 48 hour limit'
                  THEN 'window_expired' ELSE 'legacy' END
WHERE state = 'orphan';
-- Older catalogs may have confirmed sends without an owner or a queue
-- entry. Recover interrupted staging, but require review for a formerly
-- published document whose release was never recorded.
INSERT INTO gc_queue(block_id, next_attempt, state, reason)
SELECT id, unixepoch(),
       CASE WHEN state = 'staged' THEN 'pending' ELSE 'blocked' END,
       CASE WHEN state <> 'staged' THEN 'legacy_untracked' END
FROM reclaimable_blocks b
WHERE NOT EXISTS (SELECT 1 FROM gc_queue WHERE block_id = b.id);

CREATE INDEX idx_gc_blocked ON gc_queue(block_id) WHERE state = 'blocked';

-- Flood waits apply to new jobs and to every chat using this bot.
CREATE TABLE gc_bot_limits (
    bot_id INTEGER PRIMARY KEY,
    retry_at INTEGER NOT NULL
);

-- Existing multipart uploads keep their original seven-day deadline.
ALTER TABLE multipart_uploads ADD COLUMN expires_at INTEGER;
UPDATE multipart_uploads SET expires_at = created_at + 7 * 86400 WHERE kind = 'multipart';
DROP INDEX idx_upload_expiry;
CREATE INDEX idx_upload_expiry ON multipart_uploads(expires_at, upload_id)
    WHERE kind = 'multipart';

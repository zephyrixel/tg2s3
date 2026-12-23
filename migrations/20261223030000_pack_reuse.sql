-- A nonempty lane is exclusive to one multipart upload. Completed uploads
-- return their open tails to the bucket. Unowned documents still go to GC.
DROP INDEX idx_open_pack;
CREATE UNIQUE INDEX idx_pack_owner ON local_packs(bucket, lane)
    WHERE status = 'open' AND lane <> '';
CREATE INDEX idx_pack_bucket ON local_packs(bucket, lane) WHERE status = 'open';

DROP TRIGGER close_multipart_pack;
CREATE TRIGGER release_multipart_pack AFTER DELETE ON multipart_uploads
WHEN OLD.kind = 'multipart' BEGIN
    UPDATE local_packs SET lane = ''
    WHERE bucket = OLD.bucket AND lane = OLD.upload_id AND status = 'open';
END;

-- Keep the previous fixed deadline for already open documents.
ALTER TABLE local_packs ADD COLUMN expires_ms INTEGER;
UPDATE local_packs SET expires_ms = deadline_ms WHERE status = 'open';

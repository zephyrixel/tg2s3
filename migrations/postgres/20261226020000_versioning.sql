-- Keep object, part and block IDs intact. The old name foreign key must
-- be removed before switching the bucket primary key.
ALTER TABLE multipart_uploads DROP CONSTRAINT multipart_uploads_bucket_fkey;
ALTER TABLE buckets DROP CONSTRAINT buckets_pkey,
    ADD COLUMN id BIGINT GENERATED ALWAYS AS IDENTITY,
    ADD COLUMN versioning TEXT CHECK (versioning IN ('Enabled','Suspended')),
    ADD COLUMN last_order BIGINT NOT NULL DEFAULT 0,
    ADD UNIQUE(name);
ALTER TABLE buckets ADD PRIMARY KEY(id);

ALTER TABLE objects ADD COLUMN bucket_id BIGINT,
    ADD COLUMN numbered INTEGER NOT NULL DEFAULT 0 CHECK(numbered IN (0,1)),
    ADD COLUMN is_marker INTEGER NOT NULL DEFAULT 0 CHECK(is_marker IN (0,1)),
    ADD COLUMN sort_order BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN noncurrent_since BIGINT,
    ALTER COLUMN etag DROP NOT NULL,
    ADD CHECK ((is_marker=1 AND size=0 AND etag IS NULL) OR (is_marker=0 AND etag IS NOT NULL));
UPDATE objects o SET bucket_id=b.id FROM buckets b WHERE b.name=o.bucket;
ALTER TABLE objects DROP COLUMN bucket, ALTER COLUMN bucket_id SET NOT NULL,
    ADD FOREIGN KEY(bucket_id) REFERENCES buckets(id);

ALTER TABLE multipart_uploads ADD COLUMN bucket_id BIGINT, ADD COLUMN sort_order BIGINT;
UPDATE multipart_uploads u SET bucket_id=b.id FROM buckets b WHERE b.name=u.bucket;
ALTER TABLE multipart_uploads DROP COLUMN bucket, ALTER COLUMN bucket_id SET NOT NULL,
    ADD FOREIGN KEY(bucket_id) REFERENCES buckets(id);

ALTER TABLE bucket_cors ADD COLUMN bucket_id BIGINT;
UPDATE bucket_cors c SET bucket_id=b.id FROM buckets b WHERE b.name=c.bucket;
DELETE FROM bucket_cors WHERE bucket_id IS NULL;
ALTER TABLE bucket_cors DROP COLUMN bucket, ADD PRIMARY KEY(bucket_id),
    ADD FOREIGN KEY(bucket_id) REFERENCES buckets(id) ON DELETE CASCADE;

-- Legacy receipts carry only a name. Same-second ownership is ambiguous.
ALTER TABLE multipart_receipts ADD COLUMN bucket_id BIGINT, ADD COLUMN version_id TEXT;
UPDATE multipart_receipts r SET bucket_id=b.id FROM buckets b WHERE b.name=r.bucket AND r.completed_at>b.created_at
    AND r.completed_at>unixepoch()-604800;
DELETE FROM multipart_receipts WHERE bucket_id IS NULL;
ALTER TABLE multipart_receipts DROP COLUMN bucket, ALTER COLUMN bucket_id SET NOT NULL,
    ADD FOREIGN KEY(bucket_id) REFERENCES buckets(id) ON DELETE CASCADE;

ALTER TABLE local_packs ADD COLUMN bucket_id BIGINT;
UPDATE local_packs p SET bucket_id=b.id FROM buckets b WHERE b.name=p.bucket;
ALTER TABLE local_packs DROP COLUMN bucket, ADD FOREIGN KEY(bucket_id) REFERENCES buckets(id) ON DELETE SET NULL;

CREATE OR REPLACE FUNCTION release_multipart_pack() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE local_packs SET lane = ''
    WHERE bucket_id = OLD.bucket_id AND lane = OLD.upload_id AND status = 'open';
    RETURN NULL;
END $$;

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

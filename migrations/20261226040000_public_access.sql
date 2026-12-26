-- Absence and an explicit configuration with all flags off are distinct.
CREATE TABLE bucket_public_access (
    bucket_id INTEGER PRIMARY KEY REFERENCES buckets(id) ON DELETE CASCADE,
    block_public_acls INTEGER NOT NULL CHECK (block_public_acls IN (0, 1)),
    ignore_public_acls INTEGER NOT NULL CHECK (ignore_public_acls IN (0, 1)),
    block_public_policy INTEGER NOT NULL CHECK (block_public_policy IN (0, 1)),
    restrict_public_buckets INTEGER NOT NULL CHECK (restrict_public_buckets IN (0, 1))
);

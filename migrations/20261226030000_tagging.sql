-- One canonical S3 owner per catalog, independent of credentials and storage.
CREATE TABLE catalog_identity (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    owner_id TEXT NOT NULL
);
INSERT INTO catalog_identity VALUES (1, lower(hex(randomblob(32))));

CREATE TABLE bucket_tags (
    bucket_id INTEGER NOT NULL REFERENCES buckets(id) ON DELETE CASCADE,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY (bucket_id, key)
) WITHOUT ROWID;

CREATE TABLE object_tags (
    object_id INTEGER NOT NULL REFERENCES objects(id) ON DELETE CASCADE,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY (object_id, key)
) WITHOUT ROWID;

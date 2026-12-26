ALTER TABLE catalog_identity ADD COLUMN owner_id TEXT NOT NULL
    DEFAULT replace(gen_random_uuid()::text || gen_random_uuid()::text, '-', '');

CREATE TABLE bucket_tags (
    bucket_id BIGINT NOT NULL REFERENCES buckets(id) ON DELETE CASCADE,
    key TEXT COLLATE "C" NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY (bucket_id, key)
);

CREATE TABLE object_tags (
    object_id BIGINT NOT NULL REFERENCES objects(id) ON DELETE CASCADE,
    key TEXT COLLATE "C" NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY (object_id, key)
);

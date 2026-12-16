-- SQLite may reuse an object rowid after overwrite. A generation identifies
-- the actual immutable manifest, independently of that internal rowid.
ALTER TABLE objects ADD COLUMN generation TEXT;

UPDATE objects SET generation = lower(hex(randomblob(16)));

CREATE UNIQUE INDEX idx_objects_generation ON objects(generation);

-- Existing manifests and pending work belong to the original global store.
ALTER TABLE telegram_storage_binding RENAME TO legacy_storage_binding;
CREATE TABLE telegram_storage_binding (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    bot_id INTEGER NOT NULL CHECK (bot_id > 0),
    chat_id INTEGER NOT NULL CHECK (chat_id != 0),
    CHECK ((id = 0) = (name = ''))
);
INSERT INTO telegram_storage_binding(id, name, bot_id, chat_id)
    SELECT 0, '', bot_id, chat_id FROM legacy_storage_binding;
DROP TABLE legacy_storage_binding;

ALTER TABLE telegram_blocks ADD COLUMN storage_id INTEGER NOT NULL DEFAULT 0;
ALTER TABLE telegram_upload_attempts ADD COLUMN storage_id INTEGER NOT NULL DEFAULT 0;
CREATE INDEX idx_block_storage ON telegram_blocks(storage_id, backend);
CREATE INDEX idx_attempt_storage ON telegram_upload_attempts(storage_id);

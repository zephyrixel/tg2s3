-- One configured bot and chat own a catalog. A token can rotate without
-- changing its verified bot ID.
CREATE TABLE telegram_storage_binding (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    bot_id INTEGER NOT NULL CHECK (bot_id > 0),
    chat_id INTEGER NOT NULL CHECK (chat_id != 0)
);

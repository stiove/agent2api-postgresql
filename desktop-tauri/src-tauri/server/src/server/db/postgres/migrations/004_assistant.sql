-- Use UTF-8 bytes for values entered as strings. SQLite also accepts zero
-- bytes in these fields, and PostgreSQL TEXT cannot represent them.
CREATE TABLE agent2api.assistant_sessions (
    id BYTEA PRIMARY KEY,
    title BYTEA NOT NULL DEFAULT ''::bytea,
    messages TEXT NOT NULL DEFAULT '[]',
    model BYTEA,
    reasoning BYTEA,
    created_at BIGINT NOT NULL DEFAULT 0,
    updated_at BIGINT NOT NULL DEFAULT 0,
    title_generated BOOLEAN NOT NULL DEFAULT false
);

CREATE INDEX assistant_sessions_updated_idx ON agent2api.assistant_sessions (updated_at DESC, id);

CREATE TABLE agent2api.assistant_images (
    id TEXT PRIMARY KEY,
    session_id BYTEA NOT NULL REFERENCES agent2api.assistant_sessions (id) ON DELETE CASCADE,
    mime BYTEA NOT NULL,
    bytes BYTEA NOT NULL,
    created_at BIGINT NOT NULL
);

CREATE INDEX assistant_images_session_idx ON agent2api.assistant_images (session_id);

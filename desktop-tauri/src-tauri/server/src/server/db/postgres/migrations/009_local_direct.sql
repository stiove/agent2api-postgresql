-- Sequence identities stay on requests. An external request ID can name
-- more than one historical detail row.
CREATE TABLE agent2api.local_direct_refs (
    request_id BYTEA PRIMARY KEY,
    agent_id BYTEA NOT NULL,
    root_kind BYTEA NOT NULL DEFAULT ''::bytea,
    source_key BYTEA NOT NULL UNIQUE,
    conversation_id BYTEA NOT NULL DEFAULT ''::bytea,
    conversation_title BYTEA NOT NULL DEFAULT ''::bytea,
    workspace_uri BYTEA NOT NULL DEFAULT ''::bytea,
    db_path BYTEA NOT NULL DEFAULT ''::bytea,
    transcript_path BYTEA NOT NULL DEFAULT ''::bytea,
    step_index BIGINT NOT NULL DEFAULT 0,
    response_id BYTEA NOT NULL DEFAULT ''::bytea,
    ts BIGINT NOT NULL,
    created_at BIGINT NOT NULL DEFAULT 0,
    device_id BYTEA NOT NULL DEFAULT ''::bytea,
    device_name BYTEA NOT NULL DEFAULT ''::bytea
);

CREATE INDEX local_direct_refs_agent_ts_idx ON agent2api.local_direct_refs (agent_id, ts DESC);
CREATE INDEX local_direct_refs_conv_idx ON agent2api.local_direct_refs (conversation_id);
CREATE INDEX local_direct_refs_device_agent_idx
    ON agent2api.local_direct_refs (device_id, agent_id, ts DESC);

CREATE TABLE agent2api.local_direct_files (
    file_path BYTEA PRIMARY KEY,
    agent_id BYTEA NOT NULL,
    mtime_ms BIGINT NOT NULL DEFAULT 0,
    size_bytes BIGINT NOT NULL DEFAULT 0,
    last_step_idx BIGINT NOT NULL DEFAULT -1,
    updated_at BIGINT NOT NULL DEFAULT 0
);

CREATE INDEX local_direct_files_agent_idx ON agent2api.local_direct_files (agent_id);
CREATE INDEX requests_origin_ts_idx ON agent2api.requests (origin, ts DESC, row_id DESC);

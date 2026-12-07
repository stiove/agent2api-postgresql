CREATE TABLE agent2api.tool_image_jobs (
    id BYTEA PRIMARY KEY,
    owner BYTEA NOT NULL,
    request_id BYTEA NOT NULL,
    request_hash BYTEA NOT NULL,
    operation BYTEA NOT NULL,
    provider BYTEA NOT NULL,
    model BYTEA NOT NULL,
    account_id BYTEA NOT NULL DEFAULT ''::bytea,
    state BYTEA NOT NULL,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    deadline_at BIGINT NOT NULL,
    expires_at BIGINT NOT NULL,
    reserved_bytes BIGINT NOT NULL DEFAULT 0,
    result BYTEA,
    error BYTEA,
    UNIQUE (owner, request_id)
);

CREATE INDEX tool_image_jobs_state ON agent2api.tool_image_jobs (state, deadline_at);
CREATE INDEX tool_image_jobs_owner ON agent2api.tool_image_jobs (owner, created_at DESC);
CREATE INDEX tool_image_jobs_expiry ON agent2api.tool_image_jobs (expires_at);

CREATE TABLE agent2api.tool_image_files (
    id BYTEA PRIMARY KEY,
    job_id BYTEA NOT NULL REFERENCES agent2api.tool_image_jobs (id) ON DELETE CASCADE,
    mime BYTEA NOT NULL,
    width BIGINT NOT NULL,
    height BIGINT NOT NULL,
    bytes BYTEA NOT NULL
);

CREATE INDEX tool_image_files_job ON agent2api.tool_image_files (job_id);

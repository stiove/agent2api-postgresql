-- Preserve coding records from earlier releases under their scope and thread.
CREATE TABLE agent2api.coding_submissions (
    scope BYTEA NOT NULL,
    thread_id BYTEA NOT NULL,
    local_id BYTEA NOT NULL,
    content_hash BYTEA NOT NULL,
    state BYTEA NOT NULL,
    turn_id BYTEA,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (scope, thread_id, local_id)
);
CREATE INDEX coding_submissions_thread
    ON agent2api.coding_submissions (scope, thread_id, updated_at);

CREATE TABLE agent2api.coding_thread_settings (
    scope BYTEA NOT NULL,
    thread_id BYTEA NOT NULL,
    sandbox BYTEA NOT NULL,
    PRIMARY KEY (scope, thread_id)
);

CREATE TABLE agent2api.maintenance_runs (
    id BYTEA PRIMARY KEY,
    task_id BYTEA NOT NULL,
    source BYTEA NOT NULL,
    retry_of BYTEA,
    started_at BIGINT NOT NULL,
    heartbeat_at BIGINT NOT NULL,
    finished_at BIGINT,
    duration_ms BIGINT,
    status BYTEA NOT NULL,
    refreshed BIGINT NOT NULL DEFAULT 0,
    skipped BIGINT NOT NULL DEFAULT 0,
    failed BIGINT NOT NULL DEFAULT 0,
    total BIGINT NOT NULL DEFAULT 0,
    error BYTEA,
    metadata BYTEA
);

CREATE INDEX maintenance_runs_time ON agent2api.maintenance_runs (started_at DESC, id DESC);
CREATE INDEX maintenance_runs_task ON agent2api.maintenance_runs (task_id, started_at DESC, id DESC);
CREATE INDEX maintenance_runs_heartbeat ON agent2api.maintenance_runs (heartbeat_at)
WHERE status = 'running'::bytea;

CREATE TABLE agent2api.maintenance_items (
    run_id BYTEA NOT NULL REFERENCES agent2api.maintenance_runs(id) ON DELETE CASCADE,
    position BIGINT NOT NULL,
    provider BYTEA NOT NULL,
    account_id BYTEA,
    account_name BYTEA,
    status BYTEA NOT NULL,
    data BYTEA NOT NULL,
    PRIMARY KEY (run_id, position)
);

CREATE INDEX maintenance_items_account ON agent2api.maintenance_items (account_id, run_id);

-- SQLite's lower() only transforms ASCII. UTF-8 encodes every non-ASCII
-- byte as octal here, so translate preserves it together with embedded NUL.
CREATE FUNCTION agent2api.maintenance_ascii_lower(value BYTEA) RETURNS BYTEA
LANGUAGE SQL IMMUTABLE STRICT PARALLEL SAFE
SET search_path = pg_catalog
AS $body$
    SELECT decode(translate(encode(value, 'escape'),
        'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), 'escape')
$body$;

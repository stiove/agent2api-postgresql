-- A balance observation is keyed by the original account ID. Keep deleted
-- accounts' rows until normal orphan maintenance runs, as in SQLite v45.
CREATE TABLE agent2api.account_usage_records (
    account_id BYTEA PRIMARY KEY,
    usage BYTEA,
    error BYTEA,
    code BYTEA,
    remaining DOUBLE PRECISION,
    unlimited BOOLEAN NOT NULL DEFAULT false,
    last_success_at BIGINT NOT NULL DEFAULT 0,
    last_attempt_at BIGINT NOT NULL DEFAULT 0,
    updated_at BIGINT NOT NULL DEFAULT 0,
    query_config BYTEA NOT NULL DEFAULT ''::bytea,
    query_request_id BYTEA NOT NULL DEFAULT ''::bytea,
    diagnostics BYTEA
);

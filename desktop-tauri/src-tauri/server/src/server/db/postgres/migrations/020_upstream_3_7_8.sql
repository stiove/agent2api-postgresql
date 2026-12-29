ALTER TABLE agent2api.debug_traffic ADD COLUMN capture_mode BYTEA NOT NULL DEFAULT 'all'::bytea;
ALTER TABLE agent2api.debug_traffic ADD COLUMN error_attempts BYTEA NOT NULL DEFAULT '[]'::bytea;

ALTER TABLE agent2api.account_credit_snapshots ADD COLUMN credit_expired DOUBLE PRECISION NOT NULL DEFAULT 0;
ALTER TABLE agent2api.account_credit_daily ADD COLUMN credit_expired DOUBLE PRECISION NOT NULL DEFAULT 0;

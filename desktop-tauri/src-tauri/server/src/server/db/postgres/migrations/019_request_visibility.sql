ALTER TABLE agent2api.requests
    ADD COLUMN log_cleared BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN stats_cleared BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN client_ip BYTEA NOT NULL DEFAULT ''::bytea;

CREATE INDEX requests_client_ip ON agent2api.requests (client_ip, ts DESC)
    WHERE NOT log_cleared AND client_ip <> ''::bytea;

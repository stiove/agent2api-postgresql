CREATE TABLE agent2api.account_daily_balance_samples (
    account_id BYTEA NOT NULL,
    day BYTEA NOT NULL,
    ts BIGINT NOT NULL,
    remaining DOUBLE PRECISION NOT NULL,
    credit_used DOUBLE PRECISION,
    unit BYTEA NOT NULL,
    PRIMARY KEY (account_id, day, ts)
);

CREATE INDEX account_daily_balance_day
    ON agent2api.account_daily_balance_samples (day);

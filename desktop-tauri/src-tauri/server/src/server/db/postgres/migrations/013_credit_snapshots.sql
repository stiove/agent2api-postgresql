CREATE TABLE agent2api.account_credit_snapshots (
    account_id BYTEA NOT NULL,
    wallet_type BYTEA NOT NULL,
    ts BIGINT NOT NULL,
    credit_used DOUBLE PRECISION NOT NULL,
    credit_remaining DOUBLE PRECISION NOT NULL,
    credit_total DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (account_id, wallet_type, ts)
);
CREATE INDEX account_credit_snapshots_ts ON agent2api.account_credit_snapshots (ts);

CREATE TABLE agent2api.account_credit_seen (
    account_id BYTEA PRIMARY KEY,
    first_ts BIGINT NOT NULL
);

CREATE TABLE agent2api.account_credit_daily (
    account_id BYTEA NOT NULL,
    day BYTEA NOT NULL,
    credit_used DOUBLE PRECISION NOT NULL,
    resets BIGINT NOT NULL,
    samples BIGINT NOT NULL,
    PRIMARY KEY (account_id, day)
);
CREATE INDEX account_credit_daily_day ON agent2api.account_credit_daily (day);

CREATE TABLE agent2api.account_credit_daily_days (
    day BYTEA PRIMARY KEY
);

CREATE TABLE agent2api.account_credit_meta (
    key BYTEA PRIMARY KEY,
    value BYTEA NOT NULL
);

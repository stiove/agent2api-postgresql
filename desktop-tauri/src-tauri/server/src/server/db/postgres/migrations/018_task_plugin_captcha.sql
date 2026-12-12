ALTER TABLE agent2api.task_plugins
    ADD COLUMN declares_captcha BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN captcha_allowed BIGINT NOT NULL DEFAULT 1;

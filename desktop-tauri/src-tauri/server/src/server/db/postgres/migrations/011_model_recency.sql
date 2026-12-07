-- SQLite NOCASE lowercases only ASCII. PostgreSQL bytea also preserves NUL
-- in stored model names. The escape encoding leaves ASCII letters readable.
CREATE FUNCTION agent2api.model_recency_lower(name BYTEA) RETURNS BYTEA
LANGUAGE SQL IMMUTABLE STRICT PARALLEL SAFE
SET search_path = pg_catalog
AS $body$
    SELECT decode(translate(encode(name, 'escape'),
        'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), 'escape')
$body$;

-- NOCASE stops comparing when both strings reach NUL, then compares their
-- original byte lengths. Keep the full model name in the visible payload.
CREATE FUNCTION agent2api.model_recency_key(name BYTEA) RETURNS BYTEA
LANGUAGE SQL IMMUTABLE STRICT PARALLEL SAFE
SET search_path = pg_catalog
AS $body$
    SELECT CASE WHEN nul = 0 THEN agent2api.model_recency_lower(name)
        ELSE agent2api.model_recency_lower(substring(name FROM 1 FOR nul))
            || int4send(octet_length(name))
        END
    FROM (SELECT position(decode('00', 'hex') IN name) AS nul) AS boundary
$body$;

CREATE TABLE agent2api.model_usage_recency (
    model BYTEA NOT NULL,
    model_key BYTEA GENERATED ALWAYS AS (agent2api.model_recency_key(model)) STORED PRIMARY KEY,
    last_used_at BIGINT NOT NULL
);

CREATE TABLE agent2api.model_usage_recency_backfill (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    before_row_id BIGINT NOT NULL
);

INSERT INTO agent2api.model_usage_recency_backfill (id, before_row_id)
SELECT 1, COALESCE(MAX(row_id), 0) FROM agent2api.requests;

CREATE FUNCTION agent2api.note_request_model_recency() RETURNS TRIGGER
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $body$
BEGIN
    INSERT INTO agent2api.model_usage_recency AS recency (model, last_used_at)
    SELECT DISTINCT ON (agent2api.model_recency_key(name))
        agent2api.model_recency_lower(name), NEW.ts
    FROM (
        SELECT NEW.model AS original_model, decode(btrim(encode(NEW.model, 'escape'), ' '), 'escape') AS name
        UNION ALL
        SELECT NEW.upstream_model, decode(btrim(encode(NEW.upstream_model, 'escape'), ' '), 'escape')
    ) AS names
    WHERE name <> ''::bytea
    ORDER BY agent2api.model_recency_key(name), original_model
    ON CONFLICT (model_key) DO UPDATE SET last_used_at = EXCLUDED.last_used_at
    WHERE EXCLUDED.last_used_at > recency.last_used_at;
    RETURN NULL;
END;
$body$;

CREATE TRIGGER requests_model_recency_insert
AFTER INSERT ON agent2api.requests
FOR EACH ROW
WHEN (NEW.ts > 0 AND NEW.provider <> ''::bytea
    AND (NOT NEW.is_test OR NEW.client IN ('assistant'::bytea, 'assistant_images'::bytea)))
EXECUTE FUNCTION agent2api.note_request_model_recency();

CREATE TRIGGER requests_model_recency_update
AFTER UPDATE OF model, upstream_model, provider, ts, is_test, client ON agent2api.requests
FOR EACH ROW
WHEN (NEW.ts > 0 AND NEW.provider <> ''::bytea
    AND (NOT NEW.is_test OR NEW.client IN ('assistant'::bytea, 'assistant_images'::bytea))
    AND (NEW.model <> OLD.model OR NEW.upstream_model <> OLD.upstream_model
        OR NEW.provider <> OLD.provider OR NEW.ts <> OLD.ts
        OR NEW.is_test <> OLD.is_test OR NEW.client <> OLD.client))
EXECUTE FUNCTION agent2api.note_request_model_recency();

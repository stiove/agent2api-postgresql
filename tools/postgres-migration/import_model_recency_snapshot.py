"""Stage v45 model recency and its saved backfill cursor for PostgreSQL v11."""

import sqlite3
from dataclasses import dataclass, replace
from typing import Generator

from import_accounts_kv_and_logs import ImportExtension
from import_kv import ImportFailure, bytea_field, copy_row, validate_shape


RECENCY_COLUMNS = [("model", "TEXT", 1, 1, 0), ("last_used_at", "INTEGER", 1, 0, 0)]
CURSOR_COLUMNS = [("id", "INTEGER", 0, 1, 0), ("before_row_id", "INTEGER", 1, 0, 0)]
CURSOR_TABLE = "model_usage_recency_backfill"
CURSOR_SEED_CONDITION = "id = 1 AND before_row_id = 0"
TRIGGER_CHECK = """\
    IF (SELECT count(*) FROM pg_trigger
        WHERE tgrelid = 'agent2api.requests'::regclass
          AND tgname IN ('requests_model_recency_insert', 'requests_model_recency_update')
          AND tgenabled = 'O' AND NOT tgisinternal) <> 2 THEN
        RAISE EXCEPTION USING ERRCODE = 'A2K19', MESSAGE = 'Model recency triggers are missing or disabled';
    END IF;
"""

RECENCY_STAGE = b"""\
\\.
CREATE TEMP TABLE model_usage_recency_import_stage
    (LIKE agent2api.model_usage_recency INCLUDING GENERATED) ON COMMIT DROP;
ALTER TABLE pg_temp.model_usage_recency_import_stage ADD PRIMARY KEY (model_key);
COPY pg_temp.model_usage_recency_import_stage (model, last_used_at) FROM STDIN;
"""

CURSOR_STAGE = b"""\
\\.
CREATE TEMP TABLE model_usage_recency_backfill_import_stage
    (LIKE agent2api.model_usage_recency_backfill INCLUDING CONSTRAINTS) ON COMMIT DROP;
ALTER TABLE pg_temp.model_usage_recency_backfill_import_stage ADD PRIMARY KEY (id);
COPY pg_temp.model_usage_recency_backfill_import_stage (id, before_row_id) FROM STDIN;
"""


@dataclass
class ModelRecencyCounts:
    models: int = 0
    cursors: int = 0


def preserve_request_recency(stats: ImportExtension) -> ImportExtension:
    """Keep imported requests from advancing their historical recency."""
    return replace(
        stats,
        insert=TRIGGER_CHECK + """\
        ALTER TABLE agent2api.requests DISABLE TRIGGER requests_model_recency_insert;
        ALTER TABLE agent2api.requests DISABLE TRIGGER requests_model_recency_update;
""" + stats.insert + """\
        ALTER TABLE agent2api.requests ENABLE TRIGGER requests_model_recency_insert;
        ALTER TABLE agent2api.requests ENABLE TRIGGER requests_model_recency_update;
""",
    )


def model_recency_chunks(
    db: sqlite3.Connection, counts: ModelRecencyCounts, check_source: bool,
) -> Generator[bytes, None, ImportExtension]:
    validate_shape(db, "model_usage_recency", RECENCY_COLUMNS, without_rowid=True)
    validate_shape(db, CURSOR_TABLE, CURSOR_COLUMNS)
    if not check_source:
        yield RECENCY_STAGE
    for number, (model, timestamp) in enumerate(db.execute(
        "SELECT model, last_used_at FROM main.model_usage_recency ORDER BY model COLLATE BINARY",
    ), 1):
        if not isinstance(model, str) or type(timestamp) is not int:
            raise ImportFailure(f"Source model recency row {number} has invalid model or timestamp storage.")
        counts.models += 1
        if not check_source:
            yield copy_row(bytea_field(model), str(timestamp))

    if not check_source:
        yield CURSOR_STAGE
    for cursor_id, before_row_id in db.execute(
        "SELECT id, before_row_id FROM main.model_usage_recency_backfill ORDER BY id",
    ):
        if type(cursor_id) is not int or cursor_id != 1 or type(before_row_id) is not int:
            raise ImportFailure("The source model recency cursor has invalid ID or row ID storage.")
        counts.cursors += 1
        if not check_source:
            yield copy_row(str(cursor_id), str(before_row_id))

    return ImportExtension(
        tables=("model_usage_recency", CURSOR_TABLE),
        insert=f"""\
        INSERT INTO agent2api.model_usage_recency (model, last_used_at)
        SELECT model, last_used_at FROM pg_temp.model_usage_recency_import_stage;
        DELETE FROM agent2api.model_usage_recency_backfill WHERE {CURSOR_SEED_CONDITION};
        INSERT INTO agent2api.model_usage_recency_backfill (id, before_row_id)
        SELECT id, before_row_id FROM pg_temp.model_usage_recency_backfill_import_stage;
""",
        verify=TRIGGER_CHECK + """\
    IF EXISTS (
        SELECT 1 FROM agent2api.model_usage_recency AS target
        FULL JOIN pg_temp.model_usage_recency_import_stage AS source ON target.model_key = source.model_key
        WHERE target.model_key IS NULL OR source.model_key IS NULL
           OR ROW(target.model, target.last_used_at) IS DISTINCT FROM ROW(source.model, source.last_used_at)
    ) THEN
        RAISE EXCEPTION USING ERRCODE = 'A2K17', MESSAGE = 'The target model recency differs from the source';
    END IF;
    IF EXISTS (
        SELECT 1 FROM agent2api.model_usage_recency_backfill AS target
        FULL JOIN pg_temp.model_usage_recency_backfill_import_stage AS source ON target.id = source.id
        WHERE target.id IS NULL OR source.id IS NULL
           OR target.before_row_id IS DISTINCT FROM source.before_row_id
    ) THEN
        RAISE EXCEPTION USING ERRCODE = 'A2K18', MESSAGE = 'The target model recency cursor differs from the source';
    END IF;
""",
    )

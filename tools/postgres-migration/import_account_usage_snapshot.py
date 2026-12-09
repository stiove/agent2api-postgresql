"""Stage v45 balance-query observations for PostgreSQL v10."""

import sqlite3
from dataclasses import dataclass
from typing import Generator

from import_accounts_kv_and_logs import ImportExtension
from import_kv import ImportFailure, bytea_field, copy_row, validate_shape


COLUMNS = [
    ("account_id", "TEXT", 0, 1, 0),
    ("usage", "TEXT", 0, 0, 0),
    ("error", "TEXT", 0, 0, 0),
    ("code", "TEXT", 0, 0, 0),
    ("remaining", "REAL", 0, 0, 0),
    ("unlimited", "INTEGER", 1, 0, 0),
    ("last_success_at", "INTEGER", 1, 0, 0),
    ("last_attempt_at", "INTEGER", 1, 0, 0),
    ("updated_at", "INTEGER", 1, 0, 0),
    ("query_config", "TEXT", 1, 0, 0),
    ("query_request_id", "TEXT", 1, 0, 0),
    ("diagnostics", "TEXT", 0, 0, 0),
]
FIELDS = ", ".join(name for name, *_ in COLUMNS)
STAGE = f"""\
\\.
CREATE TEMP TABLE account_usage_records_import_stage (LIKE agent2api.account_usage_records) ON COMMIT DROP;
ALTER TABLE pg_temp.account_usage_records_import_stage ADD PRIMARY KEY (account_id);
COPY pg_temp.account_usage_records_import_stage ({FIELDS}) FROM STDIN;
""".encode("ascii")
VERIFY = """\
    IF EXISTS (
        SELECT 1
        FROM agent2api.account_usage_records AS target
        FULL JOIN pg_temp.account_usage_records_import_stage AS source ON target.account_id = source.account_id
        WHERE target.account_id IS NULL OR source.account_id IS NULL
            OR ROW(target.usage, target.error, target.code, float8send(target.remaining), target.unlimited,
                   target.last_success_at, target.last_attempt_at, target.updated_at,
                   target.query_config, target.query_request_id, target.diagnostics)
               IS DISTINCT FROM
               ROW(source.usage, source.error, source.code, float8send(source.remaining), source.unlimited,
                   source.last_success_at, source.last_attempt_at, source.updated_at,
                   source.query_config, source.query_request_id, source.diagnostics)
    ) THEN
        RAISE EXCEPTION USING ERRCODE = 'A2K16', MESSAGE = 'The target account usage records differ from the source';
    END IF;
"""


@dataclass
class AccountUsageCounts:
    records: int = 0


def account_usage_chunks(
    db: sqlite3.Connection, counts: AccountUsageCounts, check_source: bool,
) -> Generator[bytes, None, ImportExtension]:
    """Add account usage to the caller's existing COPY transaction."""
    validate_shape(db, "account_usage_records", COLUMNS)
    if not check_source:
        yield STAGE
    rows = db.execute(f"SELECT {FIELDS} FROM main.account_usage_records ORDER BY account_id COLLATE BINARY")
    for number, row in enumerate(rows, 1):
        (
            account_id, usage, error, code, remaining, unlimited,
            last_success_at, last_attempt_at, updated_at, query_config, query_request_id, diagnostics,
        ) = row
        if not all(isinstance(value, str) for value in (account_id, query_config, query_request_id)) or not all(
            value is None or isinstance(value, str) for value in (usage, error, code, diagnostics)
        ):
            raise ImportFailure(f"Source account usage row {number} has invalid text storage.")
        if not all(type(value) is int for value in (unlimited, last_success_at, last_attempt_at, updated_at)):
            raise ImportFailure(f"Source account usage row {number} has invalid integer storage.")
        if remaining is not None and type(remaining) not in (float, int):
            raise ImportFailure(f"Source account usage row {number} has invalid balance storage.")
        counts.records += 1
        if not check_source:
            yield copy_row(
                bytea_field(account_id), bytea_field(usage), bytea_field(error), bytea_field(code),
                None if remaining is None else repr(remaining), "t" if unlimited else "f",
                str(last_success_at), str(last_attempt_at), str(updated_at), bytea_field(query_config),
                bytea_field(query_request_id), bytea_field(diagnostics),
            )

    return ImportExtension(
        tables=("account_usage_records",),
        insert=f"""\
        INSERT INTO agent2api.account_usage_records ({FIELDS})
        SELECT {FIELDS} FROM pg_temp.account_usage_records_import_stage;
""",
        verify=VERIFY,
    )

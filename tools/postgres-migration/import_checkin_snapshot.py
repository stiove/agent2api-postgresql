"""Stage v45 check-in history for PostgreSQL v8."""

import sqlite3
from dataclasses import dataclass
from typing import Generator

from import_accounts_kv_and_logs import ImportExtension
from import_kv import ImportFailure, bytea_field, copy_row, next_autoincrement_row_id, validate_shape


TEXT_FIELDS = ("date", "source", "reason", "account_id", "account_name", "provider", "outcome")
FIELDS = ("row_id", "ts", *TEXT_FIELDS, "ok", "message", "error", "kept_active")
COLUMNS = [
    ("row_id", "INTEGER", 0, 1, 0),
    ("ts", "INTEGER", 1, 0, 0),
    *((name, "TEXT", 1, 0, 0) for name in TEXT_FIELDS),
    ("ok", "INTEGER", 1, 0, 0),
    ("message", "TEXT", 0, 0, 0),
    ("error", "TEXT", 0, 0, 0),
    ("kept_active", "INTEGER", 1, 0, 0),
]
FIELD_LIST = ", ".join(FIELDS)
STAGE = f"""\
\\.
CREATE TEMP TABLE checkin_records_import_stage (LIKE agent2api.checkin_records) ON COMMIT DROP;
ALTER TABLE pg_temp.checkin_records_import_stage ADD PRIMARY KEY (row_id);
COPY pg_temp.checkin_records_import_stage ({FIELD_LIST}) FROM STDIN;
""".encode("ascii")
COMPARISON = " OR\n           ".join(
    f"target.{name} IS DISTINCT FROM source.{name}" for name in FIELDS[1:]
)
VERIFY = f"""\
    IF EXISTS (
        SELECT 1 FROM agent2api.checkin_records AS target
        FULL JOIN pg_temp.checkin_records_import_stage AS source ON target.row_id = source.row_id
        WHERE target.row_id IS NULL OR source.row_id IS NULL OR
           {COMPARISON}
    ) THEN
        RAISE EXCEPTION USING ERRCODE = 'A2K13', MESSAGE = 'The target check-in records differ from the source';
    END IF;
"""


@dataclass
class CheckinCounts:
    records: int = 0


def checkin_chunks(
    db: sqlite3.Connection, counts: CheckinCounts, check_source: bool,
) -> Generator[bytes, None, ImportExtension]:
    """Follow an open COPY section and leave the check-in COPY open for finalization."""
    validate_shape(db, "checkin_records", COLUMNS)
    next_id = next_autoincrement_row_id(db, "checkin_records")
    if not check_source:
        yield STAGE
    for number, row in enumerate(db.execute(f"SELECT {FIELD_LIST} FROM main.checkin_records ORDER BY row_id"), 1):
        row_id, ts, *text, ok, message, error, kept_active = row
        if not all(type(value) is int for value in (ts, ok, kept_active)):
            raise ImportFailure(f"Source check-in row {number} has invalid integer storage.")
        if not all(isinstance(value, str) for value in text) or not all(
            value is None or isinstance(value, str) for value in (message, error)
        ):
            raise ImportFailure(f"Source check-in row {number} has invalid text storage.")
        counts.records += 1
        if not check_source:
            yield copy_row(
                str(row_id), str(ts), *(bytea_field(value) for value in text),
                "t" if ok else "f", bytea_field(message), bytea_field(error),
                "t" if kept_active else "f",
            )
    return ImportExtension(
        tables=("checkin_records",),
        insert=f"""\
        INSERT INTO agent2api.checkin_records ({FIELD_LIST})
        SELECT {FIELD_LIST} FROM pg_temp.checkin_records_import_stage;
        identity_sequence := pg_get_serial_sequence('agent2api.checkin_records', 'row_id')::regclass;
        IF identity_sequence IS NULL THEN
            RAISE EXCEPTION USING ERRCODE = 'A2K01', MESSAGE = 'Check-in identity is missing';
        END IF;
        EXECUTE format('ALTER SEQUENCE %s RESTART WITH %s', identity_sequence, {next_id});
""",
        verify=VERIFY,
    )

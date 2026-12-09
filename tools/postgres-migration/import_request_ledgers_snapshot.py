"""Stage the v45 API-key usage and account limiter ledgers for PostgreSQL v7."""

import sqlite3
from dataclasses import dataclass
from typing import Generator

from import_accounts_kv_and_logs import ImportExtension
from import_kv import ImportFailure, bytea_field, copy_row, next_autoincrement_row_id, validate_shape


LEDGERS = (
    ("api_key_usage_events", ("id", "key_id"), "A2K11"),
    ("account_limiter_events", ("id", "account_id", "model", "channel"), "A2K12"),
)
INTEGER_FIELDS = ("ts", "tokens", "requests")


@dataclass
class LedgerCounts:
    api_key_usage_events: int = 0
    account_limiter_events: int = 0


def _validate_ledger(db: sqlite3.Connection, table: str, text_fields: tuple[str, ...]):
    expected = [
        ("row_id", "INTEGER", 0, 1, 0),
        *((name, "TEXT", 1, 0, 0) for name in text_fields),
        *((name, "INTEGER", 1, 0, 0) for name in INTEGER_FIELDS),
    ]
    validate_shape(db, table, expected)


def ledger_chunks(
    db: sqlite3.Connection, counts: LedgerCounts, check_source: bool,
) -> Generator[bytes, None, ImportExtension]:
    """Read both ledgers from the caller's v45 snapshot and share its transaction.

    In write mode this follows an open COPY section and leaves the last COPY
    section open for finalization. The returned extension must be appended only
    after the caller verifies the enclosing snapshot.
    """
    inserts = []
    verifications = []
    for table, text_fields, error_code in LEDGERS:
        _validate_ledger(db, table, text_fields)
        next_id = next_autoincrement_row_id(db, table)
        fields = ("row_id", *text_fields, *INTEGER_FIELDS)
        field_list = ", ".join(fields)
        stage = f"pg_temp.{table}_import_stage"
        if not check_source:
            yield f"""\
\\.
CREATE TEMP TABLE {table}_import_stage (LIKE agent2api.{table}) ON COMMIT DROP;
ALTER TABLE {stage} ADD PRIMARY KEY (row_id), ADD UNIQUE (id);
COPY {stage} ({field_list}) FROM STDIN;
""".encode("ascii")

        count = 0
        for count, row in enumerate(db.execute(f"SELECT {field_list} FROM main.{table} ORDER BY row_id"), 1):
            row_id = row[0]
            strings = row[1:1 + len(text_fields)]
            numbers = row[1 + len(text_fields):]
            if not all(isinstance(value, str) for value in strings) or not all(
                type(value) is int for value in numbers
            ):
                raise ImportFailure(f"Source {table} row {count} has invalid text or integer storage.")
            if not check_source:
                yield copy_row(str(row_id), *(bytea_field(value) for value in strings), *(str(n) for n in numbers))
        setattr(counts, table, count)

        inserts.append(f"""\
        INSERT INTO agent2api.{table} ({field_list})
        SELECT {field_list} FROM {stage};
        identity_sequence := pg_get_serial_sequence('agent2api.{table}', 'row_id')::regclass;
        IF identity_sequence IS NULL THEN
            RAISE EXCEPTION USING ERRCODE = 'A2K01', MESSAGE = 'Ledger identity is missing';
        END IF;
        EXECUTE format('ALTER SEQUENCE %s RESTART WITH %s', identity_sequence, {next_id});
""")
        target_fields = ", ".join(f"target.{name}" for name in fields[1:])
        source_fields = ", ".join(f"source.{name}" for name in fields[1:])
        verifications.append(f"""\
    IF EXISTS (
        SELECT 1 FROM agent2api.{table} AS target
        FULL JOIN {stage} AS source ON target.row_id = source.row_id
        WHERE target.row_id IS NULL OR source.row_id IS NULL
           OR ROW({target_fields}) IS DISTINCT FROM ROW({source_fields})
    ) THEN
        RAISE EXCEPTION USING ERRCODE = '{error_code}', MESSAGE = 'The target ledger differs from the source';
    END IF;
""")
    return ImportExtension(
        tables=tuple(table for table, _, _ in LEDGERS),
        insert="".join(inserts),
        verify="".join(verifications),
    )

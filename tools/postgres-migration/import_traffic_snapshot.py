"""Stage the v45 upstream and downstream traffic tables in the offline import."""

import sqlite3
from dataclasses import dataclass
from typing import Generator

from import_accounts_and_kv import MAX_SQLITE_ROWID
from import_accounts_kv_and_logs import ImportExtension
from import_kv import ImportFailure, bytea_field, copy_row, validate_shape


DEBUG_COLUMNS = [
    ("id", "TEXT", 0, 1, 0),
    ("ts", "INTEGER", 1, 0, 0),
    ("url", "TEXT", 1, 0, 0),
    ("provider", "TEXT", 1, 0, 0),
    ("request_headers", "TEXT", 1, 0, 0),
    ("request_body", "TEXT", 1, 0, 0),
    ("status", "INTEGER", 0, 0, 0),
    ("response_headers", "TEXT", 0, 0, 0),
    ("response_body", "TEXT", 0, 0, 0),
    ("truncated", "INTEGER", 1, 0, 0),
    ("size", "INTEGER", 1, 0, 0),
]
RAW_COLUMNS = [
    ("id", "TEXT", 0, 1, 0),
    ("ts", "INTEGER", 1, 0, 0),
    ("request_body", "TEXT", 1, 0, 0),
    ("response_body", "TEXT", 1, 0, 0),
    ("size", "INTEGER", 1, 0, 0),
    ("truncated", "INTEGER", 1, 0, 0),
]


@dataclass
class TrafficCounts:
    debug_traffic: int = 0
    request_raw: int = 0


def _field_list(columns: list[tuple]) -> tuple[str, ...]:
    return ("row_id", *(name for name, *_ in columns))


def _stage_statement(table: str, columns: list[tuple]) -> bytes:
    fields = ", ".join(_field_list(columns))
    return f"""\
\\.
CREATE TEMP TABLE {table}_import_stage (LIKE agent2api.{table} INCLUDING DEFAULTS) ON COMMIT DROP;
ALTER TABLE pg_temp.{table}_import_stage ADD PRIMARY KEY (id), ADD UNIQUE (row_id);
COPY pg_temp.{table}_import_stage ({fields}) FROM STDIN;
""".encode("ascii")


def _next_row_id(db: sqlite3.Connection, table: str) -> int:
    # Both source tables use ordinary SQLite rowid storage. There is no
    # historical deletion high-water mark in sqlite_sequence for these tables.
    has_sequence = db.execute(
        "SELECT 1 FROM main.sqlite_schema WHERE name = 'sqlite_sequence' AND type = 'table'"
    ).fetchone()
    if has_sequence and db.execute(
        "SELECT 1 FROM main.sqlite_sequence WHERE name = ?", (table,)
    ).fetchone():
        raise ImportFailure(f"The source {table} has an unexpected SQLite sequence.")
    highest = db.execute(f"SELECT max(rowid) FROM main.{table}").fetchone()[0]
    if highest == MAX_SQLITE_ROWID:
        raise ImportFailure(f"The source {table} identity is exhausted.")
    return max(0, highest if highest is not None else 0) + 1


def _rows(
    db: sqlite3.Connection, table: str, columns: list[tuple],
) -> Generator[bytes, None, None]:
    fields = ", ".join(name for name, *_ in columns)
    rows = db.execute(f"SELECT rowid, {fields} FROM main.{table} ORDER BY rowid")
    for number, (row_id, *values) in enumerate(rows, 1):
        encoded = [str(row_id)]
        for (name, kind, required, primary_key, _), value in zip(columns, values, strict=True):
            if value is None and not (required or primary_key):
                encoded.append(None)
            elif kind == "TEXT" and isinstance(value, str):
                encoded.append(bytea_field(value))
            elif kind == "INTEGER" and type(value) is int:
                if name == "truncated":
                    # Legacy reads treat every nonzero value as true.
                    encoded.append("t" if value != 0 else "f")
                else:
                    encoded.append(str(value))
            else:
                raise ImportFailure(f"Source {table} row {number} has an invalid {name} storage type.")
        yield copy_row(*encoded)


def _insert_rows(table: str, columns: list[tuple], next_row_id: int) -> str:
    fields = ", ".join(_field_list(columns))
    return f"""\
        INSERT INTO agent2api.{table} ({fields})
        SELECT {fields} FROM pg_temp.{table}_import_stage;
        identity_sequence := pg_get_serial_sequence('agent2api.{table}', 'row_id')::regclass;
        IF identity_sequence IS NULL THEN
            RAISE EXCEPTION USING ERRCODE = 'A2K01', MESSAGE = 'Traffic identity is missing';
        END IF;
        EXECUTE format('ALTER SEQUENCE %s RESTART WITH %s', identity_sequence, {next_row_id});
    """


def _verify_rows(table: str, columns: list[tuple], code: str) -> str:
    fields = [name for name in _field_list(columns) if name != "id"]
    target = ", ".join(f"target.{name}" for name in fields)
    source = ", ".join(f"source.{name}" for name in fields)
    return f"""\
    IF EXISTS (
        SELECT 1
        FROM agent2api.{table} AS target
        FULL JOIN pg_temp.{table}_import_stage AS source ON target.id = source.id
        WHERE target.id IS NULL OR source.id IS NULL
           OR ROW({target}) IS DISTINCT FROM ROW({source})
    ) THEN
        RAISE EXCEPTION USING ERRCODE = '{code}', MESSAGE = 'The target traffic table differs from the source';
    END IF;
    """


def traffic_chunks(
    db: sqlite3.Connection, counts: TrafficCounts, check_source: bool,
) -> Generator[bytes, None, ImportExtension]:
    """Read both tables from the caller's v45 snapshot and join its transaction.

    In write mode this follows an open COPY section and leaves the last COPY
    section open for finalization. The caller verifies the enclosing snapshot
    and appends this extension to all selected domains before committing.
    """
    validate_shape(db, "debug_traffic", DEBUG_COLUMNS)
    validate_shape(db, "request_raw", RAW_COLUMNS)
    next_debug_id = _next_row_id(db, "debug_traffic")
    next_raw_id = _next_row_id(db, "request_raw")

    if not check_source:
        yield _stage_statement("debug_traffic", DEBUG_COLUMNS)
    for row in _rows(db, "debug_traffic", DEBUG_COLUMNS):
        counts.debug_traffic += 1
        if not check_source:
            yield row

    if not check_source:
        yield _stage_statement("request_raw", RAW_COLUMNS)
    for row in _rows(db, "request_raw", RAW_COLUMNS):
        counts.request_raw += 1
        if not check_source:
            yield row

    return ImportExtension(
        tables=("debug_traffic", "request_raw"),
        insert=_insert_rows("debug_traffic", DEBUG_COLUMNS, next_debug_id)
        + _insert_rows("request_raw", RAW_COLUMNS, next_raw_id),
        verify=_verify_rows("debug_traffic", DEBUG_COLUMNS, "A2K09")
        + _verify_rows("request_raw", RAW_COLUMNS, "A2K10"),
    )

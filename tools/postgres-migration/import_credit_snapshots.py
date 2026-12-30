"""Stage SQLite v45 credit snapshot history for PostgreSQL v13."""

import sqlite3
from dataclasses import dataclass
from typing import Generator

from import_accounts_kv_and_logs import ImportExtension
from import_kv import ImportFailure, bytea_field, copy_row, validate_shape


SNAPSHOT_COLUMNS = [
    ("account_id", "TEXT", 1, 1, 0),
    ("wallet_type", "TEXT", 1, 2, 0),
    ("ts", "INTEGER", 1, 3, 0),
    ("credit_used", "REAL", 1, 0, 0),
    ("credit_remaining", "REAL", 1, 0, 0),
    ("credit_total", "REAL", 1, 0, 0),
]
SEEN_COLUMNS = [
    ("account_id", "TEXT", 0, 1, 0),
    ("first_ts", "INTEGER", 1, 0, 0),
]
DAILY_COLUMNS = [
    ("account_id", "TEXT", 1, 1, 0),
    ("day", "TEXT", 1, 2, 0),
    ("credit_used", "REAL", 1, 0, 0),
    ("resets", "INTEGER", 1, 0, 0),
    ("samples", "INTEGER", 1, 0, 0),
]
DAY_COLUMNS = [("day", "TEXT", 0, 1, 0)]
META_COLUMNS = [
    ("key", "TEXT", 0, 1, 0),
    ("value", "TEXT", 1, 0, 0),
]
TABLES = (
    ("account_credit_snapshots", SNAPSHOT_COLUMNS, "A2K22"),
    ("account_credit_seen", SEEN_COLUMNS, "A2K23"),
    ("account_credit_daily", DAILY_COLUMNS, "A2K24"),
    ("account_credit_daily_days", DAY_COLUMNS, "A2K25"),
    ("account_credit_meta", META_COLUMNS, "A2K26"),
)


@dataclass
class CreditSnapshotCounts:
    account_credit_snapshots: int = 0
    account_credit_seen: int = 0
    account_credit_daily: int = 0
    account_credit_daily_days: int = 0
    account_credit_meta: int = 0

    def receipt(self) -> tuple[int, ...]:
        return tuple(getattr(self, table) for table, _, _ in TABLES)


def source_rows(db: sqlite3.Connection, table: str, columns: list[tuple], *, optional: bool):
    if optional:
        exists = db.execute(
            """SELECT 1 FROM main.sqlite_schema
               WHERE name = ? COLLATE NOCASE AND type IN ('table', 'view')""", (table,),
        ).fetchone()
        if not exists:
            return
    validate_shape(db, table, columns)

    fields = ", ".join(name for name, *_ in columns)
    order = ", ".join(f"{name} COLLATE BINARY" if kind == "TEXT" else name
                      for name, kind, _, pk, _ in columns if pk)
    for number, row in enumerate(db.execute(f"SELECT {fields} FROM main.{table} ORDER BY {order}"), 1):
        encoded = []
        for (name, kind, required, pk, _), value in zip(columns, row, strict=True):
            if value is None and not required and not pk:
                encoded.append(None)
            elif kind == "TEXT" and isinstance(value, str):
                encoded.append(bytea_field(value))
            elif kind == "BLOB" and isinstance(value, bytes):
                encoded.append(bytea_field(value))
            elif kind == "INTEGER" and type(value) is int:
                encoded.append(str(value))
            elif kind == "REAL" and type(value) in (float, int):
                encoded.append(repr(value))
            else:
                raise ImportFailure(f"Source {table} row {number} has invalid {name} storage.")
        yield encoded


def stage_reviewed_table(
    db: sqlite3.Connection, table: str, columns: list[tuple], error_code: str, check_source: bool,
    *, optional: bool = False,
) -> Generator[bytes, None, tuple[int, ImportExtension]]:
    field_list = ", ".join(name for name, *_ in columns)
    keys = [name for name, _, _, pk, _ in columns if pk]
    stage = f"pg_temp.{table}_import_stage"
    if not check_source:
        yield f"""\
\\.
CREATE TEMP TABLE {table}_import_stage (LIKE agent2api.{table} INCLUDING DEFAULTS) ON COMMIT DROP;
ALTER TABLE {stage} ADD PRIMARY KEY ({", ".join(keys)});
COPY {stage} ({field_list}) FROM STDIN;
""".encode("ascii")

    count = 0
    for count, encoded in enumerate(source_rows(db, table, columns, optional=optional), 1):
        if not check_source:
            yield copy_row(*encoded)

    match = " AND ".join(f"target.{key} = source.{key}" for key in keys)
    differences = []
    for name, kind, _, pk, _ in columns:
        if pk:
            continue
        target, source = f"target.{name}", f"source.{name}"
        if kind == "REAL":
            target, source = f"float8send({target})", f"float8send({source})"
        differences.append(f"OR {target} IS DISTINCT FROM {source}")
    comparison = "\n           ".join(differences)
    return count, ImportExtension(
        tables=(table,),
        insert=f"""\
        INSERT INTO agent2api.{table} ({field_list}) SELECT {field_list} FROM {stage};
""",
        verify=f"""\
    IF EXISTS (
        SELECT 1 FROM agent2api.{table} AS target
        FULL JOIN {stage} AS source ON {match}
        WHERE target.{keys[0]} IS NULL OR source.{keys[0]} IS NULL
           {comparison}
    ) THEN
        RAISE EXCEPTION USING ERRCODE = '{error_code}', MESSAGE = 'The target {table} differs from the source';
    END IF;
""",
    )


def credit_snapshot_chunks(
    db: sqlite3.Connection, counts: CreditSnapshotCounts, check_source: bool,
) -> Generator[bytes, None, ImportExtension]:
    extensions = []
    for table, columns, error_code in TABLES:
        count, extension = yield from stage_reviewed_table(db, table, columns, error_code, check_source, optional=True)
        setattr(counts, table, count)
        extensions.append(extension)
    return ImportExtension(
        tables=tuple(table for table, _, _ in TABLES),
        insert="".join(extension.insert for extension in extensions),
        verify="".join(extension.verify for extension in extensions),
    )

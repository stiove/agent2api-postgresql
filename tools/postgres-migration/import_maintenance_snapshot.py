"""Stage SQLite v45 maintenance runs and items for PostgreSQL v12."""

import sqlite3
from dataclasses import dataclass
from typing import Generator

from import_accounts_kv_and_logs import ImportExtension
from import_kv import ImportFailure, bytea_field, copy_row, validate_shape


RUN_COLUMNS = [
    ("id", "TEXT", 0, 1, 0),
    ("task_id", "TEXT", 1, 0, 0),
    ("source", "TEXT", 1, 0, 0),
    ("retry_of", "TEXT", 0, 0, 0),
    ("started_at", "INTEGER", 1, 0, 0),
    ("heartbeat_at", "INTEGER", 1, 0, 0),
    ("finished_at", "INTEGER", 0, 0, 0),
    ("duration_ms", "INTEGER", 0, 0, 0),
    ("status", "TEXT", 1, 0, 0),
    ("refreshed", "INTEGER", 1, 0, 0),
    ("skipped", "INTEGER", 1, 0, 0),
    ("failed", "INTEGER", 1, 0, 0),
    ("total", "INTEGER", 1, 0, 0),
    ("error", "TEXT", 0, 0, 0),
    ("metadata", "TEXT", 0, 0, 0),
]
ITEM_COLUMNS = [
    ("run_id", "TEXT", 1, 1, 0),
    ("position", "INTEGER", 1, 2, 0),
    ("provider", "TEXT", 1, 0, 0),
    ("account_id", "TEXT", 0, 0, 0),
    ("account_name", "TEXT", 0, 0, 0),
    ("status", "TEXT", 1, 0, 0),
    ("data", "TEXT", 1, 0, 0),
]
TABLES = (
    ("maintenance_runs", RUN_COLUMNS, ("id",), "id COLLATE BINARY", "A2K20"),
    ("maintenance_items", ITEM_COLUMNS, ("run_id", "position"), "run_id COLLATE BINARY, position", "A2K21"),
)


@dataclass
class MaintenanceCounts:
    maintenance_runs: int = 0
    maintenance_items: int = 0


def maintenance_chunks(
    db: sqlite3.Connection, counts: MaintenanceCounts, check_source: bool,
) -> Generator[bytes, None, ImportExtension]:
    validate_shape(db, "maintenance_runs", RUN_COLUMNS)
    validate_shape(db, "maintenance_items", ITEM_COLUMNS)
    if db.execute(
        """SELECT 1 FROM main.maintenance_items AS item
           WHERE NOT EXISTS (SELECT 1 FROM main.maintenance_runs AS run WHERE run.id = item.run_id)
           LIMIT 1""",
    ).fetchone():
        raise ImportFailure("The source includes a maintenance item without its run.")

    inserts = []
    verifications = []
    for table, columns, keys, ordering, error_code in TABLES:
        field_list = ", ".join(name for name, *_ in columns)
        stage = f"pg_temp.{table}_import_stage"
        if not check_source:
            yield f"""\
\\.
CREATE TEMP TABLE {table}_import_stage (LIKE agent2api.{table}) ON COMMIT DROP;
ALTER TABLE {stage} ADD PRIMARY KEY ({", ".join(keys)});
COPY {stage} ({field_list}) FROM STDIN;
""".encode("ascii")

        count = 0
        rows = db.execute(f"SELECT {field_list} FROM main.{table} ORDER BY {ordering}")
        for count, row in enumerate(rows, 1):
            encoded = []
            for (name, kind, required, pk_index, _), value in zip(columns, row, strict=True):
                if value is None and not required and not pk_index:
                    encoded.append(None)
                elif kind == "TEXT" and isinstance(value, str):
                    encoded.append(bytea_field(value))
                elif kind == "INTEGER" and type(value) is int:
                    encoded.append(str(value))
                else:
                    raise ImportFailure(f"Source {table} row {count} has invalid {name} storage.")
            if not check_source:
                yield copy_row(*encoded)
        setattr(counts, table, count)

        inserts.append(f"""\
        INSERT INTO agent2api.{table} ({field_list}) SELECT {field_list} FROM {stage};
""")
        match = " AND ".join(f"target.{key} = source.{key}" for key in keys)
        target_columns = ", ".join(f"target.{name}" for name, *_ in columns if name not in keys)
        source_columns = ", ".join(f"source.{name}" for name, *_ in columns if name not in keys)
        verifications.append(f"""\
    IF EXISTS (
        SELECT 1 FROM agent2api.{table} AS target
        FULL JOIN {stage} AS source ON {match}
        WHERE target.{keys[0]} IS NULL OR source.{keys[0]} IS NULL
           OR ROW({target_columns}) IS DISTINCT FROM ROW({source_columns})
    ) THEN
        RAISE EXCEPTION USING ERRCODE = '{error_code}', MESSAGE = 'The target maintenance history differs from the source';
    END IF;
""")
    return ImportExtension(
        tables=tuple(table for table, *_ in TABLES),
        insert="".join(inserts),
        verify="".join(verifications),
    )

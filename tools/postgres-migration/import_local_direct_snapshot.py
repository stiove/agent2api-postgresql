"""Stage v45 local-direct request references and file checkpoints for PostgreSQL v9."""

import sqlite3
from dataclasses import dataclass
from typing import Generator

from import_accounts_kv_and_logs import ImportExtension
from import_kv import ImportFailure, bytea_field, copy_row, validate_shape


REF_COLUMNS = [
    ("request_id", "TEXT", 0, 1, 0),
    ("agent_id", "TEXT", 1, 0, 0),
    ("root_kind", "TEXT", 1, 0, 0),
    ("source_key", "TEXT", 1, 0, 0),
    ("conversation_id", "TEXT", 1, 0, 0),
    ("conversation_title", "TEXT", 1, 0, 0),
    ("workspace_uri", "TEXT", 1, 0, 0),
    ("db_path", "TEXT", 1, 0, 0),
    ("transcript_path", "TEXT", 1, 0, 0),
    ("step_index", "INTEGER", 1, 0, 0),
    ("response_id", "TEXT", 1, 0, 0),
    ("ts", "INTEGER", 1, 0, 0),
    ("created_at", "INTEGER", 1, 0, 0),
    ("device_id", "TEXT", 1, 0, 0),
    ("device_name", "TEXT", 1, 0, 0),
]
FILE_COLUMNS = [
    ("file_path", "TEXT", 0, 1, 0),
    ("agent_id", "TEXT", 1, 0, 0),
    ("mtime_ms", "INTEGER", 1, 0, 0),
    ("size_bytes", "INTEGER", 1, 0, 0),
    ("last_step_idx", "INTEGER", 1, 0, 0),
    ("updated_at", "INTEGER", 1, 0, 0),
]
TABLES = (
    ("local_direct_refs", REF_COLUMNS, "A2K14"),
    ("local_direct_files", FILE_COLUMNS, "A2K15"),
)


@dataclass
class LocalDirectCounts:
    local_direct_refs: int = 0
    local_direct_files: int = 0


def local_direct_chunks(
    db: sqlite3.Connection, counts: LocalDirectCounts, check_source: bool,
) -> Generator[bytes, None, ImportExtension]:
    """Add both local-direct tables to the caller's existing COPY transaction."""
    inserts = []
    verifications = []
    for table, columns, error_code in TABLES:
        validate_shape(db, table, columns)
        fields = [name for name, *_ in columns]
        key = fields[0]
        field_list = ", ".join(fields)
        stage = f"pg_temp.{table}_import_stage"
        if not check_source:
            constraints = f"ADD PRIMARY KEY ({key})"
            if table == "local_direct_refs":
                constraints += ", ADD UNIQUE (source_key)"
            yield f"""\
\\.
CREATE TEMP TABLE {table}_import_stage (LIKE agent2api.{table}) ON COMMIT DROP;
ALTER TABLE {stage} {constraints};
COPY {stage} ({field_list}) FROM STDIN;
""".encode("ascii")

        count = 0
        rows = db.execute(f"SELECT {field_list} FROM main.{table} ORDER BY {key} COLLATE BINARY")
        for count, row in enumerate(rows, 1):
            encoded = []
            for (name, kind, *_), value in zip(columns, row, strict=True):
                if kind == "TEXT" and isinstance(value, str):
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
        target_fields = ", ".join(f"target.{name}" for name in fields[1:])
        source_fields = ", ".join(f"source.{name}" for name in fields[1:])
        verifications.append(f"""\
    IF EXISTS (
        SELECT 1 FROM agent2api.{table} AS target
        FULL JOIN {stage} AS source ON target.{key} = source.{key}
        WHERE target.{key} IS NULL OR source.{key} IS NULL
           OR ROW({target_fields}) IS DISTINCT FROM ROW({source_fields})
    ) THEN
        RAISE EXCEPTION USING ERRCODE = '{error_code}', MESSAGE = 'The target local-direct rows differ from the source';
    END IF;
""")
    return ImportExtension(
        tables=tuple(table for table, _, _ in TABLES),
        insert="".join(inserts),
        verify="".join(verifications),
    )

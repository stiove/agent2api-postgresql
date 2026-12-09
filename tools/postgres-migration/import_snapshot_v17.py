"""Import all reviewed tables from one Agent2API v45 snapshot into PostgreSQL v17."""

import sys
from dataclasses import dataclass
from pathlib import Path

from import_accounts_kv_and_logs import finalize
from import_credit_snapshots import stage_reviewed_table
from import_kv import ImportFailure, read_v45_snapshot, validate_shape
from import_model_recency_snapshot import CURSOR_SEED_CONDITION, CURSOR_TABLE
from import_snapshot_v6 import import_transaction, run_cli
from import_snapshot_v16 import SnapshotCounts as V16SnapshotCounts
from import_snapshot_v16 import stage_snapshot_tables as stage_v16_tables
from snapshot_audit import TABLE_POLICIES


POSTGRES_SCHEMA_VERSION = 17
JOB_COLUMNS = [
    ("id", "TEXT", 0, 1, 0),
    ("owner", "TEXT", 1, 0, 0),
    ("request_id", "TEXT", 1, 0, 0),
    ("request_hash", "TEXT", 1, 0, 0),
    ("operation", "TEXT", 1, 0, 0),
    ("provider", "TEXT", 1, 0, 0),
    ("model", "TEXT", 1, 0, 0),
    ("account_id", "TEXT", 1, 0, 0),
    ("state", "TEXT", 1, 0, 0),
    ("created_at", "INTEGER", 1, 0, 0),
    ("updated_at", "INTEGER", 1, 0, 0),
    ("deadline_at", "INTEGER", 1, 0, 0),
    ("expires_at", "INTEGER", 1, 0, 0),
    ("reserved_bytes", "INTEGER", 1, 0, 0),
    ("result", "TEXT", 0, 0, 0),
    ("error", "TEXT", 0, 0, 0),
]
FILE_COLUMNS = [
    ("id", "TEXT", 0, 1, 0),
    ("job_id", "TEXT", 1, 0, 0),
    ("mime", "TEXT", 1, 0, 0),
    ("width", "INTEGER", 1, 0, 0),
    ("height", "INTEGER", 1, 0, 0),
    ("bytes", "BLOB", 1, 0, 0),
]


@dataclass
class SnapshotCounts(V16SnapshotCounts):
    tool_image_jobs: int = 0
    tool_image_files: int = 0

    def receipt(self) -> tuple[int, ...]:
        return (*super().receipt(), self.tool_image_jobs, self.tool_image_files)


def validate_table_coverage(db):
    source = dict(db.execute('SELECT name, type FROM pragma_table_list WHERE "schema" = ?', ("main",)))
    for name, kind in source.items():
        if not name.startswith("sqlite_") and (kind != "table" or name not in TABLE_POLICIES):
            raise ImportFailure("The source SQLite schema contains an unreviewed table or view.")
    if any(name not in source and not policy.lazy for name, policy in TABLE_POLICIES.items()):
        raise ImportFailure("The source SQLite schema is missing a required v45 table.")


def stage_snapshot_tables(db, snapshot, extractor, counts, check_source, schema_version):
    validate_table_coverage(db)
    validate_shape(db, "tool_image_jobs", JOB_COLUMNS)
    validate_shape(db, "tool_image_files", FILE_COLUMNS)
    if db.execute(
        """SELECT 1 FROM main.tool_image_files AS file
           WHERE NOT EXISTS (SELECT 1 FROM main.tool_image_jobs AS job WHERE job.id = file.job_id)
           LIMIT 1""",
    ).fetchone():
        raise ImportFailure("The source includes an image file without its job.")

    next_log_id, extensions = yield from stage_v16_tables(db, snapshot, extractor, counts, check_source, schema_version)
    counts.tool_image_jobs, jobs = yield from stage_reviewed_table(
        db, "tool_image_jobs", JOB_COLUMNS, "A2K33", check_source,
    )
    counts.tool_image_files, files = yield from stage_reviewed_table(
        db, "tool_image_files", FILE_COLUMNS, "A2K34", check_source,
    )
    extensions = (*extensions, jobs, files)
    staged_tables = ("kv", "accounts", "logs", *(name for extension in extensions for name in extension.tables))
    if len(staged_tables) != len(TABLE_POLICIES) or set(staged_tables) != TABLE_POLICIES.keys():
        raise ImportFailure("The importer does not cover all reviewed v45 tables.")
    return next_log_id, extensions


def script_chunks(snapshot: Path, extractor: list[str], counts: SnapshotCounts, check_source: bool):
    with read_v45_snapshot(snapshot) as db:
        next_log_id, extensions = yield from stage_snapshot_tables(
            db, snapshot, extractor, counts, check_source, POSTGRES_SCHEMA_VERSION,
        )
    if not check_source:
        yield finalize(next_log_id, *extensions, seed_conditions={CURSOR_TABLE: CURSOR_SEED_CONDITION})


def import_into_postgres(snapshot: Path, extractor: list[str], psql: list[str], env: dict[str, str]) -> dict:
    counts = SnapshotCounts()
    chunks = script_chunks(snapshot, extractor, counts, check_source=False)
    return import_transaction(chunks, counts, psql, env, POSTGRES_SCHEMA_VERSION)


def main() -> int:
    return run_cli(__doc__, POSTGRES_SCHEMA_VERSION, SnapshotCounts(), script_chunks)


if __name__ == "__main__":
    sys.exit(main())

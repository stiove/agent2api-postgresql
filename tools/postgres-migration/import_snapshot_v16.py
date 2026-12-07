"""Import thirty reviewed tables from one Agent2API v45 snapshot into PostgreSQL v16."""

import sys
from dataclasses import dataclass
from pathlib import Path

from import_accounts_kv_and_logs import finalize
from import_credit_snapshots import stage_reviewed_table
from import_kv import read_v45_snapshot
from import_model_recency_snapshot import CURSOR_SEED_CONDITION, CURSOR_TABLE
from import_snapshot_v6 import import_transaction, run_cli
from import_snapshot_v15 import SnapshotCounts as V15SnapshotCounts
from import_snapshot_v15 import stage_snapshot_tables as stage_v15_tables


POSTGRES_SCHEMA_VERSION = 16
SUBMISSION_COLUMNS = [
    ("scope", "TEXT", 1, 1, 0),
    ("thread_id", "TEXT", 1, 2, 0),
    ("local_id", "TEXT", 1, 3, 0),
    ("content_hash", "TEXT", 1, 0, 0),
    ("state", "TEXT", 1, 0, 0),
    ("turn_id", "TEXT", 0, 0, 0),
    ("updated_at", "INTEGER", 1, 0, 0),
]
THREAD_COLUMNS = [
    ("scope", "TEXT", 1, 1, 0),
    ("thread_id", "TEXT", 1, 2, 0),
    ("sandbox", "TEXT", 1, 0, 0),
]


@dataclass
class SnapshotCounts(V15SnapshotCounts):
    coding_submissions: int = 0
    coding_thread_settings: int = 0

    def receipt(self) -> tuple[int, ...]:
        return (*super().receipt(), self.coding_submissions, self.coding_thread_settings)


def stage_snapshot_tables(db, snapshot, extractor, counts, check_source, schema_version):
    next_log_id, extensions = yield from stage_v15_tables(db, snapshot, extractor, counts, check_source, schema_version)
    counts.coding_submissions, submissions = yield from stage_reviewed_table(
        db, "coding_submissions", SUBMISSION_COLUMNS, "A2K31", check_source,
    )
    counts.coding_thread_settings, threads = yield from stage_reviewed_table(
        db, "coding_thread_settings", THREAD_COLUMNS, "A2K32", check_source,
    )
    return next_log_id, (*extensions, submissions, threads)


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

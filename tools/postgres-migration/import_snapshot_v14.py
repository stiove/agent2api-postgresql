"""Import twenty-five reviewed tables from one Agent2API v45 snapshot into PostgreSQL v14."""

import sys
from dataclasses import dataclass
from pathlib import Path

from import_accounts_kv_and_logs import finalize
from import_credit_snapshots import stage_reviewed_table
from import_kv import read_v45_snapshot
from import_model_recency_snapshot import CURSOR_SEED_CONDITION, CURSOR_TABLE
from import_snapshot_v6 import import_transaction, run_cli
from import_snapshot_v13 import SnapshotCounts as V13SnapshotCounts
from import_snapshot_v13 import stage_snapshot_tables as stage_v13_tables


POSTGRES_SCHEMA_VERSION = 14
BALANCE_TABLE = "account_daily_balance_samples"
BALANCE_COLUMNS = [
    ("account_id", "TEXT", 1, 1, 0),
    ("day", "TEXT", 1, 2, 0),
    ("ts", "INTEGER", 1, 3, 0),
    ("remaining", "REAL", 1, 0, 0),
    ("credit_used", "REAL", 0, 0, 0),
    ("unit", "TEXT", 1, 0, 0),
]


@dataclass
class SnapshotCounts(V13SnapshotCounts):
    daily_balance_samples: int = 0

    def receipt(self) -> tuple[int, ...]:
        return (*super().receipt(), self.daily_balance_samples)


def stage_snapshot_tables(db, snapshot, extractor, counts, check_source, schema_version):
    next_log_id, extensions = yield from stage_v13_tables(db, snapshot, extractor, counts, check_source, schema_version)
    counts.daily_balance_samples, samples = yield from stage_reviewed_table(
        db, BALANCE_TABLE, BALANCE_COLUMNS, "A2K27", check_source, optional=True,
    )
    return next_log_id, (*extensions, samples)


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

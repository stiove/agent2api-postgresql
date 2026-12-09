"""Import fifteen reviewed tables from one Agent2API v45 snapshot into PostgreSQL v10."""

import sys
from dataclasses import dataclass, field
from pathlib import Path

from import_account_usage_snapshot import AccountUsageCounts, account_usage_chunks
from import_accounts_kv_and_logs import finalize
from import_kv import read_v45_snapshot
from import_snapshot_v6 import import_transaction, run_cli
from import_snapshot_v9 import SnapshotCounts as V9SnapshotCounts
from import_snapshot_v9 import stage_snapshot_tables as stage_v9_tables


POSTGRES_SCHEMA_VERSION = 10


@dataclass
class SnapshotCounts(V9SnapshotCounts):
    account_usage: AccountUsageCounts = field(default_factory=AccountUsageCounts)

    def receipt(self) -> tuple[int, ...]:
        return (*super().receipt(), self.account_usage.records)


def stage_snapshot_tables(db, snapshot, extractor, counts, check_source, schema_version):
    next_log_id, extensions = yield from stage_v9_tables(
        db, snapshot, extractor, counts, check_source, schema_version,
    )
    account_usage = yield from account_usage_chunks(db, counts.account_usage, check_source)
    return next_log_id, (*extensions, account_usage)


def script_chunks(snapshot: Path, extractor: list[str], counts: SnapshotCounts, check_source: bool):
    with read_v45_snapshot(snapshot) as db:
        next_log_id, extensions = yield from stage_snapshot_tables(
            db, snapshot, extractor, counts, check_source, POSTGRES_SCHEMA_VERSION,
        )
    if not check_source:
        yield finalize(next_log_id, *extensions)


def import_into_postgres(snapshot: Path, extractor: list[str], psql: list[str], env: dict[str, str]) -> dict:
    counts = SnapshotCounts()
    chunks = script_chunks(snapshot, extractor, counts, check_source=False)
    return import_transaction(chunks, counts, psql, env, POSTGRES_SCHEMA_VERSION)


def main() -> int:
    return run_cli(__doc__, POSTGRES_SCHEMA_VERSION, SnapshotCounts(), script_chunks)


if __name__ == "__main__":
    sys.exit(main())

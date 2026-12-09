"""Import twelve reviewed tables from one Agent2API v45 snapshot into PostgreSQL v8."""

import sys
from dataclasses import dataclass, field
from pathlib import Path

from import_accounts_kv_and_logs import finalize
from import_checkin_snapshot import CheckinCounts, checkin_chunks
from import_kv import read_v45_snapshot
from import_snapshot_v6 import import_transaction, run_cli
from import_snapshot_v7 import SnapshotCounts as V7SnapshotCounts
from import_snapshot_v7 import stage_snapshot_tables as stage_v7_tables


POSTGRES_SCHEMA_VERSION = 8


@dataclass
class SnapshotCounts(V7SnapshotCounts):
    checkin: CheckinCounts = field(default_factory=CheckinCounts)

    def receipt(self) -> tuple[int, ...]:
        return (*super().receipt(), self.checkin.records)


def stage_snapshot_tables(db, snapshot, extractor, counts, check_source, schema_version):
    next_log_id, extensions = yield from stage_v7_tables(
        db, snapshot, extractor, counts, check_source, schema_version,
    )
    checkin = yield from checkin_chunks(db, counts.checkin, check_source)
    return next_log_id, (*extensions, checkin)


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

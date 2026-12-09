"""Import fourteen reviewed tables from one Agent2API v45 snapshot into PostgreSQL v9."""

import sys
from dataclasses import dataclass, field
from pathlib import Path

from import_accounts_kv_and_logs import finalize
from import_kv import read_v45_snapshot
from import_local_direct_snapshot import LocalDirectCounts, local_direct_chunks
from import_snapshot_v6 import import_transaction, run_cli
from import_snapshot_v8 import SnapshotCounts as V8SnapshotCounts
from import_snapshot_v8 import stage_snapshot_tables as stage_v8_tables


POSTGRES_SCHEMA_VERSION = 9


@dataclass
class SnapshotCounts(V8SnapshotCounts):
    local_direct: LocalDirectCounts = field(default_factory=LocalDirectCounts)

    def receipt(self) -> tuple[int, ...]:
        return (*super().receipt(), self.local_direct.local_direct_refs, self.local_direct.local_direct_files)


def stage_snapshot_tables(db, snapshot, extractor, counts, check_source, schema_version):
    next_log_id, extensions = yield from stage_v8_tables(
        db, snapshot, extractor, counts, check_source, schema_version,
    )
    local_direct = yield from local_direct_chunks(db, counts.local_direct, check_source)
    return next_log_id, (*extensions, local_direct)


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

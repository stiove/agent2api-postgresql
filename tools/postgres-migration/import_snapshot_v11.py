"""Import seventeen reviewed tables from one Agent2API v45 snapshot into PostgreSQL v11."""

import sys
from dataclasses import dataclass, field
from pathlib import Path

from import_accounts_kv_and_logs import finalize
from import_kv import read_v45_snapshot
from import_model_recency_snapshot import (
    CURSOR_SEED_CONDITION, CURSOR_TABLE, ModelRecencyCounts, model_recency_chunks, preserve_request_recency,
)
from import_snapshot_v6 import import_transaction, run_cli
from import_snapshot_v10 import SnapshotCounts as V10SnapshotCounts
from import_snapshot_v10 import stage_snapshot_tables as stage_v10_tables


POSTGRES_SCHEMA_VERSION = 11


@dataclass
class SnapshotCounts(V10SnapshotCounts):
    recency: ModelRecencyCounts = field(default_factory=ModelRecencyCounts)

    def receipt(self) -> tuple[int, ...]:
        return (*super().receipt(), self.recency.models, self.recency.cursors)


def stage_snapshot_tables(db, snapshot, extractor, counts, check_source, schema_version):
    next_log_id, extensions = yield from stage_v10_tables(db, snapshot, extractor, counts, check_source, schema_version)
    recency = yield from model_recency_chunks(db, counts.recency, check_source)
    extensions = tuple(
        preserve_request_recency(extension) if "requests" in extension.tables else extension
        for extension in extensions
    )
    return next_log_id, (*extensions, recency)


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

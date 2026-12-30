"""Import a reviewed Agent2API SQLite v45 snapshot into PostgreSQL schema v20."""

import sys
from pathlib import Path

from import_accounts_kv_and_logs import ImportExtension, finalize
from import_kv import read_v45_snapshot
from import_model_recency_snapshot import CURSOR_SEED_CONDITION, CURSOR_TABLE
from import_snapshot_v6 import import_transaction, run_cli
from import_snapshot_v17 import SnapshotCounts, stage_snapshot_tables


POSTGRES_SCHEMA_VERSION = 20

# These fields have no SQLite v45 source. A retry may report an identical
# target only if the extra columns still contain the migration defaults.
VERIFY_DEFAULTS = ImportExtension(verify="""
    IF EXISTS (SELECT 1 FROM agent2api.task_plugins WHERE declares_captcha <> 0 OR captcha_allowed <> 1)
       OR EXISTS (SELECT 1 FROM agent2api.requests WHERE log_cleared OR stats_cleared OR client_ip <> ''::bytea)
       OR EXISTS (SELECT 1 FROM agent2api.debug_traffic WHERE capture_mode <> 'all'::bytea OR error_attempts <> '[]'::bytea)
       OR EXISTS (SELECT 1 FROM agent2api.account_credit_snapshots WHERE credit_expired <> 0)
       OR EXISTS (SELECT 1 FROM agent2api.account_credit_daily WHERE credit_expired <> 0)
    THEN
        RAISE EXCEPTION USING ERRCODE = 'A2K35', MESSAGE = 'PostgreSQL-specific fields differ';
    END IF;
""")


def script_chunks(snapshot: Path, extractor: list[str], counts: SnapshotCounts, check_source: bool):
    with read_v45_snapshot(snapshot) as db:
        next_log_id, extensions = yield from stage_snapshot_tables(
            db, snapshot, extractor, counts, check_source, POSTGRES_SCHEMA_VERSION,
        )
    if not check_source:
        yield finalize(next_log_id, *extensions, VERIFY_DEFAULTS,
                       seed_conditions={CURSOR_TABLE: CURSOR_SEED_CONDITION})


def import_into_postgres(snapshot: Path, extractor: list[str], psql: list[str], env: dict[str, str]) -> dict:
    counts = SnapshotCounts()
    chunks = script_chunks(snapshot, extractor, counts, check_source=False)
    return import_transaction(chunks, counts, psql, env, POSTGRES_SCHEMA_VERSION)


if __name__ == "__main__":
    sys.exit(run_cli(__doc__, POSTGRES_SCHEMA_VERSION, SnapshotCounts(), script_chunks))

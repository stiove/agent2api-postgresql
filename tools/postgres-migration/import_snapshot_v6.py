"""Import the nine reviewed tables from one Agent2API v45 snapshot into PostgreSQL v6."""

import json
import os
import sys
from dataclasses import asdict, dataclass, field
from pathlib import Path

from import_accounts_kv_and_logs import core_chunks, finalize, stream_transaction, verify_receipt
from import_assistant_snapshot import ASSISTANT, AssistantCounts, assistant_chunks
from import_kv import ImportFailure, parse_cli, read_v45_snapshot
from import_request_stats_snapshot import StatCounts, stats_chunks
from import_traffic_snapshot import TrafficCounts, traffic_chunks


POSTGRES_SCHEMA_VERSION = 6


@dataclass
class SnapshotCounts(AssistantCounts):
    stats: StatCounts = field(default_factory=StatCounts)
    traffic: TrafficCounts = field(default_factory=TrafficCounts)

    def receipt(self) -> tuple[int, ...]:
        return (
            self.kv, self.accounts, self.logs,
            self.assistant_sessions, self.assistant_images,
            self.stats.requests, self.stats.request_daily,
            self.traffic.debug_traffic, self.traffic.request_raw,
        )


def stage_snapshot_tables(db, snapshot, extractor, counts, check_source, schema_version):
    next_log_id = yield from core_chunks(db, counts, check_source, schema_version)
    yield from assistant_chunks(db, counts, check_source)
    stats = yield from stats_chunks(snapshot, extractor, counts.stats, check_source)
    traffic = yield from traffic_chunks(db, counts.traffic, check_source)
    return next_log_id, (ASSISTANT, stats, traffic)


def script_chunks(snapshot: Path, extractor: list[str], counts: SnapshotCounts, check_source: bool):
    with read_v45_snapshot(snapshot) as db:
        next_log_id, extensions = yield from stage_snapshot_tables(
            db, snapshot, extractor, counts, check_source, POSTGRES_SCHEMA_VERSION,
        )
    if not check_source:
        yield finalize(next_log_id, *extensions)


def report(status: str, counts: SnapshotCounts, schema_version: int = POSTGRES_SCHEMA_VERSION) -> dict:
    return {"scope": f"postgres_schema_v{schema_version}", "status": status, "rows": asdict(counts)}


def import_into_postgres(snapshot: Path, extractor: list[str], psql: list[str], env: dict[str, str]) -> dict:
    counts = SnapshotCounts()
    chunks = script_chunks(snapshot, extractor, counts, check_source=False)
    return import_transaction(chunks, counts, psql, env, POSTGRES_SCHEMA_VERSION)


def import_transaction(chunks, counts: SnapshotCounts, psql: list[str], env: dict[str, str], schema_version: int) -> dict:
    output = stream_transaction(chunks, psql, env, schema_version)
    return report(verify_receipt(output, counts.receipt()), counts, schema_version)


def run_cli(description, schema_version, counts, make_chunks) -> int:
    parsed = parse_cli(description, f"PostgreSQL v{schema_version} data", stats_extractor=True)
    try:
        try:
            extractor_path = parsed.stats_extractor.resolve(strict=True)
        except OSError:
            raise ImportFailure("Could not resolve the offline statistics extractor.") from None
        if not extractor_path.is_file():
            raise ImportFailure("The offline statistics extractor must be an executable file.")
        extractor = [str(extractor_path)]
        chunks = make_chunks(parsed.snapshot, extractor, counts, check_source=parsed.check_source)
        if parsed.check_source:
            for _ in chunks:
                pass
            result = report("source_valid", counts, schema_version)
        else:
            result = import_transaction(
                chunks, counts, ["psql", "--dbname", parsed.database], os.environ.copy(), schema_version,
            )
    except ImportFailure as error:
        print(str(error), file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


def main() -> int:
    return run_cli(__doc__, POSTGRES_SCHEMA_VERSION, SnapshotCounts(), script_chunks)


if __name__ == "__main__":
    sys.exit(main())

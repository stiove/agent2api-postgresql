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


def script_chunks(snapshot: Path, extractor: list[str], counts: SnapshotCounts, check_source: bool):
    with read_v45_snapshot(snapshot) as db:
        next_log_id = yield from core_chunks(db, counts, check_source, POSTGRES_SCHEMA_VERSION)
        yield from assistant_chunks(db, counts, check_source)
        stats = yield from stats_chunks(snapshot, extractor, counts.stats, check_source)
        traffic = yield from traffic_chunks(db, counts.traffic, check_source)
    if not check_source:
        yield finalize(next_log_id, ASSISTANT, stats, traffic)


def report(status: str, counts: SnapshotCounts) -> dict:
    return {"scope": "postgres_schema_v6", "status": status, "rows": asdict(counts)}


def import_into_postgres(snapshot: Path, extractor: list[str], psql: list[str], env: dict[str, str]) -> dict:
    counts = SnapshotCounts()
    chunks = script_chunks(snapshot, extractor, counts, check_source=False)
    output = stream_transaction(chunks, psql, env, POSTGRES_SCHEMA_VERSION)
    return report(verify_receipt(output, counts.receipt()), counts)


def main() -> int:
    parsed = parse_cli(__doc__, "PostgreSQL v6 data", stats_extractor=True)
    try:
        try:
            extractor_path = parsed.stats_extractor.resolve(strict=True)
        except OSError:
            raise ImportFailure("Could not resolve the offline statistics extractor.") from None
        if not extractor_path.is_file():
            raise ImportFailure("The offline statistics extractor must be an executable file.")
        extractor = [str(extractor_path)]
        if parsed.check_source:
            counts = SnapshotCounts()
            for _ in script_chunks(parsed.snapshot, extractor, counts, check_source=True):
                pass
            result = report("source_valid", counts)
        else:
            result = import_into_postgres(
                parsed.snapshot, extractor, ["psql", "--dbname", parsed.database], os.environ.copy(),
            )
    except ImportFailure as error:
        print(str(error), file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())

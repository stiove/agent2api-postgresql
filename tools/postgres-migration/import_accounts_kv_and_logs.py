"""Copy encrypted accounts, KV and event logs from one Agent2API v45 SQLite snapshot."""

import json
import os
import re
import sqlite3
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

from import_accounts_and_kv import (
    ACCOUNTS_STAGE, INSERT_ACCOUNTS_AND_KV, MAX_SQLITE_ROWID, VERIFY_ACCOUNTS_AND_KV,
    extract_accounts_and_kv,
)
from import_kv import (
    KV_STAGE, ImportFailure, copy_row, is_pg_text, parse_cli, read_v45_snapshot,
    run_psql, transaction_start, validate_shape,
)


POSTGRES_SCHEMA_VERSION = 3
COPY_TIMEOUT_SECONDS = 1800
LOG_WRITE_LOCK = int.from_bytes(b"A2APILOG", "big")
LOG_COLUMNS = [
    ("id", "INTEGER", 0, 1, 0),
    ("ts", "INTEGER", 1, 0, 0),
    ("level", "TEXT", 1, 0, 0),
    ("category", "TEXT", 1, 0, 0),
    ("message", "TEXT", 1, 0, 0),
    ("data", "TEXT", 0, 0, 0),
    ("routine", "INTEGER", 1, 0, 0),
]

LOGS_STAGE = b"""\
\\.
CREATE TEMP TABLE logs_import_stage (
    id bigint PRIMARY KEY,
    ts bigint NOT NULL,
    level text COLLATE "C" NOT NULL,
    category text COLLATE "C" NOT NULL,
    message bytea NOT NULL,
    data text COLLATE "C",
    routine boolean NOT NULL
) ON COMMIT DROP;
COPY pg_temp.logs_import_stage (id, ts, level, category, message, data, routine) FROM STDIN;
"""


@dataclass(frozen=True)
class ImportExtension:
    # These are reviewed SQL literals from a schema-specific importer, not
    # identifiers or SQL fragments supplied by the SQLite snapshot.
    tables: tuple[str, ...] = ()
    insert: str = ""
    verify: str = ""


def finalize(
    next_log_id: int, *extensions: ImportExtension, seed_conditions: dict[str, str] | None = None,
) -> bytes:
    tables = ("kv", "accounts", "logs", *(table for extension in extensions for table in extension.tables))
    extension_inserts = "\n".join(extension.insert for extension in extensions)
    extension_verifications = "\n".join(extension.verify for extension in extensions)
    locked = ", ".join(f"agent2api.{table}" for table in tables)
    # Conditions describe rows installed by a migration on an otherwise empty target.
    seed_conditions = seed_conditions or {}
    not_empty = "\n        OR ".join(
        f"EXISTS (SELECT 1 FROM agent2api.{table}"
        + (f" WHERE NOT ({seed_conditions[table]})" if table in seed_conditions else "")
        + ")"
        for table in tables
    )
    staged_counts = ",\n       ".join(
        f"(SELECT count(*) FROM pg_temp.{table}_import_stage) AS {table}_count"
        for table in tables
    )
    receipt_fields = " ".join(f":{table}_count" for table in tables)
    return f"""\
\\.
DO $lock$
BEGIN
    PERFORM pg_advisory_xact_lock({LOG_WRITE_LOCK});
END
$lock$;
LOCK TABLE {locked} IN SHARE ROW EXCLUSIVE MODE;
DO $verify$
DECLARE
    target_has_rows boolean;
    max_storage_order bigint;
    identity_sequence regclass;
BEGIN
    SELECT {not_empty} INTO target_has_rows;
    IF NOT target_has_rows THEN
{INSERT_ACCOUNTS_AND_KV}
        INSERT INTO agent2api.logs (id, ts, level, category, message, data, routine)
        SELECT id, ts, level, category, message, data, routine FROM pg_temp.logs_import_stage;
        identity_sequence := pg_get_serial_sequence('agent2api.logs', 'id')::regclass;
        IF identity_sequence IS NULL THEN
            RAISE EXCEPTION USING ERRCODE = 'A2K01', MESSAGE = 'Log identity is missing';
        END IF;
        EXECUTE format('ALTER SEQUENCE %s RESTART WITH %s', identity_sequence, {next_log_id});
{extension_inserts}
    END IF;
{VERIFY_ACCOUNTS_AND_KV}
    IF EXISTS (
        SELECT 1
        FROM agent2api.logs AS target
        FULL JOIN pg_temp.logs_import_stage AS source ON target.id = source.id
        WHERE target.id IS NULL OR source.id IS NULL
           OR ROW(target.ts, target.level COLLATE "C", target.category COLLATE "C",
                  target.message, target.data COLLATE "C", target.routine)
              IS DISTINCT FROM ROW(source.ts, source.level, source.category,
                               source.message, source.data, source.routine)
    ) THEN
        RAISE EXCEPTION USING ERRCODE = 'A2K04', MESSAGE = 'The target logs do not match the source';
    END IF;
{extension_verifications}
    PERFORM set_config('agent2api_import.outcome',
        CASE WHEN target_has_rows THEN 'already_identical' ELSE 'imported' END, true);
END
$verify$;
SELECT current_setting('agent2api_import.outcome') AS outcome,
       {staged_counts} \\gset
COMMIT;
\\echo :outcome {receipt_fields}
""".encode()


@dataclass
class RowCounts:
    kv: int = 0
    accounts: int = 0
    logs: int = 0


def log_next_id(db: sqlite3.Connection) -> int:
    validate_shape(db, "logs", LOG_COLUMNS)
    stored = db.execute("SELECT value FROM main.kv WHERE key = 'logsNextId'").fetchone()
    watermark = 1
    if stored is not None:
        counter = stored[0].strip()
        if not re.fullmatch(r"\+?[0-9]+", counter):
            raise ImportFailure("The source log number watermark is not an unsigned decimal integer.")
        digits = counter.removeprefix("+").lstrip("0") or "0"
        if len(digits) > 19:
            raise ImportFailure("The source log number watermark exceeds PostgreSQL BIGINT.")
        watermark = int(digits)
    highest = db.execute("SELECT max(id) FROM main.logs").fetchone()[0]
    next_id = max(1, watermark, 1 + (highest if highest is not None else 0))
    if next_id > MAX_SQLITE_ROWID:
        raise ImportFailure("The source log number watermark exceeds PostgreSQL BIGINT.")
    return next_id


def log_rows(db: sqlite3.Connection):
    records = db.execute("SELECT id, ts, level, category, message, data, routine FROM main.logs ORDER BY id")
    for number, (log_id, ts, level, category, message, data, routine) in enumerate(records, 1):
        if not all(type(value) is int for value in (log_id, ts, routine)) or routine not in (0, 1):
            raise ImportFailure(f"Source log row {number} has invalid integer projections or an invalid routine flag.")
        if not is_pg_text(level) or not is_pg_text(category) or (data is not None and not is_pg_text(data)):
            raise ImportFailure(f"Source log row {number} has a field incompatible with PostgreSQL TEXT.")
        if not isinstance(message, str):
            raise ImportFailure(f"Source log row {number} does not contain a UTF-8 text message.")
        yield log_id, ts, level, category, message.encode("utf-8"), data, routine


def core_chunks(db: sqlite3.Connection, counts: RowCounts, check_source: bool, schema_version: int):
    initial = extract_accounts_and_kv(db)
    counts.kv = initial.kv.rows
    counts.accounts = initial.account_rows
    next_id = log_next_id(db)
    if not check_source:
        yield transaction_start(schema_version, statement_timeout_ms=COPY_TIMEOUT_SECONDS * 1000)
        yield KV_STAGE
        yield initial.kv.copy_data
        yield ACCOUNTS_STAGE
        yield initial.account_copy_data
        yield LOGS_STAGE
    del initial
    for log_id, ts, level, category, message, data, routine in log_rows(db):
        counts.logs += 1
        if not check_source:
            yield copy_row(str(log_id), str(ts), level, category, "\\x" + message.hex(), data, "t" if routine else "f")
    return next_id


def script_chunks(snapshot: Path, counts: RowCounts, check_source: bool):
    with read_v45_snapshot(snapshot) as db:
        next_id = yield from core_chunks(db, counts, check_source, POSTGRES_SCHEMA_VERSION)
    # A failed row or the snapshot's end-of-read consistency check prevents COMMIT.
    if not check_source:
        yield finalize(next_id)


def feed(writer: BinaryIO, chunks):
    with writer, closing(chunks):
        for chunk in chunks:
            writer.write(chunk)


def stream_transaction(chunks, psql: list[str], env: dict[str, str], schema_version: int) -> bytes:
    read_fd, write_fd = os.pipe()
    reader = os.fdopen(read_fd, "rb")
    writer = os.fdopen(write_fd, "wb", buffering=64 * 1024)
    with ThreadPoolExecutor(max_workers=1) as worker:
        produced = worker.submit(feed, writer, chunks)
        pg_failure = None
        try:
            output = run_psql(
                psql, env, None, schema_version, stdin=reader, timeout=COPY_TIMEOUT_SECONDS,
            )
        except ImportFailure as error:
            pg_failure = error
        finally:
            # Close the parent reader too to unblock the writer on a failed client.
            reader.close()
        try:
            produced.result()
        except BrokenPipeError:
            if pg_failure is None:
                raise ImportFailure("PostgreSQL closed the import stream early.") from None
        if pg_failure is not None:
            raise pg_failure
    return output


def verify_receipt(output: bytes, expected_counts: tuple[int, ...]) -> str:
    status, _, counts = output.strip().partition(b" ")
    expected = b" ".join(str(count).encode("ascii") for count in expected_counts)
    if status not in (b"imported", b"already_identical") or counts != expected:
        raise ImportFailure("PostgreSQL did not confirm the imported row counts. Re-run for exact verification.")
    return status.decode("ascii")


def import_into_postgres(snapshot: Path, psql: list[str], env: dict[str, str]) -> dict:
    counts = RowCounts()
    chunks = script_chunks(snapshot, counts, check_source=False)
    output = stream_transaction(chunks, psql, env, POSTGRES_SCHEMA_VERSION)
    return report(verify_receipt(output, (counts.kv, counts.accounts, counts.logs)), counts)


def report(status: str, counts: RowCounts) -> dict:
    return {
        "scope": "accounts_kv_and_logs",
        "status": status,
        "kv_rows": counts.kv,
        "account_rows": counts.accounts,
        "log_rows": counts.logs,
    }


def main() -> int:
    parsed = parse_cli(__doc__, "accounts, KV and logs")
    try:
        if parsed.check_source:
            counts = RowCounts()
            for _ in script_chunks(parsed.snapshot, counts, check_source=True):
                pass
            result = report("source_valid", counts)
        else:
            result = import_into_postgres(parsed.snapshot, ["psql", "--dbname", parsed.database], os.environ.copy())
    except ImportFailure as error:
        print(str(error), file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())

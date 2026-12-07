"""Copy encrypted accounts and KV from one Agent2API v45 SQLite snapshot."""

import base64
import binascii
import json
import os
import re
import sqlite3
import sys
from dataclasses import dataclass
from pathlib import Path

from import_kv import (
    KV_DIFFERENCE, KV_STAGE, ExtractedKv, ImportFailure, copy_row, extract_kv_rows,
    is_pg_text, parse_cli, read_v45_snapshot, run_psql, transaction_start, validate_shape,
)


POSTGRES_SCHEMA_VERSION = 2
MAX_SQLITE_ROWID = 2**63 - 1
ACCOUNT_COLUMNS = [
    ("id", "TEXT", 0, 1, 0),
    ("provider", "TEXT", 1, 0, 0),
    ("priority", "INTEGER", 1, 0, 0),
    ("enabled", "INTEGER", 1, 0, 0),
    ("added_at", "INTEGER", 1, 0, 0),
    ("data", "TEXT", 1, 0, 0),
]

ACCOUNTS_STAGE = b"""\
\\.
CREATE TEMP TABLE accounts_import_stage (
    id text COLLATE "C" PRIMARY KEY,
    provider text COLLATE "C" NOT NULL,
    priority bigint NOT NULL,
    enabled boolean NOT NULL,
    added_at bigint NOT NULL,
    data text COLLATE "C" NOT NULL,
    storage_order bigint UNIQUE NOT NULL
) ON COMMIT DROP;
COPY pg_temp.accounts_import_stage (id, provider, priority, enabled, added_at, data, storage_order) FROM STDIN;
"""

INSERT_ACCOUNTS_AND_KV = """\
        INSERT INTO agent2api.kv (key, value) SELECT key, value FROM pg_temp.kv_import_stage;
        INSERT INTO agent2api.accounts (id, provider, priority, enabled, added_at, data, storage_order)
        SELECT id, provider, priority, enabled, added_at, data, storage_order
        FROM pg_temp.accounts_import_stage ORDER BY storage_order;

        SELECT max(storage_order) INTO max_storage_order FROM agent2api.accounts;
        IF max_storage_order IS NOT NULL THEN
            identity_sequence := pg_get_serial_sequence('agent2api.accounts', 'storage_order')::regclass;
            IF identity_sequence IS NULL THEN
                RAISE EXCEPTION USING ERRCODE = 'A2K01', MESSAGE = 'Account order identity is missing';
            END IF;
            EXECUTE format('ALTER SEQUENCE %s RESTART WITH %s',
                           identity_sequence, greatest(0, max_storage_order) + 1);
        END IF;
"""

VERIFY_ACCOUNTS_AND_KV = f"""\
    IF EXISTS (
{KV_DIFFERENCE}
    ) THEN
        RAISE EXCEPTION USING ERRCODE = 'A2K02', MESSAGE = 'The target KV does not match the source';
    END IF;
    IF EXISTS (
        SELECT 1
        FROM agent2api.accounts AS target
        FULL JOIN pg_temp.accounts_import_stage AS source ON target.id COLLATE "C" = source.id
        WHERE target.id IS NULL OR source.id IS NULL
           OR ROW(target.provider COLLATE "C", target.priority, target.enabled,
                  target.added_at, target.data COLLATE "C", target.storage_order)
              IS DISTINCT FROM
              ROW(source.provider, source.priority, source.enabled,
                  source.added_at, source.data, source.storage_order)
    ) THEN
        RAISE EXCEPTION USING ERRCODE = 'A2K03', MESSAGE = 'The target accounts do not match the source';
    END IF;
"""

FINALIZE = f"""\
\\.
LOCK TABLE agent2api.kv, agent2api.accounts IN SHARE ROW EXCLUSIVE MODE;
DO $verify$
DECLARE
    target_has_rows boolean;
    max_storage_order bigint;
    identity_sequence regclass;
BEGIN
    SELECT EXISTS (SELECT 1 FROM agent2api.kv) OR EXISTS (SELECT 1 FROM agent2api.accounts)
      INTO target_has_rows;
    IF NOT target_has_rows THEN
{INSERT_ACCOUNTS_AND_KV}
    END IF;
{VERIFY_ACCOUNTS_AND_KV}
    PERFORM set_config('agent2api_import.outcome',
        CASE WHEN target_has_rows THEN 'already_identical' ELSE 'imported' END, true);
END
$verify$;
SELECT current_setting('agent2api_import.outcome') AS outcome,
       (SELECT count(*) FROM pg_temp.kv_import_stage) AS kv_count,
       (SELECT count(*) FROM pg_temp.accounts_import_stage) AS account_count \\gset
COMMIT;
\\echo :outcome :kv_count :account_count
""".encode()


@dataclass(frozen=True)
class ExtractedSnapshot:
    kv: ExtractedKv
    account_rows: int
    account_copy_data: bytes


def is_account_envelope(value: str) -> bool:
    # Match the v45 runtime's enc1 envelope. This only checks the envelope shape;
    # verification with the original account key belongs to runtime acceptance.
    if not value.startswith("enc1:"):
        return False
    encoded = value[5:].rstrip()
    try:
        decoded = base64.b64decode(encoded, validate=True)
    except (ValueError, binascii.Error):
        return False
    return len(decoded) > 12 + 16 and base64.b64encode(decoded).decode("ascii") == encoded


def extract_account_rows(db: sqlite3.Connection) -> tuple[int, bytes]:
    validate_shape(db, "accounts", ACCOUNT_COLUMNS)
    payload = bytearray()
    rows = 0
    ordered = db.execute(
        "SELECT id, provider, priority, enabled, added_at, data, rowid FROM main.accounts ORDER BY rowid"
    )
    for rows, (account_id, provider, priority, enabled, added_at, data, rowid) in enumerate(ordered, 1):
        if not all(is_pg_text(value) for value in (account_id, provider, data)):
            raise ImportFailure(f"Source account row {rows} has a non-text, NULL or NUL-bearing field.")
        if not account_id or not provider:
            raise ImportFailure(f"Source account row {rows} has an empty account ID or provider.")
        if not all(type(value) is int for value in (priority, enabled, added_at, rowid)) or enabled not in (0, 1):
            raise ImportFailure(f"Source account row {rows} has invalid integer projections or an invalid enabled flag.")
        if rowid == MAX_SQLITE_ROWID:
            raise ImportFailure("The source account rowid exhausts the PostgreSQL order identity range.")
        if not is_account_envelope(data):
            raise ImportFailure(f"Source account row {rows} is not a valid enc1 envelope. Repair a source copy before import.")
        payload.extend(copy_row(
            account_id, provider, str(priority), "t" if enabled else "f", str(added_at), data, str(rowid),
        ))
    return rows, bytes(payload)


def extract_accounts_and_kv(db: sqlite3.Connection) -> ExtractedSnapshot:
    kv = extract_kv_rows(db)
    count, accounts = extract_account_rows(db)
    return ExtractedSnapshot(kv, count, accounts)


def extract_snapshot(snapshot: Path) -> ExtractedSnapshot:
    with read_v45_snapshot(snapshot) as db:
        return extract_accounts_and_kv(db)


def import_into_postgres(extracted: ExtractedSnapshot, psql: list[str], env: dict[str, str]) -> dict:
    payload = b"".join((
        transaction_start(POSTGRES_SCHEMA_VERSION), KV_STAGE, extracted.kv.copy_data,
        ACCOUNTS_STAGE, extracted.account_copy_data, FINALIZE,
    ))
    output = run_psql(psql, env, payload, POSTGRES_SCHEMA_VERSION)
    status = re.fullmatch(rb"(imported|already_identical) (\d+) (\d+)\r?\n?", output)
    if status is None or (int(status[2]), int(status[3])) != (extracted.kv.rows, extracted.account_rows):
        raise ImportFailure("PostgreSQL did not confirm both imported row counts. Re-run for exact verification.")
    return {
        "scope": "accounts_and_kv",
        "status": status[1].decode("ascii"),
        "verified_kv_rows": extracted.kv.rows,
        "verified_account_rows": extracted.account_rows,
    }


def main() -> int:
    parsed = parse_cli(__doc__, "accounts and KV")
    try:
        snapshot = extract_snapshot(parsed.snapshot)
        if parsed.check_source:
            result = {
                "scope": "accounts_and_kv",
                "status": "source_valid",
                "source_kv_rows": snapshot.kv.rows,
                "source_account_rows": snapshot.account_rows,
            }
        else:
            result = import_into_postgres(snapshot, ["psql", "--dbname", parsed.database], os.environ.copy())
    except ImportFailure as error:
        print(str(error), file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())

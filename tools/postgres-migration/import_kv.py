"""Copy only the key-value table from an Agent2API v45 SQLite snapshot into PostgreSQL."""

import argparse
from contextlib import contextmanager
import json
import os
import re
import sqlite3
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

from snapshot_audit import SOURCE_SCHEMA_VERSION, open_snapshot


POSTGRES_SCHEMA_VERSION = 1
MAX_SQLITE_ROWID = 2**63 - 1
# Must match db/postgres/migrate.rs. Keep this lock until import verification commits.
MIGRATION_LOCK = int.from_bytes(b"A2API_DB", "big")
PSQL_OPTIONS = [
    "--no-psqlrc", "--no-password", "--quiet", "--tuples-only", "--no-align",
    "--set=ON_ERROR_STOP=1", "--set=VERBOSITY=verbose",
]

def transaction_start(schema_version: int, statement_timeout_ms: int = 180_000) -> bytes:
    expected_versions = ", ".join(str(version) for version in range(1, schema_version + 1))
    return f"""\
BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = {statement_timeout_ms};
SET LOCAL client_encoding = 'UTF8';
SET LOCAL search_path = pg_catalog;
DO $guard$
BEGIN
    PERFORM pg_advisory_xact_lock({MIGRATION_LOCK});
    IF current_setting('server_encoding') <> 'UTF8'
       OR (SELECT array_agg(version ORDER BY version) FROM agent2api.schema_migrations)
          IS DISTINCT FROM ARRAY[{expected_versions}]::bigint[]
    THEN
        RAISE EXCEPTION USING ERRCODE = 'A2K01', MESSAGE = 'Unsupported PostgreSQL target schema';
    END IF;
END
$guard$;
""".encode()


KV_STAGE = b"""\
CREATE TEMP TABLE kv_import_stage (
    key text COLLATE "C" PRIMARY KEY,
    value text COLLATE "C" NOT NULL
) ON COMMIT DROP;
COPY pg_temp.kv_import_stage (key, value) FROM STDIN;
"""

KV_DIFFERENCE = """\
SELECT 1
FROM agent2api.kv AS target
FULL JOIN pg_temp.kv_import_stage AS source ON target.key COLLATE "C" = source.key
WHERE target.key IS NULL OR source.key IS NULL
   OR target.value COLLATE "C" IS DISTINCT FROM source.value
"""

FINALIZE = f"""\
\\.
LOCK TABLE agent2api.kv IN SHARE ROW EXCLUSIVE MODE;
DO $verify$
DECLARE
    target_has_rows boolean;
BEGIN
    SELECT EXISTS (SELECT 1 FROM agent2api.kv) INTO target_has_rows;
    IF NOT target_has_rows THEN
        INSERT INTO agent2api.kv (key, value) SELECT key, value FROM pg_temp.kv_import_stage;
    END IF;
    IF EXISTS (
{KV_DIFFERENCE}
    ) THEN
        RAISE EXCEPTION USING ERRCODE = 'A2K02', MESSAGE = 'The target KV does not match the source';
    END IF;
    PERFORM set_config('agent2api_import.outcome',
        CASE WHEN target_has_rows THEN 'already_identical' ELSE 'imported' END, true);
END
$verify$;
SELECT current_setting('agent2api_import.outcome') AS outcome,
       count(*) AS imported_rows FROM pg_temp.kv_import_stage \\gset
COMMIT;
\\echo :outcome :imported_rows
""".encode()


class ImportFailure(Exception):
    """An import error whose message is safe to show without row or login data."""


@dataclass(frozen=True)
class ExtractedKv:
    rows: int
    copy_data: bytes


def escape_text(value: str) -> str:
    # COPY text parses backslash escapes, and physical newlines end a row.
    return value.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r")


def copy_row(*values: str | None) -> bytes:
    fields = (r"\N" if value is None else escape_text(value) for value in values)
    return ("\t".join(fields) + "\n").encode("utf-8")


def bytea_field(value: str | bytes | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        value = value.encode("utf-8")
    return "\\x" + value.hex()


def is_pg_text(value) -> bool:
    return isinstance(value, str) and "\0" not in value


@contextmanager
def read_v45_snapshot(snapshot: Path):
    try:
        with open_snapshot(snapshot) as db:
            if db.execute("PRAGMA main.user_version").fetchone()[0] != SOURCE_SCHEMA_VERSION:
                raise ImportFailure(f"Source must have SQLite schema version {SOURCE_SCHEMA_VERSION}.")
            yield db
    except (OSError, sqlite3.Error, UnicodeError):
        raise ImportFailure("Could not read valid UTF-8 rows from the SQLite snapshot.") from None
    except ValueError as error:
        # open_snapshot's validation diagnostics contain no row data.
        raise ImportFailure(str(error)) from None


def validate_shape(
    db: sqlite3.Connection, table_name: str, expected: list[tuple], *, without_rowid: bool = False,
):
    table = db.execute(
        'SELECT type, wr FROM pragma_table_list WHERE "schema" = ? AND name = ?',
        ("main", table_name),
    ).fetchone()
    schema = db.execute(
        'SELECT name, type, "notnull", pk, hidden FROM pragma_table_xinfo(?, ?) ORDER BY cid',
        (table_name, "main"),
    ).fetchall()
    if table != ("table", int(without_rowid)) or schema != expected:
        raise ImportFailure(f"The source {table_name.upper()} table is not the reviewed v45 shape.")


def next_autoincrement_row_id(db: sqlite3.Connection, table: str, identity: str = "row_id") -> int:
    """Read the next row ID after checking the shape of a reviewed table."""
    ddl = db.execute(
        "SELECT sql FROM main.sqlite_schema WHERE type = 'table' AND name = ?",
        (table,),
    ).fetchone()[0]
    if not re.search(rf"\b{re.escape(identity)}\s+INTEGER\s+PRIMARY\s+KEY\s+AUTOINCREMENT\b", ddl, re.I):
        raise ImportFailure(f"The source {table} does not use the reviewed AUTOINCREMENT identity.")
    sequence = db.execute("SELECT seq FROM main.sqlite_sequence WHERE name = ?", (table,)).fetchmany(2)
    if len(sequence) > 1 or (sequence and (type(sequence[0][0]) is not int or sequence[0][0] < 0)):
        raise ImportFailure(f"The source {table} has an invalid SQLite sequence high-water mark.")
    quoted_table = '"' + table.replace('"', '""') + '"'
    quoted_identity = '"' + identity.replace('"', '""') + '"'
    highest = db.execute(f"SELECT max({quoted_identity}) FROM main.{quoted_table}").fetchone()[0]
    watermark = max(0, highest if highest is not None else 0, sequence[0][0] if sequence else 0)
    if watermark >= MAX_SQLITE_ROWID:
        raise ImportFailure(f"The source {table} identity is exhausted.")
    return watermark + 1


def extract_kv_rows(db: sqlite3.Connection) -> ExtractedKv:
    validate_shape(db, "kv", [("key", "TEXT", 0, 1, 0), ("value", "TEXT", 1, 0, 0)])
    payload = bytearray()
    rows = 0
    for key, value in db.execute("SELECT key, value FROM main.kv ORDER BY key COLLATE BINARY"):
        if not is_pg_text(key) or not is_pg_text(value):
            raise ImportFailure("The source KV contains a non-text, NULL or NUL-bearing row.")
        payload.extend(copy_row(key, value))
        rows += 1
    return ExtractedKv(rows, bytes(payload))


def extract_kv(snapshot: Path) -> ExtractedKv:
    with read_v45_snapshot(snapshot) as db:
        return extract_kv_rows(db)


def run_psql(
    psql: list[str],
    env: dict[str, str],
    script: bytes | None,
    schema_version: int,
    *,
    stdin: BinaryIO | None = None,
    timeout: int = 240,
) -> bytes:
    try:
        run = subprocess.run(
            psql + PSQL_OPTIONS,
            input=script,
            stdin=stdin,
            capture_output=True,
            timeout=timeout,
            env=dict(env, PGCLIENTENCODING="UTF8", PGCONNECT_TIMEOUT="10"),
        )
    except OSError:
        raise ImportFailure("Could not launch the PostgreSQL client (psql).") from None
    except subprocess.TimeoutExpired:
        raise ImportFailure("PostgreSQL import timed out. Re-run to verify whether it committed.") from None
    if run.returncode:
        # Driver/psql diagnostics can echo a COPY row or connection details. Only
        # report safe, known reasons, never print stdout or stderr from this path.
        code = re.search(rb"(?:ERROR|FATAL):\s+([0-9A-Z]{5}):", run.stderr)
        state = code[1] if code else b""
        reasons = {
            b"A2K01": f"PostgreSQL target must use the initialized v{schema_version} schema and UTF-8.",
            b"A2K02": "PostgreSQL KV differs from the source. The transaction was rolled back.",
            b"A2K03": "PostgreSQL accounts differ from the source. The transaction was rolled back.",
            b"A2K04": "PostgreSQL logs differ from the source. The transaction was rolled back.",
            b"A2K05": "PostgreSQL assistant sessions differ from the source. The transaction was rolled back.",
            b"A2K06": "PostgreSQL assistant images differ from the source. The transaction was rolled back.",
            b"A2K07": "PostgreSQL request details differ from the source. The transaction was rolled back.",
            b"A2K08": "PostgreSQL request daily statistics differ from the source. The transaction was rolled back.",
            b"A2K09": "PostgreSQL upstream debug traffic differs from the source. The transaction was rolled back.",
            b"A2K10": "PostgreSQL downstream request bodies differ from the source. The transaction was rolled back.",
            b"A2K11": "PostgreSQL API key usage events differ from the source. The transaction was rolled back.",
            b"A2K12": "PostgreSQL account limiter events differ from the source. The transaction was rolled back.",
            b"A2K13": "PostgreSQL check-in records differ from the source. The transaction was rolled back.",
            b"A2K14": "PostgreSQL local-direct references differ from the source. The transaction was rolled back.",
            b"A2K15": "PostgreSQL local-direct file checkpoints differ from the source. The transaction was rolled back.",
            b"A2K16": "PostgreSQL account usage records differ from the source. The transaction was rolled back.",
            b"A2K17": "PostgreSQL model recency differs from the source. The transaction was rolled back.",
            b"A2K18": "PostgreSQL model recency cursor differs from the source. The transaction was rolled back.",
            b"A2K19": "PostgreSQL model recency triggers are missing or disabled. The transaction was rolled back.",
            b"A2K20": "PostgreSQL maintenance runs differ from the source. The transaction was rolled back.",
            b"A2K21": "PostgreSQL maintenance items differ from the source. The transaction was rolled back.",
            b"A2K22": "PostgreSQL account credit snapshots differ from the source. The transaction was rolled back.",
            b"A2K23": "PostgreSQL account credit registry differs from the source. The transaction was rolled back.",
            b"A2K24": "PostgreSQL daily credit totals differ from the source. The transaction was rolled back.",
            b"A2K25": "PostgreSQL credit rollup days differ from the source. The transaction was rolled back.",
            b"A2K26": "PostgreSQL credit snapshot metadata differs from the source. The transaction was rolled back.",
            b"A2K27": "PostgreSQL daily balance samples differ from the source. The transaction was rolled back.",
            b"A2K28": "PostgreSQL task plugins differ from the source. The transaction was rolled back.",
            b"A2K29": "PostgreSQL task jobs differ from the source. The transaction was rolled back.",
            b"A2K30": "PostgreSQL task job runs differ from the source. The transaction was rolled back.",
            b"A2K31": "PostgreSQL coding submissions differ from the source. The transaction was rolled back.",
            b"A2K32": "PostgreSQL coding thread settings differ from the source. The transaction was rolled back.",
            b"A2K33": "PostgreSQL tool image jobs differ from the source. The transaction was rolled back.",
            b"A2K34": "PostgreSQL tool image files differ from the source. The transaction was rolled back.",
            b"A2K35": "PostgreSQL-specific fields differ from the migration defaults. The import was rolled back.",
            b"55P03": "PostgreSQL import could not obtain its lock. Stop target writers and retry.",
        }
        raise ImportFailure(reasons.get(state, "PostgreSQL did not confirm the import. Check the connection and target schema."))
    return run.stdout


def import_into_postgres(extracted: ExtractedKv, psql: list[str], env: dict[str, str]) -> dict:
    script = transaction_start(POSTGRES_SCHEMA_VERSION) + KV_STAGE + extracted.copy_data + FINALIZE
    output = run_psql(psql, env, script, POSTGRES_SCHEMA_VERSION)
    result = re.fullmatch(rb"(imported|already_identical) (\d+)\r?\n?", output)
    if result is None or int(result[2]) != extracted.rows:
        raise ImportFailure("PostgreSQL did not confirm the imported row count. Re-run for exact verification.")
    return {"scope": "kv_only", "status": result[1].decode("ascii"), "verified_rows": extracted.rows}


def parse_cli(description: str, scope: str, *, stats_extractor: bool = False) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("snapshot", type=Path, help="A standalone, consistent SQLite v45 backup file.")
    parser.add_argument("--database", help="The name of an initialized, isolated PostgreSQL database.")
    parser.add_argument("--check-source", action="store_true", help=f"Verify source {scope} without connecting to PostgreSQL.")
    if stats_extractor:
        parser.add_argument(
            "--stats-extractor", type=Path, required=True,
            help="The matching agent2api-server binary built with postgres-backend.",
        )
    parsed = parser.parse_args()
    if parsed.check_source == bool(parsed.database):
        parser.error("Choose either --database or --check-source.")
    if parsed.database and not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]{0,62}", parsed.database):
        parser.error("--database takes a database name, not a connection URL.")
    if parsed.database and not (os.environ.get("PGHOST") and os.environ.get("PGUSER")):
        parser.error("Set PGHOST and PGUSER explicitly before importing.")
    return parsed


def main() -> int:
    parsed = parse_cli(__doc__, "KV")
    try:
        extracted = extract_kv(parsed.snapshot)
        if parsed.check_source:
            result = {"scope": "kv_only", "status": "source_valid", "source_rows": extracted.rows}
        else:
            result = import_into_postgres(extracted, ["psql", "--dbname", parsed.database], os.environ.copy())
    except ImportFailure as error:
        print(str(error), file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())

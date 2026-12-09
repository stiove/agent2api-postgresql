"""Inventory a stopped Agent2API SQLite snapshot without exporting application data."""

import argparse
import hashlib
import json
import re
import sqlite3
import sys
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path


SOURCE_SCHEMA_VERSION = 45


@dataclass(frozen=True)
class TablePolicy:
    domain: str
    primary_key: tuple[str, ...]
    rowids: str = "ordinary"
    lazy: bool = False


TABLE_POLICIES = {
    "kv": TablePolicy("settings", ("key",)),
    "accounts": TablePolicy("accounts", ("id",), "preserve_order"),
    "logs": TablePolicy("requests", ("id",), "primary_key_alias"),
    "requests": TablePolicy("requests", ("row_id",), "autoincrement"),
    "request_daily": TablePolicy("requests", ("date",)),
    "debug_traffic": TablePolicy("requests", ("id",)),
    "request_raw": TablePolicy("requests", ("id",)),
    "account_usage_records": TablePolicy("usage", ("account_id",)),
    "checkin_records": TablePolicy("tasks", ("row_id",), "autoincrement"),
    "assistant_sessions": TablePolicy("assistant", ("id",)),
    "assistant_images": TablePolicy("assistant", ("id",)),
    "account_limiter_events": TablePolicy("usage", ("row_id",), "autoincrement"),
    "tool_image_jobs": TablePolicy("assistant", ("id",)),
    "tool_image_files": TablePolicy("assistant", ("id",)),
    "maintenance_runs": TablePolicy("tasks", ("id",)),
    "maintenance_items": TablePolicy("tasks", ("run_id", "position")),
    "coding_submissions": TablePolicy("assistant", ("scope", "thread_id", "local_id")),
    "coding_thread_settings": TablePolicy("assistant", ("scope", "thread_id")),
    "model_usage_recency": TablePolicy("requests", ("model",), "without_rowid"),
    "model_usage_recency_backfill": TablePolicy("requests", ("id",), "primary_key_alias"),
    "task_plugins": TablePolicy("tasks", ("id",)),
    "task_jobs": TablePolicy("tasks", ("id",)),
    "task_job_runs": TablePolicy("tasks", ("id",), "autoincrement"),
    "local_direct_refs": TablePolicy("requests", ("request_id",)),
    "local_direct_files": TablePolicy("requests", ("file_path",)),
    "api_key_usage_events": TablePolicy("usage", ("row_id",), "autoincrement"),
    # These are created on demand in core/{credit_snapshots,daily_credit_burn}.rs.
    "account_daily_balance_samples": TablePolicy("usage", ("account_id", "day", "ts"), lazy=True),
    "account_credit_snapshots": TablePolicy("usage", ("account_id", "wallet_type", "ts"), lazy=True),
    "account_credit_seen": TablePolicy("usage", ("account_id",), lazy=True),
    "account_credit_daily": TablePolicy("usage", ("account_id", "day"), lazy=True),
    "account_credit_daily_days": TablePolicy("usage", ("day",), lazy=True),
    "account_credit_meta": TablePolicy("usage", ("key",), lazy=True),
}

KNOWN_TRIGGERS = {
    ("requests", "requests_model_recency_insert"),
    ("requests", "requests_model_recency_update"),
}


def snapshot_stat(path: Path) -> tuple[int, int, int, int]:
    for suffix in ("-wal", "-shm", "-journal"):
        if path.with_name(path.name + suffix).exists():
            raise ValueError("SQLite sidecars found. Supply a standalone, consistent backup.")
    stat = path.stat()
    if not path.is_file():
        raise ValueError("Source must be a regular SQLite snapshot file.")
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns


@contextmanager
def open_snapshot(path: Path):
    path = path.resolve(strict=True)
    before = snapshot_stat(path)
    # The CLI accepts only a stopped, standalone copy. immutable avoids creating WAL
    # sidecars and is never suitable for pointing at an active Agent2API database.
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        db.execute("PRAGMA query_only = ON")
        db.execute("PRAGMA trusted_schema = OFF")
        yield db
    if snapshot_stat(path) != before:
        raise ValueError("The snapshot changed during the audit. Retry from a fresh backup.")


def affinity(declared_type: str) -> str:
    declared_type = declared_type.upper()
    if "INT" in declared_type:
        return "INTEGER"
    if any(token in declared_type for token in ("CHAR", "CLOB", "TEXT")):
        return "TEXT"
    if "BLOB" in declared_type or not declared_type:
        return "BLOB"
    if any(token in declared_type for token in ("REAL", "FLOA", "DOUB")):
        return "REAL"
    return "NUMERIC"


def columns(db: sqlite3.Connection, name: str) -> list[dict]:
    rows = db.execute(
        'SELECT name, type, "notnull", pk, hidden FROM pragma_table_xinfo(?, ?) ORDER BY cid',
        (name, "main"),
    )
    return [
        {
            "name": column,
            "affinity": affinity(declared_type),
            "declared_integer": declared_type.upper() == "INTEGER",
            "declared_not_null": bool(not_null),
            "primary_key_position": pk,
            "hidden": hidden,
        }
        for column, declared_type, not_null, pk, hidden in rows
    ]


def table_report(db, name, without_rowid, strict, policy, ddl, sequences, counts):
    declared_columns = columns(db, name)
    key_columns = sorted(
        (col for col in declared_columns if col["primary_key_position"]),
        key=lambda col: col["primary_key_position"],
    )
    primary_key = [col["name"] for col in key_columns]
    index_origins = [
        origin for (origin,) in db.execute("SELECT origin FROM pragma_index_list(?, ?)", (name, "main"))
    ]
    alias = (
        not without_rowid
        and len(key_columns) == 1
        and key_columns[0]["declared_integer"]
        and "pk" not in index_origins
    )
    storage = "without_rowid" if without_rowid else "primary_key_alias" if alias else "rowid"
    foreign_keys = [
        {
            "parent_table": parent,
            "from": source,
            "to": target,
            "on_update": on_update,
            "on_delete": on_delete,
            "constraint": constraint,
            "position": position,
        }
        for constraint, position, parent, source, target, on_update, on_delete in db.execute(
            'SELECT id, seq, "table", "from", "to", on_update, on_delete '
            "FROM pragma_foreign_key_list(?, ?) ORDER BY id, seq",
            (name, "main"),
        )
    ]
    result = {
        "name": name,
        "domain": policy.domain,
        "column_metadata": declared_columns,
        "primary_key": primary_key,
        "rowid_storage": storage,
        "import_rowid_policy": policy.rowids,
        "strict_table": bool(strict),
        "autoincrement": bool(alias and re.search(r"\bINTEGER\s+PRIMARY\s+KEY\s+AUTOINCREMENT\b", ddl, re.I)),
        "index_count": len(index_origins),
        "foreign_keys": foreign_keys,
    }
    if policy.rowids == "autoincrement":
        result["sqlite_sequence_high_water"] = sequences.get(name)
    if counts:
        # Names in this path come from TABLE_POLICIES, not from user input or DB rows.
        result["row_count"] = db.execute(f'SELECT count(*) FROM main."{name}"').fetchone()[0]
    return result


def audit(db: sqlite3.Connection, counts: bool = False) -> dict:
    version = db.execute("PRAGMA main.user_version").fetchone()[0]
    tables = []
    findings = []
    if version != SOURCE_SCHEMA_VERSION:
        findings.append(f"Unsupported source schema version: {version} (expected {SOURCE_SCHEMA_VERSION}).")
    inventory = list(
        db.execute(
            'SELECT name, type, wr, strict FROM pragma_table_list WHERE "schema" = ? ORDER BY name',
            ("main",),
        )
    )
    sequences = {}
    if any(name == "sqlite_sequence" for name, *_ in inventory):
        for name, high_water in db.execute("SELECT name, seq FROM main.sqlite_sequence"):
            policy = TABLE_POLICIES.get(name)
            if policy is None or policy.rowids != "autoincrement":
                findings.append("Unclassified entry in sqlite_sequence.")
            elif name in sequences or type(high_water) is not int or high_water < 0:
                findings.append(f"Invalid sequence high-water mark for {name}.")
            else:
                sequences[name] = high_water
    table_ddl = dict(db.execute("SELECT name, sql FROM main.sqlite_schema WHERE type = 'table'"))
    triggers = list(
        db.execute("SELECT tbl_name, name FROM main.sqlite_schema WHERE type = 'trigger' ORDER BY tbl_name, name")
    )
    for trigger in triggers:
        if trigger not in KNOWN_TRIGGERS:
            findings.append(f"Unclassified trigger: {trigger[1]}")

    seen = set()
    for name, kind, without_rowid, strict in inventory:
        if name.startswith("sqlite_"):
            continue
        policy = TABLE_POLICIES.get(name)
        if kind != "table" or policy is None:
            findings.append(f"Unclassified {kind}: {name}")
            continue
        seen.add(name)
        record = table_report(db, name, without_rowid, strict, policy, table_ddl.get(name) or "", sequences, counts)
        tables.append(record)
        if tuple(record["primary_key"]) != policy.primary_key:
            findings.append(f"Unexpected primary key for {name}.")
        expected = {
            "ordinary": "rowid",
            "preserve_order": "rowid",
            "primary_key_alias": "primary_key_alias",
            "without_rowid": "without_rowid",
            "autoincrement": "primary_key_alias",
        }[policy.rowids]
        if record["rowid_storage"] != expected:
            findings.append(f"Unexpected rowid storage for {name}.")
        if record["autoincrement"] != (policy.rowids == "autoincrement"):
            findings.append(f"Unexpected AUTOINCREMENT semantics for {name}.")
        if any(col["hidden"] for col in record["column_metadata"]):
            findings.append(f"Generated or hidden columns require review for {name}.")
    for name in sorted(TABLE_POLICIES.keys() - seen):
        if not TABLE_POLICIES[name].lazy:
            findings.append(f"Missing required table: {name}")

    structure = {
        "schema_version": version,
        "tables": [
            {k: v for k, v in record.items() if k not in ("row_count", "sqlite_sequence_high_water")}
            for record in tables
        ],
        "triggers": triggers,
    }
    digest = hashlib.sha256(json.dumps(structure, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return {
        "source_schema_version": version,
        "reviewed_schema_version": SOURCE_SCHEMA_VERSION,
        "reviewed_structure_sha256": digest,
        "reviewed_table_count": len(tables),
        "tables": tables,
        "triggers": [{"table": table, "name": name} for table, name in triggers],
        "absent_lazy_tables": sorted(name for name, policy in TABLE_POLICIES.items() if policy.lazy and name not in seen),
        "findings": sorted(findings),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path, help="A standalone, consistent SQLite backup file.")
    parser.add_argument("--count-rows", action="store_true", help="Count each reviewed table (may scan large tables).")
    parser.add_argument("--strict", action="store_true", help="Return exit status 2 when the audit has findings.")
    args = parser.parse_args()
    if sqlite3.sqlite_version_info < (3, 37, 0):
        print("Source audit requires SQLite 3.37 or later.", file=sys.stderr)
        return 1
    try:
        with open_snapshot(args.snapshot) as db:
            report = audit(db, args.count_rows)
    except ValueError as error:
        print(str(error), file=sys.stderr)
        return 1
    except OSError:
        print("Could not open or check the SQLite snapshot file.", file=sys.stderr)
        return 1
    except sqlite3.DatabaseError as error:
        print(f"Could not read SQLite schema ({getattr(error, 'sqlite_errorname', 'SQLite error')}).", file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2, sort_keys=True, ensure_ascii=True))
    return 2 if args.strict and report["findings"] else 0


if __name__ == "__main__":
    sys.exit(main())

"""Back up a stopped Agent2API PostgreSQL instance and its data directory."""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from operator_backup_assets import (
    BackupError, SQLITE_FILES, copy_tree, directory, file_digest, inventory, regular_file, selected_assets, separate,
)


FORMAT = "agent2api-postgres-backup"
VERSION = 1
PSQL_OPTIONS = ["-X", "--no-password", "-qAt", "-v", "ON_ERROR_STOP=1"]
CATALOG_QUERY = """
SELECT json_build_object(
    'versions', (SELECT array_agg(version ORDER BY version) FROM agent2api.schema_migrations),
    'tables', (SELECT array_agg(tablename ORDER BY tablename) FROM pg_catalog.pg_tables
               WHERE schemaname = 'agent2api')
)
"""
EMPTY_QUERY = """
SELECT NOT EXISTS (
    SELECT 1 FROM pg_catalog.pg_namespace
    WHERE nspname NOT IN ('public', 'information_schema', 'pg_catalog', 'pg_toast')
      AND nspname !~ '^pg_(toast_)?temp_[0-9]+$'
) AND NOT EXISTS (
    SELECT 1 FROM pg_catalog.pg_depend
    WHERE refclassid = 'pg_catalog.pg_namespace'::regclass AND refobjid = 'public'::regnamespace
)
"""


@dataclass(frozen=True)
class PostgresClients:
    psql: list[str]
    pg_dump: list[str]
    pg_restore: list[str]


DEFAULT_CLIENTS = PostgresClients(["psql"], ["pg_dump"], ["pg_restore"])


def database_argument(database: str) -> str:
    if not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,62}", database):
        raise BackupError("Use a PostgreSQL database name and supply connection settings through libpq.")
    return f"--dbname={database}"


def client(command: list[str], label: str, *, stdin=None, stdout=subprocess.PIPE):
    try:
        result = subprocess.run(
            command, stdin=stdin, stdout=stdout, stderr=subprocess.DEVNULL,
            env=dict(os.environ, PGCONNECT_TIMEOUT="10"),
        )
    except OSError:
        raise BackupError(f"Could not start {label}.") from None
    if result.returncode:
        raise BackupError(f"{label} failed. Check PostgreSQL connectivity and permissions.")
    return result.stdout


def query(clients: PostgresClients, database: str, sql: str) -> bytes:
    return client(
        clients.psql + [*PSQL_OPTIONS, database_argument(database), "-c", sql],
        "PostgreSQL catalog query", stdin=subprocess.DEVNULL,
    )


def catalog(clients: PostgresClients, database: str) -> dict:
    try:
        state = json.loads(query(clients, database, CATALOG_QUERY))
        if not valid_catalog(state):
            raise ValueError()
    except (ValueError, TypeError, KeyError):
        raise BackupError("PostgreSQL does not contain the expected Agent2API schema.") from None
    return state


def valid_catalog(state) -> bool:
    if not isinstance(state, dict):
        return False
    versions = state.get("versions")
    tables = state.get("tables")
    return (
        isinstance(versions, list) and bool(versions)
        and all(type(version) is int for version in versions)
        and versions == list(range(1, len(versions) + 1))
        and isinstance(tables, list) and all(isinstance(table, str) for table in tables)
        and {"schema_migrations", "kv", "accounts"}.issubset(tables)
    )


@contextmanager
def fresh_directory(path: Path):
    if os.path.lexists(path):
        raise BackupError("The destination directory already exists.")
    path = path.resolve()
    if not path.parent.is_dir():
        raise BackupError("The destination parent must already exist.")
    try:
        path.mkdir(mode=0o700)
    except FileExistsError:
        raise BackupError("The destination directory already exists.") from None
    try:
        yield path
    except BaseException:
        shutil.rmtree(path, ignore_errors=True)
        raise


def expected_entries(manifest: dict) -> dict:
    files = manifest["files"]
    if not manifest["posix_metadata"] or os.name == "posix":
        return files
    return {
        path: {key: value for key, value in item.items() if key not in {"mode", "uid", "gid"}}
        for path, item in files.items()
    }


def verify_backup(bundle: Path) -> dict:
    bundle = directory(bundle)
    manifest_file = bundle / "manifest.json"
    regular_file(manifest_file)
    try:
        manifest = json.loads(manifest_file.read_bytes())
        if manifest["format"] != FORMAT or manifest["version"] != VERSION:
            raise BackupError("Unsupported PostgreSQL backup format.")
        assets = manifest["assets"]
        metadata = manifest["posix_metadata"]
        if type(metadata) is not bool or not isinstance(assets, dict):
            raise ValueError()
        sonus = assets.get("sonus")
        umid = assets.get("umid")
        if sonus is not None and (
            not isinstance(sonus, dict) or not all(isinstance(sonus.get(key), str) for key in ("id", "version"))
        ):
            raise ValueError()
        if umid is not None and not isinstance(umid, str):
            raise ValueError()
        files = manifest["files"]
        if (
            not valid_catalog(manifest["catalog"]) or not isinstance(files, dict)
            or any(not isinstance(entry, dict) for entry in files.values())
        ):
            raise ValueError()
    except (ValueError, TypeError, KeyError):
        raise BackupError("The PostgreSQL backup manifest is invalid.") from None

    dump = bundle / "database.dump"
    if file_digest(dump) != manifest.get("database"):
        raise BackupError("The PostgreSQL archive differs from the backup manifest.")
    with dump.open("rb") as reader:
        if reader.read(5) != b"PGDMP":
            raise BackupError("The backup does not contain a PostgreSQL custom-format archive.")

    data = directory(bundle / "data")
    entries = inventory(data, with_permissions=metadata)
    if SQLITE_FILES.intersection(entries):
        raise BackupError("A PostgreSQL backup contains a SQLite application database or sidecar.")
    if entries != expected_entries(manifest):
        raise BackupError("Gateway data files differ from the backup manifest.")
    selected = selected_assets(data, entries, (sonus["id"], sonus["version"]) if sonus else None, umid)
    if assets != selected:
        raise BackupError("Selected gateway assets differ from the backup manifest.")
    return manifest


def create_backup(
    data_dir: Path, bundle: Path, database: str, *,
    sonus: tuple[str, str] | None = None, umid: str | None = None, clients: PostgresClients | None = None,
) -> dict:
    source = directory(data_dir)
    separate(source, bundle)
    clients = clients or DEFAULT_CLIENTS
    schema = catalog(clients, database)
    with fresh_directory(bundle) as staging:
        data = staging / "data"
        data.mkdir(mode=0o700)
        copy_tree(source, data, omit_sqlite=True)
        has_permissions = os.name == "posix"
        entries = inventory(data, with_permissions=has_permissions)
        assets = selected_assets(data, entries, sonus, umid)
        dump = staging / "database.dump"
        with dump.open("xb") as writer:
            client(
                clients.pg_dump + [database_argument(database), "--format=custom", "--schema=agent2api", "--no-password"],
                "PostgreSQL backup", stdin=subprocess.DEVNULL, stdout=writer,
            )
            writer.flush()
            os.fsync(writer.fileno())
        if schema != catalog(clients, database):
            raise BackupError("The Agent2API schema changed during backup.")

        manifest = {
            "format": FORMAT,
            "version": VERSION,
            "posix_metadata": has_permissions,
            "catalog": schema,
            "database": file_digest(dump),
            "files": entries,
            "assets": assets,
        }
        with (staging / "manifest.json").open("x", encoding="utf-8") as writer:
            json.dump(manifest, writer, sort_keys=True)
        return verify_backup(staging)


def restore_backup(
    bundle: Path, data_dir: Path, database: str, *, clients: PostgresClients | None = None,
) -> dict:
    bundle = directory(bundle)
    separate(bundle, data_dir)
    manifest = verify_backup(bundle)
    clients = clients or DEFAULT_CLIENTS
    if query(clients, database, EMPTY_QUERY).strip() != b"t":
        raise BackupError("Restore requires a fresh PostgreSQL database without user schemas or objects.")
    with fresh_directory(data_dir) as restored:
        copy_tree(bundle / "data", restored, omit_sqlite=False)
        entries = inventory(restored, with_permissions=manifest["posix_metadata"])
        if entries != expected_entries(manifest):
            raise BackupError("Restored gateway files differ from the backup.")
        with (bundle / "database.dump").open("rb") as reader:
            client(
                clients.pg_restore + [
                    database_argument(database), "--single-transaction", "--exit-on-error", "--no-owner",
                    "--no-privileges", "--no-password",
                ],
                "PostgreSQL restore", stdin=reader, stdout=subprocess.DEVNULL,
            )
        if manifest["catalog"] != catalog(clients, database):
            raise BackupError("The restored PostgreSQL schema differs from the backup manifest.")
    return manifest


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    create = sub.add_parser("create", help="capture the Agent2API schema and the stopped instance's data directory")
    create.add_argument("--data-dir", type=Path, required=True)
    create.add_argument("--bundle", type=Path, required=True)
    create.add_argument("--database", required=True)
    create.add_argument("--sonus-pack")
    create.add_argument("--sonus-version")
    create.add_argument("--umid-dir", help="relative data directory of the managed UMID component")
    verify = sub.add_parser("verify", help="verify one saved bundle locally")
    verify.add_argument("--bundle", type=Path, required=True)
    restore = sub.add_parser("restore", help="restore to a fresh data directory and PostgreSQL database")
    restore.add_argument("--data-dir", type=Path, required=True)
    restore.add_argument("--bundle", type=Path, required=True)
    restore.add_argument("--database", required=True)
    args = parser.parse_args()
    try:
        if args.action == "create":
            if bool(args.sonus_pack) != bool(args.sonus_version):
                raise BackupError("Supply both the Sonus package and its version to verify the active package.")
            sonus = (args.sonus_pack, args.sonus_version) if args.sonus_pack else None
            manifest = create_backup(args.data_dir, args.bundle, args.database, sonus=sonus, umid=args.umid_dir)
        elif args.action == "verify":
            manifest = verify_backup(args.bundle)
        else:
            manifest = restore_backup(args.bundle, args.data_dir, args.database)
    except BackupError as error:
        print(str(error), file=sys.stderr)
        return 1
    except OSError:
        print("Could not complete the requested backup file operation.", file=sys.stderr)
        return 1
    print(json.dumps({
        "action": args.action,
        "schema_version": manifest["catalog"]["versions"][-1],
        "tables": len(manifest["catalog"]["tables"]),
        "files": sum(entry["kind"] == "file" for entry in manifest["files"].values()),
        "verified_assets": sorted(manifest["assets"]),
    }, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())

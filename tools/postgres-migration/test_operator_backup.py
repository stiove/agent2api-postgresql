"""Verify operator backup and restore with synthetic data in disposable PostgreSQL."""

import hashlib
import json
import os
import stat
import tempfile
from pathlib import Path

from import_kv import PSQL_OPTIONS
from operator_backup import BackupError, PostgresClients, create_backup, restore_backup, verify_backup
from postgres_fixture import PostgresFixture
from test_import_snapshot_v6_acceptance import run_archive_command


SOURCE_DB = "agent2api_fixture"
RESTORE_DB = "agent2api_operator_restore_fixture"
SONUS_ID = "qoder-intl-sonus"
SONUS_VERSION = "0.1.2-local.1"
SONUS_DIR = f"plugins/{SONUS_ID}/{SONUS_VERSION}"
SONUS_ENTRY = f"{SONUS_DIR}/sonus.wasm"
UMID_DIR = "native-helpers/qoder-umid/1.1.89"

FILES = {
    "account.key": bytes(range(32)),
    "attachments/session-1/image.bin": b"fixture\0attachment",
    f"{UMID_DIR}/runtime-info": b"synthetic UMID component\0",
    SONUS_ENTRY: b"\0asm\x01\0\0\0",
    f"{SONUS_DIR}/pack.json": json.dumps({
        "id": SONUS_ID,
        "version": SONUS_VERSION,
        "name": "Fixture Sonus",
        "protocol": 1,
        "providers": [{"id": "qoder-intl", "label": "Fixture Qoder", "order": 0, "default_enabled": True}],
        "entry": {"wasm32-unknown-unknown": "sonus.wasm"},
    }).encode(),
}
SQLITE_ARTIFACTS = ("agent2api.db", "agent2api.db-wal", "agent2api.db-shm", "agent2api.db-journal")


class OperatorBackupTests(PostgresFixture):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.initialize_schema("001_kv.sql", "002_accounts.sql")
        cls.sql("""
            INSERT INTO agent2api.kv (key, value) VALUES ('fixture', '{"saved":true}');
            INSERT INTO agent2api.accounts (id, provider, priority, data, storage_order)
            VALUES ('synthetic-account', 'qoder-intl', 3, '{}', 17);
            ALTER SEQUENCE agent2api.accounts_storage_order_seq RESTART WITH 29;
        """)
        docker_client = cls.psql[:cls.psql.index("psql")]
        connection = ["-h", "127.0.0.1", "-U", "agent2api_fixture"]
        cls.clients = PostgresClients(
            psql=docker_client + ["psql", *connection],
            pg_dump=docker_client + ["pg_dump", *connection],
            pg_restore=docker_client + ["pg_restore", *connection],
        )

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        workspace = Path(self.directory.name)
        self.source = workspace / "source"
        self.source.mkdir()
        self.bundle = workspace / "backup"
        self.destination = workspace / "restored"
        for name, payload in FILES.items():
            path = self.source / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(payload)
        (self.source / "account.key").chmod(0o600)
        (self.source / UMID_DIR / "runtime-info").chmod(0o750)
        self.write_registry(SONUS_VERSION)
        for name in SQLITE_ARTIFACTS:
            (self.source / name).write_bytes(b"rollback fixture")

    def write_registry(self, version):
        (self.source / "plugins/plugins.json").write_text(
            json.dumps({"packs": [{
                "id": SONUS_ID, "version": version, "entry": "sonus.wasm",
                "enabled": True, "providers": {"qoder-intl": True}, "source": "local",
            }]}),
            encoding="utf-8",
        )

    def backup(self):
        return create_backup(
            self.source, self.bundle, SOURCE_DB,
            sonus=(SONUS_ID, SONUS_VERSION), umid=UMID_DIR, clients=self.clients,
        )

    def create_restore_database(self):
        command = ["docker", "exec", self.container]
        run_archive_command(command + [
            "createdb", "-U", "postgres", "--owner=agent2api_fixture", RESTORE_DB,
        ])
        self.addCleanup(run_archive_command, command + ["dropdb", "-U", "postgres", RESTORE_DB])

    def restored_sql(self, statement):
        output = run_archive_command(self.clients.psql + [
            "-d", RESTORE_DB, *PSQL_OPTIONS, "-c", statement,
        ])
        return output.decode("utf-8").splitlines()

    def test_roundtrip_preserves_postgres_and_file_assets(self):
        self.backup()
        verify_backup(self.bundle)
        self.assertTrue((self.bundle / "database.dump").read_bytes().startswith(b"PGDMP"))
        self.create_restore_database()
        restore_backup(self.bundle, self.destination, RESTORE_DB, clients=self.clients)

        self.assertEqual(self.restored_sql("SELECT key, value FROM agent2api.kv"), [
            'fixture|{"saved":true}',
        ])
        self.assertEqual(self.restored_sql("SELECT id, storage_order FROM agent2api.accounts"), [
            "synthetic-account|17",
        ])
        self.assertEqual(self.restored_sql(
            "SELECT last_value, is_called FROM agent2api.accounts_storage_order_seq"
        ), ["29|f"])
        expected_files = dict(FILES, **{
            "plugins/plugins.json": (self.source / "plugins/plugins.json").read_bytes(),
        })
        for name, expected in expected_files.items():
            with self.subTest(name=name):
                restored = self.destination / name
                self.assertEqual(restored.read_bytes(), expected)
                if os.name != "nt":
                    self.assertEqual(
                        stat.S_IMODE(restored.stat().st_mode),
                        stat.S_IMODE((self.source / name).stat().st_mode),
                    )
        for name in SQLITE_ARTIFACTS:
            self.assertEqual((self.source / name).read_bytes(), b"rollback fixture")
            self.assertFalse((self.destination / name).exists())
            self.assertFalse((self.bundle / "data" / name).exists())

    def test_tampered_asset_is_rejected_before_restore(self):
        self.backup()
        (self.bundle / "data" / SONUS_ENTRY).write_bytes(b"altered synthetic artifact")
        with self.assertRaises(BackupError):
            verify_backup(self.bundle)
        self.create_restore_database()
        with self.assertRaises(BackupError):
            restore_backup(self.bundle, self.destination, RESTORE_DB, clients=self.clients)
        self.assertFalse(self.destination.exists())
        self.assertEqual(self.restored_sql("SELECT to_regnamespace('agent2api') IS NULL"), ["t"])

    def test_archive_failure_removes_staged_files_and_leaves_database_empty(self):
        self.backup()
        invalid_archive = b"PGDMPsynthetic broken archive"
        (self.bundle / "database.dump").write_bytes(invalid_archive)
        manifest_file = self.bundle / "manifest.json"
        manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
        manifest["database"] = {
            "size": len(invalid_archive),
            "sha256": hashlib.sha256(invalid_archive).hexdigest(),
        }
        manifest_file.write_text(json.dumps(manifest), encoding="utf-8")
        verify_backup(self.bundle)
        self.create_restore_database()
        with self.assertRaisesRegex(BackupError, "PostgreSQL restore failed"):
            restore_backup(self.bundle, self.destination, RESTORE_DB, clients=self.clients)
        self.assertFalse(self.destination.exists())
        self.assertEqual(self.restored_sql("SELECT to_regnamespace('agent2api') IS NULL"), ["t"])

    def test_backup_target_must_be_outside_the_source_tree(self):
        target = self.source / "nested-backup"
        with self.assertRaisesRegex(BackupError, "must not overlap"):
            create_backup(self.source, target, SOURCE_DB, clients=self.clients)
        self.assertFalse(target.exists())
        self.assertEqual((self.source / "account.key").read_bytes(), FILES["account.key"])

    def test_nonempty_database_is_preserved(self):
        self.backup()
        self.create_restore_database()
        self.restored_sql("CREATE TABLE existing_fixture (value text); INSERT INTO existing_fixture VALUES ('keep')")
        with self.assertRaises(BackupError):
            restore_backup(self.bundle, self.destination, RESTORE_DB, clients=self.clients)
        self.assertFalse(self.destination.exists())
        self.assertEqual(self.restored_sql("SELECT value FROM existing_fixture"), ["keep"])
        self.assertEqual(self.restored_sql("SELECT to_regnamespace('agent2api') IS NULL"), ["t"])

    def test_existing_destination_directory_is_preserved(self):
        self.backup()
        self.create_restore_database()
        self.destination.mkdir()
        (self.destination / "keep.txt").write_text("keep", encoding="utf-8")
        with self.assertRaises(BackupError):
            restore_backup(self.bundle, self.destination, RESTORE_DB, clients=self.clients)
        self.assertEqual((self.destination / "keep.txt").read_text(encoding="utf-8"), "keep")
        self.assertEqual(self.restored_sql("SELECT to_regnamespace('agent2api') IS NULL"), ["t"])

    def test_wrong_sonus_version_and_missing_umid_component_are_rejected(self):
        self.write_registry("1.0.0")
        with self.assertRaises(BackupError):
            self.backup()
        self.assertFalse(self.bundle.exists())

        self.write_registry(SONUS_VERSION)
        (self.source / UMID_DIR / "runtime-info").unlink()
        with self.assertRaises(BackupError):
            self.backup()
        self.assertFalse(self.bundle.exists())

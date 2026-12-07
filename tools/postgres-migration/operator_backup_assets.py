"""Copy and verify the file-backed half of a stopped gateway backup."""

import hashlib
import json
import os
import shutil
import stat
from pathlib import Path, PurePosixPath


class BackupError(Exception):
    """A redacted backup diagnostic suitable for operators."""


SQLITE_FILES = {"agent2api.db", "agent2api.db-wal", "agent2api.db-shm", "agent2api.db-journal"}


def file_stat(path: Path):
    info = path.lstat()
    if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
        raise BackupError("The gateway data or backup contains a symbolic link or junction.")
    return info


def regular_file(path: Path):
    info = file_stat(path)
    if not stat.S_ISREG(info.st_mode):
        raise BackupError("The backup requires ordinary files and directories.")
    return info


def directory(path: Path) -> Path:
    if not stat.S_ISDIR(file_stat(path).st_mode):
        raise BackupError("The gateway data or backup path is not a directory.")
    return path.resolve(strict=True)


def separate(source: Path, destination: Path):
    destination = destination.resolve()
    if source.is_relative_to(destination) or destination.is_relative_to(source):
        raise BackupError("The gateway data and backup directories must not overlap.")


def file_digest(path: Path) -> dict:
    before = regular_file(path)
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    after = regular_file(path)
    if stable_file(before) != stable_file(after):
        raise BackupError("A file changed while the backup was being verified.")
    return {"size": before.st_size, "sha256": digest}


def stable_file(info):
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def entry_metadata(info) -> dict:
    if os.name != "posix":
        return {}
    return {"mode": stat.S_IMODE(info.st_mode), "uid": info.st_uid, "gid": info.st_gid}


def preserve_metadata(path: Path, info):
    if os.name == "posix":
        copied = path.stat()
        if (copied.st_uid, copied.st_gid) != (info.st_uid, info.st_gid):
            os.chown(path, info.st_uid, info.st_gid)
        os.chmod(path, stat.S_IMODE(info.st_mode))
    os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns))


def copy_tree(source: Path, destination: Path, *, omit_sqlite: bool):
    """Copy within a newly created destination and retain POSIX metadata."""
    info = file_stat(source)
    for child in source.iterdir():
        if omit_sqlite and child.name in SQLITE_FILES:
            continue
        entry = file_stat(child)
        target = destination / child.name
        if stat.S_ISDIR(entry.st_mode):
            target.mkdir(mode=0o700)
            copy_tree(child, target, omit_sqlite=False)
        elif stat.S_ISREG(entry.st_mode):
            with child.open("rb") as reader, target.open("xb") as writer:
                shutil.copyfileobj(reader, writer)
            if stable_file(entry) != stable_file(regular_file(child)):
                raise BackupError("A gateway file changed while it was being copied.")
            preserve_metadata(target, entry)
        else:
            raise BackupError("The backup requires ordinary files and directories.")
    preserve_metadata(destination, info)


def inventory(root: Path, *, with_permissions: bool) -> dict:
    entries = {}

    def walk(path: Path):
        info = file_stat(path)
        relative = path.relative_to(root).as_posix()
        entry = entry_metadata(info) if with_permissions else {}
        if stat.S_ISDIR(info.st_mode):
            entries[relative] = {"kind": "directory", **entry}
            for child in sorted(path.iterdir()):
                walk(child)
        elif stat.S_ISREG(info.st_mode):
            entries[relative] = {"kind": "file", **entry, **file_digest(path)}
        else:
            raise BackupError("The backup requires ordinary files and directories.")

    walk(root)
    return entries


def local_path(relative: str) -> PurePosixPath:
    path = PurePosixPath(relative)
    if (
        not path.parts or path.is_absolute() or ".." in path.parts
        or "\\" in relative or ":" in relative or "\0" in relative
    ):
        raise BackupError("A backup asset path must be relative to the gateway data directory.")
    return path


def selected_assets(root: Path, entries: dict, sonus: tuple[str, str] | None, umid: str | None) -> dict:
    selection = {}
    if sonus:
        pack_id, version = sonus
        if any(len(local_path(part).parts) != 1 for part in sonus):
            raise BackupError("The Sonus package and version must be directory names.")
        registry = "plugins/plugins.json"
        if entries.get(registry, {}).get("kind") != "file":
            raise BackupError("The selected Sonus package is missing its plugin registry.")
        try:
            packs = json.loads((root / registry).read_bytes())["packs"]
            (pack,) = (pack for pack in packs if pack.get("id") == pack_id)
            entry = local_path(pack["entry"])
        except (ValueError, TypeError, KeyError, AttributeError):
            raise BackupError("The selected Sonus package is missing from the plugin registry.") from None
        if pack.get("version") != version or not pack.get("enabled", True):
            raise BackupError("The plugin registry has a different active Sonus package version.")
        prefix = PurePosixPath("plugins", pack_id, version)
        wasm = (prefix / entry).as_posix()
        for path in ((prefix / "pack.json").as_posix(), wasm):
            if entries.get(path, {}).get("kind") != "file":
                raise BackupError("The selected Sonus package files are missing.")
        selection["sonus"] = {"id": pack_id, "version": version, "entry": wasm}

    if umid:
        path = local_path(umid)
        candidates = tuple(
            entry for name in ("runtime-info", "runtime-info.exe")
            if (entry := entries.get((path / name).as_posix(), {})).get("kind") == "file"
        )
        if not candidates or all("mode" in entry and not entry["mode"] & 0o111 for entry in candidates):
            raise BackupError("The selected UMID directory has no executable runtime helper.")
        selection["umid"] = path.as_posix()
    return selection

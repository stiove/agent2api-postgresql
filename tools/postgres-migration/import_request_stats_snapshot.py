"""Validate and stage request statistics decoded by the matching Rust server."""

import json
import os
import subprocess
from dataclasses import dataclass
from pathlib import Path
from threading import Timer
from typing import Generator

from import_accounts_and_kv import MAX_SQLITE_ROWID
from import_accounts_kv_and_logs import COPY_TIMEOUT_SECONDS, ImportExtension
from import_kv import ImportFailure, bytea_field, copy_row, is_pg_text


PROTOCOL_HEADER = ["agent2api-stats-v45", 1]
PROTOCOL_FAILURE = "The offline statistics extractor returned an invalid or incomplete stream."
MIN_BIGINT = -2**63
FIELDS = (
    ("entry", "text"), ("id", "bytea"), ("ts", "bigint"), ("model", "bytea"),
    ("upstream_model", "bytea"), ("provider", "bytea"), ("status", "bigint"),
    ("has_error", "bool"), ("is_test", "bool"), ("origin", "bytea"), ("client", "bytea"),
    ("api_key_source", "bytea"), ("api_key_id", "bytea"), ("is_stream", "nullable_bool"),
    ("had_retry", "bool"), ("had_sensitive", "bool"), ("had_privacy", "bool"),
)
REQUEST_COLUMNS = ", ".join(("row_id", *(name for name, _ in FIELDS)))
TEXT_COLLATION = ' COLLATE "C"'
REQUEST_COMPARISON = "\n                  ".join(
    f"OR target.{name}{TEXT_COLLATION if kind == 'text' else ''} IS DISTINCT FROM source.{name}"
    for name, kind in FIELDS
)
REQUEST_STAGE = f"""\
\\.
CREATE TEMP TABLE requests_import_stage (LIKE agent2api.requests INCLUDING DEFAULTS) ON COMMIT DROP;
ALTER TABLE pg_temp.requests_import_stage ADD PRIMARY KEY (row_id);
COPY pg_temp.requests_import_stage ({REQUEST_COLUMNS}) FROM STDIN;
""".encode("ascii")
DAILY_STAGE = b"""\
\\.
CREATE TEMP TABLE request_daily_import_stage (
    date text COLLATE "C" PRIMARY KEY,
    entry text COLLATE "C" NOT NULL
) ON COMMIT DROP;
COPY pg_temp.request_daily_import_stage (date, entry) FROM STDIN;
"""


@dataclass
class StatCounts:
    requests: int = 0
    request_daily: int = 0


def bigint(value) -> bool:
    return type(value) is int and MIN_BIGINT <= value <= MAX_SQLITE_ROWID


def decode_json(text):
    try:
        return json.loads(text)
    except (TypeError, ValueError, RecursionError):
        raise ImportFailure(PROTOCOL_FAILURE) from None


def request_copy(row_id: int, projection: dict) -> bytes:
    if not isinstance(projection, dict) or projection.keys() != {name for name, _ in FIELDS}:
        raise ImportFailure(PROTOCOL_FAILURE)
    values = [str(row_id)]
    for name, kind in FIELDS:
        value = projection[name]
        if kind == "text" and is_pg_text(value) and isinstance(decode_json(value), dict):
            values.append(value)
        elif kind == "bytea" and isinstance(value, list):
            if any(type(byte) is not int or not 0 <= byte <= 255 for byte in value):
                raise ImportFailure(PROTOCOL_FAILURE)
            values.append(bytea_field(bytes(value)))
        elif kind == "bigint" and bigint(value):
            values.append(str(value))
        elif kind in ("bool", "nullable_bool") and type(value) is bool:
            values.append("t" if value else "f")
        elif kind == "nullable_bool" and value is None:
            values.append(None)
        else:
            raise ImportFailure(PROTOCOL_FAILURE)
    return copy_row(*values)


def daily_copy(date: str, entry: str) -> bytes:
    if not is_pg_text(date) or not is_pg_text(entry):
        raise ImportFailure(PROTOCOL_FAILURE)
    decoded = decode_json(entry)
    if not isinstance(decoded, dict) or decoded.get("date") != date:
        raise ImportFailure(PROTOCOL_FAILURE)
    return copy_row(date, entry)


def read_frames(stdout, counts: StatCounts, check_source: bool) -> Generator[bytes, None, int]:
    header = decode_json(stdout.readline())
    if header != PROTOCOL_HEADER or type(header[1]) is not int:
        raise ImportFailure(PROTOCOL_FAILURE)
    if not check_source:
        yield REQUEST_STAGE
    last_row_id = None
    last_date = None
    for line in stdout:
        frame = decode_json(line)
        if not isinstance(frame, list):
            raise ImportFailure(PROTOCOL_FAILURE)
        match frame:
            case ["request", row_id, projection]:
                if last_date is not None or not bigint(row_id) or (
                    last_row_id is not None and row_id <= last_row_id
                ):
                    raise ImportFailure(PROTOCOL_FAILURE)
                chunk = request_copy(row_id, projection)
                last_row_id = row_id
                counts.requests += 1
            case ["daily", date, entry]:
                chunk = daily_copy(date, entry)
                if last_date is None and not check_source:
                    yield DAILY_STAGE
                if last_date is not None and date <= last_date:
                    raise ImportFailure(PROTOCOL_FAILURE)
                last_date = date
                counts.request_daily += 1
            case ["complete", requests, days, next_id]:
                if (
                    not all(bigint(value) for value in (requests, days, next_id))
                    or (requests, days) != (counts.requests, counts.request_daily)
                    or next_id <= max(0, last_row_id if last_row_id is not None else 0)
                    or stdout.read(1)
                ):
                    raise ImportFailure(PROTOCOL_FAILURE)
                if last_date is None and not check_source:
                    yield DAILY_STAGE
                return next_id
            case _:
                raise ImportFailure(PROTOCOL_FAILURE)
        if not check_source:
            yield chunk
    raise ImportFailure(PROTOCOL_FAILURE)


def stats_extension(next_id: int) -> ImportExtension:
    return ImportExtension(
        tables=("requests", "request_daily"),
        insert=f"""\
        INSERT INTO agent2api.requests ({REQUEST_COLUMNS})
        SELECT {REQUEST_COLUMNS} FROM pg_temp.requests_import_stage;
        identity_sequence := pg_get_serial_sequence('agent2api.requests', 'row_id')::regclass;
        IF identity_sequence IS NULL THEN
            RAISE EXCEPTION USING ERRCODE = 'A2K01', MESSAGE = 'Request identity is missing';
        END IF;
        EXECUTE format('ALTER SEQUENCE %s RESTART WITH %s', identity_sequence, {next_id});

        INSERT INTO agent2api.request_daily (date, entry)
        SELECT date, entry FROM pg_temp.request_daily_import_stage;
        """,
        verify=f"""\
    IF EXISTS (
        SELECT 1 FROM agent2api.requests AS target
        FULL JOIN pg_temp.requests_import_stage AS source ON target.row_id = source.row_id
        WHERE target.row_id IS NULL OR source.row_id IS NULL
                  {REQUEST_COMPARISON}
    ) THEN
        RAISE EXCEPTION USING ERRCODE = 'A2K07', MESSAGE = 'The target requests differ from the source';
    END IF;
    IF EXISTS (
        SELECT 1 FROM agent2api.request_daily AS target
        FULL JOIN pg_temp.request_daily_import_stage AS source ON target.date COLLATE "C" = source.date
        WHERE target.date IS NULL OR source.date IS NULL
           OR target.entry COLLATE "C" IS DISTINCT FROM source.entry
    ) THEN
        RAISE EXCEPTION USING ERRCODE = 'A2K08', MESSAGE = 'The target daily statistics differ from the source';
    END IF;
    """,
    )


def stats_chunks(
    snapshot: Path, extractor: list[str], counts: StatCounts, check_source: bool,
) -> Generator[bytes, None, ImportExtension]:
    # Use the executable selected by the operator. Pass only system directories
    # needed to create a process on Windows. In particular, libpq credentials
    # and application environment settings belong to the calling process.
    child_env = {name: os.environ[name] for name in ("SYSTEMROOT", "WINDIR") if name in os.environ}
    command = [*extractor, "--offline-stats-v45", str(snapshot)]
    try:
        child = subprocess.Popen(
            command, env=child_env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        )
    except OSError:
        raise ImportFailure("Could not launch the offline statistics extractor.") from None
    watchdog = Timer(COPY_TIMEOUT_SECONDS, child.kill)
    watchdog.daemon = True
    with child:
        watchdog.start()
        try:
            next_id = yield from read_frames(child.stdout, counts, check_source)
            if child.wait() != 0:
                raise ImportFailure("The offline statistics extractor could not verify the SQLite snapshot.")
            return stats_extension(next_id)
        finally:
            watchdog.cancel()
            if child.poll() is None:
                child.kill()

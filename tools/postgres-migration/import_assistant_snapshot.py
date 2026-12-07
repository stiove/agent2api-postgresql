"""Import accounts, KV, logs and assistant sessions/images from one Agent2API v45 snapshot."""

import json
import os
import sqlite3
import sys
from dataclasses import dataclass
from pathlib import Path

from import_accounts_kv_and_logs import (
    ImportExtension, RowCounts, core_chunks, finalize, stream_transaction, verify_receipt,
)
from import_kv import ImportFailure, copy_row, is_pg_text, parse_cli, read_v45_snapshot, validate_shape


POSTGRES_SCHEMA_VERSION = 4
SESSION_COLUMNS = [
    ("id", "TEXT", 0, 1, 0),
    ("title", "TEXT", 1, 0, 0),
    ("messages", "TEXT", 1, 0, 0),
    ("model", "TEXT", 0, 0, 0),
    ("reasoning", "TEXT", 0, 0, 0),
    ("created_at", "INTEGER", 1, 0, 0),
    ("updated_at", "INTEGER", 1, 0, 0),
    ("title_generated", "INTEGER", 1, 0, 0),
]
IMAGE_COLUMNS = [
    ("id", "TEXT", 0, 1, 0),
    ("session_id", "TEXT", 1, 0, 0),
    ("mime", "TEXT", 1, 0, 0),
    ("bytes", "BLOB", 1, 0, 0),
    ("created_at", "INTEGER", 1, 0, 0),
]

SESSION_STAGE = b"""\
\\.
CREATE TEMP TABLE assistant_sessions_import_stage (
    id bytea PRIMARY KEY,
    title bytea NOT NULL,
    messages text COLLATE "C" NOT NULL,
    model bytea,
    reasoning bytea,
    created_at bigint NOT NULL,
    updated_at bigint NOT NULL,
    title_generated boolean NOT NULL
) ON COMMIT DROP;
COPY pg_temp.assistant_sessions_import_stage
    (id, title, messages, model, reasoning, created_at, updated_at, title_generated) FROM STDIN;
"""

IMAGE_STAGE = b"""\
\\.
CREATE TEMP TABLE assistant_images_import_stage (
    id text COLLATE "C" PRIMARY KEY,
    session_id bytea NOT NULL,
    mime bytea NOT NULL,
    bytes bytea NOT NULL,
    created_at bigint NOT NULL
) ON COMMIT DROP;
COPY pg_temp.assistant_images_import_stage (id, session_id, mime, bytes, created_at) FROM STDIN;
"""

ASSISTANT = ImportExtension(
    tables=("assistant_sessions", "assistant_images"),
    insert="""\
        INSERT INTO agent2api.assistant_sessions
            (id, title, messages, model, reasoning, created_at, updated_at, title_generated)
        SELECT id, title, messages, model, reasoning, created_at, updated_at, title_generated
        FROM pg_temp.assistant_sessions_import_stage;

        INSERT INTO agent2api.assistant_images (id, session_id, mime, bytes, created_at)
        SELECT id, session_id, mime, bytes, created_at FROM pg_temp.assistant_images_import_stage;
    """,
    verify="""\
    IF EXISTS (
        SELECT 1
        FROM agent2api.assistant_sessions AS target
        FULL JOIN pg_temp.assistant_sessions_import_stage AS source ON target.id = source.id
        WHERE target.id IS NULL OR source.id IS NULL
           OR ROW(target.title, target.messages COLLATE "C", target.model, target.reasoning,
                  target.created_at, target.updated_at, target.title_generated)
              IS DISTINCT FROM ROW(source.title, source.messages, source.model, source.reasoning,
                                   source.created_at, source.updated_at, source.title_generated)
    ) THEN
        RAISE EXCEPTION USING ERRCODE = 'A2K05', MESSAGE = 'The target assistant sessions do not match the source';
    END IF;
    IF EXISTS (
        SELECT 1
        FROM agent2api.assistant_images AS target
        FULL JOIN pg_temp.assistant_images_import_stage AS source ON target.id COLLATE "C" = source.id
        WHERE target.id IS NULL OR source.id IS NULL
           OR ROW(target.session_id, target.mime, target.bytes, target.created_at)
              IS DISTINCT FROM ROW(source.session_id, source.mime, source.bytes, source.created_at)
    ) THEN
        RAISE EXCEPTION USING ERRCODE = 'A2K06', MESSAGE = 'The target assistant images do not match the source';
    END IF;
    """,
)


@dataclass
class AssistantCounts(RowCounts):
    assistant_sessions: int = 0
    assistant_images: int = 0


def validate_assistant_source(db: sqlite3.Connection):
    validate_shape(db, "assistant_sessions", SESSION_COLUMNS)
    validate_shape(db, "assistant_images", IMAGE_COLUMNS)
    orphaned = db.execute(
        "SELECT EXISTS (SELECT 1 FROM main.assistant_images AS image "
        "WHERE NOT EXISTS (SELECT 1 FROM main.assistant_sessions AS session "
        "WHERE session.id COLLATE BINARY = image.session_id))"
    ).fetchone()[0]
    if orphaned:
        raise ImportFailure("The source assistant has an image with no matching session.")


def bytea_field(value: str | bytes | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        value = value.encode("utf-8")
    return "\\x" + value.hex()


def session_rows(db: sqlite3.Connection):
    records = db.execute(
        "SELECT id, title, messages, model, reasoning, created_at, updated_at, title_generated "
        "FROM main.assistant_sessions ORDER BY id COLLATE BINARY"
    )
    for number, (session_id, title, messages, model, reasoning, created_at, updated_at, generated) in enumerate(records, 1):
        if (
            not isinstance(session_id, str)
            or not isinstance(title, str)
            or (model is not None and not isinstance(model, str))
            or (reasoning is not None and not isinstance(reasoning, str))
            or not is_pg_text(messages)
        ):
            raise ImportFailure(f"Source assistant session row {number} has invalid text fields.")
        if not all(type(value) is int for value in (created_at, updated_at, generated)) or generated not in (0, 1):
            raise ImportFailure(f"Source assistant session row {number} has invalid integer projections or title flag.")
        yield session_id, title, messages, model, reasoning, created_at, updated_at, generated


def image_rows(db: sqlite3.Connection):
    records = db.execute(
        "SELECT id, session_id, mime, bytes, created_at FROM main.assistant_images ORDER BY id COLLATE BINARY"
    )
    for number, (image_id, session_id, mime, image, created_at) in enumerate(records, 1):
        if not is_pg_text(image_id) or not isinstance(session_id, str) or not isinstance(mime, str):
            raise ImportFailure(f"Source assistant image row {number} has invalid text fields.")
        if not isinstance(image, bytes) or type(created_at) is not int:
            raise ImportFailure(f"Source assistant image row {number} has invalid binary data or timestamp.")
        yield image_id, session_id, mime, image, created_at


def script_chunks(snapshot: Path, counts: AssistantCounts, check_source: bool):
    with read_v45_snapshot(snapshot) as db:
        validate_assistant_source(db)
        next_log_id = yield from core_chunks(db, counts, check_source, POSTGRES_SCHEMA_VERSION)
        if not check_source:
            yield SESSION_STAGE
        for session_id, title, messages, model, reasoning, created_at, updated_at, generated in session_rows(db):
            counts.assistant_sessions += 1
            if not check_source:
                yield copy_row(
                    bytea_field(session_id), bytea_field(title), messages, bytea_field(model),
                    bytea_field(reasoning), str(created_at), str(updated_at), "t" if generated else "f",
                )
        if not check_source:
            yield IMAGE_STAGE
        for image_id, session_id, mime, image, created_at in image_rows(db):
            counts.assistant_images += 1
            if not check_source:
                yield copy_row(image_id, bytea_field(session_id), bytea_field(mime), bytea_field(image), str(created_at))
    if not check_source:
        yield finalize(next_log_id, ASSISTANT)


def report(status: str, counts: AssistantCounts) -> dict:
    return {
        "scope": "accounts_kv_logs_and_assistant",
        "status": status,
        "kv_rows": counts.kv,
        "account_rows": counts.accounts,
        "log_rows": counts.logs,
        "assistant_session_rows": counts.assistant_sessions,
        "assistant_image_rows": counts.assistant_images,
    }


def import_into_postgres(snapshot: Path, psql: list[str], env: dict[str, str]) -> dict:
    counts = AssistantCounts()
    chunks = script_chunks(snapshot, counts, check_source=False)
    output = stream_transaction(chunks, psql, env, POSTGRES_SCHEMA_VERSION)
    status = verify_receipt(
        output, (counts.kv, counts.accounts, counts.logs, counts.assistant_sessions, counts.assistant_images),
    )
    return report(status, counts)


def main() -> int:
    parsed = parse_cli(__doc__, "accounts, KV, logs and assistant")
    try:
        if parsed.check_source:
            counts = AssistantCounts()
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

//! Read historical request statistics from a stopped v45 or v46 SQLite snapshot.
//!
//! The caller may stage rows as they arrive. It must wait for a successful result
//! before committing, because the connection and snapshot are checked again
//! after all the source rows have been read.

use std::fs::{self, Metadata};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use rusqlite::{Connection, OpenFlags};

use super::daily::{decode_daily, DAILY_COLUMNS};
use super::sql::{decode_request, REQUEST_COLUMNS};
use super::{DailyEntry, RequestEntry};

type SnapshotResult<T> = Result<T, &'static str>;

/// Write the versioned protocol consumed by the offline PostgreSQL importer.
/// The output contains application records and belongs in the import pipe.
#[cfg(feature = "postgres-backend")]
pub fn write_offline_stats(snapshot: &Path, mut output: impl std::io::Write) -> SnapshotResult<()> {
    use crate::server::db::postgres::encode_request_projection;

    fn frame(
        output: &mut impl std::io::Write,
        record: impl serde::Serialize,
    ) -> SnapshotResult<()> {
        let error = "Cannot write the offline statistics stream.";
        serde_json::to_writer(&mut *output, &record).map_err(|_| error)?;
        output.write_all(b"\n").map_err(|_| error)
    }

    // Keep the importer protocol header stable for both source schema versions.
    frame(&mut output, ("agent2api-stats-v45", 1))?;
    let stats = visit(snapshot, |row| match row {
        SnapshotRow::Request { row_id, entry } => {
            let projection = encode_request_projection(entry)
                .map_err(|_| "Cannot encode a SQLite request statistics row.")?;
            frame(&mut output, ("request", row_id, projection))
        }
        SnapshotRow::Daily(day) => {
            let entry = serde_json::to_string(day)
                .map_err(|_| "Cannot encode a SQLite daily statistics row.")?;
            frame(&mut output, ("daily", &day.date, entry))
        }
    })?;
    frame(
        &mut output,
        (
            "complete",
            stats.requests,
            stats.days,
            stats.next_request_row_id,
        ),
    )?;
    output
        .flush()
        .map_err(|_| "Cannot finish the offline statistics stream.")
}

pub(crate) enum SnapshotRow<'a> {
    Request {
        row_id: i64,
        entry: &'a RequestEntry,
    },
    Daily(&'a DailyEntry),
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct SnapshotStats {
    pub requests: u64,
    pub days: u64,
    pub next_request_row_id: i64,
}

/// Stream SQLite's typed detail and authoritative daily rows without opening the
/// application's data directory, running migrations, or rebuilding statistics.
/// Errors use fixed messages because source rows may contain private data.
pub(crate) fn visit(
    snapshot: &Path,
    mut stage: impl FnMut(SnapshotRow<'_>) -> SnapshotResult<()>,
) -> SnapshotResult<SnapshotStats> {
    let snapshot = snapshot
        .canonicalize()
        .map_err(|_| "Cannot resolve the SQLite snapshot file.")?;
    let before = snapshot_metadata(&snapshot)?;
    let mut uri = url::Url::from_file_path(&snapshot)
        .map_err(|_| "Cannot encode the SQLite snapshot path.")?;
    uri.query_pairs_mut()
        .append_pair("mode", "ro")
        .append_pair("immutable", "1");
    let conn = Connection::open_with_flags(
        uri.as_str(),
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )
    .map_err(|_| "Cannot open the SQLite snapshot read-only.")?;
    conn.execute_batch("PRAGMA query_only = ON; PRAGMA trusted_schema = OFF;")
        .map_err(|_| "Cannot configure the SQLite snapshot connection.")?;
    let version: i64 = conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(|_| "Cannot read the SQLite snapshot version.")?;
    let requests_source = match version {
        45 => {
            "(SELECT *, '' AS downstream_request_id, '' AS upstream_request_id, '' AS client_ip FROM main.requests)"
        }
        46 => "(SELECT *, '' AS client_ip FROM main.requests)",
        _ => return Err("Request statistics require a v45 or v46 SQLite snapshot."),
    };

    let tables: i64 = conn
        .query_row(
            "SELECT count(*) FROM main.sqlite_schema WHERE type = 'table'
             AND name IN ('requests', 'request_daily', 'sqlite_sequence')",
            [],
            |row| row.get(0),
        )
        .map_err(|_| "Cannot read the SQLite request statistics schema.")?;
    if tables != 3 {
        return Err("The SQLite snapshot is missing a request statistics table.");
    }

    let stats = SnapshotStats {
        next_request_row_id: next_request_row_id(&conn)?,
        requests: visit_requests(&conn, requests_source, &mut stage)?,
        days: visit_days(&conn, &mut stage)?,
    };
    drop(conn);
    let after = snapshot_metadata(&snapshot)?;
    if !same_snapshot(&before, &after)? {
        return Err("The SQLite snapshot changed during extraction.");
    }
    Ok(stats)
}

fn visit_requests(
    conn: &Connection,
    requests_source: &str,
    stage: &mut impl FnMut(SnapshotRow<'_>) -> SnapshotResult<()>,
) -> SnapshotResult<u64> {
    // The SQLite decoder reads fixed column offsets. Keep its established
    // projection first, then read the separate paging identity at the end.
    let sql = format!("SELECT {REQUEST_COLUMNS}, row_id FROM {requests_source} ORDER BY row_id");
    let decode_error = "Cannot decode a SQLite request statistics row.";
    let mut stmt = conn.prepare(&sql).map_err(|_| decode_error)?;
    let row_id_column = stmt.column_index("row_id").map_err(|_| decode_error)?;
    let mut rows = stmt.query([]).map_err(|_| decode_error)?;
    let mut count = 0;
    while let Some(row) = rows.next().map_err(|_| decode_error)? {
        let row_id = row.get(row_id_column).map_err(|_| decode_error)?;
        let entry = decode_request(row).map_err(|_| decode_error)?;
        // JSON serialization would silently turn infinite REAL values into
        // null. Fail the snapshot instead of changing a recorded quantity.
        if [entry.credit, entry.cost_usd]
            .into_iter()
            .flatten()
            .any(|value| !value.is_finite())
        {
            return Err("A SQLite request contains a non-finite numeric value.");
        }
        stage(SnapshotRow::Request {
            row_id,
            entry: &entry,
        })?;
        count += 1;
    }
    Ok(count)
}

fn visit_days(
    conn: &Connection,
    stage: &mut impl FnMut(SnapshotRow<'_>) -> SnapshotResult<()>,
) -> SnapshotResult<u64> {
    let sql = format!(
        "SELECT {DAILY_COLUMNS} FROM (SELECT *, '[]' AS client_ip_stats FROM main.request_daily) ORDER BY date"
    );
    let decode_error = "Cannot decode a SQLite daily statistics row.";
    let mut stmt = conn.prepare(&sql).map_err(|_| decode_error)?;
    let mut rows = stmt.query([]).map_err(|_| decode_error)?;
    let mut count = 0;
    while let Some(row) = rows.next().map_err(|_| decode_error)? {
        let day = decode_daily(row).map_err(|_| decode_error)?;
        if !day.cost_usd.is_finite() {
            return Err("A SQLite daily statistics row contains a non-finite numeric value.");
        }
        if day.date.contains('\0') {
            return Err("A SQLite daily statistics key contains a NUL character.");
        }
        stage(SnapshotRow::Daily(&day))?;
        count += 1;
    }
    Ok(count)
}

fn next_request_row_id(conn: &Connection) -> SnapshotResult<i64> {
    let invalid = "Cannot read the SQLite request identity high-water mark.";
    let max: Option<i64> = conn
        .query_row("SELECT max(row_id) FROM main.requests", [], |row| {
            row.get(0)
        })
        .map_err(|_| invalid)?;
    let mut stmt = conn
        .prepare("SELECT seq FROM main.sqlite_sequence WHERE name = 'requests'")
        .map_err(|_| invalid)?;
    let mut rows = stmt.query([]).map_err(|_| invalid)?;
    let seq: i64 = match rows.next().map_err(|_| invalid)? {
        Some(row) => row.get(0).map_err(|_| invalid)?,
        None => 0,
    };
    if rows.next().map_err(|_| invalid)?.is_some() {
        return Err(invalid);
    }
    max.unwrap_or_default()
        .max(seq)
        .max(0)
        .checked_add(1)
        .ok_or("The SQLite request identity is exhausted.")
}

fn snapshot_metadata(path: &Path) -> SnapshotResult<Metadata> {
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut name = path.as_os_str().to_os_string();
        name.push(suffix);
        match fs::symlink_metadata(PathBuf::from(name)) {
            Ok(_) => return Err("SQLite sidecars found. Use a standalone, consistent backup."),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(_) => return Err("Cannot inspect the SQLite snapshot sidecars."),
        }
    }
    let metadata = fs::metadata(path).map_err(|_| "Cannot read the SQLite snapshot metadata.")?;
    if !metadata.is_file() {
        return Err("The SQLite snapshot must be a regular file.");
    }
    Ok(metadata)
}

fn same_snapshot(before: &Metadata, after: &Metadata) -> SnapshotResult<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if before.dev() != after.dev() || before.ino() != after.ino() {
            return Ok(false);
        }
    }
    let error = "Cannot read the SQLite snapshot modification time.";
    Ok(before.len() == after.len()
        && before.modified().map_err(|_| error)? == after.modified().map_err(|_| error)?
        && before.created().ok() == after.created().ok())
}

#[cfg(test)]
mod tests;

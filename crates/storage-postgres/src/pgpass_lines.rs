// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The warning for a malformed line of the PostgreSQL password file.
//!
//! The driver reads the password file (`PGPASSFILE`, then `~/.pgpass`, or
//! `postgresql\pgpass.conf` in the roaming application data folder on
//! Windows) when a connection string
//! carries no password and `PGPASSWORD` is not set. It logs a line it
//! cannot parse whole, password included, and the binary drops that event.
//! This module gives the warning back with the file and the line number and
//! none of the line's content. It reads the file as the driver does, so it
//! warns about the lines the driver would have logged and no other: a line
//! with fewer than five fields whose leading fields match the host, port,
//! database and user before the line ends, up to the first line that gives
//! a password.
//!
//! The warning is logged where a connection is opened, never at
//! configuration load, so a command that does not connect (such as
//! `manage`) does not print it.
//!
//! Each connection string is scanned once per process, and the scan reads
//! each password file twice: the driver's parse of the string, which gives
//! the host, port, database and user as the driver matches them, reads the
//! file and keeps the password it finds in a plain `String` that is not
//! wiped; then the scan reads the file into a buffer that is wiped. The
//! warnings are those of the files as that first scan read them: a file
//! changed later in the same process (a long `serve`) is not scanned again,
//! so a line it gains or loses is reported at the next start. Each distinct
//! warning is logged at most once per process.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use sqlx::postgres::PgConnectOptions;
use zeroize::Zeroizing;

/// The server and user a password is looked up for, as the driver matches
/// them.
struct Lookup<'a> {
    host: &'a str,
    port: String,
    database: &'a str,
    username: &'a str,
}

/// The warnings for `conn`: one for each line of a password file that the
/// driver would log as malformed. Empty when `conn` carries a password,
/// `PGPASSWORD` is set, or the driver does not parse `conn`.
pub(crate) fn malformed_line_warnings(conn: &str) -> Vec<String> {
    let conn = conn.trim();
    if !reads_password_file(conn) {
        return Vec::new();
    }
    // The parse reads the password file too; its events are not logged
    // here, so a warning the command logs when it connects is not repeated.
    let parsed =
        tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
            conn.parse::<PgConnectOptions>()
        });
    let Ok(options) = parsed else {
        return Vec::new();
    };
    let lookup = Lookup {
        host: options.get_host(),
        port: options.get_port().to_string(),
        database: options.get_database().unwrap_or_default(),
        username: options.get_username(),
    };
    warnings_in(&password_files(), &lookup)
}

/// The warnings for `lookup` from `files`, read in order up to the first
/// file that gives a password. A file already read under another name
/// (`PGPASSFILE` naming `~/.pgpass`, through a link or a `.` segment) is not
/// read again: the driver reads it twice and finds the same lines, so its
/// warnings would repeat. The warning names the file as the driver first
/// reached it.
fn warnings_in(files: &[PathBuf], lookup: &Lookup<'_>) -> Vec<String> {
    let mut read = BTreeSet::new();
    let mut warnings = Vec::new();
    for path in files {
        if let Ok(canonical) = std::fs::canonicalize(path)
            && !read.insert(canonical)
        {
            continue;
        }
        let Some(scan) = scan_file(path, lookup) else {
            continue;
        };
        for line in scan.malformed {
            warnings.push(format!(
                "Line {line} of the PostgreSQL password file {} has fewer than five fields, \
                 so the driver skips it.",
                path.display()
            ));
        }
        if scan.found {
            break;
        }
    }
    warnings
}

/// Whether the driver reads a password file for `conn`: it is a URL with
/// no password (in the user information or a `password` query key) and
/// `PGPASSWORD` is not set.
fn reads_password_file(conn: &str) -> bool {
    let Ok(url) = url::Url::parse(conn) else {
        return false;
    };
    let has_password =
        url.password().is_some() || url.query_pairs().any(|(key, _)| key == "password");
    !has_password && std::env::var("PGPASSWORD").is_err()
}

/// The warnings of each scanned connection string, by a hash of the string.
type Scanned = Mutex<BTreeMap<u64, Vec<String>>>;

/// [`malformed_line_warnings`] for `conn`, scanned once per process: a
/// later call returns the first scan's warnings and reads no file, so it
/// does not see a file changed since.
fn cached_warnings(conn: &str) -> Vec<String> {
    static SCANNED: Scanned = Mutex::new(BTreeMap::new());
    cached(&SCANNED, conn, malformed_line_warnings)
}

/// `scan` of `conn`, kept in `scanned` and run once per string. The cache
/// is keyed by a hash of the string, so it holds no part of it, and only a
/// string with no password is hashed (no other is scanned).
fn cached(scanned: &Scanned, conn: &str, scan: impl FnOnce(&str) -> Vec<String>) -> Vec<String> {
    if !reads_password_file(conn.trim()) {
        return Vec::new();
    }
    let mut hasher = DefaultHasher::new();
    conn.trim().hash(&mut hasher);
    let key = hasher.finish();
    if let Some(warnings) = scanned.lock().ok().and_then(|m| m.get(&key).cloned()) {
        return warnings;
    }
    let warnings = scan(conn);
    if let Ok(mut scanned) = scanned.lock() {
        scanned.insert(key, warnings.clone());
    }
    warnings
}

/// The files the driver reads, in its order.
fn password_files() -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::env::var_os("PGPASSFILE")
        .map(PathBuf::from)
        .into_iter()
        .collect();
    #[cfg(not(windows))]
    #[allow(deprecated)]
    files.extend(std::env::home_dir().map(|home| home.join(".pgpass")));
    // The driver's own lookup, from the same crate at the same version.
    #[cfg(windows)]
    {
        use etcetera::BaseStrategy;
        files.extend(
            etcetera::base_strategy::Windows::new()
                .ok()
                .map(|dirs| dirs.data_dir().join("postgresql").join("pgpass.conf")),
        );
    }
    files
}

/// What a scan of one password file found.
#[derive(Debug, PartialEq, Eq)]
struct Scan {
    /// The numbers, from 1, of the lines the driver logs as malformed.
    malformed: Vec<usize>,
    /// Whether a line gave a password, which ends the driver's search.
    found: bool,
}

/// [`scan`] of the file at `path`, or `None` when the driver does not read
/// it: it cannot be opened, or (on Linux) its permissions allow group or
/// other access.
fn scan_file(path: &Path, lookup: &Lookup<'_>) -> Option<Scan> {
    let mut file = std::fs::File::open(path).ok()?;
    let metadata = file.metadata().ok()?;
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o77 != 0 {
            return None;
        }
    }
    // The file holds passwords: this read puts it into a buffer sized from
    // its length (it grows only if the file grew since), wiped when
    // dropped. (The driver's parse before it read the file too.) A read
    // error ends the search, as it ends the driver's.
    let capacity = usize::try_from(metadata.len()).unwrap_or(0);
    let mut bytes = Zeroizing::new(Vec::with_capacity(capacity));
    let _ = file.read_to_end(&mut bytes);
    Some(scan(&bytes, lookup))
}

/// Read `bytes` as the driver reads a password file with `read_line`:
/// line by line, each line with its `\n`, until a line gives a password,
/// the end, or a line that is not UTF-8. A line that starts with `#` is a
/// comment. The driver also strips the line's `\n` and a `\r` before it;
/// the scan keeps them, which changes no result: they sit in the last
/// field, which is either the password or a field cut off by the end of
/// the line, and a line of nothing else is blank either way.
fn scan(bytes: &[u8], lookup: &Lookup<'_>) -> Scan {
    let mut malformed = Vec::new();
    for (index, raw) in bytes.split_inclusive(|b| *b == b'\n').enumerate() {
        let number = index + 1;
        let Ok(line) = std::str::from_utf8(raw) else {
            break;
        };
        if !line.starts_with('#') {
            match line_matches(line, lookup) {
                Err(Eol) => malformed.push(number),
                Ok(true) => {
                    return Scan {
                        malformed,
                        found: true,
                    };
                }
                Ok(false) => {}
            }
        }
    }
    Scan {
        malformed,
        found: false,
    }
}

/// The line ended before its password field.
struct Eol;

/// Whether `line` gives the password for `lookup`. A blank line gives
/// none. Its fields are compared in order and the first that differs ends
/// the comparison, so a line that is too short is malformed only when the
/// fields before its end match. (The driver checks for `#` here too; the
/// caller has already skipped such a line.)
fn line_matches(mut line: &str, lookup: &Lookup<'_>) -> Result<bool, Eol> {
    if line.trim_end().is_empty() {
        return Ok(false);
    }
    for value in [lookup.host, &lookup.port, lookup.database, lookup.username] {
        let field = next_field(&mut line)?;
        if *field != "*" && *field != value {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The next field of `line`, up to an unescaped `:`, with `\` escapes
/// removed; `line` moves past the `:`. A field read to the end of a short
/// line holds a password, so it is wiped when dropped. (This wipes the
/// scan's copies only: the driver's parse kept its own, see the module
/// documentation.)
fn next_field(line: &mut &str) -> Result<Zeroizing<String>, Eol> {
    // Sized for the rest of the line, so it never grows and leaves no
    // unwiped copy of its own behind.
    let mut field = Zeroizing::new(String::with_capacity(line.len()));
    let mut escaping = false;
    for (idx, c) in line.char_indices() {
        if c == ':' && !escaping {
            *line = &line[idx + 1..];
            return Ok(field);
        }
        if c == '\\' && !escaping {
            escaping = true;
        } else {
            field.push(c);
            escaping = false;
        }
    }
    Err(Eol)
}

/// Log [`malformed_line_warnings`] for `conn` at WARN, each distinct
/// message once per process. With no subscriber set yet nothing is counted
/// as logged, so a later call logs it. (No current site runs before a
/// subscriber is set; the check keeps a new site from losing the warning.)
pub(crate) fn warn_once(conn: &str) {
    static SEEN: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
    if tracing::dispatcher::get_default(|d| d.is::<tracing::subscriber::NoSubscriber>()) {
        return;
    }
    for message in cached_warnings(conn) {
        let first = SEEN
            .lock()
            .map(|mut seen| seen.insert(message.clone()))
            .unwrap_or(true);
        if first {
            tracing::warn!("{message}");
        }
    }
}

/// [`malformed_line_warnings`] as the warning `serve` prints in its banner
/// and logs once its subscriber is set.
pub(crate) fn startup_warning(conn: &str) -> Option<extenddb_storage::config::StartupWarning> {
    let details = cached_warnings(conn);
    (!details.is_empty()).then(|| extenddb_storage::config::StartupWarning {
        title: "A line of the PostgreSQL password file is malformed".to_owned(),
        details,
    })
}

#[cfg(test)]
#[path = "pgpass_lines_tests.rs"]
mod tests;

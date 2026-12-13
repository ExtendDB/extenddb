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
//! `manage`) does not print it. Each connection string is scanned once per
//! process: the driver's own parse of it reads the file once, and the scan
//! reads it once more.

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
    let mut warnings = Vec::new();
    for path in password_files() {
        let Some(scan) = scan_file(&path, &lookup) else {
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

/// [`malformed_line_warnings`] for `conn`, scanned once per process. The
/// cache is keyed by a hash of the string, so it holds no part of it, and
/// only a string with no password is hashed (no other is scanned).
fn cached_warnings(conn: &str) -> Vec<String> {
    static SCANNED: Mutex<BTreeMap<u64, Vec<String>>> = Mutex::new(BTreeMap::new());
    if !reads_password_file(conn.trim()) {
        return Vec::new();
    }
    let mut hasher = DefaultHasher::new();
    conn.trim().hash(&mut hasher);
    let key = hasher.finish();
    if let Some(warnings) = SCANNED.lock().ok().and_then(|m| m.get(&key).cloned()) {
        return warnings;
    }
    let warnings = malformed_line_warnings(conn);
    if let Ok(mut scanned) = SCANNED.lock() {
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
    // The file holds passwords: it is read once into a buffer sized from
    // its length (it grows only if the file grew since), wiped when
    // dropped. A read error ends the search, as it ends the driver's.
    let capacity = usize::try_from(metadata.len()).unwrap_or(0);
    let mut bytes = Zeroizing::new(Vec::with_capacity(capacity));
    let _ = file.read_to_end(&mut bytes);
    Some(scan(&bytes, lookup))
}

/// Read `bytes` as the driver reads a password file with `read_line`:
/// line by line, each line with its `\n`, until a line gives a password,
/// the end, or a line that is not UTF-8.
fn scan(bytes: &[u8], lookup: &Lookup<'_>) -> Scan {
    let mut malformed = Vec::new();
    for (index, raw) in bytes.split_inclusive(|b| *b == b'\n').enumerate() {
        let number = index + 1;
        let Ok(line) = std::str::from_utf8(raw) else {
            break;
        };
        if !line.starts_with('#') {
            // Kept to mirror the driver; no result depends on it, since a
            // trailing `\r` or `\n` only sits in the field that runs to the
            // end of the line.
            let text = line
                .strip_suffix('\n')
                .map(|l| l.strip_suffix('\r').unwrap_or(l))
                .unwrap_or(line);
            match line_matches(text, lookup) {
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

/// Whether `line` gives the password for `lookup`. Its fields are compared
/// in order and the first that differs ends the comparison, so a line that
/// is too short is malformed only when the fields before its end match.
fn line_matches(mut line: &str, lookup: &Lookup<'_>) -> Result<bool, Eol> {
    if let None | Some('#') = line.trim_end().chars().next() {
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
/// line holds a password, so it is wiped when dropped.
fn next_field(line: &mut &str) -> Result<Zeroizing<String>, Eol> {
    // Sized for the rest of the line, so it never grows and leaves no
    // unwiped copy behind.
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
mod tests {
    use super::{Lookup, Scan, scan};

    fn lookup() -> Lookup<'static> {
        Lookup {
            host: "db.example",
            port: "5432".to_owned(),
            database: "catalog",
            username: "app",
        }
    }

    fn scanned(file: &str) -> Scan {
        scan(file.as_bytes(), &lookup())
    }

    /// A short line is malformed once its leading fields match up to its
    /// end, as the driver reads it; a line for another server is skipped
    /// before it ends.
    #[test]
    fn a_short_line_is_malformed_only_when_its_leading_fields_match() {
        let s = scanned(
            "db.example:5432:catalog:Zq7pw\n\
             other.example:5432:catalog:Zq7pw\n\
             db.example:5432\n\
             *:*:catalog\n\
             db.example:6543:catalog:Zq7pw\n",
        );
        assert_eq!(
            s,
            Scan {
                malformed: vec![1, 3, 4],
                found: false
            }
        );
    }

    /// The search ends at the first line that gives a password, so a short
    /// line after it is not read. (The `#` line fails at its first field
    /// either way; the comment skip cannot change a result.)
    #[test]
    fn the_scan_ends_at_the_line_that_gives_the_password() {
        let s = scanned(
            "# comment:with:colons\n\
             \n\
             db.example:5432:catalog\n\
             *:5432:*:app:Zq7pw\n\
             db.example:5432:catalog:Zq7pw\n",
        );
        assert_eq!(
            s,
            Scan {
                malformed: vec![3],
                found: true
            }
        );
    }

    /// An escaped `:` does not end a field, and an escaped `\` does not
    /// escape the next `:`.
    #[test]
    fn escapes_are_read_as_the_driver_reads_them() {
        let s = scanned("db.example:5432:catalog:app\\:Zq7pw\r\n");
        assert_eq!(s.malformed, vec![1]);
        let s = scanned("db\\.example:5432:catalog:app\\\\:Zq7pw\r\n");
        assert_eq!(
            s,
            Scan {
                malformed: vec![],
                found: false
            }
        );
        let s = scanned("db.example:5432:catalog:app:\r\n");
        assert!(s.found);
        let s = scanned("db.example:5432:catalog:app\r\n");
        assert_eq!(s.malformed, vec![1]);
    }

    /// A line that is not UTF-8 ends the search, as it ends the driver's.
    #[test]
    fn a_line_that_is_not_utf8_ends_the_scan() {
        let file: &[u8] = b"db.example:5432:catalog\n\xff\xfe\ndb.example:5432\n";
        assert_eq!(scan(file, &lookup()).malformed, vec![1]);
    }

    /// A file only its owner can read is read, as the driver reads it.
    #[test]
    fn a_file_only_its_owner_can_read_is_read() {
        let dir = std::env::temp_dir().join(format!("pgpass-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("pgpass");
        std::fs::write(&path, "h.example:5432:d:Zq7secret\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let scan = super::scan_file(
            &path,
            &Lookup {
                host: "h.example",
                port: "5432".to_owned(),
                database: "d",
                username: "u",
            },
        )
        .expect("the file is read");
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(scan.malformed, vec![1]);
    }
}

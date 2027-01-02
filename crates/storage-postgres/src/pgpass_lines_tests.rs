// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The password file scan, read as the driver (sqlx-postgres 0.9.1) reads
//! the file.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use super::{Lookup, Scan, Scanned, cached, scan, scan_file, warnings_in};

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

/// A directory removed when the test ends, a failed test included.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("pgpass-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    /// The file `name` in the directory holding `body`, with `mode`.
    fn file(&self, name: &str, body: &str, mode: u32) -> PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, body).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
        }
        #[cfg(not(unix))]
        let _ = mode;
        path
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The warning for line `line` of `path`.
fn warning(path: &Path, line: usize) -> String {
    format!(
        "Line {line} of the PostgreSQL password file {} has fewer than five fields, so the \
         driver skips it.",
        path.display()
    )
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
/// line after it is not read.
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

/// A comment line is skipped before its fields are read: one with no `:`
/// would end at its first field, which the driver logs for any other line.
#[test]
fn a_comment_line_before_the_password_line_is_skipped() {
    let s = scanned("# the catalog\n#\ndb.example:5432:catalog:app:Zq7pw\n");
    assert_eq!(
        s,
        Scan {
            malformed: vec![],
            found: true
        }
    );
}

/// A line of spaces, tabs or a bare line end gives no password and is not
/// malformed, with `\n` or `\r\n`.
#[test]
fn a_blank_line_is_not_malformed() {
    let s = scanned("   \n\t\r\n\n\r\ndb.example:5432\n");
    assert_eq!(s.malformed, vec![5]);
    assert!(!s.found);
}

/// Lines end at `\n`, so a file with `\r\n` line ends numbers its lines as
/// one with `\n` does, and the `\r` changes no result.
#[test]
fn a_file_with_crlf_line_ends_numbers_its_lines_as_with_lf() {
    let lf = "db.example:5432:catalog\n\nother.example:1:2:3:4\ndb.example:5432\n";
    let crlf = lf.replace('\n', "\r\n");
    assert_eq!(scanned(lf).malformed, vec![1, 4]);
    assert_eq!(scanned(&crlf).malformed, vec![1, 4]);
    let found = "db.example:5432:catalog:app:Zq7pw\r\ndb.example\r\n";
    assert_eq!(
        scanned(found),
        Scan {
            malformed: vec![],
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
    let dir = Dir::new();
    let path = dir.file("pgpass", "db.example:5432:catalog:Zq7secret\n", 0o600);
    let scan = scan_file(&path, &lookup()).expect("the file is read");
    assert_eq!(scan.malformed, vec![1]);
}

/// On Linux the driver does not read a file that its group or others may
/// read, write or run, so the scan does not either.
#[cfg(target_os = "linux")]
#[test]
fn a_file_with_group_or_other_mode_bits_is_not_read() {
    let dir = Dir::new();
    for mode in [0o640, 0o620, 0o610, 0o604, 0o602, 0o601] {
        let path = dir.file("pgpass", "db.example:5432:catalog:Zq7secret\n", mode);
        assert_eq!(scan_file(&path, &lookup()), None, "mode {mode:o}");
    }
}

/// The files are read in the order given and their warnings kept in that
/// order; a file that does not exist is passed over.
#[test]
fn the_files_are_read_in_order_and_a_missing_file_is_passed_over() {
    let dir = Dir::new();
    let first = dir.file("first", "db.example:5432:catalog\n", 0o600);
    let missing = dir.0.join("missing");
    let second = dir.file("second", "*:*:*:app:Zq7pw\ndb.example\n", 0o600);
    let third = dir.file("third", "\ndb.example:5432\n", 0o600);
    assert_eq!(
        warnings_in(&[first.clone(), missing, third.clone()], &lookup()),
        vec![warning(&first, 1), warning(&third, 2)]
    );
    assert_eq!(
        warnings_in(&[third.clone(), first.clone()], &lookup()),
        vec![warning(&third, 2), warning(&first, 1)]
    );
    // The second file gives the password, so the third is not read; its
    // own line after the password is not read either.
    assert_eq!(
        warnings_in(&[first.clone(), second, third], &lookup()),
        vec![warning(&first, 1)]
    );
}

/// A file named twice, as `PGPASSFILE` naming `~/.pgpass` does, gives its
/// warnings once, under the name it was first reached by.
#[test]
fn a_file_named_twice_warns_once() {
    let dir = Dir::new();
    let path = dir.file("pgpass", "db.example:5432:catalog\n", 0o600);
    let again = dir.0.join(".").join("pgpass");
    assert_eq!(
        warnings_in(&[path.clone(), path.clone()], &lookup()),
        vec![warning(&path, 1)]
    );
    assert_eq!(
        warnings_in(&[again.clone(), path], &lookup()),
        vec![warning(&again, 1)]
    );
}

/// A connection string is scanned once: a second call returns the first
/// call's warnings without scanning, and another string is scanned on its
/// own. A string with a password reads no file, so it is not scanned.
#[test]
fn a_connection_string_is_scanned_once() {
    let scanned: Scanned = Mutex::new(BTreeMap::new());
    let scans = Cell::new(0);
    let scan = |what: &str| {
        let what = what.to_owned();
        let scans = &scans;
        move |_: &str| {
            scans.set(scans.get() + 1);
            vec![what]
        }
    };
    let conn = "postgresql://app@db.example/catalog";
    assert_eq!(cached(&scanned, conn, scan("first")), vec!["first"]);
    assert_eq!(cached(&scanned, conn, scan("second")), vec!["first"]);
    assert_eq!(
        cached(&scanned, &format!(" {conn}\n"), scan("third")),
        vec!["first"]
    );
    assert_eq!(scans.get(), 1);
    let other = "postgresql://app@db.example/data";
    assert_eq!(cached(&scanned, other, scan("fourth")), vec!["fourth"]);
    assert_eq!(scans.get(), 2);
    let with_password = "postgresql://app:pw@db.example/catalog";
    assert!(cached(&scanned, with_password, scan("fifth")).is_empty());
    assert_eq!(scans.get(), 2);
}

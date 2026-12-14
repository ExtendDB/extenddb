// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `file_mode`.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use super::{connect, prepare};

/// A directory for one test, removed when it is dropped, also when the test
/// fails.
fn temp_dir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("extenddb-file-mode-")
        .tempdir()
        .expect("dir")
}

/// The permission bits of `path`, with the setuid, setgid and sticky bits.
fn mode(path: &Path) -> u32 {
    std::fs::metadata(path)
        .unwrap_or_else(|e| panic!("{}: {e}", path.display()))
        .permissions()
        .mode()
        & 0o7777
}

fn set_mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).expect("chmod");
}

fn sidecar(db: &Path, suffix: &str) -> PathBuf {
    let mut name = db.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

/// A pool opened the way the crate's openers open theirs (WAL journal),
/// without `prepare`, holding its connection so the sidecars stay on disk.
async fn raw_wal_pool(path: &Path) -> sqlx::SqlitePool {
    use sqlx::Executor;
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                conn.execute("PRAGMA journal_mode = WAL").await?;
                Ok(())
            })
        })
        .connect(&crate::sqlite_util::sqlite_url(&path.to_string_lossy()))
        .await
        .expect("connect");
    sqlx::query("CREATE TABLE IF NOT EXISTS t (k INTEGER PRIMARY KEY)")
        .execute(&pool)
        .await
        .expect("write");
    pool
}

#[test]
fn prepare_creates_a_missing_database_with_mode_0600() {
    let tmp = temp_dir();
    let dir = tmp.path();
    let db = dir.join("db.sqlite");
    prepare(&db.to_string_lossy()).expect("prepare");
    assert_eq!(mode(&db), 0o600);
    assert_eq!(std::fs::metadata(&db).expect("metadata").len(), 0);
}

/// A configured `sqlite:` URL names the same files as the path in it.
#[test]
fn prepare_accepts_a_sqlite_url() {
    let tmp = temp_dir();
    let dir = tmp.path();
    let db = dir.join("db.sqlite");
    let location = format!("sqlite://{}?mode=rwc", db.display());
    prepare(&location).expect("prepare");
    assert_eq!(mode(&db), 0o600);
    let wal = sidecar(&db, "-wal");
    std::fs::write(&wal, b"").expect("create");
    set_mode(&db, 0o644);
    set_mode(&wal, 0o644);
    prepare(&location).expect("prepare over 0644 files");
    assert_eq!(mode(&db), 0o600);
    assert_eq!(mode(&wal), 0o600);
}

/// Files at 0644, and on Linux files whose only bits outside 0600 are the
/// setuid, setgid and sticky bits, are set to 0600. macOS refuses the sticky
/// bit on a regular file to a user other than root.
#[test]
fn prepare_sets_an_existing_database_and_its_sidecars_to_0600() {
    let start_modes: &[u32] = if cfg!(target_os = "linux") {
        &[0o644, 0o7600]
    } else {
        &[0o644]
    };
    for &start in start_modes {
        let tmp = temp_dir();
        let dir = tmp.path();
        let db = dir.join("db.sqlite");
        let files: Vec<PathBuf> = ["", "-wal", "-shm", "-journal"]
            .iter()
            .map(|suffix| sidecar(&db, suffix))
            .collect();
        for file in &files {
            std::fs::write(file, b"").expect("create");
            set_mode(file, start);
            assert_eq!(mode(file), start, "{} not set", file.display());
        }
        prepare(&db.to_string_lossy()).expect("prepare");
        for file in &files {
            assert_eq!(mode(file), 0o600, "{} from {start:o}", file.display());
        }
    }
}

#[test]
fn prepare_creates_nothing_when_the_connection_would_not() {
    let tmp = temp_dir();
    let dir = tmp.path();
    let plain = dir.join("plain.sqlite");
    let read_only = dir.join("ro.sqlite");
    // A sqlite: URL is passed to sqlx as given: without mode=rwc sqlx does
    // not pass SQLITE_OPEN_CREATE, and mode=ro wins over mode=rwc.
    prepare(&format!("sqlite://{}", plain.display())).expect("prepare");
    prepare(&format!("sqlite://{}?mode=ro", read_only.display())).expect("prepare");
    prepare(&format!(
        "sqlite://{}?mode=rwc&mode=ro",
        read_only.display()
    ))
    .expect("prepare");
    // A `file:` URI with its own query (here `?mode=ro`, percent-encoded
    // for sqlx), a VFS outside the unix family, and a VFS name SQLite does
    // not have, are left to SQLite.
    prepare(&format!(
        "sqlite:file:{}%3Fmode=ro?mode=rwc",
        dir.join("uri.sqlite").display()
    ))
    .expect("prepare");
    for (name, vfs) in [("vfs.sqlite", "memdb"), ("unixfoo.sqlite", "unixfoo")] {
        prepare(&format!(
            "sqlite://{}?mode=rwc&vfs={vfs}",
            dir.join(name).display()
        ))
        .expect("prepare");
    }
    prepare(":memory:").expect("prepare");
    prepare("sqlite::memory:").expect("prepare");
    // A `file:` URI whose own query SQLite reads as no creation: `mode=rw`,
    // `mode=memory`, a VFS outside the unix family, a VFS name SQLite does
    // not have, and `mode=ro` followed by `mode=rwc`, which asks for more
    // access than `ro` allows and fails.
    for (name, query) in [
        ("rw.sqlite", "mode=rw"),
        ("memory.sqlite", "mode=memory"),
        ("memdb.sqlite", "vfs=memdb"),
        ("unixfoo-uri.sqlite", "vfs=unixfoo"),
        ("escalate.sqlite", "mode=ro%26mode=rwc"),
    ] {
        let uri = format!(
            "sqlite:file:{}%3F{query}?mode=rwc",
            dir.join(name).display()
        );
        prepare(&uri).expect("prepare");
    }
    assert_eq!(std::fs::read_dir(dir).expect("read_dir").count(), 0);
}

/// Open a pool through `connect` that switches to WAL and writes in its
/// connection setup, and return it with the modes of the database file
/// and its `-wal` and `-shm` files as that setup saw them, once SQLite has
/// created the sidecars.
async fn connect_and_record(db: &Path) -> (sqlx::SqlitePool, Vec<(&'static str, u32)>) {
    connect_and_record_at(&db.to_string_lossy(), db).await
}

/// As `connect_and_record`, connecting to `location`, which opens `db`.
async fn connect_and_record_at(
    location: &str,
    db: &Path,
) -> (sqlx::SqlitePool, Vec<(&'static str, u32)>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let options = {
        let (seen, db) = (Arc::clone(&seen), db.to_path_buf());
        sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .after_connect(move |conn, _| {
                let (seen, db) = (Arc::clone(&seen), db.clone());
                Box::pin(async move {
                    use sqlx::Executor;
                    conn.execute("PRAGMA journal_mode = WAL").await?;
                    conn.execute("CREATE TABLE IF NOT EXISTS t (k INTEGER PRIMARY KEY)")
                        .await?;
                    let modes =
                        ["", "-wal", "-shm"].map(|suffix| (suffix, mode(&sidecar(&db, suffix))));
                    seen.lock().expect("lock").extend(modes);
                    Ok(())
                })
            })
    };
    let pool = connect(location, options, false).await.expect("connect");
    let seen = seen.lock().expect("lock").clone();
    (pool, seen)
}

/// The database file `connect` creates, and the sidecars its connection
/// creates, are 0600 from the moment they exist.
#[tokio::test]
async fn connect_creates_a_missing_database_and_its_sidecars_at_0600() {
    let tmp = temp_dir();
    let dir = tmp.path();
    let db = dir.join("db.sqlite");
    let (pool, seen) = connect_and_record(&db).await;
    assert_eq!(seen, [("", 0o600), ("-wal", 0o600), ("-shm", 0o600)]);
    pool.close().await;
}

/// The rule the fix relies on, whatever the umask: SQLite gives a new
/// `-wal` or `-shm` file the mode of the database file. A database left
/// at 0644 with no sidecars is set to 0600 by `connect` before the
/// connection opens it, so the sidecars the connection creates are 0600.
#[tokio::test]
async fn connect_restricts_an_existing_database_before_sqlite_creates_its_sidecars() {
    let tmp = temp_dir();
    let dir = tmp.path();
    let db = dir.join("db.sqlite");
    raw_wal_pool(&db).await.close().await;
    for suffix in ["-wal", "-shm"] {
        let _ = std::fs::remove_file(sidecar(&db, suffix));
    }
    set_mode(&db, 0o644);
    let (pool, seen) = connect_and_record(&db).await;
    assert_eq!(seen, [("", 0o600), ("-wal", 0o600), ("-shm", 0o600)]);
    pool.close().await;
}

#[tokio::test]
async fn prepare_creates_the_target_of_a_dangling_symlink() {
    let tmp = temp_dir();
    let dir = tmp.path();
    let target = dir.join("real.sqlite");
    let link = dir.join("link.sqlite");
    std::os::unix::fs::symlink(&target, &link).expect("symlink");
    let location = link.to_string_lossy().into_owned();
    prepare(&location).expect("prepare");
    assert!(target.exists(), "target not created");
    assert_eq!(mode(&target), 0o600);
    // SQLite names the sidecars after the target, and they take its mode.
    let pool = raw_wal_pool(&link).await;
    for suffix in ["-wal", "-shm"] {
        let file = sidecar(&target, suffix);
        assert!(file.exists(), "{} missing", file.display());
        assert_eq!(mode(&file), 0o600, "{}", file.display());
    }
    set_mode(&sidecar(&target, "-wal"), 0o644);
    prepare(&location).expect("prepare over a 0644 sidecar");
    assert_eq!(mode(&sidecar(&target, "-wal")), 0o600);
    pool.close().await;
}

/// An existing database at 0644 reached through a symlink at the database
/// name: `prepare` sets the link's target, and the sidecar named after the
/// target, to 0600, and the name stays a symlink.
#[test]
fn prepare_sets_an_existing_database_behind_a_symlink_to_0600() {
    let tmp = temp_dir();
    let dir = tmp.path();
    let target = dir.join("real.sqlite");
    let link = dir.join("link.sqlite");
    let wal = sidecar(&target, "-wal");
    for file in [&target, &wal] {
        std::fs::write(file, b"").expect("create");
        set_mode(file, 0o644);
    }
    std::os::unix::fs::symlink(&target, &link).expect("symlink");
    prepare(&link.to_string_lossy()).expect("prepare");
    assert_eq!(mode(&target), 0o600);
    assert_eq!(mode(&wal), 0o600);
    let at_name = std::fs::symlink_metadata(&link).expect("lstat link.sqlite");
    assert!(at_name.file_type().is_symlink(), "link.sqlite replaced");
}

/// The `fchmod` of a file `create_owner_only` has just created, failing with
/// `EROFS`.
fn read_only_created(_: &std::fs::File) -> std::io::Result<()> {
    Err(std::io::Error::from_raw_os_error(libc::EROFS))
}

/// Mode calls whose changes fail: `existing` is the caller's, and the
/// `fchmod` of a file just created fails with `EROFS`. Nothing outside the
/// test's directory is touched, whoever runs the test.
fn read_only_calls<'a>(existing: &'a dyn Fn(&Path) -> std::io::Result<()>) -> super::ModeCalls<'a> {
    super::ModeCalls {
        created: &read_only_created,
        existing,
    }
}

/// Run `f` on another thread and fail the test if it does not return within
/// ten seconds, so a call that blocks shows up as a failure, not a hang.
fn within_ten_seconds(
    f: impl FnOnce() -> Result<(), String> + Send + 'static,
) -> Result<(), String> {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(std::time::Duration::from_secs(10))
        .expect("blocked for ten seconds")
}

/// A database path that names a directory (a config with the file name left
/// off) is left to SQLite, which refuses it; the directory keeps its mode.
#[test]
fn a_directory_at_the_database_name_keeps_its_mode() {
    let tmp = temp_dir();
    let dir = tmp.path();
    let db_dir = dir.join("dbdir");
    std::fs::create_dir(&db_dir).expect("dbdir");
    set_mode(&db_dir, 0o755);
    for location in [
        db_dir.to_string_lossy().into_owned(),
        format!("{}/", db_dir.display()),
    ] {
        prepare(&location).expect("prepare");
        assert_eq!(mode(&db_dir), 0o755, "{location}");
    }
}

/// Only a regular file is changed. A symlink at a sidecar name is not
/// followed (its target keeps its mode), and a FIFO or a socket there keeps
/// its mode; the FIFO, which no writer ever opens, does not make the call
/// wait. The database file itself is narrowed.
#[test]
fn only_regular_files_are_changed_and_nothing_waits() {
    use std::os::unix::ffi::OsStrExt;
    let tmp = temp_dir();
    let dir = tmp.path();
    let db = dir.join("db.sqlite");
    std::fs::write(&db, b"").expect("db");
    set_mode(&db, 0o644);
    let decoy = dir.join("decoy.txt");
    std::fs::write(&decoy, b"").expect("decoy");
    set_mode(&decoy, 0o644);
    let journal = sidecar(&db, "-journal");
    std::os::unix::fs::symlink(&decoy, &journal).expect("symlink");
    let fifo = sidecar(&db, "-wal");
    let name = std::ffi::CString::new(fifo.as_os_str().as_bytes()).expect("name");
    // SAFETY: `mkfifo` reads the NUL-terminated name, which `name` owns for
    // the duration of the call.
    assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o644) }, 0, "mkfifo");
    set_mode(&fifo, 0o644);
    // A socket node, made with mknod because the test directory's path can be
    // longer than a socket address allows; Linux lets any user make one.
    let socket = sidecar(&db, "-shm");
    #[cfg(target_os = "linux")]
    {
        let name = std::ffi::CString::new(socket.as_os_str().as_bytes()).expect("name");
        // SAFETY: `mknod` reads the NUL-terminated name, which `name` owns for
        // the duration of the call.
        let rc = unsafe { libc::mknod(name.as_ptr(), libc::S_IFSOCK | 0o644, 0) };
        assert_eq!(rc, 0, "mknod");
        set_mode(&socket, 0o644);
    }

    let location = db.to_string_lossy().into_owned();
    within_ten_seconds(move || prepare(&location)).expect("prepare");

    assert_eq!(mode(&db), 0o600);
    assert_eq!(mode(&decoy), 0o644, "the symlink at -journal was followed");
    let link = std::fs::symlink_metadata(&journal).expect("lstat -journal");
    assert!(link.file_type().is_symlink(), "-journal replaced");
    assert_eq!(mode(&fifo), 0o644, "the FIFO at -wal was changed");
    #[cfg(target_os = "linux")]
    assert_eq!(mode(&socket), 0o644, "the socket at -shm was changed");
}

/// A regular file wider than 0600 whose mode cannot be changed (here the
/// change fails with EROFS) is an error naming the file, and stays as it was.
/// A database file `prepare` creates whose mode cannot be set is an error
/// naming that file.
#[test]
fn a_file_that_cannot_be_narrowed_is_an_error() {
    let tmp = temp_dir();
    let dir = tmp.path();
    let db = dir.join("db.sqlite");
    std::fs::write(&db, b"").expect("db");
    set_mode(&db, 0o644);
    let fail = |_: &Path| Err(std::io::Error::from_raw_os_error(libc::EROFS));
    let calls = read_only_calls(&fail);
    let err = super::prepare_with(&db.to_string_lossy(), false, &calls)
        .expect_err("a mode that cannot be set is accepted");
    // The narrowing names the file by its resolved path, which differs from
    // `db` when the temporary directory is reached through a symlink.
    assert_eq!(
        err,
        format!(
            "cannot set the mode of SQLite file {}: Read-only file system (os error 30)",
            std::fs::canonicalize(&db).expect("canonicalize").display()
        )
    );
    assert_eq!(mode(&db), 0o644);
    let missing = dir.join("missing.sqlite");
    let err = super::prepare_with(&missing.to_string_lossy(), false, &calls)
        .expect_err("a created file whose mode cannot be set is accepted");
    assert_eq!(
        err,
        format!(
            "cannot set the mode of SQLite database {}: Read-only file system (os error 30)",
            missing.display()
        )
    );
}

/// Without `/proc` mounted, the handle's name under `/proc/self/fd` does not
/// exist, and the error names it as `docs/troubleshooting.md` quotes it. A
/// missing name in the test's directory takes the place of that name.
#[cfg(target_os = "linux")]
#[test]
fn a_handle_name_that_does_not_exist_is_not_available() {
    let tmp = temp_dir();
    let by_handle = tmp.path().join("7");
    let err = super::set_existing_owner_only(&by_handle).expect_err("a missing name is accepted");
    assert_eq!(
        err.to_string(),
        format!(
            "{} is not available (No such file or directory (os error 2))",
            by_handle.display()
        )
    );
}

/// Files already 0600, or narrower, are not changed at all, so a read-only
/// mount whose files are already owner-only still opens.
#[test]
fn owner_only_files_are_left_alone() {
    let tmp = temp_dir();
    let dir = tmp.path();
    let db = dir.join("db.sqlite");
    for (suffix, file_mode) in [("", 0o600), ("-wal", 0o600), ("-shm", 0o400)] {
        std::fs::write(sidecar(&db, suffix), b"").expect("create");
        set_mode(&sidecar(&db, suffix), file_mode);
    }
    let asked = Mutex::new(Vec::new());
    let fail = |file: &Path| {
        asked.lock().expect("lock").push(file.to_path_buf());
        Err(std::io::Error::from_raw_os_error(libc::EROFS))
    };
    let calls = read_only_calls(&fail);
    let location = db.to_string_lossy().into_owned();
    super::prepare_with(&location, false, &calls).expect("prepare");
    assert_eq!(*asked.lock().expect("lock"), Vec::<PathBuf>::new());
    assert_eq!(mode(&db), 0o600);
    assert_eq!(mode(&sidecar(&db, "-shm")), 0o400);
}

/// Whether a write lock on `len` bytes at `start` of `file` would conflict
/// with a lock already held there. The question is asked with an open file
/// description lock, which conflicts with this process's own POSIX locks as
/// well as other processes'. Closing the descriptor afterwards releases this
/// process's POSIX locks on the file, so ask once per file, last.
#[cfg(target_os = "linux")]
fn write_lock_conflicts(file: &Path, start: i64, len: i64) -> bool {
    use std::os::fd::AsRawFd;
    let probe = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(file)
        .expect("open");
    // SAFETY: `flock` is plain data, for which all zero bytes is a value.
    let mut lock: libc::flock = unsafe { std::mem::zeroed() };
    lock.l_type = libc::F_WRLCK as libc::c_short;
    lock.l_whence = libc::SEEK_SET as libc::c_short;
    lock.l_start = start;
    lock.l_len = len;
    // SAFETY: F_OFD_GETLK reads and writes the `flock` that `lock` owns; the
    // descriptor belongs to `probe`, which lives until the call returns.
    let rc = unsafe { libc::fcntl(probe.as_raw_fd(), libc::F_OFD_GETLK, &mut lock) };
    assert_eq!(rc, 0, "F_OFD_GETLK: {}", std::io::Error::last_os_error());
    lock.l_type != libc::F_UNLCK as libc::c_short
}

/// Narrowing the files of a database this process has open keeps the
/// connection's POSIX locks: the read lock a WAL connection holds on the
/// database file's shared range and the one on the `-shm` file's DMS byte.
/// A closed read descriptor on either file would release them, and another
/// process could then reset the `-shm` file or delete the WAL under the open
/// connection.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn narrowing_keeps_the_locks_of_an_open_connection() {
    let tmp = temp_dir();
    let dir = tmp.path();
    let db = dir.join("db.sqlite");
    let pool = raw_wal_pool(&db).await;
    for suffix in ["", "-wal", "-shm"] {
        set_mode(&sidecar(&db, suffix), 0o644);
    }
    prepare(&db.to_string_lossy()).expect("prepare");
    for suffix in ["", "-wal", "-shm"] {
        assert_eq!(mode(&sidecar(&db, suffix)), 0o600, "{suffix}");
    }
    assert!(
        write_lock_conflicts(&db, 0x4000_0002, 510),
        "the connection's lock on the database file was released"
    );
    assert!(
        write_lock_conflicts(&sidecar(&db, "-shm"), 128, 1),
        "the connection's lock on the -shm file was released"
    );
    pool.close().await;
}

/// `prepare` creates the database file with mode 0600, rather than a wider
/// mode it narrows afterwards: the mode is read as the file is created, before
/// `prepare` changes it, and compared with a file the test creates with mode
/// 0600 under the same umask. The test then sets the new file to 0400, the
/// mode a umask of 0o200 leaves, and the descriptor call must still leave it
/// at 0600.
#[test]
fn prepare_creates_the_database_file_with_mode_0600() {
    use std::os::unix::fs::OpenOptionsExt;
    let tmp = temp_dir();
    let dir = tmp.path();
    let reference = dir.join("reference");
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&reference)
        .expect("reference");
    let created_with = Mutex::new(None);
    let record = |file: &std::fs::File| {
        let created = file.metadata()?.permissions().mode() & 0o7777;
        *created_with.lock().expect("lock") = Some(created);
        file.set_permissions(std::fs::Permissions::from_mode(0o400))?;
        crate::serve_lock::set_owner_only(file)
    };
    let calls = super::ModeCalls {
        created: &record,
        existing: &super::set_existing_owner_only,
    };
    let db = dir.join("db.sqlite");
    super::prepare_with(&db.to_string_lossy(), false, &calls).expect("prepare");
    assert_eq!(*created_with.lock().expect("lock"), Some(mode(&reference)));
    assert_eq!(mode(&db), 0o600);
}

/// Location forms on which SQLite creates the database on disk: the last of
/// several `vfs` values is `unix`, a `vfs` value that SQLite reads up to the
/// NUL in it as `unix`, and a `file:` URI's own query does not narrow the
/// open. The database and its sidecars are 0600 from the moment they exist,
/// as the connection setup sees them.
#[tokio::test]
async fn forms_sqlite_creates_on_disk_start_at_0600() {
    for form in [
        "sqlite://{db}?mode=rwc&vfs=memdb&vfs=unix",
        "sqlite://{db}?mode=rwc&vfs=unix%00x",
        "sqlite:file:{db}%3Fcache=shared?mode=rwc",
        "sqlite:file:{db}%3Fmode=rwc?mode=rwc",
    ] {
        let tmp = temp_dir();
        let dir = tmp.path();
        let db = dir.join("db.sqlite");
        let location = form.replace("{db}", &db.to_string_lossy());
        let (pool, seen) = connect_and_record_at(&location, &db).await;
        assert_eq!(
            seen,
            [("", 0o600), ("-wal", 0o600), ("-shm", 0o600)],
            "{location}"
        );
        pool.close().await;
    }
}

/// A `file:` URI whose path SQLite decodes (`%2520` reaches SQLite as `%20`,
/// a space): `prepare` creates the file SQLite opens and no other, and
/// narrows it and its sidecars when they are wider.
#[tokio::test]
async fn a_decoded_file_uri_path_names_the_file_sqlite_opens() {
    let tmp = temp_dir();
    let dir = tmp.path();
    let db = dir.join("a b.sqlite");
    let location = format!("sqlite:file:{}/a%2520b.sqlite?mode=rwc", dir.display());
    let (pool, seen) = connect_and_record_at(&location, &db).await;
    assert_eq!(seen, [("", 0o600), ("-wal", 0o600), ("-shm", 0o600)]);
    for suffix in ["", "-wal", "-shm"] {
        set_mode(&sidecar(&db, suffix), 0o644);
    }
    prepare(&location).expect("prepare over 0644 files");
    for suffix in ["", "-wal", "-shm"] {
        assert_eq!(mode(&sidecar(&db, suffix)), 0o600, "{suffix}");
    }
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .expect("read_dir")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort();
    assert_eq!(names, ["a b.sqlite", "a b.sqlite-shm", "a b.sqlite-wal"]);
    pool.close().await;
}

/// Locations that name a path SQLite does not open: `mod%65=memory`, which
/// sqlx reads as `mode=memory`, and a `file:` URI with `vfs` or `immutable`
/// in the query, which sqlx wraps so that SQLite opens a relative path spelled
/// `file:...`. `prepare` creates nothing in the directory the path names, and
/// the in-memory connection leaves nothing there either.
#[tokio::test]
async fn locations_sqlite_does_not_open_as_named_are_left_alone() {
    let tmp = temp_dir();
    let dir = tmp.path();
    let db = dir.join("db.sqlite");
    let in_memory = format!("sqlite://{}?mode=rwc&mod%65=memory", db.display());
    for location in [
        in_memory.clone(),
        format!("sqlite:file:{}?mode=rwc&vfs=unix", db.display()),
        format!("sqlite:file:{}?mode=rwc&immutable=1", db.display()),
    ] {
        prepare(&location).expect("prepare");
    }
    let pool = connect(&in_memory, sqlx::sqlite::SqlitePoolOptions::new(), false)
        .await
        .expect("connect");
    sqlx::query("CREATE TABLE t (k INTEGER PRIMARY KEY)")
        .execute(&pool)
        .await
        .expect("write");
    pool.close().await;
    assert_eq!(std::fs::read_dir(dir).expect("read_dir").count(), 0);
}

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Owner-only modes for a SQLite database file and the files SQLite keeps
//! beside it.
//!
//! The database stores the AES key next to the secrets it encrypts
//! (access-key secrets, password hashes), so neither the file nor its `-wal`,
//! `-shm` and `-journal` files may be readable by other local users. SQLite's
//! unix VFS creates a database file with mode 0644 less the umask, and creates
//! each sidecar with the mode of the database file. [`prepare`] creates the
//! database file with mode 0600 when the connection would create it (or
//! narrows an existing one, and any sidecar left beside it, to 0600) before
//! the connection can create a sidecar from it. The bootstrapper pool and the
//! catalog pool opened for writing, on a file database, are opened through
//! [`connect`], which calls `prepare` before the pool's first connection. The
//! read-only catalog pool of the diagnostics store changes no mode. The
//! engine pool (`store.rs`) connects with its own connection options and
//! calls `prepare` before that connect; its connect creates a missing file
//! only when `prepare` creates it. The migration runner opens its own
//! connection, which creates a missing database whatever the location asks.
//! When it opens the database for writing, it first creates the file with
//! [`create_owner_only`], through a dangling symlink too, and calls
//! `prepare`, so that connection never creates the database. Its read-only
//! connection for the catalog status changes no mode. `init` creates the
//! database file with `create_owner_only` as well.
//!
//! Only a regular file with a permission bit outside 0600 is changed, and it is
//! set to 0600. Anything else at one of those names is left alone: a symlink at
//! a sidecar name (never followed; a symlink at the database name is followed
//! to the file SQLite opens), a directory, a FIFO, a socket, a device, or a
//! regular file already 0600 or narrower. As with the lock file in
//! `serve_lock`, a regular file that cannot be narrowed is an error. The
//! directory's mode is left alone. On platforms other than Unix `prepare` does
//! nothing.

#[cfg(unix)]
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::str::FromStr;

#[cfg(unix)]
use crate::serve_lock::{database_file, resolve_dangling_symlinks, set_owner_only};

/// Open a pool on `location` (a path, `:memory:` or a `sqlite:` URL) with
/// `options`, keeping the database file and its sidecars owner read/write
/// only: [`prepare`] runs before the pool's first connection. With
/// `read_write`, the pool opens the file for writing whatever `mode` the
/// location gives (`read_only(false)`), as the catalog pool opened for
/// writing does, and `prepare` reads the location with that access.
///
/// # Errors
///
/// A file's mode cannot be set, or the pool cannot connect.
// Off wasm32 with its callers, the bootstrapper and the catalog pool.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) async fn connect(
    location: &str,
    options: sqlx::sqlite::SqlitePoolOptions,
    read_write: bool,
) -> Result<sqlx::SqlitePool, String> {
    #[cfg(unix)]
    prepare_with(location, read_write, &SYSTEM)?;
    let connect: sqlx::sqlite::SqliteConnectOptions = crate::sqlite_util::sqlite_url(location)
        .parse()
        .map_err(|e: sqlx::Error| e.to_string())?;
    options
        .connect_with(if read_write {
            connect.read_only(false)
        } else {
            connect
        })
        .await
        .map_err(|e| e.to_string())
}

/// The calls that change a mode. [`SYSTEM`] makes them; tests substitute them
/// to read a file's mode before it changes, or to make the change fail.
#[cfg(unix)]
struct ModeCalls<'a> {
    /// Sets a file [`create_owner_only`] has just created to 0600, through its
    /// descriptor.
    created: &'a dyn Fn(&std::fs::File) -> std::io::Result<()>,
    /// Sets an existing regular file to 0600, given the path to change (on
    /// Linux, the file's handle under `/proc/self/fd`).
    existing: &'a dyn Fn(&Path) -> std::io::Result<()>,
}

#[cfg(unix)]
const SYSTEM: ModeCalls<'static> = ModeCalls {
    created: &set_owner_only,
    existing: &set_existing_owner_only,
};

/// Before the pool connects to `location`: create the database file with
/// mode 0600 if the connection would create it, then narrow the file and any
/// sidecar left by an earlier run to 0600, so the sidecars this connection
/// creates take mode 0600 from the database file.
///
/// A location that names no file on this machine (in-memory, unparseable, a
/// remote `file:` authority) is left to the connection, which reports it in
/// its own terms.
///
/// # Errors
///
/// A file's mode cannot be set.
#[cfg(unix)]
pub(crate) fn prepare(location: &str) -> Result<(), String> {
    prepare_with(location, false, &SYSTEM)
}

/// [`prepare`] for a connection that opens `location` with the access its
/// URL gives, or, with `read_write`, for writing whatever its `mode` is.
#[cfg(unix)]
fn prepare_with(location: &str, read_write: bool, calls: &ModeCalls<'_>) -> Result<(), String> {
    let Some(opened) = opened_file(location, read_write) else {
        return Ok(());
    };
    if opened.created {
        // A file that cannot be created here, or an entry already at the name,
        // is left to SQLite's own open, which reports it in its usual terms.
        let _ = create_owner_only_with(&resolve_dangling_symlinks(&opened.path), calls)?;
    }
    restrict_files(&opened.path, calls)
}

#[cfg(not(unix))]
pub(crate) fn prepare(_location: &str) -> Result<(), String> {
    Ok(())
}

/// The file a connection to a location opens on disk.
#[cfg(unix)]
struct OpenedFile {
    path: PathBuf,
    /// Whether the connection creates the file when it is missing.
    created: bool,
}

/// The file a connection to `location` opens on disk, or `None` for a
/// location left to the connection: in memory, unparseable, a remote `file:`
/// authority, or a `file:` name with `vfs` or `immutable` in the query. sqlx
/// wraps such a name in a second `file:` URI, so SQLite opens a relative path
/// spelled `file:...`, not the file the URI names.
///
/// sqlx reads the pairs after the first `?` as form-urlencoded: any
/// `mode=rwc` passes `SQLITE_OPEN_CREATE` unless a `mode=ro` is also given
/// and the connection keeps it (`read_write` false), and the last `vfs` and
/// the last `immutable` win. A plain path always gets `mode=rwc` from
/// `sqlite_url`. A `file:` URI's own query is then read as SQLite reads it
/// (`sqlite_uri`), and the file is created only if SQLite would create it on
/// disk, with a unix VFS the linked SQLite has (`sqlite_uri::is_unix_vfs`).
#[cfg(unix)]
fn opened_file(location: &str, read_write: bool) -> Option<OpenedFile> {
    let path = database_file(location).ok()??;
    let url = crate::sqlite_util::sqlite_url(location);
    let (mut rwc, mut ro, mut vfs, mut immutable) = (false, false, None, false);
    if let Some((_, query)) = url.split_once('?') {
        for (key, value) in form_urlencoded::parse(query.as_bytes()) {
            match &*key {
                "mode" => {
                    rwc |= value == "rwc";
                    ro |= value == "ro";
                }
                "vfs" => vfs = Some(value),
                "immutable" => immutable = matches!(&*value, "true" | "1"),
                _ => {}
            }
        }
    }
    let options = sqlx::sqlite::SqliteConnectOptions::from_str(&url).ok()?;
    let name = options.get_filename().to_string_lossy();
    let uri = name.strip_prefix("file:");
    if uri.is_some() && (vfs.is_some() || immutable) {
        return None;
    }
    let created = rwc
        && (read_write || !ro)
        && vfs.is_none_or(|vfs| crate::sqlite_uri::is_unix_vfs(vfs.as_bytes()))
        && uri.is_none_or(|rest| {
            crate::sqlite_uri::FileUri::parse(rest).is_ok_and(|uri| uri.creates_file())
        });
    Some(OpenedFile { path, created })
}

/// Create the database file `path` with mode 0600 if nothing is there yet.
/// `prepare`, the migration runner and `init` create a missing database here.
/// `create_new` refuses any existing entry, a symlink included, so nothing is
/// followed or replaced. The umask applies to the mode the file is created
/// with and can remove owner bits as well, so the new file is then set to
/// 0600 through its descriptor. Closing the descriptor afterwards releases no
/// lock: the file is new, so no SQLite connection of this process has it open.
///
/// # Errors
///
/// The outer error is a new file whose mode cannot be set. The inner result
/// is the create's, which each caller judges: `AlreadyExists` when an entry is
/// at `path`.
#[cfg(unix)]
pub(crate) fn create_owner_only(path: &Path) -> Result<std::io::Result<()>, String> {
    create_owner_only_with(path, &SYSTEM)
}

#[cfg(unix)]
fn create_owner_only_with(
    path: &Path,
    calls: &ModeCalls<'_>,
) -> Result<std::io::Result<()>, String> {
    use std::os::unix::fs::OpenOptionsExt;
    let file = match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
    {
        Ok(file) => file,
        Err(e) => return Ok(Err(e)),
    };
    (calls.created)(&file).map_err(|e| {
        format!(
            "cannot set the mode of SQLite database {}: {e}",
            path.display()
        )
    })?;
    Ok(Ok(()))
}

/// As the Unix version, on a platform without Unix modes: the file is
/// created with the platform's default permissions.
// Off wasm32 with its callers, `create_catalog_db` and the migration runner's
// write open.
#[cfg(not(any(unix, target_arch = "wasm32")))]
pub(crate) fn create_owner_only(path: &std::path::Path) -> Result<std::io::Result<()>, String> {
    Ok(std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map(drop))
}

/// Narrow the database file and each sidecar of it to mode 0600 where needed.
/// The sidecars are named after the database file's resolved path, because
/// SQLite resolves symlinks before it names them.
#[cfg(unix)]
fn restrict_files(path: &Path, calls: &ModeCalls<'_>) -> Result<(), String> {
    let base = std::fs::canonicalize(path).unwrap_or_else(|_| resolve_dangling_symlinks(path));
    for suffix in ["", "-wal", "-shm", "-journal"] {
        let mut name = base.clone().into_os_string();
        name.push(suffix);
        restrict_file(&PathBuf::from(name), calls)?;
    }
    Ok(())
}

/// Whether `metadata` is a regular file with a permission bit outside 0600.
#[cfg(unix)]
fn wider_than_owner_only(metadata: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::PermissionsExt;
    metadata.file_type().is_file() && metadata.permissions().mode() & 0o7777 & !0o600 != 0
}

#[cfg(unix)]
fn mode_error(file: &Path, e: &std::io::Error) -> String {
    format!("cannot set the mode of SQLite file {}: {e}", file.display())
}

/// Set `file` to 0600 if it is a regular file with a permission bit outside
/// 0600, and leave anything else at the name alone (see the module docs).
///
/// The name is opened with `O_PATH | O_NOFOLLOW`, which opens no file for
/// reading or writing: a symlink yields a handle on the link itself, a FIFO
/// or a device is not opened, so nothing waits, and closing the handle keeps
/// the POSIX locks this process's SQLite connections hold on the file, which
/// closing a descriptor opened for reading would release. The type and mode
/// are read from the handle and the mode is changed through
/// `/proc/self/fd/<n>`, so the check and the change act on the same file.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn restrict_file(file: &Path, calls: &ModeCalls<'_>) -> Result<(), String> {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::OpenOptionsExt;
    let handle = match std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_PATH | libc::O_NOFOLLOW)
        .open(file)
    {
        Ok(handle) => handle,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(mode_error(file, &e)),
    };
    let metadata = handle.metadata().map_err(|e| mode_error(file, &e))?;
    if !wider_than_owner_only(&metadata) {
        return Ok(());
    }
    let by_handle = Path::new("/proc/self/fd").join(handle.as_raw_fd().to_string());
    (calls.existing)(&by_handle).map_err(|e| mode_error(file, &e))
}

/// `chmod` of a `/proc/self/fd/<n>` name changes the file the handle refers
/// to, whatever is at the original name by then.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn set_existing_owner_only(by_handle: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(by_handle, std::fs::Permissions::from_mode(0o600)).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            std::io::Error::new(
                e.kind(),
                format!("{} is not available ({e})", by_handle.display()),
            )
        } else {
            e
        }
    })
}

/// As the Linux version, on a Unix without `O_PATH` (macOS, the BSDs): the
/// type and mode are read with `lstat` and the mode is changed with
/// `fchmodat(AT_SYMLINK_NOFOLLOW)`, which follows no link and opens nothing,
/// so no descriptor is closed on a file SQLite holds locks on. The two calls
/// name the same directory entry; replacing that entry between them takes
/// write access to the database's directory.
#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
fn restrict_file(file: &Path, calls: &ModeCalls<'_>) -> Result<(), String> {
    let metadata = match std::fs::symlink_metadata(file) {
        Ok(metadata) => metadata,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(mode_error(file, &e)),
    };
    if !wider_than_owner_only(&metadata) {
        return Ok(());
    }
    (calls.existing)(file).map_err(|e| mode_error(file, &e))
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
fn set_existing_owner_only(file: &Path) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let name = std::ffi::CString::new(file.as_os_str().as_bytes())
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    // SAFETY: `fchmodat` reads the NUL-terminated name, which `name` owns for
    // the duration of the call, and touches no other memory.
    let rc = unsafe {
        libc::fchmodat(
            libc::AT_FDCWD,
            name.as_ptr(),
            0o600,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(all(test, unix))]
mod tests;

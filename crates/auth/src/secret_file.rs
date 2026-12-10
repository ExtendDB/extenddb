// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The rule for a file that holds a secret, judged on what its descriptor
//! gives: checks 3 and 4 of the KEK file rule (`extenddb-server`'s
//! `key_file`).
//!
//! - It is a regular file that root or the effective user owns, and others
//!   have no permission bits.
//! - On Linux the POSIX ACL of the descriptor is read before the group bits
//!   are judged, because with a mask entry the group bits of `st_mode` are
//!   the mask (acl(5)). Each named user entry names the effective user, each
//!   named group entry names the effective group, and the entry for others
//!   grants nothing. Group access (the mode's group bits without a mask, the
//!   owning group's entry under one, a named group entry) is accepted only
//!   on a file that root owns, and only for the effective group: the rule
//!   cannot see the group's other members. Other platforms check the owner
//!   and the mode only.
//!
//! [`open_checked`] opens the file and judges it on the descriptor it reads
//! from, so the file cannot be swapped between the check and the read. The
//! KEK file and the Cassandra client key
//! (`[storage.cassandra.tls] client_key_path`) are read through it.

use std::path::Path;

/// The log line about the file that `what` names, for a platform where the
/// rule reads no ACL; `None` on Linux, where it reads one.
#[must_use]
pub fn acl_not_read(what: &str) -> Option<String> {
    (!cfg!(target_os = "linux")).then(|| {
        format!(
            "The {what} check reads the file's owner and mode only on this platform; an \
             access control list on the file is not checked."
        )
    })
}

/// Open the file at `canonical`, a path with no symlink in it, and judge it
/// by the rule on the descriptor. The reason starts with a verb, after the
/// file's name.
///
/// # Errors
///
/// The file cannot be opened or read, or the rule refuses it.
#[cfg(unix)]
pub fn open_checked(canonical: &Path) -> Result<std::fs::File, String> {
    use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};

    // `O_NONBLOCK` keeps the open of a FIFO from waiting for a writer and
    // `O_NOCTTY` keeps a terminal from becoming the daemon's; check 3 then
    // refuses both as not a regular file.
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_NOCTTY)
        .open(canonical)
        .map_err(|e| {
            if e.raw_os_error() == Some(libc::ELOOP) {
                "was replaced by a symlink after its path was resolved".to_owned()
            } else {
                format!("cannot be opened: {e}")
            }
        })?;
    let meta = file
        .metadata()
        .map_err(|e| format!("cannot be read: {e}"))?;
    let facts = FileFacts {
        regular: meta.file_type().is_file(),
        uid: meta.uid(),
        gid: meta.gid(),
        mode: meta.mode() & 0o7777,
    };
    let acl = read_acl(&file)?;
    judge(&facts, acl.as_deref(), effective_ids())?;
    Ok(file)
}

/// On a platform without POSIX file ownership and modes the rule cannot
/// judge a file, so it refuses every one.
///
/// # Errors
///
/// Always.
#[cfg(not(unix))]
pub fn open_checked(_canonical: &Path) -> Result<std::fs::File, String> {
    Err(
        "cannot be checked on this platform: the file rule needs POSIX file ownership and modes"
            .to_owned(),
    )
}

/// What checks 3 and 4 read of the descriptor's `fstat`.
#[derive(Debug, Clone, Copy)]
#[cfg_attr(not(unix), allow(dead_code))]
struct FileFacts {
    regular: bool,
    uid: u32,
    gid: u32,
    /// The permission bits, with setuid, setgid and sticky.
    mode: u32,
}

/// The effective user and group of this process.
#[derive(Debug, Clone, Copy)]
pub struct Ids {
    pub uid: u32,
    pub gid: u32,
}

#[cfg(unix)]
pub fn effective_ids() -> Ids {
    Ids {
        // SAFETY: geteuid has no preconditions and cannot fail.
        uid: unsafe { libc::geteuid() },
        // SAFETY: getegid has no preconditions and cannot fail.
        gid: unsafe { libc::getegid() },
    }
}

/// One entry of a POSIX ACL, as the kernel stores it in the
/// `system.posix_acl_access` extended attribute.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AclEntry {
    pub tag: u16,
    pub perm: u16,
    pub id: u32,
}

/// The ACL entry tags (`linux/posix_acl.h`).
pub const ACL_USER_OBJ: u16 = 0x01;
pub const ACL_USER: u16 = 0x02;
pub const ACL_GROUP_OBJ: u16 = 0x04;
pub const ACL_GROUP: u16 = 0x08;
pub const ACL_MASK: u16 = 0x10;
pub const ACL_OTHER: u16 = 0x20;

/// The version word of the attribute (`POSIX_ACL_XATTR_VERSION`).
pub const ACL_XATTR_VERSION: u32 = 2;

/// The entries of a `system.posix_acl_access` value: a 4-byte little-endian
/// version, then 8 bytes per entry (tag, permission, id). `None` for any
/// other layout or an unknown tag.
pub fn parse_acl(bytes: &[u8]) -> Option<Vec<AclEntry>> {
    let (version, entries) = bytes.split_first_chunk::<4>()?;
    if u32::from_le_bytes(*version) != ACL_XATTR_VERSION || entries.len() % 8 != 0 {
        return None;
    }
    entries
        .chunks_exact(8)
        .map(|e| {
            let entry = AclEntry {
                tag: u16::from_le_bytes([e[0], e[1]]),
                perm: u16::from_le_bytes([e[2], e[3]]),
                id: u32::from_le_bytes([e[4], e[5], e[6], e[7]]),
            };
            [
                ACL_USER_OBJ,
                ACL_USER,
                ACL_GROUP_OBJ,
                ACL_GROUP,
                ACL_MASK,
                ACL_OTHER,
            ]
            .contains(&entry.tag)
            .then_some(entry)
        })
        .collect()
}

/// The access ACL of `file`, or `None` when it has none (the file system
/// keeps no ACL, or the file's ACL is its mode).
#[cfg(target_os = "linux")]
pub fn read_acl(file: &std::fs::File) -> Result<Option<Vec<AclEntry>>, String> {
    use std::os::fd::AsRawFd as _;

    const NAME: &std::ffi::CStr = c"system.posix_acl_access";
    let fd = file.as_raw_fd();
    let failed = |e: std::io::Error| match e.raw_os_error() {
        Some(libc::ENODATA | libc::EOPNOTSUPP) => Ok(None),
        _ => Err(format!(
            "has an access control list that cannot be read: {e}"
        )),
    };
    // SAFETY: a zero size asks for the value's length and writes nothing.
    let len = unsafe { libc::fgetxattr(fd, NAME.as_ptr(), std::ptr::null_mut(), 0) };
    let Ok(len) = usize::try_from(len) else {
        return failed(std::io::Error::last_os_error());
    };
    let mut value = vec![0u8; len];
    // SAFETY: `value` has room for `len` bytes, and the call writes at most
    // that many.
    let read = unsafe { libc::fgetxattr(fd, NAME.as_ptr(), value.as_mut_ptr().cast(), len) };
    let Ok(read) = usize::try_from(read) else {
        return failed(std::io::Error::last_os_error());
    };
    value.truncate(read);
    parse_acl(&value).map(Some).ok_or_else(|| {
        "has an access control list in a format this server does not read".to_owned()
    })
}

#[cfg(all(unix, not(target_os = "linux")))]
pub fn read_acl(_file: &std::fs::File) -> Result<Option<Vec<AclEntry>>, String> {
    Ok(None)
}

/// Checks 3 and 4 on what the descriptor gave, with `acl` read before the
/// group bits are judged. The reason starts with a verb, after the file's
/// name.
#[cfg_attr(not(unix), allow(dead_code))]
fn judge(facts: &FileFacts, acl: Option<&[AclEntry]>, ids: Ids) -> Result<(), String> {
    let mode = facts.mode;
    if !facts.regular {
        return Err("is not a regular file".to_owned());
    }
    if facts.uid != 0 && facts.uid != ids.uid {
        return Err(format!(
            "is owned by uid {}; root or the server's user (uid {}) must own it",
            facts.uid, ids.uid
        ));
    }
    if mode & 0o007 != 0 {
        return Err(format!(
            "has mode {mode:04o}, which gives other users access; remove it with `chmod o-rwx`"
        ));
    }
    let entries = acl.unwrap_or_default();
    // Group access is accepted only on a file that root owns (the Kubernetes
    // `fsGroup` route), and then only for the server's group. The rule cannot
    // see who else is in that group.
    let root_owned = facts.uid == 0;
    for entry in entries {
        match entry.tag {
            ACL_USER if entry.id != ids.uid => {
                return Err(format!(
                    "has an access control list entry for uid {}, which is not the server's \
                     user (uid {}); remove it with `setfacl -x u:{}`",
                    entry.id, ids.uid, entry.id
                ));
            }
            ACL_GROUP if entry.id != ids.gid => {
                return Err(format!(
                    "has an access control list entry for gid {}, which is not the server's \
                     group (gid {}); remove it with `setfacl -x g:{}`",
                    entry.id, ids.gid, entry.id
                ));
            }
            ACL_GROUP if !root_owned && entry.perm != 0 => {
                return Err(format!(
                    "has an access control list entry for the server's group (gid {}), and \
                     group access is accepted only on a file that root owns; remove it with \
                     `setfacl -x g:{}`",
                    entry.id, entry.id
                ));
            }
            ACL_OTHER if entry.perm != 0 => {
                return Err(
                    "has an access control list entry that gives other users access; remove \
                     it with `setfacl -m o::---`"
                        .to_owned(),
                );
            }
            _ => {}
        }
    }
    if root_owned && facts.gid == ids.gid {
        return Ok(());
    }
    // Why the owning group may have no access, and the second fix.
    let (why, or_chgrp) = if root_owned {
        (
            format!("that group is not the server's group (gid {})", ids.gid),
            format!(
                ", or give the file to the server's group with `chgrp {}`",
                ids.gid
            ),
        )
    } else {
        (
            "group access is accepted only on a file that root owns".to_owned(),
            String::new(),
        )
    };
    // With a mask entry the mode's group bits are the mask, and the owning
    // group's own permission is its entry (acl(5)).
    if entries.iter().any(|e| e.tag == ACL_MASK) {
        if entries
            .iter()
            .any(|e| e.tag == ACL_GROUP_OBJ && e.perm != 0)
        {
            return Err(format!(
                "gives its group (gid {}) access through its access control list, and {why}; \
                 remove it with `setfacl -m g::---`{or_chgrp}",
                facts.gid
            ));
        }
    } else if mode & 0o070 != 0 {
        return Err(format!(
            "has mode {mode:04o}, which gives its group (gid {}) access, and {why}; remove it \
             with `chmod g-rwx`{or_chgrp}",
            facts.gid
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;

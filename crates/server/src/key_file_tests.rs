// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Tests of the KEK file rule and format. The rule's judgement table is in
//! `extenddb_auth::secret_file`; the file tests here run the descriptor path
//! on real files.

#[cfg(target_os = "linux")]
use extenddb_auth::secret_file::{
    ACL_GROUP, ACL_GROUP_OBJ, ACL_MASK, ACL_OTHER, ACL_USER, ACL_USER_OBJ, ACL_XATTR_VERSION,
    AclEntry, effective_ids, read_acl,
};

use super::*;

/// A store that could not lock refuses startup only while a KEK is in use
/// and locked memory is required; every other case warns. Both carry the
/// store's own error, which names the memory needed and the fixes.
#[test]
fn a_lock_failure_refuses_only_with_a_kek_and_the_requirement() {
    let error = "the locked key store needs 643072 bytes";
    for (kek_in_use, required, refuses) in [
        (true, true, true),
        (true, false, false),
        (false, true, false),
        (false, false, false),
    ] {
        let outcome = lock_failure(kek_in_use, required, &error);
        let text = match &outcome {
            Ok(warning) => warning,
            Err(refusal) => refusal,
        };
        assert_eq!(outcome.is_err(), refuses, "{kek_in_use} {required}: {text}");
        assert!(text.starts_with(error), "{text}");
        assert_eq!(
            text.contains("require_locked_memory = false"),
            refuses,
            "{text}"
        );
    }
    assert_eq!(serve_slots(10_000, 16), 20_019);
    assert_eq!(serve_slots(u64::MAX, 16), usize::MAX);
}

#[cfg(unix)]
mod files {
    use std::os::unix::fs::PermissionsExt as _;
    use std::path::{Path, PathBuf};

    use super::*;

    const KEY: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";

    /// A private directory for one test's files.
    fn private_dir() -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))
            .expect("chmod dir");
        dir
    }

    /// A KEK file holding `KEY` and a newline, at `mode`.
    fn key_file(dir: &Path, name: &str, mode: u32) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, format!("{KEY}\n")).expect("write");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).expect("chmod");
        path
    }

    fn key_bytes() -> Vec<u8> {
        (0u8..32).collect()
    }

    /// Checks 3 and 4 and the format, through the descriptor: each case is a
    /// file this user makes, and `None` for a file the rule reads or a part
    /// of the refusal.
    #[test]
    fn the_descriptor_checks_run_on_real_files() {
        let dir = private_dir();
        let fifo = dir.path().join("fifo");
        let fifo_c = std::ffi::CString::new(fifo.as_os_str().as_encoded_bytes()).expect("path");
        // SAFETY: `fifo_c` is a NUL-terminated path.
        assert_eq!(unsafe { libc::mkfifo(fifo_c.as_ptr(), 0o600) }, 0, "mkfifo");
        let target = key_file(dir.path(), "target", 0o600);
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&target, &link).expect("symlink");
        let subdir = dir.path().join("dir");
        std::fs::create_dir(&subdir).expect("mkdir");
        // The key with one character outside the base64 alphabet, which the
        // refusal must not repeat.
        let bad = dir.path().join("bad");
        std::fs::write(&bad, format!("{}*{}\n", &KEY[..5], &KEY[6..])).expect("write");
        std::fs::set_permissions(&bad, std::fs::Permissions::from_mode(0o600)).expect("chmod");
        let cases: Vec<(&str, PathBuf, Option<&str>)> = vec![
            ("0600", key_file(dir.path(), "a", 0o600), None),
            ("0400", key_file(dir.path(), "b", 0o400), None),
            (
                "0640, own group",
                key_file(dir.path(), "c", 0o640),
                Some("group access is accepted only on a file that root owns"),
            ),
            (
                "0604",
                key_file(dir.path(), "d", 0o604),
                Some("has mode 0604, which gives other users access"),
            ),
            (
                "a FIFO, which must not block the open",
                fifo,
                Some("is not a regular file"),
            ),
            ("a directory", subdir, Some("is not a regular file")),
            (
                "a symlink at the resolved path",
                link,
                Some("was replaced by a symlink after its path was resolved"),
            ),
            (
                "a character outside the alphabet",
                bad,
                Some("is not a KEK file: decode encryption key: invalid symbol at offset 5"),
            ),
        ];
        for (what, path, refusal) in cases {
            match (read_checked(&path), refusal) {
                (Ok(key), None) => assert_eq!(key.as_slice(), key_bytes(), "{what}"),
                (Err(reason), Some(part)) => {
                    assert!(reason.contains(part), "{what}: {reason}");
                    assert!(!reason.contains('*'), "{what}: {reason}");
                }
                (got, _) => panic!("{what}: {:?}", got.map(|_| "a key")),
            }
        }
    }

    /// An ACL the kernel stored reads back as its entries, and the rule
    /// accepts one whose named entries are the server's own ids and whose
    /// group entries grant nothing, on a file the server's user owns.
    #[cfg(target_os = "linux")]
    #[test]
    fn an_acl_the_kernel_stored_is_read_from_the_descriptor() {
        let dir = private_dir();
        let path = key_file(dir.path(), "kek", 0o600);
        let ids = effective_ids();
        let entries = [
            (ACL_USER_OBJ, 6, u32::MAX),
            (ACL_USER, 4, ids.uid),
            (ACL_GROUP_OBJ, 0, u32::MAX),
            (ACL_GROUP, 0, ids.gid),
            (ACL_MASK, 4, u32::MAX),
            (ACL_OTHER, 0, u32::MAX),
        ]
        .map(|(tag, perm, id)| AclEntry { tag, perm, id });
        let mut value = ACL_XATTR_VERSION.to_le_bytes().to_vec();
        for e in &entries {
            value.extend(e.tag.to_le_bytes());
            value.extend(e.perm.to_le_bytes());
            value.extend(e.id.to_le_bytes());
        }
        let file = std::fs::File::open(&path).expect("open");
        {
            use std::os::fd::AsRawFd as _;
            // SAFETY: `value` is valid for its length, and the name is
            // NUL-terminated.
            let set = unsafe {
                libc::fsetxattr(
                    file.as_raw_fd(),
                    c"system.posix_acl_access".as_ptr(),
                    value.as_ptr().cast(),
                    value.len(),
                    0,
                )
            };
            if set != 0 {
                let e = std::io::Error::last_os_error();
                eprintln!("skipped: this file system keeps no ACL here: {e}");
                return;
            }
        }
        assert_eq!(read_acl(&file).expect("read"), Some(entries.to_vec()));
        // The mask is now the mode's group bits.
        let mode = std::fs::metadata(&path).expect("stat").permissions().mode() & 0o777;
        assert_eq!(mode, 0o640);
        assert_eq!(read_checked(&path).expect("read").as_slice(), key_bytes());
    }

    /// The whole rule from the configured path: a missing file names the
    /// path, a parent writable by others is refused as an ancestor, and a
    /// symlink is judged by its target.
    #[test]
    fn the_rule_resolves_the_path_and_checks_its_ancestors() {
        let dir = private_dir();
        let missing = dir.path().join("missing");
        let missing = missing.to_str().expect("utf-8");
        let reason = read_key_file(missing).expect_err("missing");
        assert!(
            reason.starts_with(&format!("KEK file {missing} cannot be resolved: ")),
            "{reason}"
        );

        let open = dir.path().join("open");
        std::fs::create_dir(&open).expect("mkdir");
        let in_open = key_file(&open, "kek", 0o600);
        std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o777)).expect("chmod");
        let reason = read_key_file(in_open.to_str().expect("utf-8")).expect_err("open parent");
        assert!(reason.contains("an ancestor of the KEK file"), "{reason}");
        assert!(reason.contains("writable by group or others"), "{reason}");

        let target = key_file(dir.path(), "target", 0o600);
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&target, &link).expect("symlink");
        match read_key_file(link.to_str().expect("utf-8")) {
            Ok(key) => assert_eq!(key.as_slice(), key_bytes()),
            // A host whose directories above the temp directory belong to a
            // user outside this user namespace refuses every path there.
            Err(reason) if reason.contains("(an ancestor of the KEK file) is owned by uid") => {
                eprintln!("skipped the symlink case: {reason}");
            }
            Err(reason) => panic!("{reason}"),
        }
    }
}

/// A slot count whose bytes do not fit is refused whatever the settings say:
/// no `require_locked_memory` value lets such a store start, so the refusal
/// is the size text and not the advice to set `require_locked_memory` to
/// false. A refused `init` sets no process-wide store up, so the test may
/// call `init_key_store` in a process that shares its store.
#[test]
fn an_oversize_slot_count_is_refused_whatever_the_settings() {
    for slots in [usize::MAX, (usize::MAX >> 1) / 32 + 1, 1 << 59] {
        for kek_in_use in [true, false] {
            for require_locked_memory in [true, false] {
                let message = init_key_store(kek_in_use, require_locked_memory, slots)
                    .expect_err("an oversize store is refused");
                let case = format!("{slots} {kek_in_use} {require_locked_memory}: {message}");
                assert!(message.contains("[auth.cache] max_entries"), "{case}");
                assert!(!message.contains("require_locked_memory"), "{case}");
                assert!(!message.contains("memlock"), "{case}");
            }
        }
    }
}

const ADDRESS_SPACE_CHILD: &str = "EXTENDDB_TEST_ADDRESS_SPACE_CHILD";

/// A count under the size cap that the machine cannot map is refused with
/// the `alloc` text whatever the settings say, not with advice to raise the
/// memlock limit or to set `require_locked_memory = false`, which end in the
/// same failure. Runs in a child process, which owns its address-space limit
/// (`RLIMIT_AS`) and the process-wide store.
#[cfg(target_os = "linux")]
#[test]
fn a_store_the_machine_cannot_map_is_refused_whatever_the_settings() {
    let _children = crate::child_process_lock();
    let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([
            "--exact",
            "key_file::tests::address_space_child_process",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(ADDRESS_SPACE_CHILD, "1")
        .output()
        .expect("child");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "child {}\nstdout:\n{}\nstderr:\n{stderr}",
        output.status,
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("1 passed"),
        "the child test ran"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn address_space_child_process() {
    if std::env::var_os(ADDRESS_SPACE_CHILD).is_none() {
        return;
    }
    // 2 GiB of address space, and a store of 8 GiB: the lock's mapping
    // and the unlocked heap block both fail.
    let limit = libc::rlimit {
        rlim_cur: 2 << 30,
        rlim_max: 2 << 30,
    };
    // SAFETY: a valid `rlimit`; lowering a limit needs no privilege.
    assert_eq!(
        unsafe { libc::setrlimit(libc::RLIMIT_AS, &raw const limit) },
        0
    );
    let slots = (8usize << 30) / 32;
    for kek_in_use in [true, false] {
        for require_locked_memory in [true, false] {
            let message = init_key_store(kek_in_use, require_locked_memory, slots)
                .expect_err("a store the machine cannot map is refused");
            let case = format!("{kek_in_use} {require_locked_memory}: {message}");
            assert!(message.contains("cannot allocate memory"), "{case}");
            assert!(message.contains("[auth.cache] max_entries"), "{case}");
            assert!(!message.contains("require_locked_memory"), "{case}");
            assert!(!message.contains("memlock"), "{case}");
        }
    }
    assert_eq!(
        secmem::protection(),
        Protection::Unlocked,
        "no store was set up"
    );
}

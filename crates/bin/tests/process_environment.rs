// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `load_builtin_defaults` and `load` over the environment of this process.
//! The test sets variables of the process, which is `unsafe` while another
//! thread can read the environment, so it is the only test in this binary.

#![cfg(all(unix, any(feature = "postgres", feature = "sqlite")))]

use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

/// A variable without the `EXTENDDB__` prefix may hold bytes that are not
/// UTF-8, in its name or in its value: both loaders leave it out and apply
/// the `EXTENDDB__` variables. An `EXTENDDB__` variable that is not UTF-8 is
/// an error of both loaders.
#[test]
fn loaders_skip_other_variables_and_refuse_extenddb_variables_that_are_not_utf8() {
    #[cfg(all(feature = "postgres", not(feature = "sqlite")))]
    let backend = extenddb_storage_postgres::backend();
    #[cfg(feature = "sqlite")]
    let backend = extenddb_storage_sqlite::backend();
    let section = format!("[storage.{}]\n", backend.name);
    extenddb_storage::set_backend(backend).expect("the only backend this binary installs");
    // SAFETY: this is the only test in the binary, and no other thread of the
    // process reads or writes the environment while it runs.
    unsafe {
        std::env::set_var("OTHER_VALUE_NOT_UTF8", OsStr::from_bytes(b"\xff"));
        std::env::set_var(OsStr::from_bytes(b"OTHER_NAME_NOT_UTF8_\xff"), "1");
        std::env::set_var("EXTENDDB__SERVER__PORT", "18977");
    }

    let defaults = extenddb_config::load_builtin_defaults().expect("load_builtin_defaults");
    assert_eq!(defaults.server.port, 18977, "load_builtin_defaults");

    let file = Path::new(env!("CARGO_TARGET_TMPDIR")).join("process_environment.toml");
    std::fs::write(&file, &section).expect("write the config file");
    let path = file.to_str().expect("a UTF-8 path");
    let loaded = extenddb_config::load(path);
    assert_eq!(loaded.expect("load").server.port, 18977, "load");

    // `load` puts the environment over the file: `EXTENDDB__SERVER__FOREGROUND`
    // of `0` turns off the file's `server.foreground = true`.
    let foreground =
        Path::new(env!("CARGO_TARGET_TMPDIR")).join("process_environment_foreground.toml");
    std::fs::write(
        &foreground,
        format!("[server]\nforeground = true\n{section}"),
    )
    .expect("write the config file");
    let foreground_path = foreground.to_str().expect("a UTF-8 path");
    let from_file = extenddb_config::load(foreground_path).expect("load the file");
    assert!(from_file.server.foreground, "the file alone");
    // SAFETY: as above.
    unsafe {
        std::env::set_var("EXTENDDB__SERVER__FOREGROUND", "0");
    }
    let over_file = extenddb_config::load(foreground_path).expect("load the file");
    // SAFETY: as above.
    unsafe {
        std::env::remove_var("EXTENDDB__SERVER__FOREGROUND");
    }
    std::fs::remove_file(&foreground).expect("remove the config file");
    assert!(
        !over_file.server.foreground,
        "the environment over the file"
    );

    // An `EXTENDDB__` variable that is not UTF-8: both loaders refuse it, and
    // the error names it and leaves out its value.
    // SAFETY: as above.
    unsafe {
        std::env::set_var(
            "EXTENDDB__SERVER__REGION",
            OsStr::from_bytes(b"secret-\xff"),
        );
    }
    let refused = Err(
        "environment variable \"EXTENDDB__SERVER__REGION\" is not valid UTF-8; \
                       every EXTENDDB__ variable is a setting, and a setting must be UTF-8 text. \
                       Unset it, or give it a UTF-8 name and value."
            .to_owned(),
    );
    let defaults = extenddb_config::load_builtin_defaults().map(drop);
    assert_eq!(
        defaults.map_err(|e| e.to_string()),
        refused,
        "load_builtin_defaults"
    );
    let loaded = extenddb_config::load(path).map(drop);
    std::fs::remove_file(&file).expect("remove the config file");
    assert_eq!(loaded.map_err(|e| e.to_string()), refused, "load");
}

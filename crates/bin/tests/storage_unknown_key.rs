// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Issue #1638: a `[storage.tls]` table, the backend's TLS section written one
//! level too high, is refused by `extenddb_config::load`, by `extenddb stop`
//! and by `extenddb init --backend`, rather than dropped. The test removes variables of the process, so
//! it is the only test in this binary.

#![cfg(all(unix, feature = "postgres"))]

use std::path::Path;
use std::process::Command;

#[test]
fn a_storage_table_that_names_no_backend_is_refused_by_load_and_stop() {
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("EXTENDDB__") {
            // SAFETY: this is the only test in the binary, and no other thread
            // of the process reads or writes the environment while it runs.
            unsafe { std::env::remove_var(&name) };
        }
    }
    let tmp = Path::new(env!("CARGO_TARGET_TMPDIR")).join("storage_unknown_key");
    std::fs::create_dir_all(&tmp).expect("create the scratch directory");
    let file = tmp.join("extenddb.toml");
    std::fs::write(
        &file,
        format!(
            "[server]\nport = 19557\nrun_dir = \"{}\"\n\
             [storage]\nbackend = \"postgres\"\n\
             [storage.postgres]\nconnection_string = \"postgresql://localhost/c\"\n\
             [storage.tls]\nca_path = \"/etc/ca.pem\"\n",
            tmp.display()
        ),
    )
    .expect("write the config file");
    let path = file.to_str().expect("a UTF-8 path");

    extenddb_storage::set_backend(extenddb_storage_postgres::backend())
        .expect("the only backend this binary installs");
    let err = extenddb_config::load(path).expect_err("[storage.tls] is refused");
    let err = format!("{err:#}");
    assert!(
        err.contains("unknown key `tls` in [storage]") && !err.contains("did you mean"),
        "{err}"
    );

    // `stop` reports the load error and exits 1, rather than falling back to
    // port 18443 and the default PID file, where it could signal another
    // server.
    let out = Command::new(env!("CARGO_BIN_EXE_extenddb"))
        .args(["stop", "--config", path])
        .env("HOME", &tmp)
        .output()
        .expect("run extenddb stop");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("Failed to load config") && stderr.contains("unknown key `tls`"),
        "{stderr}"
    );
    assert!(!stderr.contains("18443"), "{stderr}");

    // `init --backend`, which does not load the whole file, refuses it too,
    // before any database or file work; so does `init` with no file and the
    // table set through the environment.
    let missing = tmp.join("absent.toml");
    let missing = missing.to_str().expect("a UTF-8 path");
    for (config, var) in [
        (path, None),
        (
            missing,
            Some(("EXTENDDB__STORAGE__TLS__CA_PATH", "/etc/ca.pem")),
        ),
    ] {
        let mut init = Command::new(env!("CARGO_BIN_EXE_extenddb"));
        init.args([
            "init",
            "--backend",
            "postgres",
            "--overwrite",
            "--config",
            config,
        ])
        .env("HOME", &tmp);
        if let Some((name, value)) = var {
            init.env(name, value);
        }
        let out = init.output().expect("run extenddb init");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{config}: {stderr}");
        assert!(
            stderr.contains("unknown key `tls` in [storage]"),
            "{config}: {stderr}"
        );
        assert!(
            !String::from_utf8_lossy(&out.stdout).contains("=== extenddb init"),
            "{config}: {stderr}"
        );
    }
}

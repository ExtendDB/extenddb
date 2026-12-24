// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `extenddb verify` run as the MongoDB binary on a connection string whose
//! password holds a raw `/`, `@` and `?`, which the guarded client refuses.
//! `verify` prints the catalog database it parses from the string before
//! anything connects; for such a string that text is part of the password,
//! so the parse refuses the string first. The string comes from the config
//! file and from `EXTENDDB__STORAGE__MONGODB__CONNECTION_STRING` over a
//! config that names none. No server
//! is needed: the refusal comes before any connection.

#![cfg(feature = "mongodb")]

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

/// The parts of the passwords below, none of which may be printed.
const PARTS: [&str; 4] = ["Zq7", "Wx9", "VbKp3", "Ab8"];

/// The strings, each with the refusal that names it.
const CASES: [(&str, &str); 2] = [
    (
        "mongodb://u:Zq7@Wx9/VbKp3?Ab8@127.0.0.1:27096/",
        "holds an `@` both before and after its first `?`",
    ),
    (
        "mongodb://u:Zq7/VbKp3?Ab8@127.0.0.1:27096/",
        "holds an `@` only after its first `?`",
    ),
];

/// A directory removed when the test ends, a failed test included.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("mongodb-refused-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).expect("a directory for the config");
        Self(dir)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn verify(dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_extenddb"));
    command
        .arg("verify")
        .current_dir(dir)
        .env("HOME", dir)
        .env_remove("EXTENDDB__STORAGE__MONGODB__CONNECTION_STRING")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

/// Runs `command` and checks that it fails with `refusal` and prints no
/// part of the password.
fn assert_refused(command: &mut Command, uri: &str, refusal: &str) {
    let output = command.output().expect("run extenddb verify");
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        !PARTS.iter().any(|part| all.contains(part)),
        "{uri}: a part of the password was printed:\n{all}"
    );
    assert!(all.contains(refusal), "{uri}: not refused:\n{all}");
    assert_eq!(output.status.code(), Some(1), "{uri}:\n{all}");
}

#[test]
fn verify_prints_no_part_of_a_refused_string_from_the_config() {
    for (uri, refusal) in CASES {
        let dir = Dir::new();
        let config = dir.0.join("extenddb.toml");
        std::fs::write(
            &config,
            format!("[storage]\nbackend = \"mongodb\"\n[storage.mongodb]\nconnection_string = \"{uri}\"\n"),
        )
        .expect("write the config");
        assert_refused(verify(&dir.0).arg("--config").arg(&config), uri, refusal);
    }
}

#[test]
fn verify_prints_no_part_of_a_refused_string_from_the_environment() {
    for (uri, refusal) in CASES {
        let dir = Dir::new();
        let config = dir.0.join("extenddb.toml");
        std::fs::write(&config, "[storage]\nbackend = \"mongodb\"\n").expect("write the config");
        assert_refused(
            verify(&dir.0)
                .arg("--config")
                .arg(&config)
                .env("EXTENDDB__STORAGE__MONGODB__CONNECTION_STRING", uri),
            uri,
            refusal,
        );
    }
}

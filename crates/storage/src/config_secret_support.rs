// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Helpers that each backend's `tests/config_secret_errors.rs` shares: sentinel
//! secrets, a config file removed when the test ends, and the check that an
//! error carries no sentinel (issue #1441). Compiled only with `test-util`.

/// A secret that sits in a quoted string.
pub const SECRET: &str = "sentinel-secret-1441";
/// A secret that TOML reads as a number.
pub const NUMBER: &str = "7771441";

/// A config file that is removed when the test ends.
pub struct ConfigFile(std::path::PathBuf);

impl ConfigFile {
    /// Write `content` to a temporary config file named after `name`.
    pub fn new(name: &str, content: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("extenddb-1441-{}-{name}.toml", std::process::id()));
        std::fs::write(&path, content).expect("write config");
        Self(path)
    }

    /// The file's path, as `init` and `serve` take it.
    pub fn path(&self) -> &str {
        self.0.to_str().expect("utf-8 path")
    }
}

impl Drop for ConfigFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Both forms of the error, as `init` prints (`Display`) and as a log line
/// with `{:?}` prints it.
pub fn both(error: &impl std::fmt::Display, debug: &impl std::fmt::Debug) -> String {
    format!("{error} / {debug:?}")
}

/// Fail when `message` carries [`SECRET`] or [`NUMBER`].
pub fn assert_clean(message: &str) {
    assert!(
        !message.contains(SECRET),
        "the error carries the secret: {message}"
    );
    assert!(
        !message.contains(NUMBER),
        "the error carries the number: {message}"
    );
}

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Log setup for the command-line subcommands of a Couchbase build.
//!
//! Upstream's `run_interactive` installs `tracing_subscriber::fmt()` with no
//! filter and its default writer, which is STANDARD OUTPUT, at INFO. The
//! Couchbase SDK logs about 36 INFO lines while it connects, so `extenddb
//! settings get` printed them ahead of the value on stdout, and neither
//! `RUST_LOG` nor `EXTENDDB__LOGGING__LEVEL` changed that (no filter reads
//! them). A command's result and a log line must not share a stream, so the
//! binary installs this subscriber first, writing to stderr, and upstream's
//! `try_init` then fails, stays quiet because a subscriber is set, and leaves ours.

/// The log filter of a command-line subcommand (everything but `serve`).
///
/// `RUST_LOG` wins when set; otherwise `EXTENDDB__LOGGING__LEVEL` is the level
/// of everything; otherwise INFO, with the SDK crates at WARN.
fn cli_log_filter(rust_log: Option<&str>, level: Option<&str>) -> String {
    fn non_empty(s: Option<&str>) -> Option<&str> {
        s.map(str::trim).filter(|s| !s.is_empty())
    }
    if let Some(f) = non_empty(rust_log) {
        return f.to_owned();
    }
    if let Some(l) = non_empty(level) {
        return l.to_owned();
    }
    "info,couchbase=warn,couchbase_core=warn,couchbase_connstr=warn".to_owned()
}

/// Whether the subcommand logs through upstream's server subscriber (`serve`
/// sets up its own, from the configuration) rather than `run_interactive`.
fn installs_cli_logging(args: &[String]) -> bool {
    args.iter()
        .skip(1)
        .find(|a| !a.starts_with('-'))
        .is_none_or(|c| c != "serve")
}

/// Install the stderr subscriber for a command-line subcommand; `serve` keeps
/// upstream's own log setup. `args` is the process's argument vector.
pub fn init_cli_logging_for(args: &[String]) {
    use tracing_subscriber::EnvFilter;
    if !installs_cli_logging(args) {
        return;
    }
    let spec = cli_log_filter(
        std::env::var("RUST_LOG").ok().as_deref(),
        std::env::var("EXTENDDB__LOGGING__LEVEL").ok().as_deref(),
    );
    let filter = EnvFilter::try_new(&spec).unwrap_or_else(|_| EnvFilter::new("warn"));
    // An error here means a subscriber is already set; keep it.
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();
}

#[cfg(test)]
mod tests {
    use super::{cli_log_filter, installs_cli_logging};

    fn argv(a: &[&str]) -> Vec<String> {
        a.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn the_cli_filter_prefers_rust_log_then_the_level_then_quiets_the_sdk() {
        assert_eq!(cli_log_filter(Some("debug"), Some("warn")), "debug");
        assert_eq!(cli_log_filter(None, Some("warn")), "warn");
        assert_eq!(cli_log_filter(Some("  "), Some("error")), "error");
        let d = cli_log_filter(None, None);
        assert!(d.starts_with("info,") && d.contains("couchbase=warn"));
        assert!(d.contains("couchbase_core=warn"));
        // every shape parses as a filter
        for s in [d.as_str(), "warn", "debug"] {
            tracing_subscriber::EnvFilter::try_new(s).expect(s);
        }
    }

    #[test]
    fn only_serve_keeps_upstreams_own_log_setup() {
        assert!(!installs_cli_logging(&argv(&[
            "x",
            "serve",
            "--foreground"
        ])));
        assert!(!installs_cli_logging(&argv(&["x", "-v", "serve"])));
        assert!(installs_cli_logging(&argv(&["x", "settings", "get"])));
        assert!(installs_cli_logging(&argv(&["x"])));
    }
}

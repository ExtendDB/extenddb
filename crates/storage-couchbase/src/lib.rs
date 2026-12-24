// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

// The worker future (spawn_workers → ttl_cleanup_worker) nests enough awaits
// that computing its layout exceeds the default type-recursion limit.
#![recursion_limit = "256"]

//! Couchbase storage backend for ExtendDB.
//!
//! # Status: complete
//!
//! Every trait ExtendDB requires is implemented, and the backend passes the
//! upstream conformance suite in full (915/915 top-level, 331/331 parity). What
//! remains before GA is operational — a CI gate, multi-node/HA validation, a
//! failure-mode campaign — not functionality; see `ROADMAP.md`.
//!
//! The surface was built skeleton-first: a backend must satisfy roughly 155
//! methods across [`extenddb_storage::StorageEngine`] and
//! [`extenddb_storage::CatalogStore`] before *anything* compiles, so there is no
//! bottom-up path. The whole surface went in stubbed (returning
//! [`not_implemented`]), then was filled in behind a compiler that no longer
//! blocked. `not_implemented` now backs only a few deliberate refusals.
//!
//! # Layout
//!
//! * [`config`] — the `[storage.couchbase]` section
//! * [`engine`] — `StorageEngine`: TableEngine, DataEngine, MetadataEngine,
//!   StreamEngine, BackupEngine, WorkerStore
//! * [`catalog`] — `CatalogStore`: ManagementStore, AdminStore, SettingsStore,
//!   MetricsStore, RateLimitStore, AuthorizationStore
//! * [`bootstrap`] — `Bootstrapper`, `OperationsEngine`, `DiagnosticsStore`
//! * [`credentials`] — `CredentialStore` for SigV4 lookup, behind the
//!   [`authn`] guards (malformed ids, deleted owners, failure logging)
//! * [`item`] / [`number`] — the data model, already implemented and tested
//!
//! # Registration
//!
//! Via [`backend()`] and `extenddb_storage::set_backend`, from a thin bin.
//! Note that the published manual's `inventory`-based instructions are out of
//! date; see `src/bin/extenddb-couchbase.rs`.

/// A named fault-injection point: pauses here when a test armed it. Expands to
/// nothing unless built with `--features fault-hooks` (see `fault.rs`).
macro_rules! fault_point {
    ($name:expr) => {
        #[cfg(feature = "fault-hooks")]
        {
            $crate::fault::point($name).await;
        }
    };
}

pub(crate) mod clock;
#[cfg(feature = "fault-hooks")]
pub mod fault;
pub mod item;
pub mod number;

/// Uniform "not built yet" error, so an unimplemented path fails loudly and
/// says which method was reached rather than panicking.
pub fn not_implemented<T>(what: &str) -> Result<T, extenddb_storage::error::StorageError> {
    Err(extenddb_storage::error::StorageError::Internal(format!(
        "couchbase backend: {what} is not implemented yet"
    )))
}
pub mod authn;
mod backend;
mod backup_port;
pub mod bootstrap;
mod capabilities;
pub mod catalog;
pub mod cli;
pub mod config;
mod creating;
pub mod credentials;
pub mod engine;
mod item_count;
mod leader;
pub mod migrations;
mod node_heartbeat;
mod orphan_index;
mod reindex;
pub(crate) mod resilience;
mod secrets;
mod storage_format;
mod ttl_worker;
mod update_window;
mod warm_throughput;
pub use backend::backend;
pub mod cluster_clock;
pub mod conn;

// A release build with the test-only fault hooks (pause points, injected
// ambiguous COMMIT) must be a deliberate act: it fails to compile unless
// EXTENDDB_ALLOW_FAULT_HOOKS_RELEASE=1 is set at build time (the test image
// builds set it; see demo/Dockerfile).
const _: () = assert!(
    fault_hooks_build_allowed(
        cfg!(feature = "fault-hooks"),
        cfg!(debug_assertions),
        option_env!("EXTENDDB_ALLOW_FAULT_HOOKS_RELEASE"),
    ),
    "the fault-hooks feature in a release build needs EXTENDDB_ALLOW_FAULT_HOOKS_RELEASE=1 at build time"
);

/// Whether a build with these settings may proceed: anything but the
/// fault-hooks feature in a release profile, or that with the explicit opt-in.
// rustc 1.88 (an older MSRV) does not count a use inside `const _`, so it
// reports this as dead outside the tests; 1.94 and later do count it.
#[allow(dead_code)]
const fn fault_hooks_build_allowed(hooks: bool, debug: bool, allow: Option<&str>) -> bool {
    if !hooks || debug {
        return true;
    }
    match allow {
        Some(v) => v.len() == 1 && v.as_bytes()[0] == b'1',
        None => false,
    }
}

/// What `--version` reports: in the ExtendDB workspace this crate and the server
/// code share one version.
pub const VERSION: &str = concat!(
    env!("CARGO_PKG_VERSION"),
    " (ExtendDB server code ",
    env!("CARGO_PKG_VERSION"),
    ")"
);

#[cfg(test)]
mod version_tests {
    #[test]
    fn version_names_both_the_backend_and_the_extenddb_server_code() {
        assert!(super::VERSION.starts_with(env!("CARGO_PKG_VERSION")));
        assert!(super::VERSION.contains("ExtendDB server code"));
    }
}

#[cfg(test)]
mod fault_hooks_guard_tests {
    use super::fault_hooks_build_allowed as ok;

    #[test]
    fn release_with_hooks_needs_the_opt_in() {
        assert!(ok(false, false, None), "no hooks: always fine");
        assert!(ok(true, true, None), "debug build with hooks: fine");
        assert!(!ok(true, false, None), "release + hooks, no opt-in");
        assert!(!ok(true, false, Some("")));
        assert!(!ok(true, false, Some("0")));
        assert!(ok(true, false, Some("1")));
    }
}

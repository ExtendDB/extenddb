// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The one mechanism that keeps a build from serving a catalog it does not
//! understand (CB-52, CB-61).
//!
//! Three facts about a catalog say which builds may serve it:
//!
//! - **`catalog_version`** (settings document): the layout version. The default
//!   build knows 3. The `upstream-main` build moves it to 13 with ExtendDB main's
//!   migration runner.
//! - **the migration ledger** (`catalog.migrations`, documents `ledger#NNNN`):
//!   written only by the `upstream-main` build. The default build knows none.
//! - **`storage_format`** (settings document, this module): the layout of the
//!   *data* the builds write. Format 0 is the round 1 layout (no document).
//!   Format 1 is what this and later builds write: an attribute nested 23 or more
//!   levels deep sits beside the shallow ones, which a round 1 build reads back as
//!   an item without its key attributes (CB-52); sets, binaries and wide numbers
//!   use the v3.2 map form.
//!
//! `migrate` (and `init`) record [`STORAGE_FORMAT`] after the migration has
//! finished. `serve` and `migrate` compare, with [`verdict`]:
//!
//! | catalog holds                              | this build           |
//! |--------------------------------------------|----------------------|
//! | no `storage_format` (written before it)    | serves (legacy, 0)   |
//! | `storage_format` <= the build's            | serves               |
//! | `storage_format` > the build's             | refuses              |
//! | `catalog_version` > the build's            | refuses              |
//! | a ledger row the build does not know       | refuses              |
//!
//! Absence is never a reason to refuse: during a rolling upgrade a node that
//! has not migrated (or an old node) leaves no document, and new nodes must start
//! beside it. The document is only ever raised, never lowered.
//!
//! On the `upstream-main` build ExtendDB's runner owns the catalog version and the
//! ledger (it refuses a catalog ahead of itself), so only the format is checked
//! there.

use serde_json::{Value, json};

use crate::conn::CouchbaseConn;

/// The storage format this build writes and understands (see the module docs).
pub(crate) const STORAGE_FORMAT: u32 = 1;
/// The settings document that holds it.
pub(crate) const FORMAT_DOC: &str = "storage_format";
/// The key of the first ledger row (migration 1 is always applied first).
const FIRST_LEDGER_ROW: &str = "ledger#0001";

/// What this build knows. `None` means "another component checks it".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Known {
    pub catalog_version: Option<u32>,
    /// The highest ledger id the build knows; `Some(0)` = it writes none.
    pub ledger_max: Option<u32>,
    pub storage_format: u32,
}

impl Known {
    /// This build's knowledge.
    pub(crate) fn this_build() -> Self {
        Self {
            catalog_version: None,
            ledger_max: None,
            storage_format: STORAGE_FORMAT,
        }
    }
}

/// What the catalog holds. `None` = absent.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Found {
    pub catalog_version: Option<u32>,
    /// The highest ledger id present (`Some(1)` when any row exists; the probe
    /// reads the first row only).
    pub ledger_max: Option<u32>,
    pub storage_format: Option<u32>,
}

/// Why a build refuses a catalog, or `Ok` if it may serve it.
pub(crate) fn verdict(known: &Known, found: &Found, build: &str) -> Result<(), String> {
    if let Some(f) = found.storage_format.filter(|f| *f > known.storage_format) {
        return Err(format!(
            "this catalog is in storage format {f}, which this build ({build}) does not know \
             (it knows up to {}). A newer build migrated it; serving it from this build could \
             read items back without their key attributes. Start the build that migrated it, or \
             restore a backup taken before that migration. `migrate` of this build does not \
             downgrade a catalog.",
            known.storage_format
        ));
    }
    if let (Some(f), Some(k)) = (found.catalog_version, known.catalog_version)
        && f > k
    {
        return Err(format!(
            "this catalog is at version {f}, newer than the version {k} this build ({build}) \
                 knows. It was migrated by a newer build, for example the `upstream-main` build, \
                 which moves it to ExtendDB main's migration ledger. Start that build instead, \
                 or restore a backup taken before the migration. Do not run `migrate` here: it \
                 does not downgrade a catalog, and it would leave the secrets in a format this \
                 build cannot read."
        ));
    }
    if let (Some(f), Some(k)) = (found.ledger_max, known.ledger_max)
        && f > k
    {
        return Err(format!(
            "this catalog has a migration ledger (catalog.migrations), which this build \
                 ({build}) does not write or read; a newer build, for example the \
                 `upstream-main` build, migrated it. Start that build instead, or restore a \
                 backup taken before the migration."
        ));
    }
    Ok(())
}

fn number(v: &Value) -> Option<u32> {
    match v {
        Value::String(s) => s.trim().parse().ok(),
        Value::Number(n) => n.as_u64().and_then(|n| u32::try_from(n).ok()),
        _ => None,
    }
}

/// A settings document's number, from `value` or `version`.
fn doc_number(doc: &Value) -> Option<u32> {
    doc.get("value")
        .and_then(number)
        .or_else(|| doc.get("version").and_then(number))
}

/// Read what the catalog holds. A missing collection reads as absent.
pub(crate) async fn read_found(conn: &CouchbaseConn, probe_ledger: bool) -> Result<Found, String> {
    let settings = conn.catalog("settings");
    let read = |ks: String, key: &'static str| async move {
        match conn.get(&ks, key).await {
            Ok(d) => Ok(d),
            Err(e) if crate::catalog::is_keyspace_not_found(&e) => Ok(None),
            Err(e) => Err(format!("read the catalog's {key}: {e}")),
        }
    };
    let catalog_version = read(settings.clone(), "catalog_version")
        .await?
        .and_then(|d| doc_number(&d));
    // A document this build wrote holds a number. One that does not parse is not
    // understood, so it counts as newer than any format.
    let storage_format = read(settings, FORMAT_DOC)
        .await?
        .map(|d| doc_number(&d).unwrap_or(u32::MAX));
    let ledger_max = if probe_ledger {
        read(conn.catalog("migrations"), FIRST_LEDGER_ROW)
            .await?
            .map(|_| 1)
    } else {
        None
    };
    Ok(Found {
        catalog_version,
        ledger_max,
        storage_format,
    })
}

/// Refuse (with the reason) a catalog this build must not serve or migrate.
/// Run first by `serve` and by the default build's `migrate`.
pub(crate) async fn check(conn: &CouchbaseConn) -> Result<(), String> {
    let known = Known::this_build();
    let found = read_found(conn, known.ledger_max.is_some()).await?;
    verdict(&known, &found, env!("CARGO_PKG_VERSION"))
}

/// Whether `migrate` still has to record the format: no document, or a lower one.
pub(crate) async fn needs_recording(conn: &CouchbaseConn) -> Result<bool, String> {
    let found = read_found(conn, false).await?;
    Ok(found.storage_format.is_none_or(|f| f < STORAGE_FORMAT))
}

/// Record [`STORAGE_FORMAT`], never lowering a higher one. Called as the last
/// step of a migration, so a crash before it leaves the catalog as legacy (which
/// every build serves) and the next `migrate` records it.
pub(crate) async fn record(conn: &CouchbaseConn) -> Result<(), String> {
    let ks = conn.catalog("settings");
    let doc = json!({
        "value": STORAGE_FORMAT.to_string(),
        "format": STORAGE_FORMAT,
        "written_by": env!("CARGO_PKG_VERSION"),
    });
    if conn
        .insert_new(&ks, FORMAT_DOC, &doc)
        .await
        .map_err(|e| format!("record the storage format: {e}"))?
    {
        return Ok(());
    }
    let found = read_found(conn, false).await?;
    if found.storage_format.is_none_or(|f| f < STORAGE_FORMAT) {
        conn.upsert(&ks, FORMAT_DOC, &doc)
            .await
            .map_err(|e| format!("record the storage format: {e}"))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const DEFAULT: Known = Known {
        catalog_version: Some(3),
        ledger_max: Some(0),
        storage_format: 1,
    };
    const MAIN: Known = Known {
        catalog_version: None,
        ledger_max: None,
        storage_format: 1,
    };

    fn found(cv: Option<u32>, ledger: Option<u32>, fmt: Option<u32>) -> Found {
        Found {
            catalog_version: cv,
            ledger_max: ledger,
            storage_format: fmt,
        }
    }

    #[test]
    fn a_catalog_written_before_the_field_is_legacy_and_served() {
        // The round 1 catalog (version 3, no format document) and a catalog
        // that no `migrate` has touched: both must keep starting.
        assert!(verdict(&DEFAULT, &found(Some(3), None, None), "b").is_ok());
        assert!(verdict(&DEFAULT, &found(None, None, None), "b").is_ok());
        assert!(verdict(&MAIN, &found(Some(13), Some(1), None), "b").is_ok());
    }

    #[test]
    fn an_equal_or_older_format_is_served() {
        assert!(verdict(&DEFAULT, &found(Some(3), None, Some(1)), "b").is_ok());
        assert!(verdict(&DEFAULT, &found(Some(3), None, Some(0)), "b").is_ok());
    }

    #[test]
    fn a_newer_format_is_refused_on_both_builds() {
        for known in [DEFAULT, MAIN] {
            let e = verdict(&known, &found(Some(3), None, Some(2)), "0.9").unwrap_err();
            assert!(e.contains("storage format 2") && e.contains("0.9"), "{e}");
        }
    }

    #[test]
    fn a_format_that_does_not_parse_counts_as_newer() {
        assert!(verdict(&DEFAULT, &found(None, None, Some(u32::MAX)), "b").is_err());
    }

    #[test]
    fn a_catalog_version_above_the_builds_is_refused_and_names_the_other_build() {
        // CB-61: the upstream-main build leaves version 13.
        let e = verdict(&DEFAULT, &found(Some(13), None, None), "b").unwrap_err();
        assert!(e.contains("upstream-main"), "{e}");
        assert!(e.contains("13") && e.contains("version 3"), "{e}");
        assert!(!e.contains("Run 'extenddb migrate'"), "{e}");
    }

    #[test]
    fn a_ledger_the_build_does_not_know_is_refused() {
        let e = verdict(&DEFAULT, &found(Some(3), Some(1), None), "b").unwrap_err();
        assert!(e.contains("ledger"), "{e}");
    }

    #[test]
    fn the_upstream_main_build_leaves_version_and_ledger_to_the_runner() {
        assert!(verdict(&MAIN, &found(Some(99), Some(40), Some(1)), "b").is_ok());
    }

    #[test]
    fn a_rolling_upgrade_mixes_documents_and_nobody_refuses() {
        // Old node, migrated catalog, partly migrated: every state a new node
        // meets while the fleet is half upgraded is served.
        for f in [
            found(Some(3), None, None),
            found(Some(3), None, Some(0)),
            found(Some(3), None, Some(1)),
        ] {
            assert!(verdict(&DEFAULT, &f, "b").is_ok(), "{f:?}");
        }
    }

    #[test]
    fn a_number_reads_from_value_or_version_as_text_or_number() {
        assert_eq!(
            doc_number(&json!({"value": "13", "version": "13"})),
            Some(13)
        );
        assert_eq!(doc_number(&json!({"version": "3"})), Some(3));
        assert_eq!(doc_number(&json!({"value": 1})), Some(1));
        assert_eq!(doc_number(&json!({"value": "x"})), None);
        assert_eq!(doc_number(&json!({})), None);
    }
}

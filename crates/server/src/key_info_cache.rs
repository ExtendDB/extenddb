// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `CachedTableKeyInfoStore`, a stale-while-revalidate cache for
//! `TableKeyInfo` lookups.
//!
//! `TableKeyInfo` is fetched through this cache by the auth path for the
//! single-table operations (`request_helpers.rs::authorize_request`, for
//! `LeadingKeys` extraction) and by single-table engine handlers for a table
//! the auth path did not read. The batch and transaction operations do not use
//! it: authorization reads their tables from storage and the engine resolves
//! them from what authorization read. Caching it eliminates a catalog
//! roundtrip per request on the steady-state hot path.
//!
//! Negative results (`Err(TableNotFound)` or table missing) are stored as
//! `None` and capped at the configured `negative_ttl` (defaults to 5s) so
//! newly-created tables become available quickly without restart.
//!
//! Write-through invalidation is exposed via [`CachedTableKeyInfoStore::invalidate`].
//! Engine handlers for `CreateTable`, `UpdateTable`, and `DeleteTable` (and
//! anything that mutates the catalog row, like `UpdateTimeToLive` or stream
//! enable/disable) call it after the catalog mutation succeeds.
//!
//! See `docs/design/12-auth-authz-cache.md` for the full design.

#![allow(clippy::module_name_repetitions)]

use std::sync::Arc;

use extenddb_cache::{Loader, SwrCache, SwrCacheConfig};
use extenddb_core::types::TableKeyInfo;
use extenddb_storage::StorageEngine;
use extenddb_storage::error::StorageError;
use futures::FutureExt;
use futures::future::BoxFuture;

/// Cache for `TableKeyInfo` lookups.
///
/// Cloning is cheap; clones share the underlying cache and the inner storage
/// reference.
#[derive(Clone)]
pub struct CachedTableKeyInfoStore {
    cache: SwrCache<(String, String), Loaded, StorageError>,
}

/// What a load stores: the key info, and whether the table was `DELETING`
/// when it was read. [`CachedTableKeyInfoStore::get`] serves a `DELETING`
/// entry once and drops it ([`load_key_info`]).
type Loaded = (TableKeyInfo, bool);

impl CachedTableKeyInfoStore {
    /// Wrap `inner` (typically the same `Arc<dyn StorageEngine>` held in
    /// `AppState.storage`) with a TTL'd cache.
    #[must_use]
    pub fn new(inner: Arc<dyn StorageEngine>, config: SwrCacheConfig) -> Self {
        Self {
            cache: SwrCache::new(Self::build_loader(inner), config),
        }
    }

    /// Construct a pass-through wrapper that bypasses the cache on every
    /// lookup. Used when `auth.cache.enabled = false`.
    #[must_use]
    pub fn pass_through(inner: Arc<dyn StorageEngine>, config: SwrCacheConfig) -> Self {
        Self {
            cache: SwrCache::pass_through(Self::build_loader(inner), config),
        }
    }

    fn build_loader(
        inner: Arc<dyn StorageEngine>,
    ) -> Loader<(String, String), Loaded, StorageError> {
        Arc::new(
            move |(account_id, table_name): (String, String)|
                  -> BoxFuture<'static, Result<Option<Loaded>, StorageError>> {
                let inner = inner.clone();
                async move {
                    let key_info = inner.table_key_info(&account_id, &table_name).await;
                    load_key_info(key_info, || async {
                        inner
                            .describe_table(
                                &account_id,
                                extenddb_core::types::DescribeTableInput {
                                    table_name: table_name.clone(),
                                },
                            )
                            .await
                            .map(|desc| desc.table_status)
                    })
                    .await
                }
                .boxed()
            },
        )
    }

    /// Look up `TableKeyInfo` for the (account, table) pair.
    ///
    /// Returns the cached value if fresh, schedules a background refresh if
    /// stale-but-usable, or blocks on a fresh load on hard miss. Negative
    /// hits are reported back to the caller as `Err(TableNotFound)`.
    ///
    /// # Errors
    ///
    /// Returns `StorageError::TableNotFound` for missing tables (cached
    /// negatively for `negative_ttl`). Returns the underlying storage error
    /// for any other failure (these errors are not cached).
    pub async fn get(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> Result<TableKeyInfo, StorageError> {
        let key = (account_id.to_owned(), table_name.to_owned());
        match self.cache.get(key.clone()).await {
            Ok(Some((info, deleting))) => {
                if deleting {
                    self.cache.invalidate(&key).await;
                }
                Ok(info)
            }
            Ok(None) => Err(StorageError::TableNotFound(table_name.to_owned())),
            Err(e) => Err(e),
        }
    }

    /// Drop the cached entry for `(account_id, table_name)`.
    ///
    /// Called by engine handlers after `CreateTable`, `UpdateTable`,
    /// `DeleteTable`, and any other operation that changes the table's
    /// key schema, indexes, stream specification, or active state.
    pub async fn invalidate(&self, account_id: &str, table_name: &str) {
        self.cache
            .invalidate(&(account_id.to_owned(), table_name.to_owned()))
            .await;
    }

    /// Drop every cached entry. Used by the manual `cache invalidate all`
    /// admin endpoint; not called from any normal write-through path.
    pub fn invalidate_all(&self) {
        self.cache.invalidate_all();
    }

    /// Snapshot the cache's internal counters.
    #[must_use]
    pub fn metrics(&self) -> Arc<extenddb_cache::SwrMetrics> {
        self.cache.metrics()
    }

    #[must_use]
    pub fn entry_count(&self) -> u64 {
        self.cache.entry_count()
    }

    /// Returns `true` when the cache was constructed in pass-through mode
    /// (`auth.cache.enabled = false`). Used by the metrics endpoint so
    /// operators can distinguish "cache disabled" from "cache cold".
    #[must_use]
    pub fn is_pass_through(&self) -> bool {
        self.cache.is_pass_through()
    }
}

/// What the loader caches for one `table_key_info` answer.
///
/// `Ok(Some)` is the key info. `Ok(None)` is a negative entry, cached for
/// `negative_ttl`: the table is not in the catalog at all. `Err` is not
/// cached and is what the caller sees.
///
/// Every backend's `table_key_info` answers `TableNotFound` both for a name
/// the catalog does not have and for one it has as `CREATING` (a `CreateTable`
/// or `RestoreTableFromBackup` target; the data plane reports both as
/// `ResourceNotFoundException`, as the service does). PostgreSQL and SQLite
/// answer the key info for a `DELETING` row: ExtendDB serves the data plane
/// for the whole `DELETING` window. The service serves single-item reads and
/// writes, `Query` and `Scan` for the first seconds of it and then answers
/// `ResourceNotFoundException` (measured 2026-11-27). So a found table is
/// probed with `describe_table` too, and a `DELETING` one is served to this
/// caller and marked, and `get` drops the entry: kept, an entry read on one
/// server during the window named the removed table's id there after another
/// server removed the table and created the name again, so that server
/// refused the new table until the entry expired. That probe is one
/// `describe_table` per load (a hard miss, or a refresh after `soft_ttl`).
/// While a table is `DELETING`, `get` drops its entry after each read, so
/// the requests on that table miss the cache and load its key info again,
/// with the probe. The entries of the other tables stay.
///
/// Caching the `CREATING` answer as a negative entry made reads on a
/// restored table fail for up to `negative_ttl` after `DescribeTable` reported
/// it `ACTIVE`: a probe during the copy stored the entry, and nothing
/// invalidated it at the transition (the service's first
/// read after `ACTIVE` succeeds). So on `TableNotFound` the catalog is asked
/// once more, with `describe_table`, which answers for a table in any state:
/// a table it finds is reported not found to the caller but not cached, so
/// the next read asks the catalog again; a table it does not find is cached
/// negatively as before. An error from the probe is treated as "found" (not
/// cached): a miss is rare, and a negative entry stored on a database error
/// would be the wrong answer for 5 s. The cost: a request against a name
/// that is not `ACTIVE` loads once, uncached, which is one `table_key_info`
/// and one `describe_table` on the auth path; the engine does not load
/// again, because authorization records the table as missing in the
/// snapshot it hands the engine (`OperationContext::authorized_key_info`). On
/// PostgreSQL and SQLite `describe_table` is six statements: four reads in
/// one read transaction with its `BEGIN` and `COMMIT`. Measured on SQLite with a
/// `GetItem` loop on a `CREATING` restore target: see
/// `docs/differences-from-dynamodb.md`, "Reads on a restore target".
async fn load_key_info<P, F>(
    key_info: Result<TableKeyInfo, StorageError>,
    probe: P,
) -> Result<Option<Loaded>, StorageError>
where
    P: FnOnce() -> F,
    F: std::future::Future<Output = Result<extenddb_core::types::TableStatus, StorageError>>,
{
    match key_info {
        // A failed probe marks the entry too: it is read again next time.
        Ok(info) => {
            let deleting = !matches!(
                probe().await,
                Ok(status) if status != extenddb_core::types::TableStatus::Deleting
            );
            Ok(Some((info, deleting)))
        }
        Err(StorageError::TableNotFound(name)) => match probe().await {
            Err(StorageError::TableNotFound(_)) => Ok(None),
            // In the catalog but not ACTIVE (or the probe failed): not found
            // to this caller, and not remembered.
            Ok(_) | Err(_) => Err(StorageError::TableNotFound(name)),
        },
        // Other errors (TableNotActive, Connection, Internal, etc.)
        // are not cached.
        Err(e) => Err(e),
    }
}

impl extenddb_storage::TableKeyInfoLookup for CachedTableKeyInfoStore {
    fn lookup<'a>(
        &'a self,
        account_id: &'a str,
        table_name: &'a str,
    ) -> BoxFuture<'a, Result<TableKeyInfo, StorageError>> {
        Box::pin(self.get(account_id, table_name))
    }
}

impl extenddb_auth::TableKeyInfoCacheInvalidator for CachedTableKeyInfoStore {
    fn invalidate<'a>(&'a self, account_id: &'a str, table_name: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(self.invalidate(account_id, table_name))
    }

    fn invalidate_all(&self) {
        self.invalidate_all();
    }
}

// The SWR mechanics are covered by the extenddb-cache crate's tests (same
// `Loader<K, V, E>` shape), and the table_key_info round-trip is exercised
// end-to-end by tests/test_cache_coherence.py against a live Postgres backend
// and by tests/test_backup_restore_fidelity.py (a read on a restore target
// while CREATING, then the first read after ACTIVE).
#[cfg(test)]
mod tests {
    use super::*;
    use extenddb_core::types::TableStatus;
    use std::cell::Cell;

    fn info() -> TableKeyInfo {
        TableKeyInfo::default()
    }

    /// A probe that records whether it ran and answers `status`.
    fn probe(
        ran: &Cell<bool>,
        status: Result<TableStatus, StorageError>,
    ) -> impl FnOnce() -> std::future::Ready<Result<TableStatus, StorageError>> + '_ {
        move || {
            ran.set(true);
            std::future::ready(status)
        }
    }

    #[tokio::test]
    async fn an_active_table_is_kept() {
        let ran = Cell::new(false);
        let got = load_key_info(Ok(info()), probe(&ran, Ok(TableStatus::Active))).await;
        assert!(matches!(got, Ok(Some((_, false)))), "{got:?}");
        assert!(ran.get());
    }

    /// A found table that the probe reads as DELETING, or that the probe
    /// cannot read, is served and marked to be dropped.
    #[tokio::test]
    async fn a_deleting_table_is_served_and_marked() {
        for status in [
            Ok(TableStatus::Deleting),
            Err(StorageError::Connection("down".to_owned())),
        ] {
            let ran = Cell::new(false);
            let got = load_key_info(Ok(info()), probe(&ran, status)).await;
            assert!(matches!(got, Ok(Some((_, true)))), "{got:?}");
        }
    }

    /// `get` serves an entry marked DELETING and drops it, so the next read
    /// loads again and finds the table created into the name after the
    /// removal. A kept entry answered the removed table's id until it expired.
    #[tokio::test]
    async fn a_deleting_entry_is_served_once_and_not_kept() {
        let entry = |id: &str, deleting: bool| {
            let info = TableKeyInfo {
                table_id: id.to_owned(),
                ..info()
            };
            (info, deleting)
        };
        // Popped from the end: the DELETING read first, then the new table.
        let loads = Arc::new(std::sync::Mutex::new(vec![
            entry("new", false),
            entry("old", true),
        ]));
        let script = loads.clone();
        let loader: Loader<(String, String), Loaded, StorageError> = Arc::new(move |_| {
            let next = script.lock().unwrap().pop();
            async move { Ok(next) }.boxed()
        });
        let store = CachedTableKeyInfoStore {
            cache: SwrCache::new(loader, SwrCacheConfig::default()),
        };
        let mut got = Vec::new();
        for _ in 0..3 {
            got.push(
                store
                    .get("000000000000", "t")
                    .await
                    .expect("a read")
                    .table_id,
            );
        }
        assert_eq!(got, ["old", "new", "new"], "the third read is a cache hit");
        assert!(loads.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_name_the_catalog_does_not_have_is_cached_negatively() {
        let ran = Cell::new(false);
        let got = load_key_info(
            Err(StorageError::TableNotFound("t".to_owned())),
            probe(&ran, Err(StorageError::TableNotFound("t".to_owned()))),
        )
        .await;
        assert!(matches!(got, Ok(None)), "{got:?}");
        assert!(ran.get());
    }

    /// Measured on DynamoDB: a name the catalog has in a non-ACTIVE state is not
    /// found to the caller, and not cached, so the first read after the
    /// table becomes ACTIVE asks the catalog again.
    #[tokio::test]
    async fn a_creating_table_is_not_found_but_not_cached() {
        for status in [
            TableStatus::Creating,
            TableStatus::Updating,
            TableStatus::Deleting,
            TableStatus::Active,
        ] {
            let ran = Cell::new(false);
            let got = load_key_info(
                Err(StorageError::TableNotFound("t".to_owned())),
                probe(&ran, Ok(status)),
            )
            .await;
            assert!(
                matches!(&got, Err(StorageError::TableNotFound(n)) if n == "t"),
                "{status:?}: {got:?}"
            );
            assert!(ran.get());
        }
    }

    #[tokio::test]
    async fn a_failed_probe_is_not_cached_either() {
        let ran = Cell::new(false);
        let got = load_key_info(
            Err(StorageError::TableNotFound("t".to_owned())),
            probe(&ran, Err(StorageError::Connection("down".to_owned()))),
        )
        .await;
        assert!(
            matches!(got, Err(StorageError::TableNotFound(_))),
            "{got:?}"
        );
    }

    #[tokio::test]
    async fn other_errors_pass_through_without_a_probe() {
        let ran = Cell::new(false);
        let got = load_key_info(
            Err(StorageError::TableNotActive("t".to_owned())),
            probe(&ran, Ok(TableStatus::Active)),
        )
        .await;
        assert!(
            matches!(got, Err(StorageError::TableNotActive(_))),
            "{got:?}"
        );
        assert!(!ran.get());
    }
}

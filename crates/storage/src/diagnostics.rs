// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Diagnostics trait for deployment health checks and verification.

use futures::future::BoxFuture;

/// Result type for diagnostics operations.
pub type DiagResult<T> = Result<T, DiagError>;

/// Error type for diagnostics operations.
#[derive(Debug)]
pub enum DiagError {
    ConnectionFailed(String),
    QueryFailed(String),
    /// The installed backend does not implement the operation.
    Unsupported(String),
    /// The deployment lacks configuration the operation needs; the message
    /// says what to run.
    NotConfigured(String),
}

impl std::fmt::Display for DiagError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ConnectionFailed(msg) => write!(f, "Connection failed: {msg}"),
            Self::QueryFailed(msg) => write!(f, "Query failed: {msg}"),
            Self::Unsupported(msg) => write!(f, "Not supported: {msg}"),
            Self::NotConfigured(msg) => write!(f, "{msg}"),
        }
    }
}

impl std::error::Error for DiagError {}

/// A data relation the catalog names, with the catalog object it belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogRelation {
    /// The relation's name in the data database.
    pub relation: String,
    /// The catalog object that owns the relation, written for an operator, for
    /// example `table 123456789012/orders`.
    pub owner: String,
}

/// What [`DiagnosticsStore::check_storage_relations`] found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StorageRelationCheck {
    /// Data relations that no catalog row names, sorted by name.
    pub orphaned: Vec<String>,
    /// Data relations that a catalog row names and the data database does not
    /// have, sorted by relation name.
    pub missing: Vec<CatalogRelation>,
}

/// What [`DiagnosticsStore::drop_orphaned_relations`] did with one relation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrphanDrop {
    /// The relation was dropped here.
    Dropped,
    /// The relation no longer existed when the drop ran: another session, for
    /// example a server's `UpdateTable` that deleted a GSI, had dropped it
    /// first.
    AlreadyGone,
    /// The relation was kept, for the reason given.
    Kept(String),
    /// The drop failed with the error given, and the relation is still there.
    Failed(String),
}

/// A table that [`DiagnosticsStore::stuck_transitions`] found in a
/// transitional status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StuckTable {
    /// The table's name.
    pub table_name: String,
    /// The table's status, `CREATING` or `DELETING`.
    pub status: String,
}

/// The reason the catalog consistency checks give on a backend that does not
/// implement them: only the `PostgreSQL` backend implements them.
const POSTGRES_ONLY: &str = "this check runs on PostgreSQL only";

fn unsupported(operation: &str) -> DiagError {
    DiagError::Unsupported(format!(
        "{operation} is not implemented for this storage backend"
    ))
}

/// Diagnostic and verification operations for deployment health checks.
///
/// Used by `ddbo verify` to check catalog integrity and enumerate resources.
pub trait DiagnosticsStore: Send + Sync {
    /// Count the number of `DynamoDB` tables in the catalog.
    fn count_tables(&self) -> BoxFuture<'_, DiagResult<i64>>;

    /// Count the number of secondary indexes in the catalog.
    fn count_indexes(&self) -> BoxFuture<'_, DiagResult<i64>>;

    /// Test connection to the data database. On PostgreSQL, whose catalog
    /// holds the data database's connection string, `key` opens that row in
    /// a catalog with a key ring (RFC-0000 section 12); the other backends
    /// read no such row and ignore it.
    ///
    /// Returns the database name on success, or an error if connection fails.
    fn test_data_database_connection(
        &self,
        key: &crate::server_components::KeySource,
    ) -> BoxFuture<'_, DiagResult<String>>;

    /// Compare the data relations the backend created with the catalog, for
    /// `extenddb catalog-check`. On `PostgreSQL`, `key` opens the data
    /// database's connection string row, as for
    /// [`Self::test_data_database_connection`].
    ///
    /// A relation is orphaned when no catalog row names it, whatever the row's
    /// status. A relation is missing when a catalog row names it, neither the
    /// row nor its table is being created or deleted, and the data database
    /// does not have the relation.
    ///
    /// The default reports that the backend does not implement the check.
    fn check_storage_relations(
        &self,
        _key: &crate::server_components::KeySource,
    ) -> BoxFuture<'_, DiagResult<StorageRelationCheck>> {
        Box::pin(async { Err(unsupported("checking data relations against the catalog")) })
    }

    /// Drop relations that [`Self::check_storage_relations`] reported as
    /// orphaned, for `extenddb catalog-check --fix`. `key` is as for that
    /// check.
    ///
    /// The backend waits for the catalog changes in flight that could name a
    /// relation, checks each relation against the catalog again, and keeps
    /// any relation a catalog row names by then. Each drop waits for its own
    /// lock for a short time only and is reported failed when it cannot get
    /// it. Returns one outcome per relation, in the order given.
    ///
    /// The default reports that the backend does not implement the drop.
    fn drop_orphaned_relations(
        &self,
        _key: &crate::server_components::KeySource,
        _orphaned: Vec<String>,
    ) -> BoxFuture<'_, DiagResult<Vec<(String, OrphanDrop)>>> {
        Box::pin(async { Err(unsupported("dropping orphaned data relations")) })
    }

    /// The names of the secondary index rows in the catalog whose table has
    /// no catalog row, for `extenddb catalog-check`.
    ///
    /// The default reports that the check runs on `PostgreSQL` only.
    fn orphaned_index_entries(&self) -> BoxFuture<'_, DiagResult<Vec<String>>> {
        Box::pin(async { Err(DiagError::Unsupported(POSTGRES_ONLY.to_owned())) })
    }

    /// The tables whose status has been `CREATING` or `DELETING` for more
    /// than 10 minutes, for `extenddb catalog-check`.
    ///
    /// The default reports that the check runs on `PostgreSQL` only.
    fn stuck_transitions(&self) -> BoxFuture<'_, DiagResult<Vec<StuckTable>>> {
        Box::pin(async { Err(DiagError::Unsupported(POSTGRES_ONLY.to_owned())) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A store that implements only the required methods.
    struct Minimal;

    impl DiagnosticsStore for Minimal {
        fn count_tables(&self) -> BoxFuture<'_, DiagResult<i64>> {
            Box::pin(async { Ok(0) })
        }

        fn count_indexes(&self) -> BoxFuture<'_, DiagResult<i64>> {
            Box::pin(async { Ok(0) })
        }

        fn test_data_database_connection(
            &self,
            _key: &crate::server_components::KeySource,
        ) -> BoxFuture<'_, DiagResult<String>> {
            Box::pin(async { Ok(String::new()) })
        }
    }

    /// The reason the default gives, or a panic naming what it returned.
    fn unsupported_reason<T: std::fmt::Debug>(result: DiagResult<T>) -> String {
        match result {
            Err(DiagError::Unsupported(reason)) => reason,
            other => panic!("expected Unsupported, got {other:?}"),
        }
    }

    /// The catalog consistency checks a store does not implement report
    /// the reason `catalog-check` prints for them on such a backend.
    #[test]
    fn catalog_consistency_checks_default_to_postgres_only() {
        let store = Minimal;
        assert_eq!(
            unsupported_reason(futures::executor::block_on(store.orphaned_index_entries())),
            "this check runs on PostgreSQL only"
        );
        assert_eq!(
            unsupported_reason(futures::executor::block_on(store.stuck_transitions())),
            "this check runs on PostgreSQL only"
        );
    }
}

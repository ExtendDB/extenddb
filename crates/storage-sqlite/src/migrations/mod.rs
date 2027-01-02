// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The SQLite backend's catalog migrations.
//!
//! The database file is the backend's one store, [`StoreKind::Catalog`].
//! [`migration`] is the table: an exhaustive `match` from every
//! [`MigrationId`] to this backend's body. [`RELEASED`] pins the released
//! bodies; the release PR that raises `RELEASED_THROUGH` pastes the lines
//! the checksum test prints.
//!
//! Entry points: [`catalog_status`] reads, [`migrate`] takes the database's
//! lock and applies, [`migrate_holding`](file_database::migrate_holding)
//! applies for a caller that already holds the lock (the server's factory),
//! and [`SqliteMigrations::on_pool`] runs on an in-memory database's single
//! connection.

mod backend;
// `CatalogMigrations`, which the `extenddb` commands call.
#[cfg(not(target_arch = "wasm32"))]
mod commands;
// The copy taken before a migration, through `libsqlite3-sys`'s online backup.
#[cfg(not(target_arch = "wasm32"))]
mod copy;
// The error for a database that cannot be opened, for
// `SqliteMigrations::open_with` only.
#[cfg(not(target_arch = "wasm32"))]
mod open;
// Locks, reads and migrates a database file; wasm32 opens none.
#[cfg(not(target_arch = "wasm32"))]
mod file_database;
// The migration bodies are frozen once released: neither rustfmt nor a later
// clippy lint may require an edit that changes their checksums.
#[rustfmt::skip]
#[allow(clippy::all, deprecated)]
mod m0001_baseline;
#[rustfmt::skip]
#[allow(clippy::all, deprecated)]
mod m0003_sort_key_definitions;
#[rustfmt::skip]
#[allow(clippy::all, deprecated)]
mod m0004_index_table_base_key;
#[rustfmt::skip]
#[allow(clippy::all, deprecated)]
mod m0006_backup_catalog_index;
#[rustfmt::skip]
#[allow(clippy::all, deprecated)]
mod m0009_warm_throughput;
#[rustfmt::skip]
#[allow(clippy::all, deprecated)]
mod m0015_table_class_updates;
mod postcheck;

use extenddb_storage::file_body;
use extenddb_storage::migrations::m0002_resource_tag_condition_keys::{
    self, ResourceTagConditionKeys,
};
use extenddb_storage::migrations::{
    Kind, Migration, MigrationError, MigrationId, Released, RunReport, Runner, StoreBody, StoreKind,
};

pub use backend::{SqliteMigrations, SqliteStores};
// From `commands` and `file_database`, which wasm32 does not compile.
#[cfg(not(target_arch = "wasm32"))]
pub use {
    commands::SqliteCatalogMigrations,
    file_database::{catalog_status, lock_for_migration, migrate},
};
// Callers of these are native only: the commands and the server's factory.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) use file_database::{holds_tables, in_memory_refusal, log_report, prepare_for_serve};

/// The definitions migration 1 creates in an empty database, which the
/// post-check compares the database with the first time migration 1 is
/// applied to it.
const BASELINE_EXPECTED: &str = include_str!("../../migrations/0001_baseline.expected.json");

/// Checksums of the released bodies, every migration at or below
/// `RELEASED_THROUGH`.
pub(crate) const RELEASED: &[Released] = &[
    Released {
        id: MigrationId::Baseline,
        store: StoreKind::Catalog,
        checksum: "b72a83faad465556bceeb9c37554abbbc3aca316abd2823c3b117cd39e62349c",
        fingerprint: Some("0001_baseline/sqlite/1"),
        kind: Kind::Breaking,
        convergent: true,
        rebless: None,
    },
    Released {
        id: MigrationId::ResourceTagConditionKeys,
        store: StoreKind::Catalog,
        checksum: "80c502c54ef9240ab5f64b24b060261a295e41d29954d9b492b83c64c444170e",
        fingerprint: Some("0002_resource_tag_condition_keys/1"),
        kind: Kind::Breaking,
        convergent: false,
        rebless: None,
    },
    Released {
        id: MigrationId::SortKeyDefinitions,
        store: StoreKind::Catalog,
        checksum: "a6f6841cb02734cc578f82b50ceb05fd7600d1647e6a0fed9e46fcd0c28c0e97",
        fingerprint: Some("0003_sort_key_definitions/sqlite/1"),
        kind: Kind::Breaking,
        convergent: true,
        rebless: None,
    },
    Released {
        id: MigrationId::SortKeyDefinitions,
        store: StoreKind::Catalog,
        checksum: "cf7451e63b0a86d300b9fa5004cd56d88682cdbd6a344a13c6887b206a6f8436",
        fingerprint: Some("0003_sort_key_definitions/sqlite/1"),
        kind: Kind::Breaking,
        convergent: true,
        rebless: Some("sqlx 0.9 takes dynamic SQL only through sqlx::AssertSqlSafe"),
    },
    Released {
        id: MigrationId::IndexTableBaseKey,
        store: StoreKind::Catalog,
        checksum: "33863368aef25b7d9e678ddb4c9676de5a3c0408c818e4b3a91a88253d1b46c2",
        fingerprint: Some("0004_index_table_base_key/sqlite/1"),
        kind: Kind::Breaking,
        convergent: true,
        rebless: None,
    },
    Released {
        id: MigrationId::IndexTableBaseKey,
        store: StoreKind::Catalog,
        checksum: "5a43cbaf985ceeefc88c801ba32f194aec4a0639a41c225b1ff5207b5ca27692",
        fingerprint: Some("0004_index_table_base_key/sqlite/1"),
        kind: Kind::Breaking,
        convergent: true,
        rebless: Some("sqlx 0.9 takes dynamic SQL only through sqlx::AssertSqlSafe"),
    },
    Released {
        id: MigrationId::DropContinuousBackups,
        store: StoreKind::Catalog,
        checksum: "b7531559f55e4903371072c3e059ce3b82147f9b7fa7ba405dbb403b399e095c",
        fingerprint: None,
        kind: Kind::Breaking,
        convergent: true,
        rebless: None,
    },
    Released {
        id: MigrationId::BackupCatalogIndex,
        store: StoreKind::Catalog,
        checksum: "8528b29cd83afb95ac2e2bb637d90efe51dfaa704b5280e479edde4b7b2fa1cf",
        fingerprint: Some("0006_backup_catalog_index/sqlite/1"),
        kind: Kind::Breaking,
        convergent: true,
        rebless: None,
    },
    Released {
        id: MigrationId::BackupCatalogIndex,
        store: StoreKind::Catalog,
        checksum: "36ba7b04006342e4abd1b5a6a2e03c531a9a9639d9b251c720205a63ca4649ec",
        fingerprint: Some("0006_backup_catalog_index/sqlite/1"),
        kind: Kind::Breaking,
        convergent: true,
        rebless: Some("sqlx 0.9 takes dynamic SQL only through sqlx::AssertSqlSafe"),
    },
    Released {
        id: MigrationId::StreamPending,
        store: StoreKind::Catalog,
        checksum: "99dc4a51692c3cc58d619420e2055130e33f93870dab2e02c087d4d44f1e5402",
        fingerprint: None,
        kind: Kind::Additive,
        convergent: true,
        rebless: None,
    },
    Released {
        id: MigrationId::RestoreProgress,
        store: StoreKind::Catalog,
        checksum: "6d2e68d8284d72072de839c13f121be4005e8950fda90c5d9f7742c6958175c9",
        fingerprint: None,
        kind: Kind::Additive,
        convergent: true,
        rebless: None,
    },
    Released {
        id: MigrationId::WarmThroughput,
        store: StoreKind::Catalog,
        checksum: "fd2dd35c3afbf3c8efcafe8dc6bddbfccbfb8c820c123bd5e74f87f60321953b",
        fingerprint: Some("0009_warm_throughput/sqlite/1"),
        kind: Kind::Breaking,
        convergent: true,
        rebless: None,
    },
    Released {
        id: MigrationId::WarmThroughput,
        store: StoreKind::Catalog,
        checksum: "6fdb9da9038a2ec037a132696c824406a3316a16fba85739231b69f9258113ef",
        fingerprint: Some("0009_warm_throughput/sqlite/1"),
        kind: Kind::Breaking,
        convergent: true,
        rebless: Some("sqlx 0.9 takes dynamic SQL only through sqlx::AssertSqlSafe"),
    },
    Released {
        id: MigrationId::AccountMetrics,
        store: StoreKind::Catalog,
        checksum: "6c75cabed24c7d7488b33148800fe492d3dc2f561dd286ae70f203098b5375df",
        fingerprint: None,
        kind: Kind::Breaking,
        convergent: true,
        rebless: None,
    },
    Released {
        id: MigrationId::AttributeNameEscape,
        store: StoreKind::Catalog,
        checksum: "d1d6e06c5e8e048d163b16f9b2d816a2d4f636bfc642be4d5e1d608cbac9994a",
        fingerprint: None,
        kind: Kind::Additive,
        convergent: true,
        rebless: None,
    },
    Released {
        id: MigrationId::UniqueAccessKeyIds,
        store: StoreKind::Catalog,
        checksum: "5003dffcdb2e46d560d794360fdb7a6a9d5eb000968082450b8bee9a0bc23d02",
        fingerprint: None,
        kind: Kind::Additive,
        convergent: true,
        rebless: None,
    },
    Released {
        id: MigrationId::EscapeControlChars,
        store: StoreKind::Catalog,
        checksum: "e5a0e4bc798a5ed148d1a8401c932604598f531c9817d6685c253c883fa97580",
        fingerprint: None,
        kind: Kind::Additive,
        convergent: true,
        rebless: None,
    },
    Released {
        id: MigrationId::PrincipalCreationSeconds,
        store: StoreKind::Catalog,
        checksum: "14e17763c4b7625f41dbe281ba92c2870748654077f2f6f22e6435e78b696ab6",
        fingerprint: None,
        kind: Kind::Additive,
        convergent: true,
        rebless: None,
    },
    Released {
        id: MigrationId::TableClassUpdates,
        store: StoreKind::Catalog,
        checksum: "6c14c1c84d0f613324d5a30cb2a878cd9f0656f65a7382633af4fb0cf83c8e1c",
        fingerprint: Some("0015_table_class_updates/sqlite/1"),
        kind: Kind::Breaking,
        convergent: true,
        rebless: None,
    },
    Released {
        id: MigrationId::IdempotencyTokenTtl,
        store: StoreKind::Catalog,
        checksum: "76c0c67aa36663aa3d593562d6ecc10aa6ab37b4f343468f446e7655ac9e96a1",
        fingerprint: None,
        kind: Kind::Additive,
        convergent: true,
        rebless: None,
    },
    Released {
        id: MigrationId::LoginAttemptsBySource,
        store: StoreKind::Catalog,
        checksum: "83cb919e0d5c4fbe8489c286c6c7ca1756550a3650dacd7deb81c4a357595c3c",
        fingerprint: None,
        kind: Kind::Additive,
        convergent: true,
        rebless: None,
    },
];

/// This backend's entry for every id. Public so `migrate --list` can print
/// each migration's kind without opening the database.
#[must_use]
pub fn migration(id: MigrationId) -> Migration<SqliteStores> {
    match id {
        MigrationId::Baseline => Migration::Applies {
            kind: Kind::Breaking,
            convergent: true,
            bodies: vec![StoreBody::code(
                StoreKind::Catalog,
                &m0001_baseline::Baseline,
                m0001_baseline::SOURCE,
            )],
        },
        MigrationId::ResourceTagConditionKeys => Migration::Applies {
            kind: Kind::Breaking,
            // A `dynamodb:ResourceTag` key written through the API after the
            // rewrite has no effect, as on the service; running the rewrite
            // again would give it one.
            convergent: false,
            bodies: vec![StoreBody::code(
                StoreKind::Catalog,
                &ResourceTagConditionKeys,
                m0002_resource_tag_condition_keys::SOURCE,
            )],
        },
        MigrationId::SortKeyDefinitions => Migration::Applies {
            kind: Kind::Breaking,
            convergent: true,
            bodies: vec![StoreBody::code(
                StoreKind::Catalog,
                &m0003_sort_key_definitions::SortKeyDefinitions,
                m0003_sort_key_definitions::SOURCE,
            )],
        },
        MigrationId::IndexTableBaseKey => Migration::Applies {
            kind: Kind::Breaking,
            convergent: true,
            bodies: vec![StoreBody::code(
                StoreKind::Catalog,
                &m0004_index_table_base_key::IndexTableBaseKey,
                m0004_index_table_base_key::SOURCE,
            )],
        },
        MigrationId::DropContinuousBackups => Migration::Applies {
            kind: Kind::Breaking,
            convergent: true,
            bodies: vec![file_body!(
                StoreKind::Catalog,
                "migrations",
                "0005_drop_continuous_backups.sql"
            )],
        },
        MigrationId::BackupCatalogIndex => Migration::Applies {
            kind: Kind::Breaking,
            convergent: true,
            bodies: vec![StoreBody::code(
                StoreKind::Catalog,
                &m0006_backup_catalog_index::BackupCatalogIndex,
                m0006_backup_catalog_index::SOURCE,
            )],
        },
        MigrationId::StreamPending => Migration::NotApplicable(
            "SQLite runs one writer at a time, so its stream records commit in the order of \
             their sequence numbers",
        ),
        MigrationId::RestoreProgress => Migration::NotApplicable(
            "the restore progress of a store-backed restore is on table_restores (file_index, \
             items_applied) on SQLite; the table is PostgreSQL's data database's",
        ),
        MigrationId::WarmThroughput => Migration::Applies {
            kind: Kind::Breaking,
            convergent: true,
            bodies: vec![StoreBody::code(
                StoreKind::Catalog,
                &m0009_warm_throughput::WarmThroughput,
                m0009_warm_throughput::SOURCE,
            )],
        },
        MigrationId::AccountMetrics => Migration::Applies {
            kind: Kind::Breaking,
            convergent: true,
            bodies: vec![file_body!(
                StoreKind::Catalog,
                "migrations",
                "0010_account_metrics.sql"
            )],
        },
        MigrationId::AttributeNameEscape => Migration::NotApplicable(
            "SQLite stores the documents that carry attribute names as JSON text in TEXT columns, \
             where U+0000 is the six-character escape \\u0000, so every name reads back as it was \
             written",
        ),
        MigrationId::UniqueAccessKeyIds => Migration::NotApplicable(
            "access_key_id is the primary key of access_keys, so an ID can be stored once",
        ),
        MigrationId::EscapeControlChars => Migration::NotApplicable(
            "SQLite stores U+0000 in strings as written, so its stored form of strings does not \
             change",
        ),
        MigrationId::PrincipalCreationSeconds => Migration::NotApplicable(
            "the SQLite store reads the creation time of a user or role to the millisecond, as \
             it stores it, so no aws:userid changes",
        ),
        MigrationId::TableClassUpdates => Migration::Applies {
            kind: Kind::Breaking,
            convergent: true,
            bodies: vec![StoreBody::code(
                StoreKind::Catalog,
                &m0015_table_class_updates::TableClassUpdates,
                m0015_table_class_updates::SOURCE,
            )],
        },
        MigrationId::IdempotencyTokenTtl => Migration::NotApplicable(
            "SQLite stores tokens in a table with no TTL: the token check reads a token older \
             than 10 minutes as absent and replaces it, and a worker deletes such tokens",
        ),
        MigrationId::LoginAttemptsBySource => Migration::NotApplicable(
            "the tables it creates belong to the Cassandra backend, and the SQLite \
             login_attempts table declares no unique key, so each failed login is a row of its \
             own",
        ),
    }
}

/// The database file's lock, held for a migration. Dropping it releases it.
#[derive(Debug)]
pub struct MigrationLock {
    _lock: crate::serve_lock::ServeLock,
}

/// Create or bring up to date the catalog of an in-memory database, on the
/// engine's own pool: a new connection to an in-memory location opens another,
/// empty database, so the runner must use the one connection the engine holds.
/// The server's in-memory startup and the embedded in-memory engine both
/// migrate through this function.
///
/// # Errors
///
/// The pool allows more than one connection, or the run fails.
pub(crate) async fn migrate_in_memory(
    pool: &sqlx::SqlitePool,
    location: &str,
    release: &str,
) -> Result<RunReport, MigrationError> {
    let migrations = SqliteMigrations::on_pool(pool.clone(), location)?;
    Runner::new(&migrations, release).migrate().await
}

/// Bring a test database to the latest migration: on the engine's own
/// connection for an in-memory database, else through [`migrate`] on its
/// file. Replaces the schema setup the engine's unit tests did before the
/// runner existed.
#[cfg(test)]
pub(crate) async fn apply_for_tests(pool: &sqlx::SqlitePool) {
    if pool.options().get_max_connections() == 1 {
        migrate_in_memory(pool, ":memory:", "test")
            .await
            .expect("migrate the test database");
    } else {
        let file = pool
            .connect_options()
            .get_filename()
            .to_string_lossy()
            .into_owned();
        migrate(&file, "test", std::time::Duration::ZERO)
            .await
            .expect("migrate the test database");
    }
}

#[cfg(test)]
mod crash_tests;
#[cfg(test)]
mod golden_tests;
#[cfg(test)]
mod open_tests;
#[cfg(test)]
mod refusal_tests;
#[cfg(test)]
mod released_tests;
#[cfg(test)]
mod serve_tests;
#[cfg(test)]
mod tests;

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Migration 15, `table_class_updates`, SQLite: a nullable
//! `table_class_updates` column on `tables`.
//!
//! The column holds the times of the table's `TableClass` changes of the last
//! 30 days, a JSON array of epoch seconds, which UpdateTable counts (#2013).
//! A row without a value has no recorded change.
//!
//! SQLite has no `ADD COLUMN IF NOT EXISTS`, so the body reads the table's
//! columns first and adds the column only when it is missing. A second run
//! changes nothing, which makes the migration convergent.

use async_trait::async_trait;
use extenddb_storage::migrations::{CodeBody, Done, MigrationError};

use super::SqliteStores;

/// This file, whose SHA-256 the checksum test pins.
pub(crate) const SOURCE: &str = include_str!("m0015_table_class_updates.rs");

/// Recorded as this migration's checksum. Changes only with a new migration.
const FINGERPRINT: &str = "0015_table_class_updates/sqlite/1";

pub(crate) struct TableClassUpdates;

#[async_trait]
impl CodeBody<SqliteStores> for TableClassUpdates {
    fn fingerprint(&self) -> &'static str {
        FINGERPRINT
    }

    /// Nothing this migration finds stops it.
    async fn detect(&self, _stores: &SqliteStores) -> Result<Vec<String>, MigrationError> {
        Ok(Vec::new())
    }

    async fn run(&self, stores: &SqliteStores) -> Result<Done, MigrationError> {
        let has_column: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('tables') \
             WHERE name = 'table_class_updates')",
        )
        .fetch_one(&stores.pool)
        .await
        .map_err(|e| MigrationError::store("read the columns of tables", e))?;
        if !has_column {
            sqlx::query("ALTER TABLE tables ADD COLUMN table_class_updates TEXT")
                .execute(&stores.pool)
                .await
                .map_err(|e| MigrationError::store("add tables.table_class_updates", e))?;
        }
        Ok(Done::default())
    }
}

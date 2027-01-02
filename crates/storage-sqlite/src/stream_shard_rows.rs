// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A shard row with a parent, for the tests of the callers above the storage
//! trait. Compiled only for this crate's tests and with the `test-hooks`
//! feature, which the engine's dev-dependency enables. ExtendDB writes no shard
//! with a parent itself, so a test of what `DescribeStream` answers for a
//! stream with children adds the rows here.

use extenddb_storage::error::StorageError;

use crate::store::SqliteEngine;

impl SqliteEngine {
    /// Insert the open shard `shard_id` with the parent `parent`, in the
    /// table of the existing shard `sibling`.
    ///
    /// # Errors
    ///
    /// `Internal` when `sibling` is not a shard or the insert fails.
    #[doc(hidden)]
    pub async fn insert_child_shard_for_tests(
        &self,
        sibling: &str,
        shard_id: &str,
        parent: &str,
    ) -> Result<(), StorageError> {
        let inserted = sqlx::query(
            "INSERT INTO stream_shards (shard_id, table_id, parent_shard_id, \
             starting_sequence_number) \
             SELECT ?, table_id, ?, starting_sequence_number FROM stream_shards \
             WHERE shard_id = ?",
        )
        .bind(shard_id)
        .bind(parent)
        .bind(sibling)
        .execute(&self.pool)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
        if inserted.rows_affected() == 1 {
            Ok(())
        } else {
            Err(StorageError::Internal(format!("no shard {sibling}")))
        }
    }

    /// Rename the shard `old` to `new`, to give a stream the long shard ids
    /// that releases before v0.1.14 wrote.
    ///
    /// # Errors
    ///
    /// `Internal` when `old` is not a shard or the update fails.
    #[doc(hidden)]
    pub async fn rename_shard_for_tests(&self, old: &str, new: &str) -> Result<(), StorageError> {
        let updated = sqlx::query("UPDATE stream_shards SET shard_id = ? WHERE shard_id = ?")
            .bind(new)
            .bind(old)
            .execute(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        if updated.rows_affected() == 1 {
            Ok(())
        } else {
            Err(StorageError::Internal(format!("no shard {old}")))
        }
    }

    /// Rename the `stream_shards` table away, so that every read of a shard
    /// fails as a storage fault.
    ///
    /// # Errors
    ///
    /// `Internal` when the rename fails.
    #[doc(hidden)]
    pub async fn break_shards_for_tests(&self) -> Result<(), StorageError> {
        sqlx::query("ALTER TABLE stream_shards RENAME TO stream_shards_gone")
            .execute(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        Ok(())
    }
}

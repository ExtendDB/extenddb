// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The tables this server is creating right now.
//!
//! CreateTable writes a table's catalog row after its index DDL, which takes
//! seconds for a table with a GSI. Until then no other request can see the table,
//! so a second CreateTable of the name, a DescribeTable or an UpdateTable would
//! meet "not found" (or queue behind the create lock) where the service answers
//! that the table is being created. This registry holds the description of each
//! table a CreateTable of this process is creating, for exactly that long: the
//! guard removes the entry when the call ends, by success, error or cancellation.
//!
//! It covers one server, which is the supported layout (one server for a
//! catalog); a second server still sees the table only once its row exists.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use extenddb_core::types::{TableDescription, TableStatus};
use extenddb_storage::error::StorageError;

use crate::engine::now_epoch_secs;

#[derive(Clone, Default)]
pub(crate) struct CreatingTables {
    inner: Arc<Mutex<HashMap<String, TableDescription>>>,
}

/// Removes a table from the registry when dropped.
pub(crate) struct CreatingGuard {
    inner: Arc<Mutex<HashMap<String, TableDescription>>>,
    key: String,
}

impl CreatingTables {
    /// Records `desc` as being created under `key` (the catalog key), or
    /// `TableAlreadyExists` when a create of the same key is already running.
    pub(crate) fn register(
        &self,
        key: &str,
        desc: &TableDescription,
    ) -> Result<CreatingGuard, StorageError> {
        let mut map = self.inner.lock().unwrap();
        if map.contains_key(key) {
            return Err(StorageError::TableAlreadyExists(desc.table_name.clone()));
        }
        map.insert(key.to_owned(), desc.clone());
        Ok(CreatingGuard {
            inner: Arc::clone(&self.inner),
            key: key.to_owned(),
        })
    }

    /// The description of the table being created under `key`, reported
    /// `CREATING`. Its creation time is the instant of the read: the table has
    /// no settled one until its row is written, and a request that arrives while
    /// the index DDL runs must still meet a table that is being created.
    pub(crate) fn describe(&self, key: &str) -> Option<TableDescription> {
        let mut desc = self.inner.lock().unwrap().get(key)?.clone();
        desc.table_status = TableStatus::Creating;
        desc.creation_date_time = Some(now_epoch_secs());
        Some(desc)
    }
}

impl Drop for CreatingGuard {
    fn drop(&mut self) {
        self.inner.lock().unwrap().remove(&self.key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn desc(name: &str) -> TableDescription {
        TableDescription {
            table_name: name.to_owned(),
            table_status: TableStatus::Active,
            creation_date_time: Some(1.0),
            ..Default::default()
        }
    }

    /// A second create of a name that is being created is refused at once, and the
    /// name is free again when the first call ends, by success, error or cancel.
    #[test]
    fn a_second_create_of_the_name_is_refused_until_the_first_ends() {
        let reg = CreatingTables::default();
        let guard = reg.register("a#t", &desc("t")).unwrap();
        assert!(matches!(
            reg.register("a#t", &desc("t")),
            Err(StorageError::TableAlreadyExists(n)) if n == "t"
        ));
        reg.register("a#other", &desc("other")).unwrap();
        drop(guard);
        reg.register("a#t", &desc("t")).unwrap();
    }

    /// While it is registered a table describes as CREATING, born now; once the
    /// call ends nothing describes.
    #[test]
    fn a_registered_table_describes_as_creating_and_is_gone_afterwards() {
        let reg = CreatingTables::default();
        assert!(reg.describe("a#t").is_none());
        let before = now_epoch_secs();
        let guard = reg.register("a#t", &desc("t")).unwrap();
        let d = reg.describe("a#t").unwrap();
        assert_eq!(d.table_status, TableStatus::Creating);
        assert!(d.creation_date_time.unwrap() >= before);
        drop(guard);
        assert!(reg.describe("a#t").is_none());
    }
}

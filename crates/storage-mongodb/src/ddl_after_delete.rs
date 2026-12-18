// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Collection DDL that a `DeleteTable` can overtake.
//!
//! A `DeleteTable` marks the table document `DELETING`, drops the data
//! collection, lists the table's index documents and drops their collections,
//! removes those index documents, and last removes the table document. Two
//! requests create a collection after a read of the table document: the TTL
//! index build of `UpdateTimeToLive`, and the GSI create of `UpdateTable`.
//! MongoDB creates a missing collection to hold an index, so when the delete's
//! drops run between that read and the build, the build creates the
//! collection again, and once the delete removes the table document nothing
//! names it.
//!
//! Each build here reads the table document again after its DDL, by table id.
//! If that read finds the document, not `DELETING`, the delete's mark comes
//! after the read, so its drops and its read of the index documents come
//! after the DDL and remove what the DDL made. If the read finds the document
//! `DELETING` or removed, the build removes what it made itself. Both drops
//! are idempotent, so a build and a delete that run side by side remove the
//! collection once between them. A table created into the same name has
//! another table id, so the read reports the old table as removed and the
//! drops touch only its collections.
//!
//! On the removal path every removal is attempted, and a failure is logged
//! with the name of what it left, so one failed step does not leave the rest.
//! A failed re-read removes nothing, since the table may still be live, and
//! is logged with the collection name. A process that stops between the DDL
//! and the re-read leaves the collection: nothing sweeps the data database.

use bson::{Document, doc};
use mongodb::IndexModel;
use mongodb::options::IndexOptions;

use extenddb_core::types::{AttributeDefinition, CreateGsiAction, TableDescription};
use extenddb_storage::error::StorageError;

use crate::MongoEngine;
use crate::data::data_collection_name;
use crate::data::stored::StoredDoc;

/// Where a test holds a build after its read of the table document, while it
/// runs a `DeleteTable` ([`test_hold`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HoldPoint {
    /// `create_ttl_index`, after its read, before `build_ttl_index`.
    TtlRead,
    /// The `UpdateTable` GSI create, after its describe, before
    /// `add_gsi_for_update`.
    GsiRead,
}

/// Hold the build of `table_name` at `point` when a test armed it. Outside
/// the crate's tests, nothing waits.
pub(crate) async fn test_hold(point: HoldPoint, table_name: &str) {
    #[cfg(test)]
    hold::at(point, table_name).await;
    #[cfg(not(test))]
    let _ = (point, table_name);
}

#[cfg(test)]
pub(crate) mod hold {
    use std::sync::Mutex;

    use tokio::sync::oneshot;

    use super::HoldPoint;

    type Armed = (
        HoldPoint,
        String,
        oneshot::Sender<()>,
        oneshot::Receiver<()>,
    );
    static ARMED: Mutex<Vec<Armed>> = Mutex::new(Vec::new());

    /// Arm a hold for the next build of `table_name` at `point`: the
    /// receiver fires once that build reaches it, and the build waits until
    /// the sender is used or dropped.
    pub(crate) fn arm(
        point: HoldPoint,
        table_name: &str,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached_tx, reached_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        ARMED
            .lock()
            .expect("holds")
            .push((point, table_name.to_owned(), reached_tx, release_rx));
        (reached_rx, release_tx)
    }

    static FAULTS: Mutex<Vec<(super::Removal, String)>> = Mutex::new(Vec::new());

    /// Make `step` of the next removal path of table `table_id` fail.
    pub(crate) fn fail(step: super::Removal, table_id: &str) {
        FAULTS
            .lock()
            .expect("faults")
            .push((step, table_id.to_owned()));
    }

    pub(super) fn take_fault(
        step: super::Removal,
        table_id: &str,
    ) -> Option<extenddb_storage::error::StorageError> {
        let mut faults = FAULTS.lock().expect("faults");
        let at = faults
            .iter()
            .position(|(s, id)| *s == step && id == table_id)?;
        faults.remove(at);
        Some(extenddb_storage::error::StorageError::Internal(format!(
            "injected {step:?} fault"
        )))
    }

    static REREAD_FAULTS: Mutex<Vec<String>> = Mutex::new(Vec::new());

    /// Make the next re-read of the document of table `table_id` fail.
    pub(crate) fn fail_reread(table_id: &str) {
        REREAD_FAULTS
            .lock()
            .expect("re-read faults")
            .push(table_id.to_owned());
    }

    pub(super) fn take_reread_fault(
        table_id: &str,
    ) -> Option<extenddb_storage::error::StorageError> {
        let mut faults = REREAD_FAULTS.lock().expect("re-read faults");
        let at = faults.iter().position(|id| id == table_id)?;
        faults.remove(at);
        Some(extenddb_storage::error::StorageError::Internal(
            "injected re-read fault".to_owned(),
        ))
    }

    pub(super) async fn at(point: HoldPoint, table_name: &str) {
        let armed = {
            let mut holds = ARMED.lock().expect("holds");
            holds
                .iter()
                .position(|(at, name, _, _)| *at == point && name == table_name)
                .map(|at| holds.remove(at))
        };
        if let Some((_, _, reached, release)) = armed {
            let _ = reached.send(());
            let _ = release.await;
        }
    }
}

/// A removal step of the GSI create's removal path ([`injected_fault`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Removal {
    /// The delete of the index document.
    IndexDocument,
    /// The drop of the index collection.
    IndexCollection,
}

/// The error a test armed for `step` of the build of table `table_id`, in
/// place of the step. Outside the crate's tests, none.
fn injected_fault(step: Removal, table_id: &str) -> Option<StorageError> {
    #[cfg(test)]
    return hold::take_fault(step, table_id);
    #[cfg(not(test))]
    {
        let _ = (step, table_id);
        None
    }
}

/// The error a test armed for the re-read of the document of table
/// `table_id`, in place of the read. Outside the crate's tests, none.
fn injected_reread_fault(table_id: &str) -> Option<StorageError> {
    #[cfg(test)]
    return hold::take_reread_fault(table_id);
    #[cfg(not(test))]
    {
        let _ = table_id;
        None
    }
}

/// How a table document a build read has gone since.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TableLeft {
    /// A `DeleteTable` has marked it and is dropping its collections.
    Deleting,
    /// No document with the table id is there: the delete has finished.
    Removed,
}

impl MongoEngine {
    /// Whether the document of table `table_id` is `DELETING` or removed.
    /// `None` when it is there in any other status.
    pub(crate) async fn table_left(
        &self,
        account_id: &str,
        table_name: &str,
        table_id: &str,
    ) -> Result<Option<TableLeft>, StorageError> {
        if let Some(e) = injected_reread_fault(table_id) {
            return Err(e);
        }
        let current = self
            .catalog_db
            .collection::<Document>("tables")
            .find_one(doc! {
                "_id": { "account_id": account_id, "table_name": table_name },
                "table_id": table_id,
            })
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        Ok(match current {
            None => Some(TableLeft::Removed),
            Some(d) if d.get_str("table_status").ok() == Some("DELETING") => {
                Some(TableLeft::Deleting)
            }
            Some(_) => None,
        })
    }

    /// [`Self::table_left`], logging `coll_name` when the read fails, since
    /// the caller then removes nothing.
    async fn table_left_or_log(
        &self,
        account_id: &str,
        table_name: &str,
        table_id: &str,
        coll_name: &str,
    ) -> Result<Option<TableLeft>, StorageError> {
        let left = self.table_left(account_id, table_name, table_id).await;
        if let Err(e) = &left {
            tracing::warn!(
                "the re-read of table {table_name} after building {coll_name} failed, \
                 so {coll_name} is kept: {e}"
            );
        }
        left
    }

    /// Build the TTL index on the data collection of table `table_id` and
    /// mark the document ready. A table that left during the build has the
    /// collection the build made dropped, and the build answers
    /// `TableNotActive`, which the engine logs as a deferred build.
    pub(crate) async fn build_ttl_index(
        &self,
        account_id: &str,
        table_name: &str,
        table_id: &str,
        ttl_attribute: &str,
    ) -> Result<(), StorageError> {
        let coll_name = data_collection_name(table_id);
        let data_coll = self.data_db.collection::<StoredDoc>(&coll_name);
        let index = IndexModel::builder()
            .keys(doc! { format!("item_data.{ttl_attribute}.N"): 1 })
            .options(
                IndexOptions::builder()
                    .name(format!("idx_ttl_{ttl_attribute}"))
                    .sparse(true)
                    .build(),
            )
            .build();
        // A build that fails can still have created the collection, so the
        // table is read again whether or not it succeeded.
        let built = data_coll.create_index(index).await;
        if self
            .table_left_or_log(account_id, table_name, table_id, &coll_name)
            .await?
            .is_some()
        {
            // The sweep's resume key needs no forgetting here: the sweep reads
            // only ACTIVE tables, and the delete forgets the key of this
            // collection when it drops it.
            if let Err(e) = self.drop_collection_if_exists(&coll_name).await {
                tracing::warn!("TTL build: {coll_name} of deleted table {table_name} left: {e}");
                return Err(e);
            }
            return Err(StorageError::TableNotActive(table_name.to_owned()));
        }
        built.map_err(|e| StorageError::Internal(format!("TTL index creation failed: {e}")))?;

        self.catalog_db
            .collection::<Document>("tables")
            .update_one(
                doc! {
                    "_id": { "account_id": account_id, "table_name": table_name },
                    "table_id": table_id,
                },
                doc! { "$set": { "ttl_index_ready": true } },
            )
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        Ok(())
    }

    /// Add GSI `create` to the table `desc` describes, `CREATING`, for the
    /// backfill worker in `ttl_worker.rs` to fill. A table that left during
    /// the add has the index document and the index collection removed, and
    /// the add answers as `UpdateTable` answers such a table.
    pub(crate) async fn add_gsi_for_update(
        &self,
        account_id: &str,
        desc: &TableDescription,
        create: &CreateGsiAction,
        attribute_definitions: &[AttributeDefinition],
    ) -> Result<(), StorageError> {
        let index_id = uuid::Uuid::new_v4().to_string();
        let key_schema_bson =
            bson::to_bson(&create.key_schema).map_err(|e| StorageError::Internal(e.to_string()))?;
        let projection_bson =
            bson::to_bson(&create.projection).map_err(|e| StorageError::Internal(e.to_string()))?;
        let pt_bson = create
            .provisioned_throughput
            .as_ref()
            .map(bson::to_bson)
            .transpose()
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        // Enter CREATING; the background gsi_backfill_worker in
        // ttl_worker.rs discovers this row, backfills the base table, and
        // flips the status to ACTIVE. Live writes during the backfill sync
        // through sync_indexes (upserts), so the eventual state is
        // convergent regardless of interleaving.
        let (_, gsi_warm_bson) = crate::warm_throughput::warm_record_bson_for_create(
            create.warm_throughput.as_ref(),
            self.control_plane_delay_seconds().await,
        )?;
        let index_key = doc! { "table_id": &desc.table_id, "index_name": &create.index_name };
        let index_doc = doc! {
            "_id": index_key.clone(),
            "index_id": &index_id,
            "index_type": "GSI",
            "key_schema": key_schema_bson,
            "projection": projection_bson,
            "index_status": "CREATING",
            "provisioned_throughput": pt_bson.unwrap_or(bson::Bson::Null),
            "warm_throughput": gsi_warm_bson,
        };
        let indexes_coll = self.catalog_db.collection::<Document>("indexes");
        indexes_coll.insert_one(index_doc).await.map_err(|e| {
            if e.to_string().contains("E11000") {
                StorageError::IndexAlreadyExists(create.index_name.clone())
            } else {
                StorageError::Internal(e.to_string())
            }
        })?;

        // Create the collection and its query indexes before the backfill
        // worker writes, so reads of the CREATING index do not scan it.
        let created = self
            .create_index_data_collection(
                &index_id,
                &create.key_schema,
                &desc.key_schema,
                attribute_definitions,
            )
            .await;
        let coll_name = data_collection_name(&index_id);
        if let Some(left) = self
            .table_left_or_log(account_id, &desc.table_name, &desc.table_id, &coll_name)
            .await?
        {
            // The GSI cache needs no change: this add sets it only on success,
            // and a DELETING or removed table serves no reads.
            let removed_doc = match injected_fault(Removal::IndexDocument, &desc.table_id) {
                Some(e) => Err(e),
                None => indexes_coll
                    .delete_one(doc! { "_id": index_key, "index_id": &index_id })
                    .await
                    .map(|_| ())
                    .map_err(|e| StorageError::Internal(e.to_string())),
            };
            let dropped = match injected_fault(Removal::IndexCollection, &desc.table_id) {
                Some(e) => Err(e),
                None => self.drop_index_collection(&index_id).await,
            };
            if let Err(e) = &removed_doc {
                tracing::warn!(
                    "GSI create: index document {index_id} of deleted table {} left: {e}",
                    desc.table_name
                );
            }
            if let Err(e) = &dropped {
                tracing::warn!(
                    "GSI create: {coll_name} of deleted table {} left: {e}",
                    desc.table_name
                );
            }
            removed_doc?;
            dropped?;
            return Err(match left {
                TableLeft::Deleting => StorageError::TableBeingDeleted(desc.table_name.clone()),
                TableLeft::Removed => StorageError::TableNotFound(desc.table_name.clone()),
            });
        }
        created?;

        self.gsi_cache_set(&desc.table_id, true);
        Ok(())
    }
}

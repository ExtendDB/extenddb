// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Index changes of one table that run at the same time.
//!
//! `update_table_impl` refuses an index Create naming an index of the table,
//! a Delete naming none, or a WarmThroughput Update naming none, before its
//! first write. It has no transaction around its writes, so that check is
//! only exact when no other request changes the index between the check and
//! the index write; otherwise the index write refuses after the table changes
//! of the request (on-demand ceilings, billing mode, class and the rest) are
//! stored, and DynamoDB applies none of a refused UpdateTable.
//!
//! An UpdateTable with `GlobalSecondaryIndexUpdates` therefore becomes a
//! holder of the table's claim once its own checks have passed, just before
//! its first write, and checks its indexes again under the claim: a document
//! in `index_update_claims` keyed by the table's id, whose `holders` lists
//! each running request with the index names it creates, deletes and updates.
//! A request that its own checks refuse never joins, so it never refuses
//! another. A request whose actions conflict with a live holder is refused
//! at once, before any write, with the answers
//! the service gives for an index change that is still in progress
//! (measured in us-east-1 on 28 Dec 2026): `ResourceInUseException`
//! `Attempt to change a resource which is still in use: Index is being
//! created.  Table: <t> Index: <n>` (or `deleted`) for the same index, and
//! `LimitExceededException` with [`ONLINE_INDEX_LIMIT`] for a Create or Delete
//! of another index while one is created or deleted. Two Updates do not
//! conflict, nor an Update and a Create or Delete of another index. These
//! answers cover requests that overlap a running one; a request sent after
//! the other returned gets the index check's answer.
//!
//! A holder's entry expires on the primary's clock (`$$NOW`) a [`LEASE`]
//! after its last renewal, and a task renews it every [`RENEW_EVERY`] while
//! the request runs, as the migration lock does (`migrations/locks.rs`). An
//! entry whose process stopped is ignored once it expires, and a TTL index on
//! the document's `expires_at` removes documents whose holders all expired.
//! The entry is removed when the request returns, and by a task spawned when
//! the request is dropped.

use std::collections::HashSet;
use std::sync::Mutex;
use std::time::Duration;

use extenddb_core::types::{ONLINE_INDEX_LIMIT, TableDescription, UpdateTableInput};
use extenddb_storage::error::StorageError;
use mongodb::bson::{Bson, Document, doc};
use mongodb::options::{IndexOptions, ReturnDocument};
use mongodb::{Collection, IndexModel};
use tokio::task::JoinHandle;

use crate::MongoEngine;

/// The catalog collection of the claims.
pub(crate) const CLAIMS: &str = "index_update_claims";

/// How long a holder's entry lives after its last renewal.
pub(crate) const LEASE: Duration = Duration::from_secs(30);

/// How often a running request renews its entry.
pub(crate) const RENEW_EVERY: Duration = Duration::from_secs(5);

/// The catalogs whose claims collection has its TTL index, in this process.
static TTL_ENSURED: Mutex<Option<HashSet<String>>> = Mutex::new(None);

/// The index names a request creates, deletes and updates, in request order.
#[derive(Debug, Default, Clone)]
pub(crate) struct IndexActions {
    pub(crate) creates: Vec<String>,
    pub(crate) deletes: Vec<String>,
    pub(crate) updates: Vec<String>,
}

impl IndexActions {
    pub(crate) fn of(input: &UpdateTableInput) -> Self {
        let mut actions = Self::default();
        for u in input.global_secondary_index_updates.iter().flatten() {
            if let Some(c) = &u.create {
                actions.creates.push(c.index_name.clone());
            }
            if let Some(d) = &u.delete {
                actions.deletes.push(d.index_name.clone());
            }
            if let Some(x) = &u.update {
                actions.updates.push(x.index_name.clone());
            }
        }
        actions
    }

    fn is_empty(&self) -> bool {
        self.creates.is_empty() && self.deletes.is_empty() && self.updates.is_empty()
    }

    fn changes(&self) -> Vec<String> {
        self.creates.iter().chain(&self.deletes).cloned().collect()
    }

    fn all(&self) -> Vec<String> {
        self.changes()
            .into_iter()
            .chain(self.updates.clone())
            .collect()
    }
}

/// The refusal of `ours` on `table_name` by the live `holders` it conflicts
/// with.
fn refusal(table_name: &str, ours: &IndexActions, holders: &[Document]) -> StorageError {
    let names = |h: &Document, field: &str| -> Vec<String> {
        h.get_array(field)
            .map(|a| {
                a.iter()
                    .filter_map(|b| b.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default()
    };
    let in_use = |state: &str, name: &str| {
        StorageError::IndexesInUse(format!(
            "Attempt to change a resource which is still in use: Index is being {state}.  \
             Table: {table_name} Index: {name}"
        ))
    };
    for name in ours.all() {
        for h in holders {
            if names(h, "creates").contains(&name) {
                return in_use("created", &name);
            }
            if names(h, "deletes").contains(&name) {
                return in_use("deleted", &name);
            }
        }
    }
    for name in ours.changes() {
        if holders.iter().any(|h| names(h, "updates").contains(&name)) {
            return in_use("updated", &name);
        }
    }
    StorageError::LimitExceeded(ONLINE_INDEX_LIMIT.to_owned())
}

/// The expiry of an entry written now: the primary's clock plus the lease.
fn lease_now() -> Document {
    #[allow(clippy::cast_possible_truncation)]
    let millis = LEASE.as_millis() as i64;
    doc! { "$add": ["$$NOW", millis] }
}

/// The pipeline stage that sets the document's `expires_at` to its latest
/// holder's, which the TTL index reads, or to now when no holder is left, so
/// a document whose last removal stopped halfway is still removed.
fn latest_expiry() -> Document {
    doc! { "$set": { "expires_at": { "$ifNull": [{ "$max": "$holders.expires_at" }, "$$NOW"] } } }
}

/// The `_id` of a table's claim document: the table's id, so a table
/// created again under the name never sees the old one's claim.
pub(crate) fn claim_key(table_doc: &Document) -> Result<&str, StorageError> {
    table_doc
        .get_str("table_id")
        .map_err(|_| StorageError::Internal("missing table_id".to_owned()))
}

/// A holder's entry, from creation to its release. Built before the claim
/// is sent, so a request dropped while the claim is in flight still removes
/// its entry; `released` is set only once the removal has answered.
pub(crate) struct IndexUpdateClaim {
    claims: Collection<Document>,
    table_id: String,
    token: String,
    renewal: Option<JoinHandle<()>>,
    released: bool,
}

impl IndexUpdateClaim {
    fn new(claims: Collection<Document>, table_id: &str) -> Self {
        Self {
            claims,
            table_id: table_id.to_owned(),
            token: uuid::Uuid::new_v4().to_string(),
            renewal: None,
            released: false,
        }
    }

    /// Remove this holder's entry, then the document if no holder is left.
    async fn remove(
        claims: &Collection<Document>,
        table_id: &str,
        token: &str,
    ) -> mongodb::error::Result<()> {
        claims
            .update_one(
                doc! { "_id": table_id },
                vec![
                    doc! { "$set": { "holders": { "$filter": {
                        "input": { "$ifNull": ["$holders", []] },
                        "as": "h",
                        "cond": { "$ne": ["$$h.token", token] },
                    } } } },
                    latest_expiry(),
                ],
            )
            .await?;
        claims
            .delete_one(doc! { "_id": table_id, "holders": { "$size": 0 } })
            .await?;
        Ok(())
    }

    /// Stop renewing and remove the entry. A removal that fails leaves the
    /// entry to expire.
    pub(crate) async fn release(mut self) {
        if let Some(renewal) = self.renewal.take() {
            renewal.abort();
        }
        if Self::remove(&self.claims, &self.table_id, &self.token)
            .await
            .is_ok()
        {
            self.released = true;
        }
    }

    /// Renew the entry every [`RENEW_EVERY`] until aborted or lost.
    fn start_renewal(&mut self) {
        let claims = self.claims.clone();
        let table_id = self.table_id.clone();
        let token = self.token.clone();
        self.renewal = Some(tokio::spawn(async move {
            loop {
                tokio::time::sleep(RENEW_EVERY).await;
                let renewed = claims
                    .update_one(
                        doc! { "_id": &table_id, "holders.token": &token },
                        vec![
                            doc! { "$set": { "holders": { "$map": {
                                "input": "$holders",
                                "as": "h",
                                "in": { "$cond": [
                                    { "$eq": ["$$h.token", &token] },
                                    { "$mergeObjects": ["$$h", { "expires_at": lease_now() }] },
                                    "$$h",
                                ] },
                            } } } },
                            latest_expiry(),
                        ],
                    )
                    .await;
                if !matches!(&renewed, Ok(r) if r.matched_count == 1) {
                    tracing::warn!(
                        table_id = %table_id,
                        "the index change claim of a running UpdateTable could not be renewed"
                    );
                    if renewed.is_ok() {
                        return;
                    }
                }
            }
        }));
    }
}

impl Drop for IndexUpdateClaim {
    fn drop(&mut self) {
        if let Some(renewal) = self.renewal.take() {
            renewal.abort();
        }
        if self.released {
            return;
        }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let claims = self.claims.clone();
            let table_id = self.table_id.clone();
            let token = std::mem::take(&mut self.token);
            runtime.spawn(async move {
                let _ = Self::remove(&claims, &table_id, &token).await;
                // A claim still in flight when the request was dropped can
                // land after the first removal.
                tokio::time::sleep(Duration::from_secs(2)).await;
                let _ = Self::remove(&claims, &table_id, &token).await;
            });
        }
    }
}

impl MongoEngine {
    /// `update_table_impl`, releasing the table's claim it took, if any.
    pub(crate) async fn update_table_claimed(
        &self,
        account_id: &str,
        input: UpdateTableInput,
    ) -> Result<TableDescription, StorageError> {
        let mut claim = None;
        let result = self.update_table_impl(account_id, input, &mut claim).await;
        if let Some(claim) = claim {
            claim.release().await;
        }
        result
    }

    /// For a request with index actions whose own checks have passed: join
    /// the table's claim into `slot`, then check the index set again, now
    /// that no other UpdateTable can change these indexes. A table deleted
    /// and created again under the name since `table_doc` was read is
    /// answered as the deleted table, `ResourceNotFoundException`, as
    /// `require_active_table` answers a table that is gone: the claim is on
    /// the old table's id and covers no request on the new one.
    pub(crate) async fn hold_index_claim(
        &self,
        table_doc: &Document,
        input: &UpdateTableInput,
        slot: &mut Option<IndexUpdateClaim>,
    ) -> Result<(), StorageError> {
        let actions = IndexActions::of(input);
        if actions.is_empty() {
            return Ok(());
        }
        let claim = self
            .claim_index_updates(claim_key(table_doc)?, &input.table_name, &actions)
            .await?;
        *slot = Some(claim);
        let current = self
            .catalog_db
            .collection::<Document>("tables")
            .find_one(doc! { "_id": table_doc.get("_id").cloned().unwrap_or(Bson::Null) })
            .await
            .map_err(|e| crate::error_class::catalog_read_err(&e))?;
        if current.as_ref().and_then(|d| d.get_str("table_id").ok()) != Some(claim_key(table_doc)?)
        {
            return Err(StorageError::TableNotFound(input.table_name.clone()));
        }
        self.check_index_updates(table_doc, input).await
    }

    /// Refuse an index Create naming an index of the table, or a Delete or a
    /// WarmThroughput Update naming none, in request order.
    pub(crate) async fn check_index_updates(
        &self,
        table_doc: &Document,
        input: &UpdateTableInput,
    ) -> Result<(), StorageError> {
        let Some(updates) = &input.global_secondary_index_updates else {
            return Ok(());
        };
        let table_id = claim_key(table_doc)?;
        for update in updates {
            let (name, deletes) = match (&update.create, &update.delete) {
                (Some(create), _) => (&create.index_name, false),
                (None, Some(delete)) => (&delete.index_name, true),
                // A WarmThroughput Update's index must exist: its write
                // refuses a missing one after the table writes.
                (None, None) => match &update.update {
                    Some(u) if u.warm_throughput.is_some() => (&u.index_name, true),
                    _ => continue,
                },
            };
            let exists = match self.index_info_by_table_id_impl(table_id, name).await {
                Ok(_) => true,
                Err(StorageError::IndexNotFound(_)) => false,
                Err(e) => return Err(e),
            };
            match (deletes, exists) {
                (true, false) => return Err(StorageError::IndexNotFound(name.clone())),
                (false, true) => return Err(StorageError::IndexAlreadyExists(name.clone())),
                _ => {}
            }
        }
        Ok(())
    }

    /// Join the holders of table `table_id`'s claim with `actions`, or refuse
    /// at once when a live holder's actions conflict with them.
    pub(crate) async fn claim_index_updates(
        &self,
        table_id: &str,
        table_name: &str,
        actions: &IndexActions,
    ) -> Result<IndexUpdateClaim, StorageError> {
        let claims = self.catalog_db.collection::<Document>(CLAIMS);
        self.ensure_claims_ttl(&claims).await;
        let mut claim = IndexUpdateClaim::new(claims.clone(), table_id);
        let strings = |v: &[String]| v.iter().map(|s| Bson::from(s.as_str())).collect::<Vec<_>>();
        // An array in an expression is an argument list, so the name lists
        // go in as literals.
        let literal = |v: &[Bson]| Bson::from(doc! { "$literal": v.to_vec() });
        let (creates, deletes, updates) = (
            strings(&actions.creates),
            strings(&actions.deletes),
            strings(&actions.updates),
        );
        let changes: Vec<Bson> = creates.iter().chain(&deletes).cloned().collect();
        let size = |e: Bson| doc! { "$gt": [{ "$size": e }, 0] };
        let conflicts = doc! { "$or": [
            { "$and": [
                size(literal(&changes)),
                size(Bson::from(doc! { "$concatArrays": ["$$h.creates", "$$h.deletes"] })),
            ] },
            size(Bson::from(doc! { "$setIntersection": [
                { "$concatArrays": ["$$h.creates", "$$h.deletes"] },
                literal(&updates),
            ] })),
            size(Bson::from(doc! { "$setIntersection": ["$$h.updates", literal(&changes)] })),
        ] };
        let entry = doc! {
            "token": &claim.token,
            "creates": literal(&creates),
            "deletes": literal(&deletes),
            "updates": literal(&updates),
            "expires_at": lease_now(),
        };
        let pipeline = vec![
            doc! { "$set": { "holders": { "$filter": {
                "input": { "$ifNull": ["$holders", []] },
                "as": "h",
                "cond": { "$gt": ["$$h.expires_at", "$$NOW"] },
            } } } },
            doc! { "$set": { "free": { "$not": [{ "$anyElementTrue": [{ "$map": {
                "input": "$holders", "as": "h", "in": conflicts,
            } }] }] } } },
            doc! { "$set": { "holders": { "$cond": [
                "$free", { "$concatArrays": ["$holders", [entry]] }, "$holders",
            ] } } },
            doc! { "$unset": "free" },
            latest_expiry(),
        ];
        // Two upserts of a missing document at once: the server retries the
        // one that fails on `_id` (an equality match on a unique index).
        let after = claims
            .find_one_and_update(doc! { "_id": table_id }, pipeline)
            .upsert(true)
            .return_document(ReturnDocument::After)
            .await
            .map_err(|e| crate::error_class::catalog_read_err(&e))?;
        let holders: Vec<Document> = after
            .as_ref()
            .and_then(|d| d.get_array("holders").ok())
            .map(|a| a.iter().filter_map(|b| b.as_document().cloned()).collect())
            .unwrap_or_default();
        if holders
            .iter()
            .any(|h| h.get_str("token") == Ok(claim.token.as_str()))
        {
            claim.start_renewal();
            Ok(claim)
        } else {
            claim.released = true;
            Err(refusal(table_name, actions, &holders))
        }
    }

    /// Create the TTL index of the claims collection, tried once per catalog
    /// in this process. A failure is logged once; the claims work without it.
    async fn ensure_claims_ttl(&self, claims: &Collection<Document>) {
        let name = self.catalog_db.name().to_owned();
        let first = TTL_ENSURED
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_insert_with(HashSet::new)
            .insert(name);
        if !first {
            return;
        }
        let model = IndexModel::builder()
            .keys(doc! { "expires_at": 1 })
            .options(IndexOptions::builder().expire_after(Duration::ZERO).build())
            .build();
        if let Err(e) = claims.create_index(model).await {
            tracing::warn!(error = %e, "could not create the TTL index of index_update_claims");
        }
    }
}

#[cfg(test)]
#[path = "index_update_claim_tests.rs"]
mod tests;

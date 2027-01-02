// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The catalog check a sessionless write makes after it lands.
//!
//! The sessionless write paths (an unconditional `PutItem` or `DeleteItem`,
//! the native `UpdateItem`, and the pushdown conditional update and delete)
//! skip index maintenance when the per-process index cache says the table
//! has no indexes. That cache is per process: when another ExtendDB instance
//! on the same catalog adds a GSI, this process keeps the "no indexes" entry
//! until it expires, and a write it routes through a sessionless path in
//! that time writes no index entry and leaves a stale one in place.
//!
//! After every such write lands, [`MongoEngine::recheck_indexes_after_write`]
//! reads the table's index rows from the primary. The order of the two
//! operations is what makes the check complete. The write is applied on the
//! primary before the check is sent, and the check reads the primary at read
//! concern `local`, so if the check finds no index row, the row was inserted
//! after the write. The backfill of that index reads the base collection only
//! after it has found the row at read concern `majority`, so the row is
//! majority committed when the backfill reads, and so is the write, which is
//! ahead of the row in the oplog: the backfill sees the write. If the check
//! finds an index row, the index may already have been backfilled past the
//! item, so the write repairs the item's index entries itself, in a
//! transaction, from the item as it is now, and marks the table as having
//! indexes so later writes take the transaction path.
//!
//! The process can stop between a write and its check. The index's reconcile
//! pass (`data_engine::index_reconcile`) repairs such a write, so an error in
//! the check or the repair is logged and the write, which has landed, is
//! answered as the success it is: an error would invite a retry, and a
//! retried `ADD` applies twice.
//!
//! The entries are typed from the attribute definitions in the index rows the
//! check reads (`key_attribute_definitions`, which UpdateTable writes), not
//! from the caller's table key info, which comes from a per-process cache and
//! can predate the index. An item whose index key is not of the declared
//! scalar type, or is empty, gets no entry and is not an error: the write was
//! accepted before any index check could see the index, as DynamoDB accepts
//! such a write in the first moments after UpdateTable adds the index and
//! leaves it out of the index. An item whose key the index cannot hold (a
//! number sort key of more than 34 significant digits, which a write on an
//! instance that knows of the index refuses) is left out of that index with a
//! warning, and the other indexes are repaired.

use bson::{Bson, Document, doc};
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, Item, KeySchemaElement, Projection, ProjectionType,
    ScalarAttributeType, TableKeyInfo,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{composite_pk_to_text, sk_info};

use super::{
    CONTENTION_RETRY_ATTEMPTS, CommitOutcome, TxErr, backoff_sleep, contention_clock_start,
    contention_deadline_passed, item_has_index_keys, project_item,
};
use crate::MongoEngine;
use crate::data::{
    data_collection_name, document_to_item, index_document, index_entry_filter, insert_typed_sk,
    pk_filter, sk_suffix,
};

/// What a sessionless write knows of the item it replaced or removed.
pub(crate) enum PriorImage<'a> {
    /// The write returned the item it replaced or removed, or `None` when
    /// the key held no item.
    Known(Option<&'a Item>),
    /// The write returned only the new item. These are the top-level
    /// attributes it set, removed or added to; an index whose key names none
    /// of them kept its key, so its entry is the one the new item writes.
    Changed(Vec<String>),
}

/// The filter that selects every index row of `table_id` in the catalog's
/// `indexes` collection.
///
/// An index row's `_id` is the document `{ table_id, index_name }`, always
/// written in that order. Documents compare field by field, and a document
/// that is a prefix of another sorts first, so the rows of one table are
/// exactly the `_id`s above `{ table_id }` and below
/// `{ table_id, index_name: MaxKey }`. The range is a bounded scan of the
/// `_id` index; a filter on `_id.table_id` reads every index row of every
/// table.
pub(crate) fn index_rows_filter(table_id: &str) -> Document {
    doc! {
        "_id": {
            "$gt": { "table_id": table_id },
            "$lt": { "table_id": table_id, "index_name": Bson::MaxKey },
        }
    }
}

/// The parts of an index row that index maintenance needs.
pub(crate) struct IndexRow {
    pub(crate) index_name: String,
    pub(crate) index_id: String,
    pub(crate) key_schema: Vec<KeySchemaElement>,
    pub(crate) projection: Projection,
    /// The types of the index's key attributes as the row records them;
    /// `None` for a row written without them (CreateTable, restore, and
    /// releases before this field).
    pub(crate) key_definitions: Option<Vec<AttributeDefinition>>,
}

impl IndexRow {
    /// Parse a catalog index row; `None` for a row without an `index_id` or
    /// `key_schema`, which index maintenance has always skipped.
    pub(crate) fn parse(row: &Document) -> Option<Self> {
        let index_id = row.get_str("index_id").ok()?.to_owned();
        let key_schema = bson::from_bson(row.get("key_schema")?.clone()).unwrap_or_default();
        let index_name = row
            .get_document("_id")
            .ok()
            .and_then(|id| id.get_str("index_name").ok())
            .unwrap_or(&index_id)
            .to_owned();
        let projection = row
            .get("projection")
            .and_then(|p| bson::from_bson(p.clone()).ok())
            .unwrap_or(Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            });
        let key_definitions = row
            .get("key_attribute_definitions")
            .and_then(|d| bson::from_bson(d.clone()).ok());
        Some(Self {
            index_name,
            index_id,
            key_schema,
            projection,
            key_definitions,
        })
    }
}

/// The definitions of the attributes in `key_schema`, from `definitions`.
pub(crate) fn key_definitions(
    key_schema: &[KeySchemaElement],
    definitions: &[AttributeDefinition],
) -> Vec<AttributeDefinition> {
    definitions
        .iter()
        .filter(|d| {
            key_schema
                .iter()
                .any(|k| k.attribute_name == d.attribute_name)
        })
        .cloned()
        .collect()
}

/// Attribute definitions for the entries of `rows`: each row's own key
/// definitions first, then each of `fallbacks` in turn for any attribute not
/// yet defined.
/// The second value says whether every key attribute of every row has a
/// definition.
fn merge_definitions(
    rows: &[IndexRow],
    fallbacks: &[&[AttributeDefinition]],
) -> (Vec<AttributeDefinition>, bool) {
    let mut out: Vec<AttributeDefinition> = Vec::new();
    let sources = rows
        .iter()
        .filter_map(|r| r.key_definitions.as_deref())
        .chain(fallbacks.iter().copied());
    for source in sources {
        for d in source {
            if !out.iter().any(|o| o.attribute_name == d.attribute_name) {
                out.push(d.clone());
            }
        }
    }
    let complete = rows.iter().all(|r| {
        r.key_schema
            .iter()
            .all(|k| out.iter().any(|d| d.attribute_name == k.attribute_name))
    });
    (out, complete)
}

/// Whether `item` has an entry in an index keyed by `key_schema`: every key
/// attribute is present, a scalar of its declared type, and not empty. An
/// item that fails this has no entry, as the backfill gives it none.
///
/// A key attribute that `definitions` does not declare is checked as the
/// backfill and the index key checks treat it: any non-empty scalar is
/// indexed, under the type it has. Only a declared type can make a value the
/// wrong type.
pub(crate) fn indexable(
    item: &Item,
    key_schema: &[KeySchemaElement],
    definitions: &[AttributeDefinition],
) -> bool {
    key_schema.iter().all(|k| {
        let declared = definitions
            .iter()
            .find(|d| d.attribute_name == k.attribute_name)
            .map(|d| d.attribute_type);
        match (item.get(&k.attribute_name), declared) {
            (Some(AttributeValue::S(s)), Some(ScalarAttributeType::S) | None) => !s.is_empty(),
            (Some(AttributeValue::N(_)), Some(ScalarAttributeType::N) | None) => true,
            (Some(AttributeValue::B(b)), Some(ScalarAttributeType::B) | None) => !b.is_empty(),
            _ => false,
        }
    })
}

/// The filter that selects every entry of the base item at `key` in an index
/// collection, whatever its index key.
pub(crate) fn base_key_filter(
    key: &Item,
    key_info: &TableKeyInfo,
) -> Result<Document, StorageError> {
    let mut filter = doc! { "base_pk": composite_pk_to_text(key, &key_info.key_schema)? };
    if let Some((sk_name, sk_type)) = sk_info(&key_info.key_schema, &key_info.attribute_definitions)
        && let Some(sk_value) = key.get(sk_name)
    {
        let field = format!("base_sk_{}", sk_suffix(sk_type));
        insert_typed_sk(&mut filter, &field, sk_type, sk_value)?;
    }
    Ok(filter)
}

impl MongoEngine {
    /// The attribute definitions to type the entries of `rows` with: the
    /// rows' own, then `key_info`'s. A row without its own (one CreateTable
    /// or a restore wrote, which `key_info` describes as it was created with
    /// the table) is typed from `key_info`; when neither defines one of a
    /// row's key attributes, the table row is read from the catalog, in
    /// `session` when one is given.
    pub(crate) async fn index_definitions(
        &self,
        key_info: &TableKeyInfo,
        rows: &[IndexRow],
        session: Option<&mut mongodb::ClientSession>,
    ) -> Result<Vec<AttributeDefinition>, mongodb::error::Error> {
        let (merged, complete) = merge_definitions(rows, &[&key_info.attribute_definitions]);
        if complete {
            return Ok(merged);
        }
        let tables = self.catalog_db.collection::<Document>("tables");
        let find = tables
            .find_one(doc! { "table_id": &key_info.table_id })
            .projection(doc! { "attribute_definitions": 1 });
        let table = match session {
            Some(session) => find.session(session).await?,
            None => find.await?,
        };
        let table_definitions: Vec<AttributeDefinition> = table
            .as_ref()
            .and_then(|t| t.get("attribute_definitions"))
            .and_then(|d| bson::from_bson(d.clone()).ok())
            .unwrap_or_default();
        Ok(merge_definitions(rows, &[&table_definitions, &key_info.attribute_definitions]).0)
    }

    /// After a sessionless write of the item at `key` has landed, make sure
    /// no index of the table is left without the write: read the table's
    /// index rows from the primary, and if there are any, repair the item's
    /// entries in every index and record that the table has indexes. A
    /// failure is logged, not returned (see the module documentation).
    pub(crate) async fn recheck_indexes_after_write(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        prior: PriorImage<'_>,
    ) {
        if let Err(error) = self.recheck_and_repair(key_info, key, &prior).await {
            tracing::warn!(
                table_id = %key_info.table_id,
                error = %error,
                "index check after a write failed; the write stands and the index's \
                 reconcile pass repairs its entries"
            );
        }
    }

    async fn recheck_and_repair(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        prior: &PriorImage<'_>,
    ) -> Result<(), StorageError> {
        // The catalog handle reads the primary at read concern `local`
        // (`catalog_database_named`), which the ordering argument above needs.
        let row = self
            .catalog_db
            .collection::<Document>("indexes")
            .find_one(index_rows_filter(&key_info.table_id))
            .projection(doc! { "_id": 1 })
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        if row.is_none() {
            return Ok(());
        }
        self.gsi_cache_set(&key_info.table_id, true);
        self.repair_index_entries(key_info, key, prior).await
    }

    /// Rewrite the index entries of the item at `key` from the item as it is
    /// now, in one transaction that also writes the base document, so a
    /// concurrent write of the item serializes with the repair.
    async fn repair_index_entries(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        prior: &PriorImage<'_>,
    ) -> Result<(), StorageError> {
        let base_coll = self
            .data_db
            .collection::<Document>(&data_collection_name(&key_info.table_id));
        let key_filter = pk_filter(key, &key_info.key_schema, &key_info.attribute_definitions)?;
        let base_entries = base_key_filter(key, key_info)?;
        let indexes = self.catalog_db.collection::<Document>("indexes");
        let mut session = self
            .client
            .start_session()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let tx_options = self.write_transaction_options();
        let started = contention_clock_start();
        let mut last_cause = String::new();

        for attempt in 0..CONTENTION_RETRY_ATTEMPTS {
            if contention_deadline_passed(attempt, started, self.contention_deadline) {
                return Err(crate::write_conflict::contention_deadline_exhausted(
                    "index repair",
                    self.contention_deadline,
                    &last_cause,
                ));
            }
            session
                .start_transaction()
                .with_options(tx_options.clone())
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            let attempt_res: Result<(), TxErr> = async {
                let mut rows = Vec::new();
                let mut cursor = indexes
                    .find(index_rows_filter(&key_info.table_id))
                    .session(&mut session)
                    .await
                    .map_err(TxErr::from)?;
                while let Some(row) = cursor
                    .next(&mut session)
                    .await
                    .transpose()
                    .map_err(TxErr::from)?
                {
                    rows.extend(IndexRow::parse(&row));
                }
                drop(cursor);
                let definitions = self
                    .index_definitions(key_info, &rows, Some(&mut session))
                    .await
                    .map_err(TxErr::from)?;

                let current_doc = base_coll
                    .find_one(key_filter.clone())
                    .session(&mut session)
                    .await
                    .map_err(TxErr::from)?;
                let current = current_doc.as_ref().map(document_to_item).transpose()?;
                #[cfg(test)]
                hold_repair(&key_info.table_id).await;
                if let Some(doc) = &current_doc {
                    // Write the base document, leaving it as it was, so a
                    // write of the item that commits after this transaction
                    // read it conflicts with the repair.
                    let id = doc.get("_id").cloned().unwrap_or(Bson::Null);
                    let token = uuid::Uuid::new_v4().to_string();
                    base_coll
                        .update_one(
                            doc! { "_id": &id },
                            doc! { "$set": { "_index_repair_guard": &token } },
                        )
                        .session(&mut session)
                        .await
                        .map_err(TxErr::from)?;
                    base_coll
                        .update_one(
                            doc! { "_id": &id },
                            doc! { "$unset": { "_index_repair_guard": "" } },
                        )
                        .session(&mut session)
                        .await
                        .map_err(TxErr::from)?;
                }

                for row in &rows {
                    self.repair_one_index(
                        key_info,
                        row,
                        &definitions,
                        prior,
                        current.as_ref(),
                        &base_entries,
                        &mut session,
                    )
                    .await?;
                }
                Ok(())
            }
            .await;

            match attempt_res {
                Ok(()) => match self.commit_write_transaction(&mut session, None).await? {
                    CommitOutcome::Committed => return Ok(()),
                    CommitOutcome::RerunBody(cause) => {
                        last_cause =
                            crate::write_conflict::retrying("index repair", attempt, cause);
                        backoff_sleep(attempt).await;
                    }
                },
                Err(TxErr::Transient(cause)) => {
                    last_cause = crate::write_conflict::retrying("index repair", attempt, cause);
                    let _ = session.abort_transaction().await;
                    backoff_sleep(attempt).await;
                }
                Err(TxErr::Fatal(e)) => {
                    let _ = session.abort_transaction().await;
                    return Err(e);
                }
            }
        }

        Err(crate::write_conflict::retry_budget_exhausted(
            "index repair",
            CONTENTION_RETRY_ATTEMPTS,
            &last_cause,
        ))
    }

    /// Remove the entries of one index that the prior item may have left, and
    /// write the entry of the current item, inside the repair transaction.
    #[allow(clippy::too_many_arguments)]
    async fn repair_one_index(
        &self,
        key_info: &TableKeyInfo,
        row: &IndexRow,
        definitions: &[AttributeDefinition],
        prior: &PriorImage<'_>,
        current: Option<&Item>,
        base_entries: &Document,
        session: &mut mongodb::ClientSession,
    ) -> Result<(), TxErr> {
        let idx_coll = self
            .data_db
            .collection::<Document>(&data_collection_name(&row.index_id));
        let entry_filter = |item: &Item| {
            let projected =
                project_item(item, &row.key_schema, &key_info.key_schema, &row.projection);
            index_entry_filter(
                &projected,
                &row.key_schema,
                &key_info.key_schema,
                definitions,
            )
        };

        // The stale entry: the prior item's, when the write returned it, or
        // any entry of the base key, when the write changed an attribute of
        // this index's key and returned only the new item. A prior item whose
        // key cannot be indexed has no entry.
        let stale = match prior {
            PriorImage::Known(Some(old)) if indexable(old, &row.key_schema, definitions) => {
                Some(entry_filter(old).unwrap_or_else(|_| base_entries.clone()))
            }
            PriorImage::Known(_) => None,
            PriorImage::Changed(names) => row
                .key_schema
                .iter()
                .any(|k| names.contains(&k.attribute_name))
                .then(|| base_entries.clone()),
        };
        if let Some(filter) = stale {
            idx_coll
                .delete_many(filter)
                .session(&mut *session)
                .await
                .map_err(TxErr::from)?;
        }

        let Some(item) = current.filter(|item| item_has_index_keys(item, &row.key_schema)) else {
            return Ok(());
        };
        let entry = indexable(item, &row.key_schema, definitions)
            .then(|| {
                let projected =
                    project_item(item, &row.key_schema, &key_info.key_schema, &row.projection);
                index_document(
                    &projected,
                    &row.key_schema,
                    &key_info.key_schema,
                    definitions,
                )
                .and_then(|entry| Ok((entry_filter(item)?, entry)))
            })
            .transpose();
        let (filter, entry) = match entry {
            Ok(Some(pair)) => pair,
            Ok(None) => {
                tracing::debug!(
                    index_id = %row.index_id,
                    "index repair: the item's index key is not of its declared type, or is \
                     empty; it has no entry"
                );
                return Ok(());
            }
            // The write has landed, and an instance that knew of the index
            // would have refused it. The item is left out of this index, and
            // the repair goes on with the table's other indexes.
            Err(StorageError::Validation(error)) => {
                tracing::warn!(
                    index_id = %row.index_id,
                    error = %error,
                    "index repair: the item's index key cannot be held by the index; the item \
                     is stored and has no entry in it"
                );
                return Ok(());
            }
            Err(error) => return Err(TxErr::Fatal(error)),
        };
        idx_coll
            .replace_one(filter, entry)
            .upsert(true)
            .session(&mut *session)
            .await
            .map_err(TxErr::from)?;
        Ok(())
    }
}

/// A pause inside the repair transaction (and the reconcile pass's), after
/// it has read the item and before it writes the base document, for a test
/// that races a write of the item with the repair. Registered per table, so other tests are unaffected.
#[cfg(test)]
pub(crate) static REPAIR_HOLDS: std::sync::LazyLock<
    dashmap::DashMap<String, std::sync::Arc<RepairHold>>,
> = std::sync::LazyLock::new(dashmap::DashMap::new);

/// The two sides of a [`REPAIR_HOLDS`] pause: the repair signals `reached`
/// and waits for `release`, once.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct RepairHold {
    pub(crate) reached: tokio::sync::Notify,
    pub(crate) release: tokio::sync::Notify,
}

#[cfg(test)]
pub(crate) async fn hold_repair(table_id: &str) {
    let hold = REPAIR_HOLDS.remove(table_id).map(|(_, hold)| hold);
    if let Some(hold) = hold {
        hold.reached.notify_one();
        hold.release.notified().await;
    }
}

#[cfg(test)]
mod indexable_tests {
    use super::indexable;
    use extenddb_core::types::{
        AttributeDefinition, AttributeValue, Item, KeySchemaElement, KeyType, ScalarAttributeType,
    };

    fn gk_schema() -> Vec<KeySchemaElement> {
        vec![KeySchemaElement {
            attribute_name: "gk".to_owned(),
            key_type: KeyType::Hash,
        }]
    }

    fn with_gk(value: AttributeValue) -> Item {
        Item::from([
            ("pk".to_owned(), AttributeValue::S("p".to_owned())),
            ("gk".to_owned(), value),
        ])
    }

    /// With no definition of the key attribute, a non-empty scalar is
    /// indexed and an empty or non-scalar value is not, as the backfill
    /// indexes it. The index key checks do not type-check such an attribute,
    /// so a write that stored the item expects its entry.
    #[test]
    fn an_undeclared_key_attribute_is_indexed_when_it_is_a_non_empty_scalar() {
        let schema = gk_schema();
        let none: &[AttributeDefinition] = &[];
        for value in [
            AttributeValue::S("g".to_owned()),
            AttributeValue::N("1".to_owned()),
            AttributeValue::B(vec![1]),
        ] {
            assert!(
                indexable(&with_gk(value.clone()), &schema, none),
                "{value:?}"
            );
        }
        for value in [
            AttributeValue::S(String::new()),
            AttributeValue::B(Vec::new()),
            AttributeValue::Bool(true),
        ] {
            assert!(
                !indexable(&with_gk(value.clone()), &schema, none),
                "{value:?}"
            );
        }
        let pk_only = Item::from([("pk".to_owned(), AttributeValue::S("p".to_owned()))]);
        assert!(!indexable(&pk_only, &schema, none));
    }

    /// A declared type admits only values of that type.
    #[test]
    fn a_declared_key_attribute_is_indexed_only_under_its_type() {
        let schema = gk_schema();
        let declared = [AttributeDefinition {
            attribute_name: "gk".to_owned(),
            attribute_type: ScalarAttributeType::S,
        }];
        assert!(indexable(
            &with_gk(AttributeValue::S("g".to_owned())),
            &schema,
            &declared
        ));
        assert!(!indexable(
            &with_gk(AttributeValue::N("1".to_owned())),
            &schema,
            &declared
        ));
    }
}

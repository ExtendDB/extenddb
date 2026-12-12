// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `MetadataEngine` implementation for `MongoDB`.
//!
//! Handles TTL configuration, resource tags, and table size bookkeeping.

use futures::TryStreamExt;
use futures::future::BoxFuture;
use mongodb::IndexModel;
use mongodb::bson::{Bson, Document, doc};
use mongodb::options::IndexOptions;

use extenddb_core::types::{Item, Tag, TimeToLiveDescription, TimeToLiveStatus};
use extenddb_core::validation::number::validate_and_normalize_number;
use extenddb_storage::MetadataEngine;
use extenddb_storage::TtlTableInfo;
use extenddb_storage::error::StorageError;

use crate::MongoEngine;
use crate::data::{data_collection_name, document_to_item};

fn extract_id_fields(doc: &Document) -> (String, String) {
    let id = doc.get_document("_id").ok();
    let account_id = id
        .and_then(|d| d.get_str("account_id").ok())
        .unwrap_or_default()
        .to_owned();
    let table_name = id
        .and_then(|d| d.get_str("table_name").ok())
        .unwrap_or_default()
        .to_owned();
    (account_id, table_name)
}

/// Build the expression that reads a DynamoDB attribute from `item_data` as a
/// literal field name. MongoDB normally interprets dots in a query field path
/// as nested-document traversal, but DynamoDB permits dots in attribute names.
fn literal_ttl_value_expression(ttl_attribute: &str) -> Document {
    doc! {
        "$getField": {
            "field": "N",
            "input": {
                "$getField": {
                    "field": ttl_attribute,
                    "input": "$item_data",
                }
            }
        }
    }
}

fn literal_ttl_epoch_expression(ttl_attribute: &str) -> Document {
    doc! {
        "$convert": {
            "input": literal_ttl_value_expression(ttl_attribute),
            "to": "long",
            "onError": Bson::Null,
            "onNull": Bson::Null,
        }
    }
}

/// The TTL epoch in the stored text of a number, when the number is an
/// integer. The native `ADD` pipeline writes the `Decimal128` text of its sum,
/// which can end in `.0`, so the text is normalized before it is read. That
/// pipeline refuses an attribute name with a dot, so the dotted-name query
/// never meets such text.
fn stored_ttl_epoch(n: &str) -> Option<i64> {
    validate_and_normalize_number(n).ok()?.parse().ok()
}

/// Return the candidate filter and sort for the TTL sweep.
///
/// Keep the normal dotted-path form for ordinary attribute names so MongoDB
/// can use the sparse TTL lookup index. For names containing a dot, use
/// `$getField` so the attribute name is treated literally; that path cannot be
/// represented by MongoDB's ordinary field-path query syntax. The dotted path
/// also performs the expiry comparison in MongoDB, so non-expired low-`_id`
/// documents cannot starve expired documents later in the collection.
fn ttl_candidate_query(ttl_attribute: &str, now_epoch: i64) -> (Document, Document) {
    let ttl_field = format!("item_data.{ttl_attribute}.N");
    if ttl_attribute.contains('.') {
        let ttl_epoch = literal_ttl_epoch_expression(ttl_attribute);
        (
            doc! {
                "$expr": {
                    "$let": {
                        "vars": { "ttl": ttl_epoch },
                        "in": {
                            "$and": [
                                { "$ne": ["$$ttl", Bson::Null] },
                                { "$gte": ["$$ttl", 1] },
                                { "$lte": ["$$ttl", now_epoch] },
                            ]
                        }
                    }
                }
            },
            doc! { "_id": 1 },
        )
    } else {
        (
            doc! {
                &ttl_field: {
                    "$exists": true,
                    "$ne": Bson::Null,
                }
            },
            doc! { &ttl_field: 1 },
        )
    }
}

/// The filter of the `update_ttl` write. A disable also matches
/// `ttl_attribute`, so it applies only while TTL is on for the attribute the
/// engine read; `update_one` on one document is atomic, so two concurrent
/// disables cannot both match. An enable has no condition on the attribute.
fn ttl_update_filter(
    account_id: &str,
    table_name: &str,
    enabled: bool,
    attribute_name: &str,
) -> Document {
    let mut filter = doc! {
        "_id": { "account_id": account_id, "table_name": table_name },
        // DELETING is admitted beside ACTIVE: the service runs
        // UpdateTimeToLive's ordinary rules during the window and the write
        // lands on the catalog document the delete then removes (measured
        // 2026-10-25). The other non-ACTIVE statuses keep their refusal.
        "table_status": { "$in": ["ACTIVE", "DELETING"] },
    };
    if !enabled {
        filter.insert("ttl_attribute", attribute_name);
    }
    filter
}

impl MetadataEngine for MongoEngine {
    fn describe_ttl(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> BoxFuture<'_, Result<TimeToLiveDescription, StorageError>> {
        let account_id = account_id.to_string();
        let table_name = table_name.to_string();
        Box::pin(async move {
            let coll = self.catalog_db.collection::<Document>("tables");
            let table_doc = coll
                .find_one(doc! { "_id": { "account_id": &account_id, "table_name": &table_name } })
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?
                .ok_or_else(|| StorageError::TableNotFound(table_name.clone()))?;

            match table_doc.get_str("ttl_attribute") {
                Ok(attr) => Ok(TimeToLiveDescription {
                    time_to_live_status: TimeToLiveStatus::Enabled,
                    attribute_name: Some(attr.to_owned()),
                }),
                Err(_) => Ok(TimeToLiveDescription {
                    time_to_live_status: TimeToLiveStatus::Disabled,
                    attribute_name: None,
                }),
            }
        })
    }

    fn update_ttl(
        &self,
        account_id: &str,
        table_name: &str,
        attribute_name: &str,
        enabled: bool,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let account_id = account_id.to_string();
        let table_name = table_name.to_string();
        let attribute_name = attribute_name.to_string();
        Box::pin(async move {
            let coll = self.catalog_db.collection::<Document>("tables");

            let filter = ttl_update_filter(&account_id, &table_name, enabled, &attribute_name);
            let ttl_val = if enabled {
                mongodb::bson::Bson::String(attribute_name)
            } else {
                mongodb::bson::Bson::Null
            };

            let result = coll
                .update_one(
                    filter,
                    doc! {
                        "$set": {
                            "ttl_attribute": ttl_val,
                            "ttl_index_ready": false,
                        }
                    },
                )
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            if result.matched_count == 0 {
                let exists = coll
                    .find_one(
                        doc! { "_id": { "account_id": &account_id, "table_name": &table_name } },
                    )
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;

                return match exists {
                    None => Err(StorageError::TableNotFound(table_name)),
                    Some(table)
                        if matches!(table.get_str("table_status"), Ok("ACTIVE" | "DELETING")) =>
                    {
                        Err(StorageError::ConditionFailed(None))
                    }
                    Some(_) => Err(StorageError::TableNotActive(table_name)),
                };
            }

            Ok(())
        })
    }

    fn tag_resource(&self, arn: &str, tags: &[Tag]) -> BoxFuture<'_, Result<(), StorageError>> {
        let arn = arn.to_string();
        let tags = tags.to_vec();
        Box::pin(async move {
            let coll = self.catalog_db.collection::<Document>("tags");

            for tag in &tags {
                coll.update_one(
                    doc! { "resource_arn": &arn, "tag_key": &tag.key },
                    doc! { "$set": { "resource_arn": &arn, "tag_key": &tag.key, "tag_value": &tag.value } },
                )
                .upsert(true)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            }
            Ok(())
        })
    }

    fn untag_resource(
        &self,
        arn: &str,
        tag_keys: &[String],
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let arn = arn.to_string();
        let tag_keys = tag_keys.to_vec();
        Box::pin(async move {
            let coll = self.catalog_db.collection::<Document>("tags");

            for key in &tag_keys {
                coll.delete_one(doc! { "resource_arn": &arn, "tag_key": key })
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
            }
            Ok(())
        })
    }

    fn list_tags(&self, arn: &str) -> BoxFuture<'_, Result<Vec<Tag>, StorageError>> {
        let arn = arn.to_string();
        Box::pin(async move {
            let coll = self.catalog_db.collection::<Document>("tags");
            let mut cursor = coll
                .find(doc! { "resource_arn": &arn })
                .sort(doc! { "tag_key": 1 })
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            let mut tags = Vec::new();
            while let Some(doc) = cursor
                .try_next()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?
            {
                let key = doc.get_str("tag_key").unwrap_or_default().to_owned();
                let value = doc.get_str("tag_value").unwrap_or_default().to_owned();
                tags.push(Tag { key, value });
            }
            Ok(tags)
        })
    }

    fn tables_with_ttl(
        &self,
        account_id: &str,
    ) -> BoxFuture<'_, Result<Vec<(String, String)>, StorageError>> {
        let account_id = account_id.to_string();
        Box::pin(async move {
            let coll = self.catalog_db.collection::<Document>("tables");
            let mut cursor = coll
                .find(doc! {
                    "_id.account_id": &account_id,
                    "ttl_attribute": { "$ne": mongodb::bson::Bson::Null },
                    "table_status": "ACTIVE",
                })
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            let mut results = Vec::new();
            while let Some(doc) = cursor
                .try_next()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?
            {
                let name = doc
                    .get_document("_id")
                    .ok()
                    .and_then(|id| id.get_str("table_name").ok())
                    .unwrap_or_default()
                    .to_owned();
                let attr = doc.get_str("ttl_attribute").unwrap_or_default().to_owned();
                results.push((name, attr));
            }
            Ok(results)
        })
    }

    fn all_tables_with_ttl(&self) -> BoxFuture<'_, Result<Vec<TtlTableInfo>, StorageError>> {
        Box::pin(async move {
            let coll = self.catalog_db.collection::<Document>("tables");
            let mut cursor = coll
                .find(doc! {
                    "ttl_attribute": { "$ne": mongodb::bson::Bson::Null },
                    "table_status": "ACTIVE",
                })
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            let mut results = Vec::new();
            while let Some(doc) = cursor
                .try_next()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?
            {
                let (account_id, name) = extract_id_fields(&doc);
                let attr = doc.get_str("ttl_attribute").unwrap_or_default().to_owned();
                results.push((account_id, name, attr));
            }
            Ok(results)
        })
    }

    fn all_tables_with_ttl_index_ready(
        &self,
    ) -> BoxFuture<'_, Result<Vec<TtlTableInfo>, StorageError>> {
        Box::pin(async move {
            let coll = self.catalog_db.collection::<Document>("tables");
            let mut cursor = coll
                .find(doc! {
                    "ttl_attribute": { "$ne": mongodb::bson::Bson::Null },
                    "ttl_index_ready": true,
                    "table_status": "ACTIVE",
                })
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            let mut results = Vec::new();
            while let Some(doc) = cursor
                .try_next()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?
            {
                let (account_id, name) = extract_id_fields(&doc);
                let attr = doc.get_str("ttl_attribute").unwrap_or_default().to_owned();
                results.push((account_id, name, attr));
            }
            Ok(results)
        })
    }

    fn create_ttl_index(
        &self,
        account_id: &str,
        table_name: &str,
        ttl_attribute: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let account_id = account_id.to_string();
        let table_name = table_name.to_string();
        let ttl_attribute = ttl_attribute.to_string();
        Box::pin(async move {
            let tables_coll = self.catalog_db.collection::<Document>("tables");
            let id_filter =
                doc! { "_id": { "account_id": &account_id, "table_name": &table_name } };
            let table_doc = tables_coll
                .find_one(id_filter.clone())
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?
                .ok_or_else(|| StorageError::TableNotFound(table_name.clone()))?;
            // A delete call drops the data collection after it marks the
            // document DELETING, and create_index on a dropped collection
            // creates it again. A build that reads the document after the mark
            // refuses before create_index, which the engine logs as deferred.
            if matches!(table_doc.get_str("table_status"), Ok("DELETING")) {
                return Err(StorageError::TableNotActive(table_name));
            }

            // MongoDB interprets dots in an index key as nested traversal,
            // while DynamoDB treats them as part of the attribute name. The
            // dotted sweep uses a literal $getField expression instead, so a
            // MongoDB field-path index here would be both incorrect and
            // unused. Mark the expression-based sweep ready without creating
            // that misleading index.
            if ttl_attribute.contains('.') {
                tables_coll
                    .update_one(id_filter, doc! { "$set": { "ttl_index_ready": true } })
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                return Ok(());
            }

            let table_id = table_doc
                .get_str("table_id")
                .map_err(|_| StorageError::Internal("missing table_id".to_string()))?;

            let coll_name = data_collection_name(table_id);
            let data_coll = self.data_db.collection::<Document>(&coll_name);

            let index_name = format!("idx_ttl_{ttl_attribute}");
            let index_key = format!("item_data.{ttl_attribute}.N");

            let index = IndexModel::builder()
                .keys(doc! { &index_key: 1 })
                .options(
                    IndexOptions::builder()
                        .name(index_name)
                        .sparse(true)
                        .build(),
                )
                .build();

            data_coll
                .create_index(index)
                .await
                .map_err(|e| StorageError::Internal(format!("TTL index creation failed: {e}")))?;

            tables_coll
                .update_one(id_filter, doc! { "$set": { "ttl_index_ready": true } })
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            Ok(())
        })
    }

    fn drop_ttl_index(
        &self,
        account_id: &str,
        table_name: &str,
        ttl_attribute: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let account_id = account_id.to_string();
        let table_name = table_name.to_string();
        let ttl_attribute = ttl_attribute.to_string();
        Box::pin(async move {
            let tables_coll = self.catalog_db.collection::<Document>("tables");
            let id_filter =
                doc! { "_id": { "account_id": &account_id, "table_name": &table_name } };

            // Mark index as not ready first
            tables_coll
                .update_one(
                    id_filter.clone(),
                    doc! { "$set": { "ttl_index_ready": false } },
                )
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            let table_doc = tables_coll
                .find_one(id_filter)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?
                .ok_or_else(|| StorageError::TableNotFound(table_name.clone()))?;
            let table_id = table_doc
                .get_str("table_id")
                .map_err(|_| StorageError::Internal("missing table_id".to_string()))?;

            let index_name = format!("idx_ttl_{ttl_attribute}");

            let coll_name = data_collection_name(table_id);
            let data_coll = self.data_db.collection::<Document>(&coll_name);

            // Dotted attributes no longer create physical indexes because
            // MongoDB would reinterpret their names as nested paths. Older
            // deployments did create `idx_ttl_<attribute>` anyway, so still
            // attempt to remove that legacy index. A current dotted table has
            // no index to drop; MongoDB reports IndexNotFound (code 27), which
            // is the desired idempotent outcome here.
            if let Err(e) = data_coll.drop_index(index_name).await {
                let index_missing = matches!(
                    *e.kind,
                    mongodb::error::ErrorKind::Command(ref command) if command.code == 27
                );
                if !index_missing {
                    return Err(StorageError::Internal(format!(
                        "TTL index drop failed: {e}"
                    )));
                }
            }

            Ok(())
        })
    }

    fn find_expired_items_indexed(
        &self,
        account_id: &str,
        table_name: &str,
        ttl_attribute: &str,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<Item>, StorageError>> {
        let account_id = account_id.to_string();
        let table_name = table_name.to_string();
        let ttl_attribute = ttl_attribute.to_string();
        Box::pin(async move {
            let tables_coll = self.catalog_db.collection::<Document>("tables");
            let table_doc = tables_coll
                .find_one(doc! { "_id": { "account_id": &account_id, "table_name": &table_name } })
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?
                .ok_or_else(|| StorageError::TableNotFound(table_name.clone()))?;

            let table_id = table_doc
                .get_str("table_id")
                .map_err(|_| StorageError::Internal("missing table_id".to_string()))?;

            let coll_name = data_collection_name(table_id);
            let data_coll = self.data_db.collection::<Document>(&coll_name);

            let now_epoch = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as i64;

            // Find items that have a non-null DynamoDB N value. The Rust
            // re-check below applies the actual expiry window because DynamoDB
            // numbers are stored as strings and MongoDB must not compare them
            // lexicographically. Dotted attribute names use $getField so the
            // name remains literal instead of becoming nested path traversal.
            let (filter, sort) = ttl_candidate_query(&ttl_attribute, now_epoch);

            let mut cursor = data_coll
                .find(filter)
                .sort(sort)
                .limit(limit as i64 * 2) // over-fetch since we filter in app
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            let mut items = Vec::new();
            while let Some(doc) = cursor
                .try_next()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?
            {
                if items.len() >= limit {
                    break;
                }
                // Parse the TTL value and check if expired
                if let Ok(item_data) = doc.get_document("item_data")
                    && let Ok(ttl_obj) = item_data.get_document(&ttl_attribute)
                    && let Ok(n_str) = ttl_obj.get_str("N")
                    && let Some(ttl_val) = stored_ttl_epoch(n_str)
                    && ttl_val >= 1
                    && ttl_val <= now_epoch
                {
                    let item = document_to_item(&doc)?;
                    items.push(item);
                }
            }
            Ok(items)
        })
    }

    fn refresh_table_size(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let account_id = account_id.to_string();
        let table_name = table_name.to_string();
        Box::pin(async move {
            let tables_coll = self.catalog_db.collection::<Document>("tables");
            let id_filter =
                doc! { "_id": { "account_id": &account_id, "table_name": &table_name } };
            let table_doc = tables_coll
                .find_one(id_filter.clone())
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?
                .ok_or_else(|| StorageError::TableNotFound(table_name.clone()))?;

            let table_id = table_doc
                .get_str("table_id")
                .map_err(|_| StorageError::Internal("missing table_id".to_string()))?;

            let coll_name = data_collection_name(table_id);
            let data_coll = self.data_db.collection::<Document>(&coll_name);

            let item_count = data_coll
                .count_documents(doc! {})
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?
                as i64;

            // Approximate size via collStats
            let stats_result = self
                .data_db
                .run_command(doc! { "collStats": &coll_name })
                .await;

            let table_size = match stats_result {
                Ok(stats) => stats.get_i64("size").unwrap_or(0),
                Err(_) => 0,
            };

            tables_coll
                .update_one(
                    doc! { "_id": { "account_id": &account_id, "table_name": &table_name }, "table_status": "ACTIVE" },
                    doc! { "$set": { "item_count": item_count, "table_size_bytes": table_size } },
                )
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            Ok(())
        })
    }

    fn list_active_table_names(
        &self,
        account_id: &str,
    ) -> BoxFuture<'_, Result<Vec<String>, StorageError>> {
        let account_id = account_id.to_string();
        Box::pin(async move {
            let coll = self.catalog_db.collection::<Document>("tables");
            let mut cursor = coll
                .find(doc! { "_id.account_id": &account_id, "table_status": "ACTIVE" })
                .sort(doc! { "_id.table_name": 1 })
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            let mut names = Vec::new();
            while let Some(doc) = cursor
                .try_next()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?
            {
                let name = doc
                    .get_document("_id")
                    .ok()
                    .and_then(|id| id.get_str("table_name").ok())
                    .unwrap_or_default()
                    .to_owned();
                names.push(name);
            }
            Ok(names)
        })
    }

    fn all_active_tables(&self) -> BoxFuture<'_, Result<Vec<(String, String)>, StorageError>> {
        Box::pin(async move {
            let coll = self.catalog_db.collection::<Document>("tables");
            let mut cursor = coll
                .find(doc! { "table_status": "ACTIVE" })
                .sort(doc! { "_id.account_id": 1, "_id.table_name": 1 })
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            let mut results = Vec::new();
            while let Some(doc) = cursor
                .try_next()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?
            {
                let (account_id, name) = extract_id_fields(&doc);
                results.push((account_id, name));
            }
            Ok(results)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{ttl_candidate_query, ttl_update_filter};
    use mongodb::bson::{Bson, doc};

    #[test]
    fn a_disable_matches_only_the_attribute_it_read() {
        let disable = ttl_update_filter("123456789012", "t", false, "ttl");
        assert_eq!(disable.get_str("ttl_attribute"), Ok("ttl"));
        assert_eq!(
            disable.get_document("table_status"),
            Ok(&doc! { "$in": ["ACTIVE", "DELETING"] })
        );
    }

    #[test]
    fn an_enable_has_no_condition_on_the_attribute() {
        let enable = ttl_update_filter("123456789012", "t", true, "ttl");
        assert!(!enable.contains_key("ttl_attribute"), "{enable}");
        assert_eq!(
            enable.get_document("table_status"),
            Ok(&doc! { "$in": ["ACTIVE", "DELETING"] })
        );
    }

    #[test]
    fn ttl_query_keeps_simple_attribute_on_indexed_path() {
        let (filter, sort) = ttl_candidate_query("expires_at", 1_700_000_000);

        assert_eq!(
            filter,
            doc! {
                "item_data.expires_at.N": {
                    "$exists": true,
                    "$ne": mongodb::bson::Bson::Null,
                }
            }
        );
        assert_eq!(sort, doc! { "item_data.expires_at.N": 1 });
    }

    #[test]
    fn ttl_query_reads_dotted_attribute_as_literal_field() {
        let (filter, sort) = ttl_candidate_query("expires.at", 1_700_000_000);

        let expr = filter.get_document("$expr").expect("$expr filter");
        let let_expr = expr.get_document("$let").expect("$let expression");
        let vars = let_expr.get_document("vars").expect("$let variables");
        let ttl_convert = vars
            .get_document("ttl")
            .expect("converted TTL expression")
            .get_document("$convert")
            .expect("$convert expression");
        assert_eq!(ttl_convert.get_str("to").ok(), Some("long"));
        assert_eq!(ttl_convert.get("onError"), Some(&mongodb::bson::Bson::Null));
        assert_eq!(ttl_convert.get("onNull"), Some(&mongodb::bson::Bson::Null));

        let outer_get_field = ttl_convert
            .get_document("input")
            .expect("literal N value expression")
            .get_document("$getField")
            .expect("outer $getField");
        assert_eq!(outer_get_field.get_str("field").ok(), Some("N"));

        let attribute_value = outer_get_field
            .get_document("input")
            .expect("attribute value expression");
        let inner_get_field = attribute_value
            .get_document("$getField")
            .expect("inner $getField");
        assert_eq!(inner_get_field.get_str("field").ok(), Some("expires.at"));
        assert_eq!(inner_get_field.get_str("input").ok(), Some("$item_data"));

        let conditions = let_expr
            .get_document("in")
            .expect("$let body")
            .get_array("$and")
            .expect("expiry conditions");
        assert_eq!(conditions.len(), 3);
        assert_eq!(
            conditions[0],
            Bson::Document(doc! { "$ne": ["$$ttl", Bson::Null] })
        );
        assert_eq!(conditions[1], Bson::Document(doc! { "$gte": ["$$ttl", 1] }));
        assert_eq!(
            conditions[2],
            Bson::Document(doc! { "$lte": ["$$ttl", 1_700_000_000_i64] })
        );

        // There is no ordinary dotted field path for this case, so use a
        // stable sort that does not reinterpret the attribute name.
        assert_eq!(sort, doc! { "_id": 1 });
    }
}

#[cfg(test)]
#[path = "metadata_engine_ttl_tests.rs"]
mod ttl_tests;

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The stream of a deleted table on MongoDB. DeleteTable closes the table's
//! shards and, in the transaction that removes the table document, keeps the
//! document's stream fields in the catalog's `deleted_table_streams`
//! collection by table id. The stream readers resolve a stream ARN through
//! these documents when the live table does not hold the label, and the
//! retention sweep removes each one, with its shards and records, once the
//! window has passed.

use futures::TryStreamExt;
use mongodb::bson::DateTime as BsonDateTime;
use mongodb::bson::{Bson, Document, doc};

use extenddb_storage::StreamRecordsResult;
use extenddb_storage::error::StorageError;
use extenddb_storage::stream_lineage::{self, ShardRow, TableStreamRow, deleted_table_row};

use crate::MongoEngine;
use crate::data::stored::StoredDoc;
use crate::stream_engine::record_docs;
use crate::stream_lifecycle::{spec_of, table_row};

fn internal(e: impl std::fmt::Display) -> StorageError {
    StorageError::Internal(e.to_string())
}

/// The catalog collection DeleteTable keeps a deleted table's stream in, by
/// table id, until the retention sweep removes it.
pub(crate) const DELETED_TABLE_STREAMS: &str = "deleted_table_streams";

/// The `deleted_table_streams` document of the table document DeleteTable
/// removed, or `None` when the table never had a stream.
pub(crate) fn deleted_stream_doc(
    account_id: &str,
    table_name: &str,
    table_doc: &Document,
) -> Option<Document> {
    let row = table_row(table_name, table_doc);
    let label = row.stream_label?;
    Some(doc! {
        "_id": row.table_id,
        "account_id": account_id,
        "table_name": table_name,
        "stream_label": label,
        "stream_specification": table_doc.get("stream_specification").cloned().unwrap_or(Bson::Null),
        "key_schema": table_doc.get("key_schema").cloned().unwrap_or(Bson::Null),
        "deleted_at": BsonDateTime::now(),
    })
}

impl MongoEngine {
    /// The `get_stream_records` aggregation over shard `shard_id` of table
    /// `table_id`; see `get_stream_records`.
    pub(crate) async fn shard_record_docs(
        &self,
        table_id: &str,
        shard_id: &str,
        after_sequence: Option<&str>,
        limit: i64,
    ) -> Result<Vec<Document>, StorageError> {
        let mut record_match = doc! { "$eq": ["$shard_id", "$$shard"] };
        if let Some(after) = after_sequence {
            record_match = doc! { "$and": [
                record_match,
                { "$gt": ["$sequence_number", after] },
            ] };
        }
        let pipeline = vec![
            doc! { "$match": { "shard_id": shard_id, "table_id": table_id } },
            doc! { "$limit": 1 },
            doc! { "$lookup": {
                "from": "stream_records",
                "let": { "shard": "$shard_id" },
                "pipeline": [
                    { "$match": { "$expr": record_match } },
                    { "$sort": { "sequence_number": 1 } },
                    { "$limit": limit },
                    { "$project": { "_id": 0, "record_data": 1, "names_escaped": 1 } },
                ],
                "as": "records",
            } },
            doc! { "$unwind": { "path": "$records", "preserveNullAndEmptyArrays": true } },
            doc! { "$project": {
                "_id": 0,
                "shard_id": 1,
                "has_record": { "$ne": [{ "$type": "$records" }, "missing"] },
                "record_data": "$records.record_data",
                "names_escaped": "$records.names_escaped",
            } },
        ];
        self.data_db
            .collection::<Document>("stream_shards")
            .aggregate(pipeline)
            .with_type::<StoredDoc>()
            .await
            .map_err(internal)?
            .map_ok(Document::from)
            .try_collect()
            .await
            .map_err(internal)
    }

    /// The deleted tables of the account that had a stream, named
    /// `table_name` or all of them, each with its `deleted_table_streams`
    /// document, which holds the table's key schema.
    pub(crate) async fn deleted_stream_rows(
        &self,
        account_id: &str,
        table_name: Option<&str>,
    ) -> Result<Vec<(TableStreamRow, Document)>, StorageError> {
        let mut filter = doc! { "account_id": account_id };
        if let Some(name) = table_name {
            filter.insert("table_name", name);
        }
        let docs: Vec<Document> = self
            .catalog_db
            .collection::<Document>(DELETED_TABLE_STREAMS)
            .find(filter)
            .await
            .map_err(internal)?
            .try_collect()
            .await
            .map_err(internal)?;
        docs.into_iter()
            .map(|d| {
                let row = deleted_table_row(
                    d.get_str("table_name").map_err(internal)?.to_owned(),
                    d.get_str("_id").map_err(internal)?.to_owned(),
                    d.get_str("stream_label").map_err(internal)?.to_owned(),
                    spec_of(&d).and_then(|s| s.stream_view_type),
                );
                Ok((row, d))
            })
            .collect()
    }

    /// The rows a stream ARN's table name can name and their shard rows: the
    /// live table, and only when it does not have the stream `label`, the
    /// deleted tables of the name after it.
    pub(crate) async fn stream_candidates(
        &self,
        account_id: &str,
        table_name: &str,
        label: &str,
    ) -> Result<(Vec<(TableStreamRow, Document)>, Vec<ShardRow>), StorageError> {
        let mut candidates: Vec<(TableStreamRow, Document)> = self
            .stream_table_row(account_id, table_name)
            .await?
            .into_iter()
            .collect();
        let ids: Vec<String> = candidates.iter().map(|(t, _)| t.table_id.clone()).collect();
        let mut shards = self.stream_shard_rows(&ids).await?;
        if stream_lineage::table_with_stream(&candidates, &shards, label).is_some() {
            return Ok((candidates, shards));
        }
        let live = candidates.len();
        candidates.extend(
            self.deleted_stream_rows(account_id, Some(table_name))
                .await?,
        );
        stream_lineage::without_shadowed_deleted(&mut candidates, |(t, _)| t);
        let ids: Vec<String> = candidates[live..]
            .iter()
            .map(|(t, _)| t.table_id.clone())
            .collect();
        shards.extend(self.stream_shard_rows(&ids).await?);
        Ok((candidates, shards))
    }

    /// `GetRecords` on a stream of a deleted table: the shard must be one of
    /// the stream `label`'s shards, among the deleted tables named
    /// `table_name`.
    pub(crate) async fn deleted_stream_records(
        &self,
        account_id: &str,
        table_name: &str,
        label: &str,
        shard_id: &str,
        after_sequence: Option<&str>,
        limit: i64,
    ) -> StreamRecordsResult {
        let candidates = self
            .deleted_stream_rows(account_id, Some(table_name))
            .await?;
        let ids: Vec<String> = candidates.iter().map(|(t, _)| t.table_id.clone()).collect();
        let shards = self.stream_shard_rows(&ids).await?;
        let table = stream_lineage::table_with_stream(&candidates, &shards, label).map(|(t, _)| t);
        stream_lineage::validate_shard(table, label, &shards, shard_id)
            .map_err(|_| extenddb_storage::util::stream_does_not_exist())?;
        let Some(table) = table else {
            return Err(extenddb_storage::util::stream_does_not_exist());
        };
        let docs = self
            .shard_record_docs(&table.table_id, shard_id, after_sequence, limit)
            .await?;
        let records = record_docs::records_from_docs(docs)?;
        let last_seq = records.last().map(|r| r.dynamodb.sequence_number.clone());
        Ok((records, last_seq))
    }

    /// Remove the streams of tables deleted before `cutoff`: each one's
    /// shards, records and sequence counters, then its
    /// `deleted_table_streams` document, so a sweep stopped part way finds
    /// the document again.
    pub(crate) async fn delete_deleted_table_streams_before(
        &self,
        cutoff: BsonDateTime,
    ) -> Result<(), StorageError> {
        let coll = self
            .catalog_db
            .collection::<Document>(DELETED_TABLE_STREAMS);
        let expired: Vec<Document> = coll
            .find(doc! { "deleted_at": { "$lt": cutoff } })
            .projection(doc! { "_id": 1 })
            .await
            .map_err(internal)?
            .try_collect()
            .await
            .map_err(internal)?;
        for d in expired {
            let table_id = d.get_str("_id").map_err(internal)?;
            self.cleanup_stream_state_for_table(table_id).await?;
            coll.delete_one(doc! { "_id": table_id })
                .await
                .map_err(internal)?;
        }
        Ok(())
    }
}

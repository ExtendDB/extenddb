// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The logged batches that carry one item write's rows, sized so that
//! Cassandra accepts them.
//!
//! Cassandra refuses a batch whose mutations span more than one partition key
//! once their data passes `batch_size_fail_threshold`, 50 KiB unless the
//! operator changed it, with "Batch too large". The check counts every
//! mutation of the batch, logged or unlogged. Statements on one partition key
//! of one keyspace form a single mutation whatever their table, and a batch of
//! a single mutation is not checked at all. The base row, an index row that
//! projects the item, a GSI queue row and a stream record each carry a copy of
//! the item, so one batch holding two of them is refused from an item of about
//! 25 KB.
//!
//! A write lists its statements as [`Units`], in the order they run. A unit is
//! one or more statements on a single partition key, which must commit
//! together. [`Units::into_batches`] keeps every unit in one batch while they
//! total at most [`BATCH_BUDGET_BYTES`], which is the batch the write sent
//! before this module existed. Past the budget it packs the units, in order,
//! into batches of at most the budget, and a unit larger than the budget runs
//! as a batch of its own, which Cassandra accepts because it writes one
//! partition key. The batches then run one after another, so a failure between
//! two of them leaves the earlier ones applied; each caller says what that
//! leaves and what repairs it.

use cdrs_tokio::frame::message_batch::{BatchQuery, BatchQuerySubj};
use cdrs_tokio::query::{BatchQueryBuilder, QueryBatch, QueryValues};
use extenddb_core::types::{AttributeDefinition, Item, KeySchemaElement};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::composite_pk_to_text;

use super::index::{IndexMeta, item_has_index_keys, sync_indexes_at};
use super::transact_stream::{SHARED_BATCH_BUDGET_BYTES, statement_bytes};
use crate::CassandraEngine;
use crate::cassandra_util::PolicySession as _;

/// The most bytes, counting statement text and bound values, that one batch of
/// a write may hold when it writes more than one partition key. The same
/// budget as a transaction's index rows and stream record.
pub(super) const BATCH_BUDGET_BYTES: usize = SHARED_BATCH_BUDGET_BYTES;

/// The statements of one write, in the order they run, grouped into units that
/// each write one partition key.
#[derive(Default)]
pub(super) struct Units {
    units: Vec<Vec<BatchQuery>>,
}

impl Units {
    /// One statement as a unit of its own.
    pub(super) fn push(&mut self, cql: String, values: QueryValues) {
        self.units.push(vec![BatchQuery::new(
            BatchQuerySubj::QueryString(cql),
            values,
        )]);
    }

    /// Each statement `builder` holds as a unit of its own.
    pub(super) fn push_each(&mut self, builder: BatchQueryBuilder) -> Result<(), StorageError> {
        for query in statements(builder)? {
            self.units.push(vec![query]);
        }
        Ok(())
    }

    /// The index rows a write from `old_item` to `new_item` produces, as
    /// [`sync_indexes_at`] builds them. The delete of an index's old row and the
    /// insert of its new row form one unit when both rows have one partition
    /// key, which an LSI's rows always do, so a reader of that partition never
    /// sees the item in neither row. Rows on two partition keys are two units.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn push_index_rows(
        &mut self,
        account_keyspace: &str,
        base_key_schema: &[KeySchemaElement],
        attr_defs: &[AttributeDefinition],
        indexes: &[IndexMeta],
        old_item: Option<&Item>,
        new_item: Option<&Item>,
        system_default_delay: u64,
        stamp: Option<i64>,
    ) -> Result<(), StorageError> {
        for index in indexes {
            let mut builder = crate::cassandra_util::batch();
            sync_indexes_at(
                &mut builder,
                account_keyspace,
                base_key_schema,
                attr_defs,
                std::slice::from_ref(index),
                old_item,
                new_item,
                system_default_delay,
                stamp,
            )?;
            let queries = statements(builder)?;
            if queries.is_empty() {
                continue;
            }
            if one_index_partition(index, old_item, new_item)? {
                self.units.push(queries);
            } else {
                self.units
                    .extend(queries.into_iter().map(|query| vec![query]));
            }
        }
        Ok(())
    }

    /// Append `other`'s units after these.
    pub(super) fn append(&mut self, other: Units) {
        self.units.extend(other.units);
    }

    pub(super) fn is_empty(&self) -> bool {
        self.units.is_empty()
    }

    /// The bytes every statement adds to a batch.
    pub(super) fn bytes(&self) -> usize {
        self.units.iter().flatten().map(statement_bytes).sum()
    }

    /// The batches to run, in order, each at `LOCAL_QUORUM` with `timestamp`
    /// as its write timestamp when one is given.
    ///
    /// Within [`BATCH_BUDGET_BYTES`] this is one batch of every statement.
    /// Past it, consecutive units share a batch while their total stays within
    /// the budget, and a unit over the budget runs alone.
    pub(super) fn into_batches(
        self,
        timestamp: Option<i64>,
    ) -> Result<Vec<QueryBatch>, StorageError> {
        let groups = pack(self.units, BATCH_BUDGET_BYTES);
        groups
            .into_iter()
            .map(|queries| {
                let mut builder = crate::cassandra_util::batch();
                if let Some(timestamp) = timestamp {
                    builder = builder.with_timestamp(timestamp);
                }
                let mut batch = builder
                    .build()
                    .map_err(|error| StorageError::Internal(error.to_string()))?;
                batch.request.queries = queries;
                Ok(batch)
            })
            .collect()
    }
}

impl Units {
    /// Every statement as one batch, at `timestamp` when set.
    fn into_one_batch(self, timestamp: Option<i64>) -> Result<QueryBatch, StorageError> {
        let mut builder = crate::cassandra_util::batch();
        if let Some(timestamp) = timestamp {
            builder = builder.with_timestamp(timestamp);
        }
        let mut batch = builder
            .build()
            .map_err(|error| StorageError::Internal(error.to_string()))?;
        batch.request.queries = self.units.into_iter().flatten().collect();
        Ok(batch)
    }
}

/// The statements a builder holds, in order.
fn statements(builder: BatchQueryBuilder) -> Result<Vec<BatchQuery>, StorageError> {
    Ok(builder
        .build()
        .map_err(|error| StorageError::Internal(error.to_string()))?
        .request
        .queries)
}

/// Whether the old and new rows of `index` for one write have one partition key.
/// A write that touches only one of the rows is a single statement.
fn one_index_partition(
    index: &IndexMeta,
    old_item: Option<&Item>,
    new_item: Option<&Item>,
) -> Result<bool, StorageError> {
    let old = old_item.filter(|item| item_has_index_keys(item, &index.key_schema));
    let new = new_item.filter(|item| item_has_index_keys(item, &index.key_schema));
    match (old, new) {
        (Some(old), Some(new)) => Ok(composite_pk_to_text(old, &index.key_schema)?
            == composite_pk_to_text(new, &index.key_schema)?),
        _ => Ok(true),
    }
}

/// Group `units` into batches of at most `budget` bytes, in order. Every unit
/// lands in exactly one batch, and a unit over the budget is a batch alone.
fn pack(units: Vec<Vec<BatchQuery>>, budget: usize) -> Vec<Vec<BatchQuery>> {
    let total: usize = units.iter().flatten().map(statement_bytes).sum();
    if total <= budget {
        return vec![units.into_iter().flatten().collect()];
    }
    let mut groups: Vec<Vec<BatchQuery>> = Vec::new();
    let mut current: Vec<BatchQuery> = Vec::new();
    let mut current_bytes = 0usize;
    for unit in units {
        let unit_bytes: usize = unit.iter().map(statement_bytes).sum();
        if !current.is_empty() && current_bytes + unit_bytes > budget {
            groups.push(std::mem::take(&mut current));
            current_bytes = 0;
        }
        current_bytes += unit_bytes;
        current.extend(unit);
    }
    if !current.is_empty() {
        groups.push(current);
    }
    groups
}

impl CassandraEngine {
    /// Run every statement of `builder`, each a unit of its own, as
    /// [`Self::run_units`] does. For callers outside `data` whose statements
    /// are each on one partition key.
    pub(crate) async fn run_statements_split(
        &self,
        keyspace: &str,
        builder: BatchQueryBuilder,
        timestamp: Option<i64>,
        context: &str,
    ) -> Result<(), StorageError> {
        let mut units = Units::default();
        units.push_each(builder)?;
        self.run_units(keyspace, units, timestamp, context).await
    }

    /// Run `units` as [`Units::into_batches`] groups them, one batch after
    /// another, stopping at the first that fails. `context` names the write in
    /// the error.
    pub(super) async fn run_units(
        &self,
        keyspace: &str,
        units: Units,
        timestamp: Option<i64>,
        context: &str,
    ) -> Result<(), StorageError> {
        if units.is_empty() {
            return Ok(());
        }
        let batches = units.into_batches(timestamp)?;
        let split = batches.len() > 1;
        for (index, batch) in batches.into_iter().enumerate() {
            if split && fault::stops_at(keyspace, index).await {
                return Err(StorageError::Internal(format!(
                    "{context}: batch {index} stopped by a test hook"
                )));
            }
            if let Some(delay) = fault::in_flight(keyspace) {
                // A test models a batch in flight whose request is dropped:
                // the batch lands `delay` later on a task of its own.
                let session = self.session_arc();
                let landed = tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    session.run_batch(batch).await.map(drop)
                });
                landed
                    .await
                    .map_err(|error| StorageError::Internal(error.to_string()))?
                    .map_err(|error| StorageError::Internal(format!("{context}: {error}")))?;
                continue;
            }
            self.session
                .run_batch(batch)
                .await
                .map_err(|error| StorageError::Internal(format!("{context}: {error}")))?;
        }
        Ok(())
    }
}

impl CassandraEngine {
    /// Run each of `steps` that holds a statement as one logged batch at its
    /// timestamp, whatever its size, in order, stopping at the first that
    /// fails. A test hook can stop or pause the run before any of them
    /// (numbered from 0).
    pub(super) async fn run_sequence(
        &self,
        keyspace: &str,
        steps: Vec<(Units, Option<i64>)>,
        context: &str,
    ) -> Result<(), StorageError> {
        let steps = steps.into_iter().filter(|(units, _)| !units.is_empty());
        for (index, (units, timestamp)) in steps.enumerate() {
            if fault::stops_at(keyspace, index).await {
                return Err(StorageError::Internal(format!(
                    "{context}: batch {index} stopped by a test hook"
                )));
            }
            self.session
                .run_batch(units.into_one_batch(timestamp)?)
                .await
                .map_err(|error| StorageError::Internal(format!("{context}: {error}")))?;
        }
        Ok(())
    }
}

/// Stops and pauses a test arms in a split write (`test-hooks` only).
#[path = "write_batch_hooks.rs"]
pub mod fault;

#[cfg(test)]
mod tests {
    use super::*;
    use cdrs_tokio::consistency::Consistency;
    use cdrs_tokio::types::value::Value;

    fn statement(name: &str, len: usize) -> BatchQuery {
        let head = format!("INSERT INTO ks.{name} (v) VALUES ('");
        let tail = "')";
        let fill = len - head.len() - tail.len();
        BatchQuery::new(
            BatchQuerySubj::QueryString(format!("{head}{}{tail}", "x".repeat(fill))),
            QueryValues::SimpleValues(vec![]),
        )
    }

    fn names(groups: &[Vec<BatchQuery>]) -> Vec<Vec<String>> {
        groups
            .iter()
            .map(|group| {
                group
                    .iter()
                    .map(|query| match &query.subject {
                        BatchQuerySubj::QueryString(cql) => cql
                            .trim_start_matches("INSERT INTO ks.")
                            .split(' ')
                            .next()
                            .unwrap_or_default()
                            .to_owned(),
                        BatchQuerySubj::PreparedId(_) => panic!("built as CQL strings"),
                    })
                    .collect()
            })
            .collect()
    }

    /// Statements within the budget are the one batch the write always sent.
    #[test]
    fn units_within_the_budget_are_one_batch() {
        let units = vec![
            vec![statement("a", 100)],
            vec![statement("b", 200), statement("c", 300)],
        ];
        assert_eq!(names(&pack(units, 600)), vec![vec!["a", "b", "c"]]);
    }

    /// At the budget the statements still share a batch; one byte over, the
    /// last unit moves to a batch of its own.
    #[test]
    fn the_budget_is_inclusive() {
        let at = vec![vec![statement("a", 300)], vec![statement("b", 300)]];
        assert_eq!(pack(at, 600).len(), 1);
        let over = vec![vec![statement("a", 300)], vec![statement("b", 301)]];
        assert_eq!(names(&pack(over, 600)), vec![vec!["a"], vec!["b"]]);
    }

    /// A unit over the budget runs alone, and the small units on either side
    /// of it keep their order and share batches where they fit.
    #[test]
    fn a_large_unit_runs_alone_between_the_small_ones() {
        let units = vec![
            vec![statement("a", 100)],
            vec![statement("b", 100)],
            vec![statement("big", 5_000)],
            vec![statement("c", 100)],
            vec![statement("d", 100)],
        ];
        assert_eq!(
            names(&pack(units, 1_000)),
            vec![vec!["a", "b"], vec!["big"], vec!["c", "d"]]
        );
    }

    /// The statements of one unit stay together even past the budget: they
    /// write one partition key, which Cassandra does not check for size.
    #[test]
    fn a_unit_is_never_split() {
        let units = vec![
            vec![statement("a", 100)],
            vec![statement("old", 800), statement("new", 800)],
        ];
        assert_eq!(
            names(&pack(units, 1_000)),
            vec![vec!["a"], vec!["old", "new"]]
        );
    }

    fn index(kind: &str, key: &str) -> IndexMeta {
        use extenddb_core::types::{KeyType, Projection, ProjectionType};
        let element = |name: &str, key_type| KeySchemaElement {
            attribute_name: name.to_owned(),
            key_type,
        };
        IndexMeta {
            index_name: format!("{kind}-{key}"),
            index_id: format!("{kind}_{key}"),
            index_type: kind.to_owned(),
            key_schema: if kind == "LSI" {
                vec![element("pk", KeyType::Hash), element(key, KeyType::Range)]
            } else {
                vec![element(key, KeyType::Hash)]
            },
            projection: Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            },
            propagation_delay_ms: Some(0),
        }
    }

    fn image(key: &str, value: &str) -> Item {
        use extenddb_core::types::AttributeValue;
        let mut item = Item::new();
        item.insert("pk".to_owned(), AttributeValue::S("p".to_owned()));
        item.insert(key.to_owned(), AttributeValue::S(value.to_owned()));
        item.insert("data".to_owned(), AttributeValue::S("x".repeat(30_000)));
        item
    }

    fn index_batches(index: &IndexMeta, old: &Item, new: &Item) -> Vec<QueryBatch> {
        use extenddb_core::types::ScalarAttributeType;
        let definitions: Vec<AttributeDefinition> = ["pk", "k"]
            .iter()
            .map(|name| AttributeDefinition {
                attribute_name: (*name).to_owned(),
                attribute_type: ScalarAttributeType::S,
            })
            .collect();
        let base = vec![KeySchemaElement {
            attribute_name: "pk".to_owned(),
            key_type: extenddb_core::types::KeyType::Hash,
        }];
        let mut units = Units::default();
        units
            .push_index_rows(
                "ks",
                &base,
                &definitions,
                std::slice::from_ref(index),
                Some(old),
                Some(new),
                0,
                Some(1),
            )
            .unwrap();
        units.into_batches(None).unwrap()
    }

    /// An LSI row that moves within its partition is deleted and written in one
    /// batch, past the budget, so a strongly consistent read of the partition
    /// sees the item in the old row or the new one.
    #[test]
    fn an_lsi_move_is_one_batch() {
        let batches = index_batches(&index("LSI", "k"), &image("k", "a"), &image("k", "b"));
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].request.queries.len(), 2);
    }

    /// A GSI row that moves to another partition key is two statements on two
    /// partitions, which may not share a batch past the budget.
    #[test]
    fn a_gsi_move_to_another_partition_is_two_batches() {
        let batches = index_batches(&index("GSI", "k"), &image("k", "a"), &image("k", "b"));
        assert_eq!(batches.len(), 2);
    }

    /// Bound values count toward the budget, as the text does.
    #[test]
    fn bound_values_count() {
        let mut units = Units::default();
        units.push(
            "INSERT INTO ks.q (v) VALUES (?)".to_owned(),
            QueryValues::SimpleValues(vec![Value::from("y".repeat(BATCH_BUDGET_BYTES))]),
        );
        units.push(
            "INSERT INTO ks.r (v) VALUES (1)".to_owned(),
            QueryValues::SimpleValues(vec![]),
        );
        assert!(units.bytes() > BATCH_BUDGET_BYTES);
        assert_eq!(units.into_batches(None).unwrap().len(), 2);
    }

    /// Every batch is at `LOCAL_QUORUM` and `LOCAL_SERIAL` and carries the
    /// write timestamp it was given.
    #[test]
    fn every_batch_carries_the_levels_and_the_timestamp() {
        let mut units = Units::default();
        for name in ["a", "b", "c"] {
            units.push(
                format!(
                    "INSERT INTO ks.{name} (v) VALUES ('{}')",
                    "x".repeat(15_000)
                ),
                QueryValues::SimpleValues(vec![]),
            );
        }
        let batches = units.into_batches(Some(1_700_000_000_000_000)).unwrap();
        assert_eq!(batches.len(), 3);
        for batch in &batches {
            assert_eq!(batch.request.consistency, Consistency::LocalQuorum);
            assert_eq!(
                batch.request.serial_consistency,
                Some(Consistency::LocalSerial)
            );
            assert_eq!(batch.request.timestamp, Some(1_700_000_000_000_000));
            assert!(crate::cassandra_util::batch_level_error(batch).is_none());
        }
    }
}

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
//! together. [`Units::into_record_batches`] keeps every unit in one batch
//! while they total at most [`BATCH_BUDGET_BYTES`], which is the batch the
//! write sent before this module existed. Past the budget it packs the units, in order,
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

use super::index::{IndexMeta, index_row_addressable, item_fits_index, sync_indexes_at};
use super::transact_stream::{SHARED_BATCH_BUDGET_BYTES, statement_bytes};
use crate::CassandraEngine;
use crate::cassandra_util::PolicySession as _;
use crate::stream_util::UnstoredSequence;

/// The most bytes, counting statement text and bound values, that one batch of
/// a write may hold when it writes more than one partition key. The same
/// budget as a transaction's index rows and stream record.
pub(super) const BATCH_BUDGET_BYTES: usize = SHARED_BATCH_BUDGET_BYTES;

/// The statements of one write, in the order they run, grouped into units that
/// each write one partition key.
#[derive(Default)]
pub(super) struct Units {
    units: Vec<Vec<BatchQuery>>,
    record: Option<Record>,
}

/// The stream record among a write's units: the unit that stores it, the
/// sequence number it holds until the batch that stores it returns
/// (`stream_util::read_limit`), and the account whose test hook pauses before
/// that batch.
struct Record {
    unit: usize,
    unstored: Option<UnstoredSequence>,
    account_id: String,
}

/// The stream record of a write's batches: the batch that stores it, and what
/// [`Record`] holds.
struct RecordBatch {
    batch: usize,
    unstored: Option<UnstoredSequence>,
    account_id: String,
}

impl Units {
    /// One statement as a unit of its own.
    pub(super) fn push(&mut self, cql: String, values: QueryValues) {
        self.units.push(vec![BatchQuery::new(
            BatchQuerySubj::QueryString(cql),
            values,
        )]);
    }

    /// The stream record of the write, `cql`, as a unit of its own. `unstored`
    /// holds its sequence number until the batch that stores it returns.
    pub(super) fn push_record(
        &mut self,
        cql: String,
        unstored: Option<UnstoredSequence>,
        account_id: &str,
    ) {
        debug_assert!(self.record.is_none(), "one stream record per write");
        self.record = Some(Record {
            unit: self.units.len(),
            unstored,
            account_id: account_id.to_owned(),
        });
        self.push(cql, QueryValues::SimpleValues(vec![]));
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
            if one_index_partition(index, attr_defs, old_item, new_item)? {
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
        if let Some(mut record) = other.record {
            debug_assert!(self.record.is_none(), "one stream record per write");
            record.unit += self.units.len();
            self.record = Some(record);
        }
        self.units.extend(other.units);
    }

    pub(super) fn is_empty(&self) -> bool {
        self.units.is_empty()
    }

    /// The bytes every statement adds to a batch.
    pub(super) fn bytes(&self) -> usize {
        self.units.iter().flatten().map(statement_bytes).sum()
    }

    /// The batches of [`Self::into_record_batches`].
    #[cfg(test)]
    fn into_batches(self, timestamp: Option<i64>) -> Result<Vec<QueryBatch>, StorageError> {
        Ok(self.into_record_batches(timestamp)?.0)
    }

    /// The batches to run, in order, each at `LOCAL_QUORUM` with `timestamp`
    /// as its write timestamp when one is given, and the batch that stores
    /// the stream record.
    ///
    /// Within [`BATCH_BUDGET_BYTES`] this is one batch of every statement.
    /// Past it, consecutive units share a batch while their total stays within
    /// the budget, and a unit over the budget runs alone.
    fn into_record_batches(
        self,
        timestamp: Option<i64>,
    ) -> Result<(Vec<QueryBatch>, Option<RecordBatch>), StorageError> {
        let (groups, group_of) = pack_indexed(self.units, BATCH_BUDGET_BYTES);
        let record = self.record.map(|record| RecordBatch {
            batch: group_of[record.unit],
            unstored: record.unstored,
            account_id: record.account_id,
        });
        let batches = groups
            .into_iter()
            .map(|queries| batch_of(queries, timestamp))
            .collect::<Result<_, _>>()?;
        Ok((batches, record))
    }
}

/// The batches of [`CassandraEngine::run_sequence`]: one per step that holds
/// a statement, in order, and the batch that stores the stream record.
fn sequence_batches(
    steps: Vec<(Units, Option<i64>)>,
) -> Result<(Vec<QueryBatch>, Option<RecordBatch>), StorageError> {
    let mut batches = Vec::new();
    let mut record = None;
    for (units, timestamp) in steps.into_iter().filter(|(units, _)| !units.is_empty()) {
        if let Some(held) = units.record {
            record = Some(RecordBatch {
                batch: batches.len(),
                unstored: held.unstored,
                account_id: held.account_id,
            });
        }
        batches.push(batch_of(
            units.units.into_iter().flatten().collect(),
            timestamp,
        )?);
    }
    Ok((batches, record))
}

/// One logged batch of `queries`, at `timestamp` when set.
fn batch_of(queries: Vec<BatchQuery>, timestamp: Option<i64>) -> Result<QueryBatch, StorageError> {
    let mut builder = crate::cassandra_util::batch();
    if let Some(timestamp) = timestamp {
        builder = builder.with_timestamp(timestamp);
    }
    let mut batch = builder
        .build()
        .map_err(|error| StorageError::Internal(error.to_string()))?;
    batch.request.queries = queries;
    Ok(batch)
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
/// A write that touches only one of the rows is a single statement. An image
/// counts only when [`sync_indexes_at`] writes its row: the old image when its
/// row is addressable, the new image when it fits the index.
fn one_index_partition(
    index: &IndexMeta,
    attr_defs: &[AttributeDefinition],
    old_item: Option<&Item>,
    new_item: Option<&Item>,
) -> Result<bool, StorageError> {
    let old = old_item.filter(|item| index_row_addressable(item, &index.key_schema, attr_defs));
    let new = new_item.filter(|item| item_fits_index(item, &index.key_schema, attr_defs));
    match (old, new) {
        (Some(old), Some(new)) => Ok(composite_pk_to_text(old, &index.key_schema)?
            == composite_pk_to_text(new, &index.key_schema)?),
        _ => Ok(true),
    }
}

/// Group `units` into batches of at most `budget` bytes, in order. Every unit
/// lands in exactly one batch, and a unit over the budget is a batch alone.
#[cfg(test)]
fn pack(units: Vec<Vec<BatchQuery>>, budget: usize) -> Vec<Vec<BatchQuery>> {
    pack_indexed(units, budget).0
}

/// The batches of [`pack`], and the batch each unit lands in.
fn pack_indexed(units: Vec<Vec<BatchQuery>>, budget: usize) -> (Vec<Vec<BatchQuery>>, Vec<usize>) {
    let total: usize = units.iter().flatten().map(statement_bytes).sum();
    if total <= budget {
        let group_of = vec![0; units.len()];
        return (vec![units.into_iter().flatten().collect()], group_of);
    }
    let mut groups: Vec<Vec<BatchQuery>> = Vec::new();
    let mut group_of = Vec::with_capacity(units.len());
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
        group_of.push(groups.len());
    }
    if !current.is_empty() {
        groups.push(current);
    }
    (groups, group_of)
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

    /// Run `units` as [`Units::into_record_batches`] groups them, one batch after
    /// another, stopping at the first that fails. `context` names the write in
    /// the error. A stream record's number stays held until the batch that
    /// stores the record returns ([`run_batches`]).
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
        let (batches, record) = units.into_record_batches(timestamp)?;
        let hooks = Hooks {
            stops: batches.len() > 1,
            in_flight: true,
        };
        self.run_batches(keyspace, batches, record, hooks, context)
            .await
    }
}

impl CassandraEngine {
    /// Run each of `steps` that holds a statement as one logged batch at its
    /// timestamp, whatever its size, in order, stopping at the first that
    /// fails. A test hook can stop or pause the run before any of them
    /// (numbered from 0). A stream record's number stays held until the batch
    /// that stores the record returns ([`run_batches`]).
    pub(super) async fn run_sequence(
        &self,
        keyspace: &str,
        steps: Vec<(Units, Option<i64>)>,
        context: &str,
    ) -> Result<(), StorageError> {
        let (batches, record) = sequence_batches(steps)?;
        let hooks = Hooks {
            stops: true,
            in_flight: true,
        };
        self.run_batches(keyspace, batches, record, hooks, context)
            .await
    }

    /// Run a transaction member's `batches`, the last of which stores the
    /// stream record whose number `unstored` holds, as [`run_batches`] runs a
    /// write's. `context` names the batches in the error.
    pub(super) async fn run_record_batches(
        &self,
        keyspace: &str,
        batches: Vec<QueryBatch>,
        unstored: Option<UnstoredSequence>,
        account_id: &str,
        context: &str,
    ) -> Result<(), StorageError> {
        let record = unstored.map(|unstored| RecordBatch {
            batch: batches.len().saturating_sub(1),
            unstored: Some(unstored),
            account_id: account_id.to_owned(),
        });
        let hooks = Hooks {
            stops: false,
            in_flight: false,
        };
        self.run_batches(keyspace, batches, record, hooks, context)
            .await
    }

    /// Run `batches` in order, stopping at the first that fails.
    ///
    /// Before the batch that stores the stream record a test can pause the
    /// write (`test_hooks::before_stream_record_batch`). The record's number
    /// stays held until that batch returns, whether it stored the record or
    /// failed, so a reader never moves past a number whose record can still
    /// be stored. When there is more than one batch, or the number is held,
    /// the batches run in a task of their own: a caller dropped while they
    /// run (a client that disconnects) neither stops them part way, which
    /// would leave the item without some of its index rows or its record,
    /// nor releases the number.
    async fn run_batches(
        &self,
        keyspace: &str,
        batches: Vec<QueryBatch>,
        record: Option<RecordBatch>,
        hooks: Hooks,
        context: &str,
    ) -> Result<(), StorageError> {
        let owned = batches.len() > 1
            || record
                .as_ref()
                .is_some_and(|record| record.unstored.is_some());
        let run = run_batches(
            self.session_arc(),
            keyspace.to_owned(),
            batches,
            record,
            hooks,
            context.to_owned(),
        );
        if !owned {
            return run.await;
        }
        tokio::spawn(run)
            .await
            .map_err(|error| StorageError::Internal(format!("{context}: {error}")))?
    }
}

/// The test hooks a run of batches consults: a stop or pause before each
/// batch, and a batch that lands late as one in flight.
#[derive(Clone, Copy)]
struct Hooks {
    stops: bool,
    in_flight: bool,
}

/// The batches of [`CassandraEngine::run_batches`], on a task of their own when
/// there is more than one or they hold a stream record's number.
async fn run_batches(
    session: std::sync::Arc<crate::cassandra_util::CassandraSession>,
    keyspace: String,
    batches: Vec<QueryBatch>,
    mut record: Option<RecordBatch>,
    hooks: Hooks,
    context: String,
) -> Result<(), StorageError> {
    for (index, batch) in batches.into_iter().enumerate() {
        if hooks.stops && fault::stops_at(&keyspace, index).await {
            return Err(StorageError::Internal(format!(
                "{context}: batch {index} stopped by a test hook"
            )));
        }
        let stores_record = record.as_ref().is_some_and(|record| record.batch == index);
        if let Some(record) = record.as_ref().filter(|_| stores_record) {
            crate::test_hooks::before_stream_record_batch(&record.account_id).await;
        }
        let late = if hooks.in_flight {
            fault::in_flight(&keyspace)
        } else {
            None
        };
        let result = match late {
            // A test models a batch in flight whose request is dropped: the
            // batch lands `delay` later on a task of its own.
            Some(delay) => {
                let session = std::sync::Arc::clone(&session);
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    session.run_batch(batch).await.map(drop)
                })
                .await
                .map_err(|error| StorageError::Internal(error.to_string()))?
            }
            None => session.run_batch(batch).await.map(drop),
        };
        if stores_record {
            // The batch that stores the record has returned.
            drop(record.take());
        }
        result.map_err(|error| StorageError::Internal(format!("{context}: {error}")))?;
    }
    Ok(())
}

/// Stops and pauses a test arms in a split write (`test-hooks` only).
#[path = "write_batch_hooks.rs"]
pub mod fault;

#[cfg(test)]
#[path = "write_batches_tests.rs"]
mod tests;

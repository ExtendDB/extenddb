// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! What a read of a base-table row answers when a transaction's marker is on
//! the row.
//!
//! GetItem is serializable with TransactWriteItems on the service, and a read
//! of a key a transaction holds answers its committed image (measured
//! 2026-12-09). Once the transaction's ledger entry is `COMMITTING`, its
//! commit point has passed: the members commit one at a time, so a member's
//! row may still carry the marker after another member reads as committed. A
//! read of such a row answers the image the ledger records for the member,
//! which is what the commit, or recovery, writes: PREPARE fences its marker
//! on the version its read saw, so the image it computed is the one the
//! commit applies. Under `PREPARING` or `CANCELLING`, and with no entry, it
//! answers the committed image: no item for a row PREPARE planted
//! ([`super::rows::planted_by_prepare`]), the stored item otherwise. A marker
//! with no entry is a TTL claim, or a transaction that finished after the
//! row was read; the row is read once more to tell the two apart.
//!
//! Only rows with a marker pay the ledger read, once per transaction in a
//! read.

use std::collections::HashMap;

use cdrs_tokio::types::IntoRustByName;
use extenddb_core::types::{Item, TableKeyInfo, extract_key};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{SortKeyValue, composite_pk_to_text, parse_sk, sk_column, sk_info};
use uuid::Uuid;

use super::ddl::data_table_name;
use super::json_to_item;
use super::rows::{PLANTED_COLUMNS, Row, planted_by_prepare};
use super::transaction_ledger::{LedgerOp, TransactionState};
use crate::CassandraEngine;

/// What a base-table row reads as.
#[derive(Debug)]
pub(super) enum RowRead {
    /// A committed item, or the image a committing transaction writes.
    Item(Item),
    /// No item: the key of a row a transaction holds.
    Held(Item),
    /// No item and nothing to count: a row without `item_data`.
    Empty,
}

/// The reads of marked rows in one request, with the ledger entries they
/// needed.
pub(super) struct MarkedRows<'a> {
    engine: &'a CassandraEngine,
    /// Per transaction ID: the ops of its ledger entry when it is
    /// `COMMITTING`, `Some(None)` for another state, `None` for no entry.
    ledgers: HashMap<Uuid, Option<Option<Vec<LedgerOp>>>>,
}

impl<'a> MarkedRows<'a> {
    pub(super) fn new(engine: &'a CassandraEngine) -> Self {
        Self {
            engine,
            ledgers: HashMap::new(),
        }
    }

    /// What `row` of `key_info`'s data table, read with `item_data` and
    /// [`PLANTED_COLUMNS`], reads as.
    pub(super) async fn read(
        &mut self,
        key_info: &TableKeyInfo,
        row: &Row,
    ) -> Result<RowRead, StorageError> {
        let first = self.read_once(key_info, row).await?;
        match first {
            Step::Done(read) => Ok(read),
            Step::NoEntry { item } => {
                // Read the row again: a transaction that finished after the
                // first read left it without a marker, or removed it.
                // A row that is gone was deleted by that transaction: it
                // holds no item, and its key still ends the read.
                let again = self.reread(key_info, &item).await?;
                match again {
                    None => Ok(RowRead::Held(extract_key(&item, &key_info.key_schema))),
                    Some(row) => match self.read_once(key_info, &row).await? {
                        Step::Done(read) => Ok(read),
                        Step::NoEntry { item } => Ok(committed_image(&row, item, key_info)?),
                    },
                }
            }
        }
    }

    async fn read_once(
        &mut self,
        key_info: &TableKeyInfo,
        row: &Row,
    ) -> Result<Step, StorageError> {
        // Fails on a row read without the planted columns.
        planted_by_prepare(row)?;
        let item_data: Option<String> = row
            .get_by_name("item_data")
            .map_err(|e| StorageError::Internal(format!("read item_data: {e}")))?;
        let Some(item_data) = item_data else {
            return Ok(Step::Done(RowRead::Empty));
        };
        let item = json_to_item(item_data)?;
        let marker: Option<Uuid> = row
            .get_by_name("prepared_txn_id")
            .map_err(|e| StorageError::Internal(format!("read prepared_txn_id: {e}")))?;
        let Some(marker) = marker else {
            return Ok(Step::Done(RowRead::Item(item)));
        };
        crate::test_hooks::transact_prepared::before_ledger_read(&key_info.account_id).await;
        let Some(state) = self.ledger(&key_info.account_id, marker).await? else {
            return Ok(Step::NoEntry { item });
        };
        if let Some(ops) = state
            && let Some(op) = member_op(ops, key_info, &item)?
        {
            match (op.op.as_str(), op.item_data.as_deref()) {
                ("PUT" | "UPDATE", Some(image)) => {
                    return Ok(Step::Done(RowRead::Item(json_to_item(image.to_owned())?)));
                }
                ("DELETE", _) => {
                    return Ok(Step::Done(RowRead::Held(extract_key(
                        &item,
                        &key_info.key_schema,
                    ))));
                }
                _ => {}
            }
        }
        Ok(Step::Done(committed_image(row, item, key_info)?))
    }

    /// The ledger state of `txn_id` (see `ledgers`), read once per request.
    async fn ledger(
        &mut self,
        account_id: &str,
        txn_id: Uuid,
    ) -> Result<Option<&Option<Vec<LedgerOp>>>, StorageError> {
        if !self.ledgers.contains_key(&txn_id) {
            let keyspace = self.engine.account_keyspace(account_id);
            let entry = self.engine.read_ledger_entry(&keyspace, txn_id).await?;
            let state = match entry {
                None => None,
                Some(entry)
                    if TransactionState::from_str(&entry.state)
                        == Some(TransactionState::Committing) =>
                {
                    Some(Some(entry.parse_ops()?))
                }
                Some(_) => Some(None),
            };
            self.ledgers.insert(txn_id, state);
        }
        Ok(self.ledgers.get(&txn_id).and_then(Option::as_ref))
    }

    /// The row of the key of `item`, read again.
    async fn reread(
        &self,
        key_info: &TableKeyInfo,
        item: &Item,
    ) -> Result<Option<Row>, StorageError> {
        let keyspace = self.engine.account_keyspace(&key_info.account_id);
        let table = data_table_name(&key_info.table_id);
        let pk = composite_pk_to_text(item, &key_info.key_schema)?;
        let sk = match sk_info(&key_info.key_schema, &key_info.attribute_definitions) {
            Some((name, sk_type)) => {
                let value = item
                    .get(name)
                    .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
                Some((parse_sk(value, sk_type)?, sk_column(sk_type)))
            }
            None => None,
        };
        super::select_by_pk(
            &self.engine.session,
            &keyspace,
            &table,
            &format!("item_data, {PLANTED_COLUMNS}"),
            &pk,
            sk.as_ref().map(|(value, _)| value),
            sk.as_ref().map(|(_, col)| *col),
        )
        .await
    }
}

/// The first read of a row: done, or a marker with no ledger entry.
enum Step {
    Done(RowRead),
    NoEntry { item: Item },
}

/// The committed image of `row`, whose `item_data` is `item`: no item for a
/// row PREPARE planted, the item otherwise.
fn committed_image(
    row: &Row,
    item: Item,
    key_info: &TableKeyInfo,
) -> Result<RowRead, StorageError> {
    if planted_by_prepare(row)? {
        Ok(RowRead::Held(extract_key(&item, &key_info.key_schema)))
    } else {
        Ok(RowRead::Item(item))
    }
}

/// The op of `ops` that writes the key of `item` on `key_info`'s table.
fn member_op<'o>(
    ops: &'o [LedgerOp],
    key_info: &TableKeyInfo,
    item: &Item,
) -> Result<Option<&'o LedgerOp>, StorageError> {
    let pk = composite_pk_to_text(item, &key_info.key_schema)?;
    let sk = match sk_info(&key_info.key_schema, &key_info.attribute_definitions) {
        Some((name, sk_type)) => item
            .get(name)
            .map(|value| parse_sk(value, sk_type))
            .transpose()?,
        None => None,
    };
    for op in ops {
        if op.table_id != key_info.table_id || op.pk != pk {
            continue;
        }
        let same_sk = match (&sk, &op.sk_col, &op.sk_val) {
            (None, None, None) => true,
            (Some(sk), Some(col), Some(val)) => {
                same_sort_key(sk, &super::transactions::ledger_sk_to_sort_key(col, val)?)
            }
            _ => false,
        };
        if same_sk {
            return Ok(Some(op));
        }
    }
    Ok(None)
}

fn same_sort_key(a: &SortKeyValue, b: &SortKeyValue) -> bool {
    match (a, b) {
        (SortKeyValue::S(a), SortKeyValue::S(b)) => a == b,
        (SortKeyValue::N(a), SortKeyValue::N(b)) => a == b,
        (SortKeyValue::B(a), SortKeyValue::B(b)) => a == b,
        _ => false,
    }
}

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! What the `ClientRequestToken` tests of `TransactWriteItems` share: sends
//! of a transaction with a token, reads of the token row and of the ledger
//! entries of a token, and a recovery pass.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use extenddb_core::expression::{Expr, ExpressionMaps, PathElement, UpdateAction};
use extenddb_core::types::{
    AttributeValue, Item, ReturnValuesOnConditionCheckFailure, TableKeyInfo,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::{
    DataEngine, IdempotencyKey, ReadOptions, TransactWriteImages, TransactWriteOp,
};
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::data::transaction_ledger::LedgerEntry;
use extenddb_storage_cassandra::test_hooks::Pause;
use tokio::task::JoinHandle;

pub const FINGERPRINT: &str = "0123456789abcdef";

/// How long a test waits for a send to reach a pause before it fails.
const REACH_DEADLINE: Duration = Duration::from_secs(60);

pub fn item(id: &str) -> Item {
    Item::from([("id".to_owned(), AttributeValue::S(id.to_owned()))])
}

pub fn new_token() -> String {
    format!("tok-{}", uuid::Uuid::new_v4().simple())
}

/// Wait for a send to reach `pause`, failing the test after a minute
/// instead of hanging when the send never gets there.
pub async fn reached(pause: &Pause) {
    tokio::time::timeout(REACH_DEADLINE, pause.reached())
        .await
        .expect("the send did not reach its pause within a minute");
}

/// What one send carries.
#[derive(Clone, Default)]
pub struct Send {
    /// A Put of each of these keys.
    pub puts: Vec<&'static str>,
    /// A ConditionCheck `attribute_exists(id)` on this key.
    pub check: Option<&'static str>,
    /// An Update `ADD c :one` on each of these keys.
    pub adds: Vec<&'static str>,
    /// The request fingerprint, [`FINGERPRINT`] when `None`.
    pub fingerprint: Option<&'static str>,
}

impl Send {
    pub fn puts(puts: &[&'static str]) -> Self {
        Self {
            puts: puts.to_vec(),
            ..Self::default()
        }
    }

    pub fn checked(mut self, key: &'static str) -> Self {
        self.check = Some(key);
        self
    }

    pub fn add(key: &'static str) -> Self {
        Self::adds(&[key])
    }

    pub fn adds(keys: &[&'static str]) -> Self {
        Self {
            adds: keys.to_vec(),
            ..Self::default()
        }
    }

    pub fn with_fingerprint(mut self, fingerprint: &'static str) -> Self {
        self.fingerprint = Some(fingerprint);
        self
    }

    /// Send it with `token`, in a task of its own.
    pub fn send(
        &self,
        engine: &Arc<CassandraEngine>,
        key_info: &TableKeyInfo,
        token: &str,
    ) -> JoinHandle<Result<TransactWriteImages, StorageError>> {
        self.spawn(engine, key_info, Some(token))
    }

    /// Send it with no token, in a task of its own.
    pub fn send_without_token(
        &self,
        engine: &Arc<CassandraEngine>,
        key_info: &TableKeyInfo,
    ) -> JoinHandle<Result<TransactWriteImages, StorageError>> {
        self.spawn(engine, key_info, None)
    }

    fn spawn(
        &self,
        engine: &Arc<CassandraEngine>,
        key_info: &TableKeyInfo,
        token: Option<&str>,
    ) -> JoinHandle<Result<TransactWriteImages, StorageError>> {
        let engine = Arc::clone(engine);
        let key_info = key_info.clone();
        let this = self.clone();
        let token = token.map(str::to_owned);
        tokio::spawn(async move {
            let puts: Vec<Item> = this.puts.iter().map(|id| item(id)).collect();
            let check = this.check.map(item);
            let adds: Vec<Item> = this.adds.iter().map(|id| item(id)).collect();
            let maps = ExpressionMaps::new(
                HashMap::new(),
                HashMap::from([("one".to_owned(), AttributeValue::N("1".to_owned()))]),
            );
            let condition = Expr::Function {
                name: "attribute_exists".to_owned(),
                args: vec![Expr::Path(vec![PathElement::Attribute("id".to_owned())])],
            };
            let actions = [UpdateAction::Add {
                path: vec![PathElement::Attribute("c".to_owned())],
                value: Expr::Placeholder("one".to_owned()),
            }];
            let mut ops: Vec<TransactWriteOp<'_>> = puts
                .iter()
                .map(|item| TransactWriteOp::Put {
                    key_info: &key_info,
                    item,
                    condition: None,
                    maps: &maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                    stream: None,
                })
                .collect();
            for key in &adds {
                ops.push(TransactWriteOp::Update {
                    key_info: &key_info,
                    key,
                    actions: &actions,
                    condition: None,
                    maps: &maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                    stream: None,
                });
            }
            if let Some(key) = check.as_ref() {
                ops.push(TransactWriteOp::ConditionCheck {
                    key_info: &key_info,
                    key,
                    condition: &condition,
                    maps: &maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                });
            }
            let idempotency = token.as_deref().map(|token| IdempotencyKey {
                account_id: &key_info.account_id,
                token,
                fingerprint: this.fingerprint.unwrap_or(FINGERPRINT),
            });
            engine.transact_write_items(&ops, idempotency).await
        })
    }

    /// Send it with `token` and wait for the answer.
    pub async fn run(
        &self,
        engine: &Arc<CassandraEngine>,
        key_info: &TableKeyInfo,
        token: &str,
    ) -> Result<TransactWriteImages, StorageError> {
        self.send(engine, key_info, token).await.expect("join")
    }
}

pub async fn exists(engine: &CassandraEngine, key_info: &TableKeyInfo, id: &str) -> bool {
    engine
        .get_item(key_info, &item(id), ReadOptions::new(true))
        .await
        .expect("get_item")
        .is_some()
}

/// The `c` attribute of the item `id`.
pub async fn counter(
    engine: &CassandraEngine,
    key_info: &TableKeyInfo,
    id: &str,
) -> Option<String> {
    engine
        .get_item(key_info, &item(id), ReadOptions::new(true))
        .await
        .expect("get_item")
        .and_then(|item| match item.get("c") {
            Some(AttributeValue::N(n)) => Some(n.clone()),
            _ => None,
        })
}

/// The `state` and `txn_id` of the token row of `token`, read at
/// `LOCAL_SERIAL`.
pub async fn token_row(
    engine: &CassandraEngine,
    account_id: &str,
    token: &str,
) -> Option<(String, uuid::Uuid)> {
    use cdrs_tokio::types::IntoRustByName as _;
    let rows = extenddb_storage_cassandra::cassandra_util::query_rows_serial::<StorageError>(
        &engine.session_arc(),
        &format!(
            "SELECT state, txn_id FROM {}.transaction_tokens WHERE account_id = ? AND \"token\" = ?",
            engine.catalog_keyspace()
        ),
        cdrs_tokio::query_values!(account_id, token),
        "token_row",
    )
    .await
    .expect("read the token row");
    rows.first().map(|row| {
        (
            row.get_r_by_name("state").expect("state"),
            row.get_r_by_name("txn_id").expect("txn_id"),
        )
    })
}

/// The ledger entries of `token` in the account of `key_info`.
pub async fn ledger_entries(
    engine: &CassandraEngine,
    key_info: &TableKeyInfo,
    token: &str,
) -> Vec<LedgerEntry> {
    let keyspace = engine.account_keyspace(&key_info.account_id);
    engine
        .scan_old_transactions(&keyspace, i64::MAX)
        .await
        .expect("scan ledger")
        .into_iter()
        .filter(|entry| entry.client_token.as_deref() == Some(token))
        .collect()
}

/// Resolve every ledger entry of `token` in the account, as the recovery
/// worker does for an entry older than its timeout; the number resolved.
pub async fn recover(engine: &CassandraEngine, key_info: &TableKeyInfo, token: &str) -> usize {
    let keyspace = engine.account_keyspace(&key_info.account_id);
    let entries = ledger_entries(engine, key_info, token).await;
    for entry in &entries {
        engine
            .recover_transaction(&keyspace, entry.txn_id)
            .await
            .expect("recover_transaction");
    }
    entries.len()
}

pub fn is_canceled<T>(result: &Result<T, StorageError>) -> bool {
    matches!(result, Err(StorageError::TransactionCanceled(_)))
}

/// A send of `ADD c :one` on `ctr1` and `ctr2` with no token, in a task of
/// its own, held before its second PREPARE marker. Returns the send, the
/// held pause and the send's ledger entry, the only one in the account.
pub async fn tokenless_send_held_before_its_second_marker(
    engine: &Arc<CassandraEngine>,
    key_info: &TableKeyInfo,
) -> (
    JoinHandle<Result<TransactWriteImages, StorageError>>,
    Arc<Pause>,
    uuid::Uuid,
) {
    use extenddb_storage_cassandra::test_hooks::pause_before_prepare_marker;
    let account = &key_info.account_id;
    let on_first = pause_before_prepare_marker(account);
    let send = Send::adds(&["ctr1", "ctr2"]).send_without_token(engine, key_info);
    reached(&on_first).await;
    let on_second = pause_before_prepare_marker(account);
    on_first.release();
    reached(&on_second).await;
    let entries = engine
        .scan_old_transactions(&engine.account_keyspace(account), i64::MAX)
        .await
        .expect("scan ledger");
    assert_eq!(entries.len(), 1, "the entries of the send");
    assert_eq!(entries[0].client_token, None);
    (send, on_second, entries[0].txn_id)
}

/// After a send on `ctr1` and `ctr2` did not commit: a later send on `ctr2`
/// commits with `c` at 1, and `ctr1` holds no item.
pub async fn the_second_key_takes_a_later_send(
    engine: &Arc<CassandraEngine>,
    key_info: &TableKeyInfo,
) {
    let later = Send::add("ctr2")
        .send_without_token(engine, key_info)
        .await
        .expect("join");
    assert!(later.is_ok(), "a later send on the second key: {later:?}");
    assert_eq!(
        counter(engine, key_info, "ctr2").await.as_deref(),
        Some("1")
    );
    assert_eq!(counter(engine, key_info, "ctr1").await, None);
}

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A PutItem or UpdateItem whose version check loses its answer.
//!
//! An update of an existing item sends the same statement again and decides
//! from that answer, and from the row when the resend is refused. A create
//! decides from the row alone. A write that committed answers success and
//! is stored once, and so does an update that never ran or whose statement
//! reaches the node after the resend. A resend that a held row refused is
//! sent again once the row is free. A write that cannot be settled fails
//! and is not run again: a create that never ran, a create whose statement
//! is late, a write whose item another writer changed in the gap (also to
//! the same image), a write whose check read fails, and a committed write
//! whose version is not unique because the stored version is ahead of the
//! clock.

use std::collections::HashMap;
use std::time::Duration;

use crate::helpers::{IsolatedAccount, IsolatedEngine, isolated_account, isolated_engine};
use extenddb_core::expression::{self, ExpressionMaps};
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, CreateTableInput, Item, KeySchemaElement, KeyType,
    ScalarAttributeType,
};
use extenddb_storage::DataEngine as _;
use extenddb_storage::error::StorageError;
use extenddb_storage_cassandra::test_hooks::{self, ProgressWriteFault};

fn table_input(name: &str) -> CreateTableInput {
    CreateTableInput {
        table_name: name.to_string(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "id".to_string(),
            key_type: KeyType::Hash,
        }],
        attribute_definitions: vec![AttributeDefinition {
            attribute_name: "id".to_string(),
            attribute_type: ScalarAttributeType::S,
        }],
        local_secondary_indexes: None,
        global_secondary_indexes: None,
        vector_indexes: None,
        billing_mode: None,
        table_throughput_mode: None,
        provisioned_throughput: None,
        on_demand_throughput: None,
        stream_specification: None,
        sse_specification: None,
        tags: None,
        table_class: None,
        deletion_protection_enabled: None,
        warm_throughput: None,
    }
}

fn key() -> Item {
    Item::from([("id".to_string(), AttributeValue::S("hot".to_string()))])
}

/// The write a case sends.
#[derive(Clone, Copy)]
enum Write {
    /// `ADD n :one SET l = list_append(if_not_exists(l, :empty), :a1)`.
    Update,
    /// The same, with `ConditionExpression attribute_not_exists(id)`.
    CreateOnlyUpdate,
    /// PutItem of `n` 1 and `l` of one.
    Put,
}

async fn fixture(tag: &str, existing: bool) -> (IsolatedEngine, IsolatedAccount) {
    let isolated = isolated_engine(tag).await;
    let account = isolated_account(&isolated, table_input("LostAnswer")).await;
    if existing {
        let mut item = key();
        item.insert("n".to_string(), AttributeValue::N("0".to_string()));
        isolated
            .engine
            .put_item(
                &account.key_info,
                item,
                false,
                None,
                &ExpressionMaps::default(),
                None,
            )
            .await
            .expect("put_item");
    }
    (isolated, account)
}

async fn write(
    isolated: &IsolatedEngine,
    account: &IsolatedAccount,
    write: Write,
) -> Result<(), StorageError> {
    if let Write::Put = write {
        let mut item = key();
        item.insert("n".to_string(), AttributeValue::N("1".to_string()));
        item.insert(
            "l".to_string(),
            AttributeValue::L(vec![AttributeValue::S("a1".to_string())]),
        );
        return isolated
            .engine
            .put_item(
                &account.key_info,
                item,
                false,
                None,
                &ExpressionMaps::default(),
                None,
            )
            .await
            .map(|_| ());
    }
    let tokens =
        expression::tokenize("ADD n :one SET l = list_append(if_not_exists(l, :empty), :a1)")
            .unwrap();
    let actions = expression::parse_update(&tokens).unwrap();
    let condition = matches!(write, Write::CreateOnlyUpdate).then(|| {
        expression::parse_condition(&expression::tokenize("attribute_not_exists(id)").unwrap())
            .unwrap()
    });
    // Keys carry no leading colon, as the engine builds them.
    let values = HashMap::from([
        ("one".to_string(), AttributeValue::N("1".to_string())),
        ("empty".to_string(), AttributeValue::L(vec![])),
        (
            "a1".to_string(),
            AttributeValue::L(vec![AttributeValue::S("a1".to_string())]),
        ),
    ]);
    let maps = ExpressionMaps::new(HashMap::new(), values);
    isolated
        .engine
        .update_item(
            &account.key_info,
            &key(),
            &actions,
            false,
            false,
            condition.as_ref(),
            &maps,
            None,
        )
        .await
        .map(|_| ())
}

/// The stored `n` and the length of the stored `l`, or `None` with no item.
async fn stored(isolated: &IsolatedEngine, account: &IsolatedAccount) -> Option<(String, usize)> {
    let item = isolated
        .engine
        .get_item(
            &account.key_info,
            &key(),
            extenddb_storage::ReadOptions::default(),
        )
        .await
        .expect("get_item")?;
    let n = match item.get("n") {
        Some(AttributeValue::N(n)) => n.clone(),
        other => panic!("n: {other:?}"),
    };
    let appended = match item.get("l") {
        Some(AttributeValue::L(l)) => l.len(),
        other => panic!("l: {other:?}"),
    };
    Some((n, appended))
}

/// Each case: a name, the faults of the version check's sends, whether the
/// item exists first, the write, whether the call succeeds, and the stored
/// `n` and length of `l` after it.
type Case = (
    &'static str,
    &'static [ProgressWriteFault],
    bool,
    Write,
    bool,
    Option<(&'static str, usize)>,
);

const ONCE: Option<(&str, usize)> = Some(("1", 1));

/// A lost answer, settled or not. No case stores the write twice.
#[tokio::test]
async fn a_lost_answer_is_settled_or_fails_and_is_never_stored_twice() {
    use ProgressWriteFault::{Landed, Late, Lost};
    use Write::{CreateOnlyUpdate, Put, Update};
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let cases: &[Case] = &[
        ("committed", &[Landed], true, Update, true, ONCE),
        ("not run", &[Lost], true, Update, true, ONCE),
        (
            "committed, the resend's answer lost",
            &[Landed, Landed],
            true,
            Update,
            true,
            ONCE,
        ),
        (
            "not run, the resend not run",
            &[Lost, Lost],
            true,
            Update,
            true,
            ONCE,
        ),
        (
            "arrives after the resend",
            &[Late],
            true,
            Update,
            true,
            ONCE,
        ),
        ("put committed", &[Landed], true, Put, true, ONCE),
        (
            "put arrives after the resend",
            &[Late],
            true,
            Put,
            true,
            ONCE,
        ),
        ("create committed", &[Landed], false, Update, true, ONCE),
        (
            "conditional create committed",
            &[Landed],
            false,
            CreateOnlyUpdate,
            true,
            ONCE,
        ),
        ("create not run", &[Lost], false, Update, false, None),
        (
            "create arrives after the check",
            &[Late],
            false,
            Update,
            false,
            ONCE,
        ),
    ];
    for (i, &(case, faults, existing, op, succeeds, expected)) in cases.iter().enumerate() {
        let (isolated, account) = fixture(&format!("ola{i}"), existing).await;
        test_hooks::fail_occ_writes(&account.key_info.account_id, faults);

        let result = write(&isolated, &account, op).await;

        if succeeds {
            assert!(result.is_ok(), "{case}: {result:?}");
        } else {
            assert!(
                matches!(result, Err(StorageError::Internal(_))),
                "{case}: must fail without running again, got {result:?}"
            );
        }
        assert_eq!(
            stored(&isolated, &account).await,
            expected.map(|(n, l)| (n.to_string(), l)),
            "{case}"
        );
    }
}

/// A committed write whose check read fails answers an internal error, not
/// a transient one that BatchWriteItem would send again.
#[tokio::test]
async fn a_failed_check_read_is_not_transient() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let (isolated, account) = fixture("olc", true).await;
    let keyspace = isolated
        .engine
        .account_keyspace(&account.key_info.account_id);
    test_hooks::fail_occ_writes(&account.key_info.account_id, &[ProgressWriteFault::Landed]);
    test_hooks::fail_reads_after_write(&keyspace, usize::MAX);

    let result = write(&isolated, &account, Write::Update).await;

    test_hooks::fail_reads_after_write(&keyspace, 0);
    assert!(
        matches!(result, Err(StorageError::Internal(_))),
        "got {result:?}"
    );
    assert_eq!(
        stored(&isolated, &account).await,
        Some(("1".to_string(), 1))
    );
}

/// Another writer changes the row between the lost answer and the resend.
/// The write cannot tell its own commit from that change, so it fails and
/// is not run again. The other writer computes the same image when the lost
/// write never ran (`n` 1, `l` of one), and builds on it when it committed.
#[tokio::test]
async fn a_row_changed_after_a_lost_answer_fails_the_write_without_running_it_again() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let cases: &[(&str, ProgressWriteFault, (&str, usize))] = &[
        (
            "not run, the other writer stored the same image",
            ProgressWriteFault::Lost,
            ("1", 1),
        ),
        (
            "committed, the other writer built on it",
            ProgressWriteFault::Landed,
            ("2", 2),
        ),
    ];
    for (i, &(case, fault, expected)) in cases.iter().enumerate() {
        let (isolated, account) = fixture(&format!("olb{i}"), true).await;
        let account_id = account.key_info.account_id.clone();
        test_hooks::fail_occ_writes(&account_id, &[fault]);
        let pause = test_hooks::pause_after_occ_write_lost_answer(&account_id);

        let (lost, other) = tokio::join!(write(&isolated, &account, Write::Update), async {
            let reached = tokio::time::timeout(Duration::from_secs(60), pause.reached()).await;
            let other = write(&isolated, &account, Write::Update).await;
            pause.release();
            (reached, other)
        });
        let (reached, other) = other;

        assert!(
            reached.is_ok(),
            "{case}: the write did not lose an answer: {lost:?}"
        );
        assert!(other.is_ok(), "{case}: the other writer: {other:?}");
        assert!(
            matches!(lost, Err(StorageError::Internal(_))),
            "{case}: the write whose row changed must fail, got {lost:?}"
        );
        assert_eq!(
            stored(&isolated, &account).await,
            Some((expected.0.to_string(), expected.1)),
            "{case}"
        );
    }
}

/// Set `assignments` on the item's row through Paxos.
async fn set_on_row(
    isolated: &IsolatedEngine,
    account: &IsolatedAccount,
    assignments: &str,
    mut values: Vec<cdrs_tokio::types::value::Value>,
) {
    let cql = format!(
        "UPDATE {}.items_{} SET {assignments} WHERE pk = ? IF EXISTS",
        isolated
            .engine
            .account_keyspace(&account.key_info.account_id),
        account.key_info.table_id.replace('-', "_")
    );
    values.push("hot".into());
    let result = isolated
        .engine
        .session_arc()
        .query_with_values(&cql, cdrs_tokio::query::QueryValues::SimpleValues(values))
        .await
        .expect("write the row");
    assert!(
        extenddb_storage_cassandra::cassandra_util::lwt_applied(&result).unwrap(),
        "the row write did not apply"
    );
}

/// A transaction holds the row when the write sends its statement again.
/// The refused resend finds the fenced version still stored, so the write
/// sends the statement again once the row is free, and stores it once.
#[tokio::test]
async fn a_resend_that_a_held_row_refused_is_sent_again() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let (isolated, account) = fixture("olh", true).await;
    let account_id = account.key_info.account_id.clone();
    test_hooks::fail_occ_writes(&account_id, &[ProgressWriteFault::Lost]);
    let lost = test_hooks::pause_after_occ_write_lost_answer(&account_id);

    let (result, ()) = tokio::join!(write(&isolated, &account, Write::Update), async {
        tokio::time::timeout(Duration::from_secs(60), lost.reached())
            .await
            .expect("the write did not lose an answer");
        let txn_id = cdrs_tokio::types::value::Bytes::new(uuid::Uuid::new_v4().as_bytes().to_vec());
        set_on_row(
            &isolated,
            &account,
            "prepared_txn_id = ?",
            vec![txn_id.into()],
        )
        .await;
        let refused = test_hooks::pause_after_occ_write_lost_answer(&account_id);
        lost.release();
        tokio::time::timeout(Duration::from_secs(60), refused.reached())
            .await
            .expect("the held row did not refuse the resend");
        set_on_row(&isolated, &account, "prepared_txn_id = null", vec![]).await;
        refused.release();
    });

    assert!(result.is_ok(), "{result:?}");
    assert_eq!(
        stored(&isolated, &account).await,
        Some(("1".to_string(), 1))
    );
}

/// A stored version ahead of the clock makes the next version
/// `previous + 1`, which another writer of the same base also stores. A
/// committed write whose answer was lost then cannot tell its commit from
/// theirs, so it fails and is not run again.
#[tokio::test]
async fn a_version_ahead_of_the_clock_does_not_settle_a_lost_answer() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let (isolated, account) = fixture("olv", true).await;
    let ahead = chrono::Utc::now().timestamp_micros() + 3_600_000_000;
    set_on_row(&isolated, &account, "version = ?", vec![ahead.into()]).await;
    test_hooks::fail_occ_writes(&account.key_info.account_id, &[ProgressWriteFault::Landed]);

    let result = write(&isolated, &account, Write::Update).await;

    assert!(
        matches!(result, Err(StorageError::Internal(_))),
        "got {result:?}"
    );
    assert_eq!(
        stored(&isolated, &account).await,
        Some(("1".to_string(), 1))
    );
}

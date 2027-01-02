// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! An UpdateTable refused for an index that another request changes at the
//! same moment keeps none of its table changes, and is refused at once with
//! the service's answers, against a live MongoDB replica set from
//! `EXTENDDB_TEST_MONGODB_URI`, for example
//! `mongodb://127.0.0.1:27105/?directConnection=true`. Without the variable
//! every test here reports a skip and passes, unless
//! `EXTENDDB_TEST_MONGODB_REQUIRED` is set, as in CI. Each test uses its own
//! catalog and data databases and drops them when it passes. Every request
//! runs under a deadline, so a claim that is never released fails a test in
//! seconds.

use std::future::Future;
use std::time::Duration;

use extenddb_core::types::{
    CreateTableInput, DescribeTableInput, ONLINE_INDEX_LIMIT, TableDescription, UpdateTableInput,
};
use extenddb_storage::TableEngine;
use extenddb_storage::error::StorageError;
use mongodb::bson::{Document, doc};
use serde_json::{Value, json};

use super::IndexActions;
use crate::MongoEngine;

const ACCOUNT: &str = "123456789012";
const INDEX: &str = "GsiX";

/// Rounds of each race. Without the claim the refused request kept its
/// changes in every refused round.
const ROUNDS: usize = 10;

/// The bound on one request, or one race round of two.
const DEADLINE: Duration = Duration::from_secs(15);

fn uri() -> Option<String> {
    let uri = std::env::var("EXTENDDB_TEST_MONGODB_URI")
        .ok()
        .filter(|u| !u.trim().is_empty());
    assert!(
        uri.is_some() || std::env::var_os("EXTENDDB_TEST_MONGODB_REQUIRED").is_none(),
        "EXTENDDB_TEST_MONGODB_REQUIRED is set but EXTENDDB_TEST_MONGODB_URI is not; the \
         MongoDB index update claim tests must run, not skip"
    );
    uri
}

/// Two engines on the same databases of their own (two server instances on
/// one catalog), or `None` (after printing why) when no replica set is named.
async fn engines() -> Option<(MongoEngine, MongoEngine)> {
    let Some(uri) = uri() else {
        eprintln!("SKIP: EXTENDDB_TEST_MONGODB_URI is not set.");
        return None;
    };
    let tag = uuid::Uuid::new_v4().simple().to_string();
    let make = || async {
        let client = mongodb::Client::with_uri_str(&uri).await.expect("client");
        MongoEngine::for_test(
            &client,
            client.database(&format!("t{}_cat", &tag[..12])),
            client.database(&format!("t{}_data", &tag[..12])),
        )
    };
    let (one, two) = (make().await, make().await);
    one.catalog_db
        .collection::<Document>("settings")
        .insert_one(doc! { "_id": "control_plane_delay_seconds", "value": "0" })
        .await
        .expect("settings");
    Some((one, two))
}

async fn drop_databases(engine: &MongoEngine) {
    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}

async fn within<T>(what: &str, f: impl Future<Output = T>) -> T {
    tokio::time::timeout(DEADLINE, f)
        .await
        .unwrap_or_else(|_| panic!("{what} did not answer within {DEADLINE:?}: a claim was left"))
}

fn gsi(name: &str) -> Value {
    json!({
        "IndexName": name,
        "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "ALL"}
    })
}

/// An on-demand table `name`, with `GsiX` when `with_index`.
async fn make_table(engine: &MongoEngine, name: &str, with_index: bool) -> String {
    let mut input = json!({
        "TableName": name,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gk", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST"
    });
    if with_index {
        input["GlobalSecondaryIndexes"] = json!([gsi(INDEX)]);
    }
    let input: CreateTableInput = serde_json::from_value(input).expect("create input");
    within("CreateTable", engine.create_table(ACCOUNT, input))
        .await
        .expect("create the table")
        .table_id
}

async fn describe(engine: &MongoEngine, name: &str) -> TableDescription {
    engine
        .describe_table(
            ACCOUNT,
            DescribeTableInput {
                table_name: name.to_owned(),
            },
        )
        .await
        .expect("describe")
}

/// The race kinds: what the request with only the index action sends, and
/// what the other one sends beside its table change.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    /// Both create `GsiX`.
    Create,
    /// Both delete `GsiX`.
    Delete,
    /// One deletes `GsiX`; the other updates its WarmThroughput.
    UpdateVsDelete,
}

fn bare_action(kind: Kind) -> Value {
    match kind {
        Kind::Create => json!([{ "Create": gsi(INDEX) }]),
        Kind::Delete | Kind::UpdateVsDelete => json!([{ "Delete": { "IndexName": INDEX } }]),
    }
}

fn changing_action(kind: Kind) -> Value {
    match kind {
        Kind::UpdateVsDelete => json!([{ "Update": {
            "IndexName": INDEX,
            "WarmThroughput": { "ReadUnitsPerSecond": 15000 }
        } }]),
        other => bare_action(other),
    }
}

/// The table changes an UpdateTable can carry beside an index action, each
/// as the members it adds to the request.
fn table_changes() -> Vec<(&'static str, Value)> {
    vec![
        (
            "OnDemandThroughput",
            json!({"OnDemandThroughput": {"MaxReadRequestUnits": 77, "MaxWriteRequestUnits": 77}}),
        ),
        (
            "BillingMode and ProvisionedThroughput",
            json!({
                "BillingMode": "PROVISIONED",
                "ProvisionedThroughput": {"ReadCapacityUnits": 3, "WriteCapacityUnits": 3}
            }),
        ),
        (
            "WarmThroughput",
            json!({"WarmThroughput": {"ReadUnitsPerSecond": 15000}}),
        ),
        (
            "StreamSpecification",
            json!({"StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}}),
        ),
        (
            "TableClass",
            json!({"TableClass": "STANDARD_INFREQUENT_ACCESS"}),
        ),
        (
            "DeletionProtectionEnabled",
            json!({"DeletionProtectionEnabled": true}),
        ),
    ]
}

fn update(name: &str, actions: Value, changes: Option<&Value>) -> UpdateTableInput {
    let mut input = json!({ "TableName": name, "GlobalSecondaryIndexUpdates": actions });
    input["AttributeDefinitions"] = json!([{"AttributeName": "gk", "AttributeType": "S"}]);
    if let Some(Value::Object(members)) = changes {
        for (k, v) in members {
            input[k] = v.clone();
        }
    }
    serde_json::from_value(input).expect("update input")
}

/// The members of a description that a table change can alter, and the
/// stored WarmThroughput of the table and of its indexes.
fn table_state(desc: &TableDescription) -> Value {
    let full = serde_json::to_value(desc).expect("describe json");
    let mut out = serde_json::Map::new();
    for key in [
        "BillingModeSummary",
        "ProvisionedThroughput",
        "OnDemandThroughput",
        "WarmThroughput",
        "StreamSpecification",
        "LatestStreamArn",
        "TableClassSummary",
        "DeletionProtectionEnabled",
    ] {
        out.insert(
            key.to_owned(),
            full.get(key).cloned().unwrap_or(Value::Null),
        );
    }
    // Not wire members: what the backend stored for a WarmThroughput.
    out.insert(
        "warm_throughput_record".to_owned(),
        Value::String(format!("{:?}", desc.warm_throughput_record)),
    );
    Value::Object(out)
}

fn in_use(state: &str, table: &str) -> String {
    format!(
        "Attempt to change a resource which is still in use: Index is being {state}.  \
         Table: {table} Index: {INDEX}"
    )
}

/// Whether `e` is a refusal the loser of a `kind` race may get: the claim's
/// in-use answer, or the index check's answer when the winner had finished.
fn is_loser_refusal(e: &StorageError, kind: Kind, table: &str) -> bool {
    match (kind, e) {
        (Kind::Create, StorageError::IndexesInUse(m)) => *m == in_use("created", table),
        (Kind::Create, StorageError::IndexAlreadyExists(n)) => n == INDEX,
        (Kind::Delete | Kind::UpdateVsDelete, StorageError::IndexesInUse(m)) => {
            *m == in_use("deleted", table) || *m == in_use("updated", table)
        }
        (Kind::Delete | Kind::UpdateVsDelete, StorageError::IndexNotFound(n)) => n == INDEX,
        _ => false,
    }
}

/// Race the bare index action (on `a`) against the one with `changes` (on
/// `b`), `ROUNDS` times on fresh tables. Returns (rounds where the second was
/// refused, rounds where it was refused and kept its changes).
async fn race(
    (a, b): (&MongoEngine, &MongoEngine),
    tag: &str,
    kind: Kind,
    changes: &Value,
) -> (usize, usize) {
    let (mut refused, mut kept) = (0, 0);
    for round in 0..ROUNDS {
        let name = format!("{tag}_{round}");
        make_table(a, &name, kind != Kind::Create).await;
        let before = table_state(&describe(a, &name).await);
        let bare = a.update_table(ACCOUNT, update(&name, bare_action(kind), None));
        let changing = b.update_table(ACCOUNT, update(&name, changing_action(kind), Some(changes)));
        // Alternate which request starts first, so each wins some rounds.
        let (ra, rb) = within("a race round", async {
            if round % 2 == 0 {
                tokio::join!(bare, changing)
            } else {
                let (rb, ra) = tokio::join!(changing, bare);
                (ra, rb)
            }
        })
        .await;
        match (&ra, &rb) {
            (Ok(_), Err(e)) if is_loser_refusal(e, kind, &name) => {
                refused += 1;
                let after = table_state(&describe(a, &name).await);
                if after != before {
                    kept += 1;
                    eprintln!("{name}: refused with {e:?} and kept {before} -> {after}");
                }
            }
            (Err(e), Ok(_)) if is_loser_refusal(e, kind, &name) => {}
            // The Update finished before the Delete began: both apply, in
            // that order, as they would one after the other.
            (Ok(_), Ok(_)) if kind == Kind::UpdateVsDelete => {
                let after = describe(a, &name).await;
                assert!(
                    after
                        .global_secondary_indexes
                        .iter()
                        .flatten()
                        .all(|g| g.index_name != INDEX),
                    "{name}: both applied, so the Delete came last, but the index is there"
                );
                assert_ne!(
                    table_state(&after),
                    before,
                    "{name}: both applied, but the Update's table change is not stored"
                );
            }
            other => {
                panic!("{name}: one of the two must apply and the other be refused: {other:?}")
            }
        }
    }
    (refused, kept)
}

async fn race_all(kind: Kind) {
    let Some((one, two)) = engines().await else {
        return;
    };
    let (mut refused, mut kept) = (0, 0);
    for (i, (label, changes)) in table_changes().iter().enumerate() {
        // Even shapes race on one instance, odd ones on two.
        let pair = if i % 2 == 0 {
            (&one, &one)
        } else {
            (&one, &two)
        };
        let (r, k) = race(pair, &format!("t{i}"), kind, changes).await;
        eprintln!(
            "{kind:?} {label}: {r} of {ROUNDS} rounds refused the request with changes, {k} kept them"
        );
        refused += r;
        kept += k;
    }
    assert!(
        refused > 0,
        "no round refused the request with table changes"
    );
    assert_eq!(
        kept, 0,
        "a request refused for an index the other request changed kept its table changes in \
         {kept} of {refused} refused rounds"
    );
    drop_databases(&one).await;
}

#[tokio::test]
async fn a_create_refused_by_a_concurrent_create_keeps_no_table_change() {
    race_all(Kind::Create).await;
}

#[tokio::test]
async fn a_delete_refused_by_a_concurrent_delete_keeps_no_table_change() {
    race_all(Kind::Delete).await;
}

#[tokio::test]
async fn an_update_refused_by_a_concurrent_delete_keeps_no_table_change() {
    race_all(Kind::UpdateVsDelete).await;
}

/// An index Update whose index a Delete removed after the engine read the
/// table but before this request's claim (the Delete's claim already
/// released) is refused by the index check, before the first write.
#[tokio::test]
async fn an_update_of_an_index_deleted_before_its_claim_keeps_no_table_change() {
    let Some((one, _)) = engines().await else {
        return;
    };
    make_table(&one, "gone", false).await;
    let before = table_state(&describe(&one, "gone").await);
    let changes = &table_changes()[0].1;
    let err = within(
        "the Update",
        one.update_table(
            ACCOUNT,
            update("gone", changing_action(Kind::UpdateVsDelete), Some(changes)),
        ),
    )
    .await
    .expect_err("an Update of a missing index is refused");
    assert!(
        matches!(&err, StorageError::IndexNotFound(n) if n == INDEX),
        "{err:?}"
    );
    assert_eq!(
        table_state(&describe(&one, "gone").await),
        before,
        "stored nothing"
    );
    drop_databases(&one).await;
}

fn actions(creates: &[&str], deletes: &[&str], updates: &[&str]) -> IndexActions {
    let own = |v: &[&str]| v.iter().map(|s| (*s).to_owned()).collect();
    IndexActions {
        creates: own(creates),
        deletes: own(deletes),
        updates: own(updates),
    }
}

/// While another request holds the table's claim, a conflicting request is
/// refused at once with the service's answer and stores nothing; a request
/// that does not conflict applies.
#[tokio::test]
async fn a_conflicting_request_is_refused_at_once_with_the_services_answers() {
    let Some((one, two)) = engines().await else {
        return;
    };
    let changes = &table_changes()[0].1;
    let cases: [(&str, IndexActions, Value, Option<String>); 6] = [
        (
            "same name created",
            actions(&[INDEX], &[], &[]),
            json!([{ "Create": gsi(INDEX) }]),
            Some(in_use("created", "hold0")),
        ),
        (
            "same name deleted",
            actions(&[], &[INDEX], &[]),
            json!([{ "Delete": { "IndexName": INDEX } }]),
            Some(in_use("deleted", "hold1")),
        ),
        (
            "another index created",
            actions(&["GsiY"], &[], &[]),
            json!([{ "Create": gsi(INDEX) }]),
            None,
        ),
        (
            "an update of the index being deleted",
            actions(&[], &[INDEX], &[]),
            json!([{ "Update": { "IndexName": INDEX, "WarmThroughput": { "ReadUnitsPerSecond": 15000 } } }]),
            Some(in_use("deleted", "hold3")),
        ),
        (
            "a delete of the index being updated",
            actions(&[], &[], &[INDEX]),
            json!([{ "Delete": { "IndexName": INDEX } }]),
            Some(in_use("updated", "hold4")),
        ),
        (
            "two updates",
            actions(&[], &[], &[INDEX]),
            json!([{ "Update": { "IndexName": INDEX, "WarmThroughput": { "ReadUnitsPerSecond": 15000 } } }]),
            Some(String::new()),
        ),
    ];
    for (i, (label, held, sent, answer)) in cases.into_iter().enumerate() {
        let name = format!("hold{i}");
        // The sent Create needs a table without the index; the others need it.
        let table_id = make_table(&one, &name, i != 0 && i != 2).await;
        let before = table_state(&describe(&one, &name).await);
        let claim = within(
            "the claim",
            one.claim_index_updates(&table_id, &name, &held),
        )
        .await
        .expect("take the claim");
        let started = std::time::Instant::now();
        let result = within(
            "the request",
            two.update_table(ACCOUNT, update(&name, sent, Some(changes))),
        )
        .await;
        match answer {
            Some(text) if text.is_empty() => {
                result.unwrap_or_else(|e| panic!("{label}: applies, got {e:?}"));
            }
            Some(text) => {
                let err = result.expect_err(label);
                assert!(
                    matches!(&err, StorageError::IndexesInUse(m) if *m == text),
                    "{label}: expected ResourceInUse {text:?}, got {err:?}"
                );
            }
            None => {
                let err = result.expect_err(label);
                assert!(
                    matches!(&err, StorageError::LimitExceeded(m) if m == ONLINE_INDEX_LIMIT),
                    "{label}: expected LimitExceeded, got {err:?}"
                );
            }
        }
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{label}: waited {:?}",
            started.elapsed()
        );
        if !label.starts_with("two") {
            assert_eq!(
                table_state(&describe(&one, &name).await),
                before,
                "{label}: stored nothing"
            );
        }
        claim.release().await;
    }
    drop_databases(&one).await;
}

#[path = "index_update_claim_lease_tests.rs"]
mod lease;

#[path = "index_update_claim_order_tests.rs"]
mod order;

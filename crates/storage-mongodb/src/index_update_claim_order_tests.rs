// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A request that its own checks refuse is answered with its own refusal,
//! takes no part in the claim, and never makes another request fail.

use extenddb_core::types::TableDescription;
use extenddb_storage::TableEngine;
use extenddb_storage::error::StorageError;
use mongodb::bson::{Document, doc};
use serde_json::{Value, json};

use super::super::CLAIMS;
use super::{
    ACCOUNT, INDEX, ROUNDS, actions, describe, drop_databases, engines, gsi, make_table, update,
    within,
};
use crate::MongoEngine;

const PAY_PER_REQUEST_REFUSAL: &str = "One or more parameter values were invalid: Neither \
     ReadCapacityUnits nor WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST";

/// Requests the store refuses on their own on an on-demand table without
/// `GsiNope`: (label, index actions, table changes).
fn refused_on_their_own() -> Vec<(&'static str, Value, Value)> {
    vec![
        (
            "a Create with ProvisionedThroughput on an on-demand table",
            json!([{ "Create": gsi(INDEX) }]),
            json!({"ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}}),
        ),
        (
            "a Delete of an index the table does not have",
            json!([{ "Delete": { "IndexName": "GsiNope" } }]),
            json!({"OnDemandThroughput": {"MaxReadRequestUnits": 77, "MaxWriteRequestUnits": 77}}),
        ),
    ]
}

fn is_own_refusal(label: &str, e: &StorageError) -> bool {
    if label.starts_with("a Create") {
        matches!(e, StorageError::Validation(m) if m == PAY_PER_REQUEST_REFUSAL)
    } else {
        matches!(e, StorageError::IndexNotFound(n) if n == "GsiNope")
    }
}

fn has_index(desc: &TableDescription) -> bool {
    desc.global_secondary_indexes
        .iter()
        .flatten()
        .any(|g| g.index_name == INDEX)
}

async fn holders(engine: &MongoEngine, table_id: &str) -> usize {
    engine
        .catalog_db
        .collection::<Document>(CLAIMS)
        .find_one(doc! { "_id": table_id })
        .await
        .expect("read")
        .and_then(|d| d.get_array("holders").ok().map(Vec::len))
        .unwrap_or(0)
}

/// While another request creates `GsiX`, a request refused on its own gets
/// its own refusal, as the service answers the parameter refusal first, and
/// adds no entry to the claim.
#[tokio::test]
async fn a_request_refused_on_its_own_gets_its_own_answer_while_a_holder_runs() {
    let Some((one, two)) = engines().await else {
        return;
    };
    for (i, (label, sent, changes)) in refused_on_their_own().into_iter().enumerate() {
        let name = format!("own{i}");
        let table_id = make_table(&one, &name, false).await;
        let claim = within(
            "the claim",
            one.claim_index_updates(&table_id, &name, &actions(&[INDEX], &[], &[])),
        )
        .await
        .expect("take the claim");
        let err = within(
            "the request",
            two.update_table(ACCOUNT, update(&name, sent, Some(&changes))),
        )
        .await
        .expect_err(label);
        assert!(is_own_refusal(label, &err), "{label}: got {err:?}");
        assert_eq!(
            holders(&one, &table_id).await,
            1,
            "{label}: joined the claim"
        );
        claim.release().await;
    }
    drop_databases(&one).await;
}

/// A valid Create of `GsiX` sent together with a request refused on its own
/// applies in every round, and the other gets its own refusal.
#[tokio::test]
async fn a_request_refused_on_its_own_never_refuses_a_concurrent_one() {
    let Some((one, two)) = engines().await else {
        return;
    };
    for (i, (label, sent, changes)) in refused_on_their_own().into_iter().enumerate() {
        for round in 0..2 * ROUNDS {
            let name = format!("mix{i}_{round}");
            make_table(&one, &name, false).await;
            // Alternate instances and which request starts first.
            let other = if round % 2 == 0 { &one } else { &two };
            let valid = one.update_table(
                ACCOUNT,
                update(&name, json!([{ "Create": gsi(INDEX) }]), None),
            );
            let invalid = other.update_table(ACCOUNT, update(&name, sent.clone(), Some(&changes)));
            let (rv, ri) = within("a round", async {
                if round % 4 < 2 {
                    tokio::join!(valid, invalid)
                } else {
                    let (ri, rv) = tokio::join!(invalid, valid);
                    (rv, ri)
                }
            })
            .await;
            rv.unwrap_or_else(|e| panic!("{name} ({label}): the valid Create was refused: {e:?}"));
            let err = ri.expect_err(label);
            assert!(is_own_refusal(label, &err), "{name} ({label}): got {err:?}");
            assert!(has_index(&describe(&one, &name).await), "{name}: no GsiX");
        }
    }
    drop_databases(&one).await;
}

/// An index that another request created after this request's own check
/// (the table document read before that Create) is refused by the check
/// under the claim, before the first write.
#[tokio::test]
async fn an_index_created_between_the_check_and_the_claim_is_refused_under_it() {
    let Some((one, two)) = engines().await else {
        return;
    };
    make_table(&one, "between", false).await;
    let read_before = one
        .catalog_db
        .collection::<Document>("tables")
        .find_one(doc! { "_id": { "account_id": ACCOUNT, "table_name": "between" } })
        .await
        .expect("read")
        .expect("the table document");
    within(
        "the other Create",
        two.update_table(
            ACCOUNT,
            update("between", json!([{ "Create": gsi(INDEX) }]), None),
        ),
    )
    .await
    .expect("the other Create applies");
    let input = update("between", json!([{ "Create": gsi(INDEX) }]), None);
    let mut slot = None;
    let err = within(
        "the claim",
        one.hold_index_claim(&read_before, &input, &mut slot),
    )
    .await
    .expect_err("refused under the claim");
    assert!(
        matches!(&err, StorageError::IndexAlreadyExists(n) if n == INDEX),
        "{err:?}"
    );
    slot.expect("the claim was taken").release().await;
    drop_databases(&one).await;
}

/// A table deleted and created again under the name between the request's
/// check and its claim is answered as the deleted table, and the request
/// stores nothing on the new one.
#[tokio::test]
async fn a_table_recreated_between_the_check_and_the_claim_is_refused() {
    let Some((one, _)) = engines().await else {
        return;
    };
    make_table(&one, "renewed", false).await;
    let read_before = one
        .catalog_db
        .collection::<Document>("tables")
        .find_one(doc! { "_id": { "account_id": ACCOUNT, "table_name": "renewed" } })
        .await
        .expect("read")
        .expect("the table document");
    within(
        "DeleteTable",
        one.delete_table(
            ACCOUNT,
            extenddb_core::types::DeleteTableInput {
                table_name: "renewed".to_owned(),
            },
        ),
    )
    .await
    .expect("delete the table");
    make_table(&one, "renewed", false).await;
    let input = update("renewed", json!([{ "Create": gsi(INDEX) }]), None);
    let mut slot = None;
    let err = within(
        "the claim",
        one.hold_index_claim(&read_before, &input, &mut slot),
    )
    .await
    .expect_err("refused under the claim");
    assert!(
        matches!(&err, StorageError::TableNotFound(n) if n == "renewed"),
        "{err:?}"
    );
    if let Some(claim) = slot {
        claim.release().await;
    }
    drop_databases(&one).await;
}

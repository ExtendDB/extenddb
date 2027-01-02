// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The life of a claim: its release, the removal by a dropped request, the
//! token-matched release, the renewal, expiry, concurrent first claims and a
//! recreated table.

use std::time::Duration;

use extenddb_core::types::DeleteTableInput;
use extenddb_storage::TableEngine;
use mongodb::bson::{Document, doc};
use serde_json::json;

use super::super::{CLAIMS, IndexUpdateClaim, LEASE, RENEW_EVERY};
use super::{ACCOUNT, INDEX, actions, drop_databases, engines, gsi, make_table, update, within};
use crate::MongoEngine;

async fn claim_count(engine: &MongoEngine) -> u64 {
    engine
        .catalog_db
        .collection::<Document>(CLAIMS)
        .count_documents(doc! {})
        .await
        .expect("count")
}

/// Polls up to 5 s for the claims collection to be empty.
async fn claims_drain(engine: &MongoEngine) -> bool {
    for _ in 0..50 {
        if claim_count(engine).await == 0 {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

/// A claim is removed when its request returns, applied or refused; an
/// expired holder is ignored; the collection has its TTL index.
#[tokio::test]
async fn a_claim_is_released_and_an_expired_holder_is_ignored() {
    let Some((one, _)) = engines().await else {
        return;
    };
    let table_id = make_table(&one, "lease", false).await;
    within(
        "Create",
        one.update_table(
            ACCOUNT,
            update("lease", json!([{ "Create": gsi(INDEX) }]), None),
        ),
    )
    .await
    .expect("create the index");
    within(
        "Create",
        one.update_table(
            ACCOUNT,
            update("lease", json!([{ "Create": gsi(INDEX) }]), None),
        ),
    )
    .await
    .expect_err("a second Create is refused");
    assert_eq!(claim_count(&one).await, 0);

    let claims = one.catalog_db.collection::<Document>(CLAIMS);
    let past = mongodb::bson::DateTime::from_millis(
        mongodb::bson::DateTime::now().timestamp_millis() - 1000,
    );
    claims
        .insert_one(doc! {
            "_id": &table_id,
            "holders": [{ "token": "stopped", "creates": [], "deletes": [INDEX], "updates": [], "expires_at": past }],
            "expires_at": past,
        })
        .await
        .expect("an expired holder");
    within(
        "Delete",
        one.update_table(
            ACCOUNT,
            update("lease", json!([{ "Delete": { "IndexName": INDEX } }]), None),
        ),
    )
    .await
    .expect("the Delete ignores the expired holder");
    assert_eq!(claim_count(&one).await, 0);

    let indexes = claims.list_index_names().await.expect("indexes");
    assert!(
        indexes.iter().any(|n| n == "expires_at_1"),
        "TTL index: {indexes:?}"
    );
    drop_databases(&one).await;
}

/// A claim dropped without a release (its request was dropped) is removed,
/// including a request dropped while its claim was in flight.
#[tokio::test]
async fn a_dropped_request_removes_its_claim() {
    let Some((one, _)) = engines().await else {
        return;
    };
    let table_id = make_table(&one, "dropped", false).await;
    let claim = within(
        "the claim",
        one.claim_index_updates(&table_id, "dropped", &actions(&[INDEX], &[], &[])),
    )
    .await
    .expect("take the claim");
    drop(claim);
    assert!(claims_drain(&one).await, "a dropped claim was left");

    for i in 0..30u64 {
        let request = one.update_table(
            ACCOUNT,
            update(
                "dropped",
                json!([{ "Create": gsi(&format!("Gsi{i}")) }]),
                None,
            ),
        );
        let _ = tokio::time::timeout(Duration::from_micros(200 * i), request).await;
    }
    assert!(
        claims_drain(&one).await,
        "a request dropped mid-flight left its claim"
    );
    drop_databases(&one).await;
}

/// The release of a holder whose entry expired and was replaced removes only
/// its own entry.
#[tokio::test]
async fn a_release_removes_only_its_own_entry() {
    let Some((one, two)) = engines().await else {
        return;
    };
    let table_id = make_table(&one, "tokens", true).await;
    let first = within(
        "first claim",
        one.claim_index_updates(&table_id, "tokens", &actions(&[], &[INDEX], &[])),
    )
    .await
    .expect("first claim");
    let claims = one.catalog_db.collection::<Document>(CLAIMS);
    let past = mongodb::bson::DateTime::from_millis(
        mongodb::bson::DateTime::now().timestamp_millis() - 1000,
    );
    claims
        .update_one(
            doc! { "_id": &table_id },
            doc! { "$set": { "holders.0.expires_at": past } },
        )
        .await
        .expect("expire the first entry");
    let second = within(
        "second claim",
        two.claim_index_updates(&table_id, "tokens", &actions(&[], &[INDEX], &[])),
    )
    .await
    .expect("the second request takes the expired claim");
    first.release().await;
    let doc = claims
        .find_one(doc! { "_id": &table_id })
        .await
        .expect("read")
        .expect("the claim document");
    assert_eq!(
        doc.get_array("holders").map(Vec::len),
        Ok(1),
        "the second holder's entry stays: {doc}"
    );
    let third = two
        .claim_index_updates(&table_id, "tokens", &actions(&[], &[INDEX], &[]))
        .await;
    assert!(
        third.is_err(),
        "a third request is refused while the second holds the claim"
    );
    second.release().await;
    drop_databases(&one).await;
}

/// A running holder's entry is renewed on the primary's clock.
#[tokio::test]
async fn a_held_claim_is_renewed() {
    let Some((one, _)) = engines().await else {
        return;
    };
    let table_id = make_table(&one, "renew", false).await;
    let claims = one.catalog_db.collection::<Document>(CLAIMS);
    let expiry = || async {
        claims
            .find_one(doc! { "_id": &table_id })
            .await
            .expect("read")
            .and_then(|d| d.get_datetime("expires_at").ok().copied())
            .expect("expires_at")
    };
    let claim = within(
        "the claim",
        one.claim_index_updates(&table_id, "renew", &actions(&[INDEX], &[], &[])),
    )
    .await
    .expect("take the claim");
    let first = expiry().await;
    tokio::time::sleep(RENEW_EVERY + Duration::from_secs(1)).await;
    let renewed = expiry().await;
    assert!(
        renewed.timestamp_millis() - first.timestamp_millis() >= 1000,
        "{first} -> {renewed}"
    );
    #[allow(clippy::cast_possible_truncation)]
    let lease = LEASE.as_millis() as i64;
    assert!(
        renewed.timestamp_millis()
            <= mongodb::bson::DateTime::now().timestamp_millis() + lease + 2000
    );
    claim.release().await;
    drop_databases(&one).await;
}

/// An entry that lands after its dropped request's first removal (a claim
/// still in flight at the drop) is removed by the second.
#[tokio::test]
async fn a_claim_landing_after_its_drop_is_removed() {
    let Some((one, _)) = engines().await else {
        return;
    };
    let table_id = make_table(&one, "late", false).await;
    let claims = one.catalog_db.collection::<Document>(CLAIMS);
    let claim = IndexUpdateClaim::new(claims.clone(), &table_id);
    let token = claim.token.clone();
    drop(claim);
    tokio::time::sleep(Duration::from_millis(500)).await;
    claims
        .update_one(
            doc! { "_id": &table_id },
            doc! { "$push": { "holders": { "token": &token, "creates": [INDEX], "deletes": [], "updates": [], "expires_at": mongodb::bson::DateTime::from_millis(mongodb::bson::DateTime::now().timestamp_millis() + 30_000) } } },
        )
        .upsert(true)
        .await
        .expect("the late entry");
    assert_eq!(claim_count(&one).await, 1);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(claims_drain(&one).await, "the late entry was left");
    drop_databases(&one).await;
}

/// Requests that do not conflict all join a table's first claim at once.
#[tokio::test]
async fn concurrent_first_claims_all_join() {
    let Some((one, two)) = engines().await else {
        return;
    };
    let table_id = make_table(&one, "first", true).await;
    let updates = actions(&[], &[], &[INDEX]);
    let claims = futures::future::join_all((0..20).map(|i| {
        let engine = if i % 2 == 0 { &one } else { &two };
        engine.claim_index_updates(&table_id, "first", &updates)
    }));
    let claims = within("the claims", claims).await;
    let mut joined = 0;
    for claim in claims {
        claim.expect("every claim joins").release().await;
        joined += 1;
    }
    assert_eq!(joined, 20);
    assert!(claims_drain(&one).await);
    drop_databases(&one).await;
}

/// A table deleted and created again under its name does not see the old
/// table's claim, taken on the old table the way a request takes it.
#[tokio::test]
async fn a_recreated_table_does_not_inherit_a_claim() {
    let Some((one, _)) = engines().await else {
        return;
    };
    make_table(&one, "again", false).await;
    let old = one
        .catalog_db
        .collection::<Document>("tables")
        .find_one(doc! { "_id": { "account_id": ACCOUNT, "table_name": "again" } })
        .await
        .expect("read")
        .expect("the table document");
    let mut slot = None;
    within(
        "the claim",
        one.hold_index_claim(
            &old,
            &update("again", json!([{ "Create": gsi(INDEX) }]), None),
            &mut slot,
        ),
    )
    .await
    .expect("take the claim");
    within(
        "DeleteTable",
        one.delete_table(
            ACCOUNT,
            DeleteTableInput {
                table_name: "again".to_owned(),
            },
        ),
    )
    .await
    .expect("delete the table");
    make_table(&one, "again", false).await;
    within(
        "Create",
        one.update_table(
            ACCOUNT,
            update("again", json!([{ "Create": gsi(INDEX) }]), None),
        ),
    )
    .await
    .expect("the new table's Create applies");
    slot.expect("the old table's claim").release().await;
    drop_databases(&one).await;
}

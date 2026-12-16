// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A conditional PutItem that meets a large delete's hold.
//!
//! A large delete on a table without TTL holds the row while it runs. The
//! service holds nothing for a DeleteItem, so a PutItem with
//! `attribute_not_exists` sent while the delete runs waits for it as the other
//! writers do and then inserts its item, where a key a transaction holds
//! answers TransactionConflict at once.

use extenddb_core::expression::{Expr, ExpressionMaps, PathElement};
use extenddb_core::types::{Item, ProjectionType};
use extenddb_storage::DataEngine;
use extenddb_storage::ReadOptions;
use extenddb_storage_cassandra::data::write_batches::fault::pause_delete_after_hold;

use crate::helpers::setup_engine;
use crate::large_item_fence_race::{key_of, keyspace, reached, within_deadline};
use crate::large_item_support::{Shape, create, query_index, sized_item, stream_capture};

/// A table with a synchronous GSI on `g`, an LSI that projects every
/// attribute and a stream, without TTL.
fn indexed() -> Shape {
    Shape {
        gsi: true,
        gsi_queued: false,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl: false,
    }
}

/// `attribute_not_exists(pk)`.
fn pk_absent() -> Expr {
    Expr::Function {
        name: "attribute_not_exists".to_owned(),
        args: vec![Expr::Path(vec![PathElement::Attribute("pk".to_owned())])],
    }
}

/// A large delete pauses right after it takes its hold. A PutItem with
/// `attribute_not_exists(pk)` of the same key, sent during the pause, does not
/// answer while the pause lasts. Once the pause is released and the delete
/// finishes, the PutItem stores its item with its index rows.
async fn a_conditional_put_waits_for_a_large_delete(name: &str) {
    let shape = indexed();
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    let maps = ExpressionMaps::default();
    let large = sized_item("p1", 100_000, Some("g1"), Some("l1"), None);
    engine
        .put_item(
            &key_info,
            large.clone(),
            false,
            None,
            &maps,
            stream_capture(shape).as_ref(),
        )
        .await
        .unwrap();
    let small: Item = sized_item("p1", 1_000, Some("g2"), Some("l2"), None);
    let condition = pk_absent();

    let pause = pause_delete_after_hold(&keyspace(&key_info));
    let delete = engine.delete_item(
        &key_info,
        &key_of(&large),
        false,
        None,
        &maps,
        stream_capture(shape).as_ref(),
    );
    let put = async {
        reached(&pause).await;
        let sent = engine.put_item(
            &key_info,
            small.clone(),
            false,
            Some(&condition),
            &maps,
            stream_capture(shape).as_ref(),
        );
        tokio::pin!(sent);
        let early = tokio::time::timeout(std::time::Duration::from_millis(300), &mut sent).await;
        pause.release();
        match early {
            Ok(answer) => (true, answer),
            Err(_) => (false, sent.await),
        }
    };
    let (deleted, (answered_early, put_answer)) = tokio::join!(delete, put);
    deleted.expect("the delete");
    assert!(
        !answered_early,
        "the conditional put answered while the delete held the row: {put_answer:?}"
    );
    put_answer.expect("the conditional put after the delete");
    let stored = engine
        .get_item(&key_info, &key_of(&small), ReadOptions::default())
        .await
        .unwrap();
    assert_eq!(stored, Some(small), "the conditional put's item");
    assert_eq!(
        query_index(&engine, &key_info, "gsi1", "g", "g2")
            .await
            .len(),
        1,
        "the put's gsi1 row"
    );
    assert_eq!(
        query_index(&engine, &key_info, "gsi1", "g", "g1")
            .await
            .len(),
        0,
        "no gsi1 row of the deleted item"
    );
}

#[tokio::test]
async fn test_a_conditional_put_waits_for_a_large_delete_and_inserts() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_conditional_put_waits_for_a_large_delete_and_inserts",
        a_conditional_put_waits_for_a_large_delete("LargeHoldInsert"),
    )
    .await;
}

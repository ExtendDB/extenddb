// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A number GSI sort key of more than 34 significant digits, which the
//! index's BSON Decimal128 sort key cannot hold, through an engine that knows
//! of the index and through one whose cache predates it.

use std::collections::HashMap;

use bson::Document;
use extenddb_core::expression::{ExpressionMaps, parse_update, tokenize};
use extenddb_core::types::AttributeValue;
use extenddb_storage::error::StorageError;
use extenddb_storage::{DataEngine, TableEngine};

use super::{ACCOUNT, Pair, TABLE, item, text};
use crate::data::document_to_item;

/// 35 significant digits.
const WIDE: &str = "12345678901234567890123456789012345";

/// The `pk`s of the stored entries of an index, sorted.
fn indexed(entries: &[Document]) -> Vec<String> {
    let mut out: Vec<String> = entries
        .iter()
        .map(|e| text(&document_to_item(e).expect("entry item"), "pk"))
        .collect();
    out.sort();
    out
}

fn refused(result: &Result<impl std::fmt::Debug, StorageError>) -> bool {
    matches!(result, Err(StorageError::Validation(m)) if m.contains("exceeds supported precision"))
}

/// On a table with `gk-index` (`gk`) and `gs-index` (`gk`, `gs` N), a write
/// whose `gs` has 35 digits is refused by A, which knows of both indexes, and
/// by B once its cache knows of them, even with key info that predates them,
/// and nothing is stored. Through B's "no indexes" cache the put has landed
/// before B checks the catalog: it is stored, indexed in `gk-index`, and left
/// out of `gs-index`, and the reconcile pass of `gs-index` counts it as an
/// item the index cannot hold rather than as an item with its entry.
#[tokio::test]
async fn a_sort_key_the_index_cannot_hold_is_refused_or_counted() {
    let Some(pair) = Pair::new().await else {
        return;
    };
    let stale_ki = pair.create_table().await;
    let none = ExpressionMaps::default();
    for pk in ["warm1", "warm2"] {
        pair.b
            .put_item(&stale_ki, item(pk, None), false, None, &none, None)
            .await
            .expect("warm B");
    }
    let gk_index = pair.add_index_on_a().await;
    let gs_index = pair
        .add_index_with(serde_json::json!({
            "TableName": TABLE,
            "AttributeDefinitions": [
                {"AttributeName": "gk", "AttributeType": "S"},
                {"AttributeName": "gs", "AttributeType": "N"}
            ],
            "GlobalSecondaryIndexUpdates": [{"Create": {
                "IndexName": "gs-index",
                "KeySchema": [
                    {"AttributeName": "gk", "KeyType": "HASH"},
                    {"AttributeName": "gs", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }}]
        }))
        .await;
    let fresh_ki = pair
        .a
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("fresh key info");
    let gs = |pk: &str, n: &str| {
        let mut it = item(pk, Some("g"));
        it.insert("gs".to_owned(), AttributeValue::N(n.to_owned()));
        it
    };
    let set_gs = parse_update(&tokenize("SET gk = :g, gs = :n").expect("tokens")).expect("update");
    let mut values = HashMap::new();
    values.insert("g".to_owned(), AttributeValue::S("g".to_owned()));
    values.insert("n".to_owned(), AttributeValue::N(WIDE.to_owned()));
    let maps_wide = ExpressionMaps::new(HashMap::new(), values);

    // A knows of both indexes; B's cache is told it does, while its key
    // info still predates them.
    pair.b.gsi_cache_set(&stale_ki.table_id, true);
    for (who, engine, ki) in [("A", &pair.a, &fresh_ki), ("B", &pair.b, &stale_ki)] {
        let put = engine
            .put_item(
                ki,
                gs(&format!("put-{who}"), WIDE),
                false,
                None,
                &none,
                None,
            )
            .await;
        assert!(refused(&put), "{who} put: {put:?}");
        let update = engine
            .update_item(
                ki,
                &item(&format!("upd-{who}"), None),
                &set_gs,
                false,
                false,
                None,
                &maps_wide,
                None,
            )
            .await;
        assert!(refused(&update), "{who} update: {update:?}");
    }
    let mut stored: Vec<String> = pair
        .base_items(&fresh_ki)
        .await
        .iter()
        .map(|it| text(it, "pk"))
        .collect();
    stored.sort();
    assert_eq!(stored, ["warm1", "warm2"], "nothing refused is stored");

    // Through B's "no indexes" cache.
    pair.stale(&stale_ki);
    pair.b
        .put_item(&stale_ki, gs("window", WIDE), false, None, &none, None)
        .await
        .expect("the put through the stale cache has landed");
    assert!(
        pair.base_items(&fresh_ki)
            .await
            .iter()
            .any(|it| text(it, "pk") == "window"),
        "the window put is stored"
    );
    assert_eq!(
        indexed(&pair.raw_entries(&gk_index).await),
        ["window"],
        "the check repairs the index that can hold the item"
    );
    assert!(
        indexed(&pair.raw_entries(&gs_index).await).is_empty(),
        "gs-index holds no entry for a 35-digit sort key"
    );

    // The reconcile passes.
    let report = pair
        .a
        .reconcile_index(&pair.row(&gs_index).await)
        .await
        .expect("gs-index pass completes");
    assert_eq!(
        report,
        super::super::index_reconcile::ReconcileReport {
            unindexable_items: 1,
            ..Default::default()
        },
        "gs-index pass"
    );
    assert!(indexed(&pair.raw_entries(&gs_index).await).is_empty());
    let report = pair
        .a
        .reconcile_index(&pair.row(&gk_index).await)
        .await
        .expect("gk-index pass completes");
    assert_eq!(
        report,
        super::super::index_reconcile::ReconcileReport::default(),
        "gk-index pass"
    );
    pair.finish().await;
}

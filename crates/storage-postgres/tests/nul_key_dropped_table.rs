// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! Reads, deletes and condition checks of a key that holds U+0000 on a table
//! whose data table is gone, in and outside a transaction.
//!
//! No row holds such a key, so these requests find no item without reading
//! one. A server whose cached key info still names a table that another node
//! dropped must still answer that the table is not found, as it does for any
//! other key, and not that the item is missing.
//!
//! See `catalog_nul_support` for the database these tests need.

mod catalog_nul_support;

use std::collections::BTreeMap;

use catalog_nul_support::{ACCOUNT, Options, base_conn, key, s_attr, scratch, skip};
use extenddb_core::expression::{ExpressionMaps, parse_condition, parse_key_condition, tokenize};
use extenddb_core::types::{
    AttributeValue, BillingMode, CreateTableInput, Item, KeyType,
    ReturnValuesOnConditionCheckFailure,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::{DataEngine, ReadOptions, TableEngine, TransactGetOp, TransactWriteOp};

const TABLE: &str = "nul_key_dropped";

fn nul_key() -> Item {
    BTreeMap::from([
        ("pk".to_owned(), AttributeValue::S("p\u{0}".to_owned())),
        ("sk".to_owned(), AttributeValue::S("s".to_owned())),
    ])
}

fn is_table_not_found<T>(result: &Result<T, StorageError>) -> bool {
    matches!(result, Err(StorageError::TableNotFound(name)) if name == TABLE)
}

#[tokio::test]
async fn a_nul_key_on_a_dropped_data_table_is_table_not_found() {
    let test = "a_nul_key_on_a_dropped_data_table_is_table_not_found";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch(test, Options::default()).await.expect("a scratch");
    s.engine
        .create_table(
            ACCOUNT,
            CreateTableInput {
                table_name: TABLE.to_owned(),
                key_schema: vec![key("pk", KeyType::Hash), key("sk", KeyType::Range)],
                attribute_definitions: vec![s_attr("pk"), s_attr("sk")],
                billing_mode: Some(BillingMode::PayPerRequest),
                ..Default::default()
            },
        )
        .await
        .expect("CreateTable");
    let key_info = s
        .engine
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("table_key_info");
    let maps = ExpressionMaps::default();

    // The table is there: the key finds no item.
    let get = s
        .engine
        .get_item(&key_info, &nul_key(), ReadOptions::default())
        .await;
    assert!(matches!(get, Ok(None)), "{get:?}");

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TABLE \"_ddb_{}\"",
        key_info.table_id
    )))
    .execute(&s.data)
    .await
    .expect("drop the data table behind the cached key info");

    let get = s
        .engine
        .get_item(&key_info, &nul_key(), ReadOptions::default())
        .await;
    assert!(is_table_not_found(&get), "GetItem: {get:?}");
    let delete = s
        .engine
        .delete_item(&key_info, &nul_key(), false, None, &maps, None)
        .await;
    assert!(is_table_not_found(&delete), "DeleteItem: {delete:?}");
    let mut maps = ExpressionMaps::default();
    maps.values
        .insert("p".to_owned(), AttributeValue::S("p\u{0}".to_owned()));
    let condition =
        parse_key_condition(&tokenize("pk = :p").expect("tokens")).expect("key condition");
    let query = s
        .engine
        .query(
            &key_info,
            &condition,
            &maps,
            true,
            None,
            None,
            None,
            ReadOptions::default(),
        )
        .await;
    assert!(is_table_not_found(&query), "Query: {query:?}");

    let key = nul_key();
    let get = s
        .engine
        .transact_get_items(&[TransactGetOp {
            key_info: &key_info,
            key: &key,
        }])
        .await;
    assert!(is_table_not_found(&get), "TransactGetItems: {get:?}");
    let delete = s
        .engine
        .transact_write_items(
            &[TransactWriteOp::Delete {
                key_info: &key_info,
                key: &key,
                condition: None,
                maps: &maps,
                return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                stream: None,
            }],
            None,
        )
        .await;
    assert!(
        is_table_not_found(&delete),
        "TransactWriteItems Delete: {delete:?}"
    );
    let condition =
        parse_condition(&tokenize("attribute_not_exists(pk)").expect("tokens")).expect("condition");
    let check = s
        .engine
        .transact_write_items(
            &[TransactWriteOp::ConditionCheck {
                key_info: &key_info,
                key: &key,
                condition: &condition,
                maps: &maps,
                return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            }],
            None,
        )
        .await;
    assert!(is_table_not_found(&check), "ConditionCheck: {check:?}");
}

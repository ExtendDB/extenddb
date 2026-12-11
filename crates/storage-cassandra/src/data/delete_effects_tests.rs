// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The statements a held delete builds for its row.

use super::*;
use extenddb_storage::util::SortKeyValue;

fn row<'a>(sk: Option<(&'a SortKeyValue, &'static str)>) -> ClaimedRow<'a> {
    ClaimedRow {
        keyspace: "ks",
        table: "items_t",
        pk_text: "p1",
        sk,
    }
}

fn values(values: &QueryValues) -> usize {
    match values {
        QueryValues::SimpleValues(values) => values.len(),
        QueryValues::NamedValues(values) => values.len(),
    }
}

#[test]
fn a_claimed_delete_names_the_row_by_its_table_and_key() {
    let sk = SortKeyValue::S("s1".to_owned());
    let (cql, bound) = row(Some((&sk, "sk_s"))).delete_image();
    assert_eq!(
        cql,
        "DELETE item_data, version FROM ks.items_t WHERE pk = ? AND sk_s = ?"
    );
    assert_eq!(values(&bound), 2);
    let (cql, bound) = row(Some((&sk, "sk_s"))).delete_row();
    assert_eq!(cql, "DELETE FROM ks.items_t WHERE pk = ? AND sk_s = ?");
    assert_eq!(values(&bound), 2);
    let (cql, bound) = row(Some((&sk, "sk_s"))).delete_row_at(41);
    assert_eq!(
        cql,
        "DELETE FROM ks.items_t USING TIMESTAMP 41 WHERE pk = ? AND sk_s = ?"
    );
    assert_eq!(values(&bound), 2);
}

#[test]
fn a_claimed_delete_on_a_hash_key_table_names_the_partition_key() {
    let (cql, bound) = row(None).delete_image();
    assert_eq!(
        cql,
        "DELETE item_data, version FROM ks.items_t WHERE pk = ?"
    );
    assert_eq!(values(&bound), 1);
    let (cql, bound) = row(None).delete_row();
    assert_eq!(cql, "DELETE FROM ks.items_t WHERE pk = ?");
    assert_eq!(values(&bound), 1);
}

#[test]
fn a_hold_takes_the_row_at_the_version_read_when_it_has_no_owner() {
    let sk = SortKeyValue::S("s1".to_owned());
    let owner = super::super::delete_item::delete_hold_id();
    let (cql, bound) = row(Some((&sk, "sk_s"))).hold(Some(5), owner);
    assert_eq!(
        cql,
        "UPDATE ks.items_t USING TTL 120 SET prepared_txn_id = ?, prepared_txn_timestamp = ? \
         WHERE pk = ? AND sk_s = ? IF version = ? AND prepared_txn_id = null"
    );
    assert_eq!(values(&bound), 5);
    let (cql, bound) = row(None).hold(None, owner);
    assert!(cql.ends_with("WHERE pk = ? IF version = ? AND prepared_txn_id = null"));
    assert_eq!(values(&bound), 4);
}

#[test]
fn a_hold_is_told_apart_from_a_transaction_and_a_ttl_claim() {
    assert!(super::super::delete_item::is_delete_hold(
        super::super::delete_item::delete_hold_id()
    ));
    assert!(!super::super::delete_item::is_delete_hold(
        uuid::Uuid::new_v4()
    ));
}

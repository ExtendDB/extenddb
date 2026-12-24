// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! An `UpdateItem` of a missing item that keeps losing the create race.
//!
//! A BEFORE INSERT trigger that returns NULL makes every insert of the
//! update affect no row, while the locking read finds no row either: the
//! shape of a winner that is created and deleted again before each re-read.
//! The update gives up after its fifth insert with a `Transient` error, which
//! the engine answers with HTTP 503 and BatchWriteItem would leave in
//! `UnprocessedItems`, and it writes nothing.
//!
//! Requires `EXTENDDB_TEST_PG_CONNECTION_STRING` (see `ttl_index_drop_lock.rs`).
//! Without it the test reports a skip and passes.

#[path = "common/stream_disable_fixture.rs"]
#[allow(unused_imports)]
mod fixture;

use std::collections::{BTreeMap, HashMap};

use extenddb_core::expression;
use extenddb_core::types::{AttributeValue, Item};
use fixture::*;

const TABLE: &str = "t_update_create_race";

#[tokio::test]
async fn an_update_that_keeps_losing_the_create_race_gives_up_with_a_transient_error() {
    if base_conn().is_none() {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return;
    }
    let s = scratch().await;
    s.engine
        .create_table(ACCOUNT, table_input(TABLE, false))
        .await
        .expect("create the table");
    activate(&s, TABLE).await;
    let key_info = s
        .engine
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("key info");
    let data = format!("\"_ddb_{}\"", key_info.table_id);
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION lose_insert() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
           RETURN NULL; \
         END $$; \
         CREATE TRIGGER lose_insert BEFORE INSERT ON {data} \
           FOR EACH ROW EXECUTE FUNCTION lose_insert();"
    )))
    .execute(&s.db)
    .await
    .expect("install the trigger");

    let key: Item = BTreeMap::from([("pk".to_owned(), AttributeValue::S("c".to_owned()))]);
    let tokens = expression::tokenize("SET v = :v").expect("tokenize");
    let actions = expression::parse_update(&tokens).expect("parse");
    let maps = ExpressionMaps::new(
        HashMap::new(),
        HashMap::from([("v".to_owned(), AttributeValue::S("new".to_owned()))]),
    );
    let result = s
        .engine
        .update_item(&key_info, &key, &actions, false, false, None, &maps, None)
        .await;
    match result {
        Err(StorageError::Transient(m)) => assert!(m.contains("after 5 attempts"), "{m}"),
        other => panic!("expected Transient after 5 inserts, got {other:?}"),
    }
    let rows: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT count(*) FROM {data}")))
        .fetch_one(&s.db)
        .await
        .expect("count the rows");
    assert_eq!(rows, 0, "the update that gave up wrote nothing");
    s.cleanup().await;
}

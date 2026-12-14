// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! An item an earlier release indexed with a secondary index key value over the
//! size limits (2048 bytes HASH, 1024 bytes RANGE) stays in its indexes when a
//! write the service serves on it (an `UpdateItem` with no update) rewrites it.
//!
//! Release 1.1.0 served such writes and indexed the item. On a 1.1.0 deployment
//! upgraded with `migrate`, an `UpdateItem` with only `Key` on such an item
//! answered 200 and deleted its GSI and LSI rows (measured 2026-12-14). The
//! rows here are seeded as 1.1.0 lays them out: a write through the engine
//! with a short placeholder value, then the placeholder replaced by the
//! over-limit value in the base row and in each index row.
//!
//! The same write on an item a GSI build or a restore left out for such a
//! value leaves it out: an update that writes nothing leaves the index rows
//! as they are, on the synchronous path and on the queued one.
//!
//! Requires `EXTENDDB_TEST_PG_CONNECTION_STRING`, a base URL with no database
//! component, pointing at a server whose role may create and drop databases.
//! Without it the test reports a skip and passes.

#[path = "common/stream_disable_fixture.rs"]
#[allow(unused_imports)]
mod fixture;

use extenddb_core::types::{AttributeValue, Item};
use fixture::{
    ACCOUNT, CreateTableInput, DataEngine, ExpressionMaps, PgPool, Scratch, TableEngine, activate,
    base_conn, scratch,
};

const TABLE: &str = "t_index_key_size_upgrade";
const PLACEHOLDER: &str = "a";

fn key(pk: &str) -> Item {
    Item::from([
        ("pk".to_owned(), AttributeValue::S(pk.to_owned())),
        ("sk".to_owned(), AttributeValue::S("a".to_owned())),
    ])
}

async fn index_id(db: &PgPool, index_name: &str) -> String {
    sqlx::query_scalar(
        "SELECT i.index_id FROM tables t JOIN indexes i ON i.table_id = t.table_id \
         WHERE t.table_name = $1 AND i.index_name = $2",
    )
    .bind(TABLE)
    .bind(index_name)
    .fetch_one(db)
    .await
    .expect("look up the index id")
}

async fn exec(db: &PgPool, sql: String) {
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(db)
        .await
        .expect("rewrite a seeded row");
}

/// `(base_pk, length of the index key column, length of the key value in
/// item_data)` for every row of one index table.
async fn index_rows(
    db: &PgPool,
    index_id: &str,
    key_col: &str,
    attr: &str,
) -> Vec<(String, i32, i32)> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT base_pk, length({key_col}), length(item_data->'{attr}'->>'S') \
         FROM \"_ddb_{index_id}\" ORDER BY base_pk"
    )))
    .fetch_all(db)
    .await
    .expect("read the index table")
}

async fn seed(s: &Scratch) -> (String, String) {
    let input: CreateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": TABLE,
        "BillingMode": "PAY_PER_REQUEST",
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"},
            {"AttributeName": "s", "AttributeType": "S"},
        ],
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        "GlobalSecondaryIndexes": [{
            "IndexName": "gsiH",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        }],
        "LocalSecondaryIndexes": [{
            "IndexName": "lsiS",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "s", "KeyType": "RANGE"},
            ],
            "Projection": {"ProjectionType": "ALL"},
        }],
    }))
    .expect("build the CreateTable input");
    s.engine
        .create_table(ACCOUNT, input)
        .await
        .expect("create the table");
    activate(s, TABLE).await;
    sqlx::query("UPDATE indexes SET index_status = 'ACTIVE'")
        .execute(&s.db)
        .await
        .expect("activate the indexes");
    let key_info = s
        .engine
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("read the key info");
    for (pk, attr) in [("H1", "g"), ("S1", "s")] {
        let mut item = key(pk);
        item.insert(attr.to_owned(), AttributeValue::S(PLACEHOLDER.to_owned()));
        s.engine
            .put_item(
                &key_info,
                item,
                false,
                None,
                &ExpressionMaps::default(),
                None,
            )
            .await
            .expect("put");
    }
    let table_id: String = sqlx::query_scalar("SELECT table_id FROM tables WHERE table_name = $1")
        .bind(TABLE)
        .fetch_one(&s.db)
        .await
        .expect("look up the table id");
    let gsi = index_id(&s.db, "gsiH").await;
    let lsi = index_id(&s.db, "lsiS").await;
    // H1: `g` of 2049 bytes, the HASH key of gsiH. S1: `s` of 1025 bytes, the
    // RANGE key of lsiS. The key columns and the projections carry the value.
    for (pk, attr, len) in [("H1", "g", 2049), ("S1", "s", 1025)] {
        let set = format!("jsonb_set(item_data, '{{{attr},S}}', to_jsonb(repeat('x', {len})))");
        exec(
            &s.db,
            format!("UPDATE \"_ddb_{table_id}\" SET item_data = {set} WHERE pk = '{pk}'"),
        )
        .await;
    }
    exec(
        &s.db,
        format!(
            "UPDATE \"_ddb_{gsi}\" SET pk = repeat('x', 2049), item_data = \
             jsonb_set(item_data, '{{g,S}}', to_jsonb(repeat('x', 2049))) WHERE base_pk = 'H1'"
        ),
    )
    .await;
    exec(
        &s.db,
        format!(
            "UPDATE \"_ddb_{lsi}\" SET sk_s = repeat('x', 1025), item_data = \
             jsonb_set(item_data, '{{s,S}}', to_jsonb(repeat('x', 1025))) WHERE base_pk = 'S1'"
        ),
    )
    .await;
    (gsi, lsi)
}

#[tokio::test]
async fn an_update_with_no_update_keeps_an_over_limit_item_in_its_indexes() {
    if base_conn().is_none() {
        eprintln!(
            "SKIP an_update_with_no_update_keeps_an_over_limit_item_in_its_indexes: \
             EXTENDDB_TEST_PG_CONNECTION_STRING is not set"
        );
        return;
    }
    let s = scratch().await;
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('index_propagation_delay_ms', '0') \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .execute(&s.db)
    .await
    .expect("pin the propagation delay to zero");
    let (gsi, lsi) = seed(&s).await;
    let gsi_rows = vec![("H1".to_owned(), 2049, 2049)];
    let lsi_rows = vec![("S1".to_owned(), 1025, 1025)];
    assert_eq!(
        index_rows(&s.db, &gsi, "pk", "g").await,
        gsi_rows,
        "seeded gsiH"
    );
    assert_eq!(
        index_rows(&s.db, &lsi, "sk_s", "s").await,
        lsi_rows,
        "seeded lsiS"
    );

    let key_info = s
        .engine
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("read the key info");
    for pk in ["H1", "S1"] {
        s.engine
            .update_item(
                &key_info,
                &key(pk),
                &[],
                false,
                true,
                None,
                &ExpressionMaps::default(),
                None,
            )
            .await
            .unwrap_or_else(|e| panic!("an update with no update of {pk} is served: {e:?}"));
    }
    assert_eq!(
        index_rows(&s.db, &gsi, "pk", "g").await,
        gsi_rows,
        "gsiH after an update with no update of H1"
    );
    assert_eq!(
        index_rows(&s.db, &lsi, "sk_s", "s").await,
        lsi_rows,
        "lsiS after an update with no update of S1"
    );
    s.cleanup().await;
}

async fn set_delay(db: &PgPool, ms: &str) {
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('index_propagation_delay_ms', $1) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .bind(ms)
    .execute(db)
    .await
    .expect("set the propagation delay");
}

#[tokio::test]
async fn an_update_with_no_update_leaves_a_left_out_item_out_of_its_indexes() {
    if base_conn().is_none() {
        eprintln!(
            "SKIP an_update_with_no_update_leaves_a_left_out_item_out_of_its_indexes: \
             EXTENDDB_TEST_PG_CONNECTION_STRING is not set"
        );
        return;
    }
    let s = scratch().await;
    set_delay(&s.db, "0").await;
    let (gsi, lsi) = seed(&s).await;
    // The state a build or a restore leaves: the base rows, no index rows.
    exec(&s.db, format!("DELETE FROM \"_ddb_{gsi}\"")).await;
    exec(&s.db, format!("DELETE FROM \"_ddb_{lsi}\"")).await;
    let key_info = s
        .engine
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("read the key info");
    for delay in ["0", "60000"] {
        set_delay(&s.db, delay).await;
        for pk in ["H1", "S1"] {
            s.engine
                .update_item(
                    &key_info,
                    &key(pk),
                    &[],
                    false,
                    true,
                    None,
                    &ExpressionMaps::default(),
                    None,
                )
                .await
                .unwrap_or_else(|e| panic!("delay {delay}: {pk} is served: {e:?}"));
        }
        assert_eq!(
            index_rows(&s.db, &gsi, "pk", "g").await,
            vec![],
            "delay {delay}: gsiH after an update with no update of H1"
        );
        assert_eq!(
            index_rows(&s.db, &lsi, "sk_s", "s").await,
            vec![],
            "delay {delay}: lsiS after an update with no update of S1"
        );
        let queued: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM gsi_pending")
            .fetch_one(&s.db)
            .await
            .expect("count the queued index work");
        assert_eq!(queued, 0, "delay {delay}: queued index work");
    }
    s.cleanup().await;
}

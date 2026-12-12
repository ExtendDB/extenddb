// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The data-plane rows of the DELETING window: the requests a `DELETING`
//! table serves, and the not-found answer once its data table is dropped.
//! The scratch database and the window come from `deleting_window.rs`.

use std::collections::{BTreeMap, HashMap};

use extenddb_core::expression::{Expr, ExpressionMaps, KeyCondition, PathElement, UpdateAction};
use extenddb_core::types::{
    AttributeValue, Item, ReturnValuesOnConditionCheckFailure, TableKeyInfo,
};
use extenddb_storage::{DataEngine, ReadOptions, TransactGetOp, TransactWriteOp};

use super::*;

fn item(pk: &str) -> Item {
    BTreeMap::from([("pk".to_owned(), AttributeValue::S(pk.to_owned()))])
}

fn query_pk(pk: &str) -> (KeyCondition, ExpressionMaps) {
    let condition = KeyCondition {
        pk_path: vec![PathElement::Attribute("pk".to_owned())],
        pk_value: Expr::Placeholder(":pk".to_owned()),
        extra_pk_conditions: Vec::new(),
        sk_condition: None,
        extra_sk_conditions: Vec::new(),
    };
    let maps = ExpressionMaps::new(
        HashMap::new(),
        HashMap::from([(":pk".to_owned(), AttributeValue::S(pk.to_owned()))]),
    );
    (condition, maps)
}

/// Create `TABLE`, write the item `pre`, and open the window. Returns the key
/// info read while the row was still ACTIVE, the snapshot a cache would hold.
async fn open_window_with_item(s: &Scratch) -> TableKeyInfo {
    create_table_named(s, TABLE).await;
    let key_info = s
        .engine
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("key info of the ACTIVE table");
    s.engine
        .put_item(
            &key_info,
            item("pre"),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .expect("seed the pre-existing item");
    start_deleting(s).await;
    key_info
}

/// During the window the key-info read finds the table, and PutItem, GetItem
/// (the pre-existing item and the one just written), Query and Scan are
/// served, as the service serves them.
#[tokio::test]
async fn data_plane_is_served_during_the_window() {
    if base_conn().is_none() {
        return skip("data_plane_is_served_during_the_window");
    }
    let s = scratch().await;
    open_window_with_item(&s).await;
    let key_info = s
        .engine
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("a DELETING table is found by the data plane");

    s.engine
        .put_item(
            &key_info,
            item("w1"),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .expect("PutItem during the window");
    let got = s
        .engine
        .get_item(&key_info, &item("pre"), ReadOptions::default())
        .await
        .expect("GetItem of the pre-existing item");
    assert_eq!(got, Some(item("pre")));
    let got = s
        .engine
        .get_item(&key_info, &item("w1"), ReadOptions::default())
        .await
        .expect("GetItem of the window write");
    assert_eq!(got, Some(item("w1")));
    let (condition, maps) = query_pk("pre");
    let (rows, _) = s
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
        .await
        .expect("Query during the window");
    assert_eq!(rows, vec![item("pre")]);
    let (rows, _) = s
        .engine
        .scan(
            &key_info,
            Some(1),
            None,
            None,
            None,
            None,
            ReadOptions::default(),
        )
        .await
        .expect("Scan during the window");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        status_of(&s.catalog, TABLE).await.as_deref(),
        Some("DELETING")
    );

    s.cleanup().await;
}

/// `err` is the not-found answer for `TABLE`.
fn assert_table_gone(what: &str, err: &StorageError) {
    assert!(
        matches!(err, StorageError::TableNotFound(name) if name == TABLE),
        "{what}: expected TableNotFound({TABLE:?}), got {err:?}"
    );
}

/// Remove the data relation `_ddb_<id>` under a `DELETING` row, as the
/// control plane does before it removes the row.
async fn drop_relation(s: &Scratch, id: &str) {
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE \"_ddb_{id}\"")))
        .execute(&s.catalog)
        .await
        .expect("drop the data relation under the DELETING row");
}

/// Once the data table is dropped while the row still reads DELETING, a
/// request that reaches storage, here with the key info read before the
/// delete (the snapshot a cache would hold), answers the table as not found
/// rather than as an internal error.
#[tokio::test]
async fn a_request_after_the_data_drop_is_table_not_found() {
    if base_conn().is_none() {
        return skip("a_request_after_the_data_drop_is_table_not_found");
    }
    let s = scratch().await;
    let key_info = open_window_with_item(&s).await;
    drop_relation(&s, &key_info.table_id).await;

    let no_maps = ExpressionMaps::default();
    let err = s
        .engine
        .put_item(&key_info, item("w1"), false, None, &no_maps, None)
        .await
        .expect_err("PutItem after the data drop");
    assert_table_gone("PutItem", &err);
    let err = s
        .engine
        .get_item(&key_info, &item("pre"), ReadOptions::default())
        .await
        .expect_err("GetItem after the data drop");
    assert_table_gone("GetItem", &err);
    let set_a = [UpdateAction::Set {
        path: vec![PathElement::Attribute("a".to_owned())],
        value: Expr::Placeholder(":a".to_owned()),
    }];
    let a_maps = ExpressionMaps::new(
        HashMap::new(),
        HashMap::from([(":a".to_owned(), AttributeValue::S("v".to_owned()))]),
    );
    let err = s
        .engine
        .update_item(
            &key_info,
            &item("pre"),
            &set_a,
            false,
            false,
            None,
            &a_maps,
            None,
        )
        .await
        .expect_err("UpdateItem after the data drop");
    assert_table_gone("UpdateItem", &err);
    let err = s
        .engine
        .delete_item(&key_info, &item("pre"), false, None, &no_maps, None)
        .await
        .expect_err("DeleteItem after the data drop");
    assert_table_gone("DeleteItem", &err);
    // The transaction paths run outside the single-request statements, so
    // they are funnelled at their own entry points.
    let pre = item("pre");
    let err = s
        .engine
        .transact_get_items(&[TransactGetOp {
            key_info: &key_info,
            key: &pre,
        }])
        .await
        .expect_err("TransactGetItems after the data drop");
    assert_table_gone("TransactGetItems", &err);
    let w2 = item("w2");
    let err = s
        .engine
        .transact_write_items(
            &[TransactWriteOp::Put {
                key_info: &key_info,
                item: &w2,
                condition: None,
                maps: &no_maps,
                return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                stream: None,
            }],
            None,
        )
        .await
        .expect_err("TransactWriteItems after the data drop");
    assert_table_gone("TransactWriteItems", &err);

    s.cleanup().await;
}

/// Query and Scan on an index whose table DeleteTable dropped, read with the
/// key info of before the delete. While the row reads DELETING the answer is
/// the table not found, as main answered and as the service answers index
/// reads late in its window (measured 2026-11-27). With the row ACTIVE, the
/// missing index table is a GSI delete that committed after the read resolved
/// the index, and the answer stays IndexNotFound. With the row gone and the
/// name created again, the answer is the table not found: the row is read by
/// the table id of the key info, and the new table has another id.
#[tokio::test]
async fn an_index_read_after_the_drop_is_table_not_found() {
    if base_conn().is_none() {
        return skip("an_index_read_after_the_drop_is_table_not_found");
    }
    let s = scratch().await;
    create_table_with_gsi(&s).await;
    let key_info = s
        .engine
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("key info of the ACTIVE table");
    let index_key_info = TableKeyInfo {
        key_schema: key_info
            .global_secondary_indexes
            .first()
            .expect("gsi1")
            .key_schema
            .clone(),
        base_key_schema: key_info.key_schema.clone(),
        ..key_info.clone()
    };
    start_deleting(&s).await;
    let index_id: String = sqlx::query_scalar(
        "SELECT index_id FROM indexes WHERE table_id = $1 AND index_name = 'gsi1'",
    )
    .bind(&key_info.table_id)
    .fetch_one(&s.catalog)
    .await
    .expect("the index id");
    drop_relation(&s, &index_id).await;
    drop_relation(&s, &key_info.table_id).await;

    let (mut condition, maps) = query_pk("x");
    condition.pk_path = vec![PathElement::Attribute("gk".to_owned())];
    for (status, table_gone) in [("DELETING", true), ("ACTIVE", false), ("gone", true)] {
        if status == "gone" {
            // The read resolved gsi1 before the row went, so the index row
            // stays for it: this scratch catalog drops the cascade first.
            sqlx::query("ALTER TABLE indexes DROP CONSTRAINT indexes_table_id_fkey")
                .execute(&s.catalog)
                .await
                .expect("keep the index row of the removed table");
            sqlx::query("DELETE FROM tables WHERE table_id = $1")
                .bind(&key_info.table_id)
                .execute(&s.catalog)
                .await
                .expect("remove the row");
            set_delay(&s.catalog, "0").await;
            create_table_with_gsi(&s).await;
        } else {
            sqlx::query("UPDATE tables SET table_status = $1 WHERE table_id = $2")
                .bind(status)
                .bind(&key_info.table_id)
                .execute(&s.catalog)
                .await
                .expect("set the status");
        }
        let query = s
            .engine
            .query(
                &index_key_info,
                &condition,
                &maps,
                true,
                None,
                None,
                Some("gsi1"),
                ReadOptions::default(),
            )
            .await
            .map(|_| ());
        let scan = s
            .engine
            .scan(
                &index_key_info,
                None,
                None,
                None,
                None,
                Some("gsi1"),
                ReadOptions::default(),
            )
            .await
            .map(|_| ());
        for (what, result) in [("Query", query), ("Scan", scan)] {
            let err = result.expect_err(what);
            if table_gone {
                assert_table_gone(&format!("{what} with the row {status}"), &err);
            } else {
                assert!(
                    matches!(&err, StorageError::IndexNotFound(name) if name == "gsi1"),
                    "{what} with the row {status}: expected IndexNotFound(\"gsi1\"), got {err:?}"
                );
            }
        }
    }

    s.cleanup().await;
}

/// Requests served during the window do not hold off the control plane's
/// drop. A request starts every 10 ms and reads the data table in a
/// transaction of 40 ms, so a lock is held at every instant, as a steady
/// stream of requests holds one, and no transaction lasts to the 50 ms
/// recheck. A control-plane pass still drops the table, within 5 s of the
/// release of the reader that held the window open. A holder that stays past
/// the recheck still defers the drop
/// (`held_deleting_tables_are_probed_not_waited_on` in `table_snapshot.rs`).
/// The requests run on worker threads of their own, so the passes do not
/// delay them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn served_requests_do_not_hold_off_the_drop() {
    let Some(base) = base_conn() else {
        return skip("served_requests_do_not_hold_off_the_drop");
    };
    let s = scratch().await;
    create_table_named(&s, TABLE).await;
    let table_id = s
        .engine
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("key info")
        .table_id;
    let read = format!("SELECT 1 FROM \"_ddb_{table_id}\" LIMIT 1");

    // A reader holds the data table, so DeleteTable leaves the drop to the
    // control plane, due at once.
    let mut reader = s.catalog.begin().await.expect("the reader's transaction");
    sqlx::query(sqlx::AssertSqlSafe(read.clone()))
        .execute(&mut *reader)
        .await
        .expect("read the data table");
    s.engine
        .delete_table(
            ACCOUNT,
            DeleteTableInput {
                table_name: TABLE.to_owned(),
            },
        )
        .await
        .expect("DeleteTable");
    assert_eq!(
        status_of(&s.catalog, TABLE).await.as_deref(),
        Some("DELETING")
    );

    let traffic = PgPoolOptions::new()
        .max_connections(8)
        .connect(&format!("{base}/{}", s.db_name))
        .await
        .expect("a pool for the requests");
    let gone = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let requests = {
        let (pool, read, gone) = (traffic.clone(), read.clone(), gone.clone());
        tokio::spawn(async move {
            let mut ticks = tokio::time::interval(std::time::Duration::from_millis(10));
            let mut started = Vec::new();
            while !gone.load(std::sync::atomic::Ordering::Relaxed) {
                ticks.tick().await;
                let (pool, read, gone) = (pool.clone(), read.clone(), gone.clone());
                started.push(tokio::spawn(async move {
                    let mut tx = pool.begin().await.expect("a request's transaction");
                    if sqlx::query(sqlx::AssertSqlSafe(read))
                        .execute(&mut *tx)
                        .await
                        .is_err()
                    {
                        // The table is gone.
                        gone.store(true, std::sync::atomic::Ordering::Relaxed);
                        return;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(40)).await;
                    tx.commit().await.expect("end the request");
                }));
            }
            for request in started {
                request.await.expect("a request");
            }
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    reader.rollback().await.expect("release the reader");

    let released = std::time::Instant::now();
    while status_of(&s.catalog, TABLE).await.is_some() {
        assert!(
            released.elapsed() < std::time::Duration::from_secs(5),
            "the table is still DELETING 5 s after the reader's release, with requests running"
        );
        s.engine
            .process_control_plane_transitions()
            .await
            .expect("a control-plane pass");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    eprintln!(
        "dropped {:?} after the reader's release",
        released.elapsed()
    );
    requests.await.expect("the requests");
    traffic.close().await;

    s.cleanup().await;
}

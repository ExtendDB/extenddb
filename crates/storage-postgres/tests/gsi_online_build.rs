// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! Storage-level tests for adding a GSI to a table that is taking writes.
//!
//! The wire test (`tests/test_gsi_online_backfill.py`) shows the end result
//! under real concurrency. These pin down the parts that concurrency only hits
//! sometimes:
//!
//! - a queued index update applied after a newer one for the same item, which a
//!   second server process, or a backfill that wrote the newer state first, can
//!   both cause;
//! - a GSI left `CREATING` by a crash, which the recovery sweep has to finish.
//!
//! Each test builds its own throwaway database, applies the shipped migrations
//! to it, and drops it when it passes. A failing test leaves its database behind
//! on purpose, named `eddb_gsib_*`, so the state that failed can be inspected.
//!
//! Requires `EXTENDDB_TEST_PG_CONNECTION_STRING`, a base URL with no database
//! component (for example `postgresql://postgres@127.0.0.1:5432`), pointing at a
//! server whose role may create and drop databases. Without it every test here
//! reports a skip and passes, the same convention the wire suites use.

// `ACCOUNT`, `REGION`, `base_conn` and `shipped_migrations` come from the stream tests' fixture.
#[path = "common/stream_disable_fixture.rs"]
#[allow(unused_imports)]
mod fixture;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, BillingMode, CreateTableInput, Item, KeySchemaElement,
    KeyType, ScalarAttributeType, TableKeyInfo, UpdateTableInput,
};
use extenddb_storage::{DataEngine, ReadOptions, TableEngine};
use extenddb_storage_postgres::{PostgresConfig, PostgresEngine};
use fixture::{ACCOUNT, REGION, base_conn, shipped_migrations};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

const TABLE: &str = "t_gsi_online_build";

struct Scratch {
    engine: PostgresEngine,
    db: PgPool,
    admin: PgPool,
    db_name: String,
}

impl Scratch {
    async fn cleanup(self) {
        let Scratch {
            engine,
            db,
            admin,
            db_name,
        } = self;
        drop(engine);
        db.close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP DATABASE IF EXISTS \"{db_name}\" WITH (FORCE)"
        )))
        .execute(&admin)
        .await
        .expect("drop the scratch database");
        admin.close().await;
    }
}

fn skip(test: &str) {
    eprintln!(
        "SKIP {test}: EXTENDDB_TEST_PG_CONNECTION_STRING is not set, so there is no PostgreSQL \
         to build a scratch catalog in."
    );
}

async fn scratch() -> Scratch {
    let base = base_conn().expect("caller checks base_conn() first");
    let db_name = format!("eddb_gsib_{}", uuid::Uuid::new_v4().simple())[..24].to_owned();
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&format!("{base}/postgres"))
        .await
        .expect("connect to the postgres maintenance database");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE DATABASE \"{db_name}\""
    )))
    .execute(&admin)
    .await
    .expect("create the scratch database");
    let url = format!("{base}/{db_name}");
    // Three connections: a transaction that a test holds open to keep a row
    // locked, the status read of `wait_named_active` in a build future that a
    // test stops polling (the future keeps its connection until it is polled
    // again or dropped), and the test's own reads.
    let db = PgPoolOptions::new()
        .max_connections(3)
        .connect(&url)
        .await
        .expect("connect to the scratch database");
    // One scratch database stands in for both the catalog and the data database.
    for sql in shipped_migrations() {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(&db)
            .await
            .expect("apply a shipped migration");
    }
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('control_plane_delay_seconds', '0') \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .execute(&db)
    .await
    .expect("pin the control-plane delay to zero");
    sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES ($1, $2)")
        .bind(ACCOUNT)
        .bind(format!("acct-{db_name}"))
        .execute(&db)
        .await
        .expect("seed the account row");
    let engine = PostgresEngine::new(
        &PostgresConfig {
            connection_string: url,
            pool_size: 10,
            max_item_size_bytes: 400_000,
        },
        REGION,
    )
    .await
    .expect("open a PostgresEngine on the scratch database")
    .start_gsi_workers();
    Scratch {
        engine,
        db,
        admin,
        db_name,
    }
}

async fn create_table(s: &Scratch) -> TableKeyInfo {
    s.engine
        .create_table(
            ACCOUNT,
            CreateTableInput {
                table_name: TABLE.to_owned(),
                key_schema: vec![
                    KeySchemaElement {
                        attribute_name: "pk".to_owned(),
                        key_type: KeyType::Hash,
                    },
                    KeySchemaElement {
                        attribute_name: "sk".to_owned(),
                        key_type: KeyType::Range,
                    },
                ],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".to_owned(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "sk".to_owned(),
                        attribute_type: ScalarAttributeType::N,
                    },
                ],
                billing_mode: Some(BillingMode::PayPerRequest),
                ..Default::default()
            },
        )
        .await
        .expect("create the table");
    s.engine
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("read the key info")
}

/// Add GSI `gidx` keyed on `g` (S) and, when `range`, `r` (N), and wait for the
/// backfill to finish.
///
/// `UpdateTable` now returns while the index is still `CREATING` and the backfill
/// runs in a detached task (issue #654). The tests in this file check the state
/// the backfill leaves behind, so the helper waits for the index to reach
/// `ACTIVE` before returning, which is the point the old in-request build reached
/// before `UpdateTable` returned. A test that wants to observe the `CREATING`
/// phase drives it directly rather than through this helper.
async fn add_gsi(s: &Scratch, range: bool) {
    let mut defs = vec![serde_json::json!({"AttributeName": "g", "AttributeType": "S"})];
    let mut schema = vec![serde_json::json!({"AttributeName": "g", "KeyType": "HASH"})];
    if range {
        defs.push(serde_json::json!({"AttributeName": "r", "AttributeType": "N"}));
        schema.push(serde_json::json!({"AttributeName": "r", "KeyType": "RANGE"}));
    }
    let input: UpdateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": TABLE,
        "AttributeDefinitions": defs,
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": "gidx",
            "KeySchema": schema,
            "Projection": {"ProjectionType": "ALL"},
        }}],
    }))
    .expect("build the UpdateTable input");
    s.engine
        .update_table(ACCOUNT, input)
        .await
        .expect("add the GSI");
    assert_eq!(
        wait_named_active(&s.db, "gidx").await,
        "ACTIVE",
        "the detached GSI backfill did not reach ACTIVE"
    );
}

fn item(n: u32, g: Option<&str>, r: Option<u32>) -> Item {
    let mut it = BTreeMap::from([
        ("pk".to_owned(), AttributeValue::S(format!("p{}", n % 5))),
        ("sk".to_owned(), AttributeValue::N(n.to_string())),
    ]);
    if let Some(g) = g {
        it.insert("g".to_owned(), AttributeValue::S(g.to_owned()));
    }
    if let Some(r) = r {
        it.insert("r".to_owned(), AttributeValue::N(r.to_string()));
    }
    it
}

async fn put(s: &Scratch, key_info: &TableKeyInfo, it: Item) {
    s.engine
        .put_item(key_info, it, false, None, &ExpressionMaps::default(), None)
        .await
        .expect("put");
}

async fn ids(db: &PgPool) -> (String, String, String) {
    sqlx::query_as(
        "SELECT t.table_id, i.index_id, i.index_status FROM tables t \
         JOIN indexes i ON i.table_id = t.table_id \
         WHERE t.table_name = $1 AND i.index_name = 'gidx'",
    )
    .bind(TABLE)
    .fetch_one(db)
    .await
    .expect("look up the ids")
}

/// `(base_pk, base_sk, g, item_data)` for every row of the index: the key
/// columns and the projected item, so a row with the right key but a stale
/// projection shows up as a difference.
async fn index_rows(db: &PgPool, index_id: &str) -> BTreeSet<(String, String, String, String)> {
    let rows: Vec<(String, String, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT base_pk, base_sk_n::text, pk, item_data::text FROM \"_ddb_{index_id}\""
    )))
    .fetch_all(db)
    .await
    .expect("read the index table");
    rows.into_iter().collect()
}

/// `(pk, sk, g, item_data)` for every base item carrying `g`; the GSIs in this
/// file project ALL, so the index row's item is the base item.
async fn expected_rows(db: &PgPool, table_id: &str) -> BTreeSet<(String, String, String, String)> {
    let rows: Vec<(String, String, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT pk, sk_n::text, item_data->'g'->>'S', item_data::text FROM \"_ddb_{table_id}\" \
         WHERE item_data ? 'g'"
    )))
    .fetch_all(db)
    .await
    .expect("read the base table");
    rows.into_iter().collect()
}

/// Wait for the GSI `gidx` to become ACTIVE.
///
/// Since issue #654, `UpdateTable` returns while the index is still `CREATING`
/// and a detached task runs the backfill, which flips the index to `ACTIVE` when
/// it finishes. A build that hits a transient failure leaves the index
/// `CREATING` for the recovery worker, which does not run in these tests, so a
/// bounded wait that never reaches `ACTIVE` tells the two apart.
async fn wait_active(db: &PgPool) -> String {
    wait_named_active(db, "gidx").await
}

/// [`wait_active`] for an index named other than `gidx`.
async fn wait_named_active(db: &PgPool, index_name: &str) -> String {
    let mut status = String::new();
    for _ in 0..200 {
        status = sqlx::query_scalar(
            "SELECT index_status FROM indexes i JOIN tables t ON t.table_id = i.table_id \
             WHERE t.table_name = $1 AND i.index_name = $2",
        )
        .bind(TABLE)
        .bind(index_name)
        .fetch_one(db)
        .await
        .expect("look up the index status");
        if status == "ACTIVE" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    status
}

async fn data_table_id(db: &PgPool) -> String {
    sqlx::query_scalar("SELECT table_id FROM tables WHERE table_name = $1")
        .bind(TABLE)
        .fetch_one(db)
        .await
        .expect("look up the table id")
}

async fn wait_queue_empty(db: &PgPool) {
    for _ in 0..500 {
        let n: i64 = sqlx::query_scalar("SELECT count(*) FROM gsi_pending")
            .fetch_one(db)
            .await
            .expect("count pending rows");
        if n == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the propagation queue did not drain");
}

/// Two queued updates for one item, applied newest first. The index must end at
/// the item's state, not at the last row applied. Replaying the older row's
/// image left that image in the index: a second row for the item, or the old
/// value in place of the new one.
#[tokio::test]
async fn queue_rows_applied_out_of_order_converge_to_the_item() {
    let test = "queue_rows_applied_out_of_order_converge_to_the_item";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    let key_info = create_table(&s).await;
    add_gsi(&s, false).await;
    let key_info = s
        .engine
        .table_key_info(ACCOUNT, TABLE)
        .await
        .unwrap_or(key_info);
    let (table_id, index_id, _) = ids(&s.db).await;

    // Hold both rows back so their order can be chosen.
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('index_propagation_delay_ms', '600000') \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .execute(&s.db)
    .await
    .expect("set a long propagation delay");
    put(&s, &key_info, item(1, Some("old"), None)).await;
    put(&s, &key_info, item(1, Some("new"), None)).await;
    let pending: Vec<i64> = sqlx::query_scalar("SELECT id FROM gsi_pending ORDER BY id")
        .fetch_all(&s.db)
        .await
        .expect("read pending ids");
    assert_eq!(pending.len(), 2, "both writes queued");

    // The newer row first, as a peer process's worker that skipped the locked
    // older row would apply it.
    sqlx::query("UPDATE gsi_pending SET ready_at = NOW() WHERE id = $1")
        .bind(pending[1])
        .execute(&s.db)
        .await
        .expect("release the newer row");
    let mut left = 2;
    for _ in 0..500 {
        left = sqlx::query_scalar::<_, i64>("SELECT count(*) FROM gsi_pending")
            .fetch_one(&s.db)
            .await
            .expect("count");
        if left == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(left, 1, "the newer row applied on its own first");
    sqlx::query("UPDATE gsi_pending SET ready_at = NOW()")
        .execute(&s.db)
        .await
        .expect("release the older row");
    wait_queue_empty(&s.db).await;

    assert_eq!(
        index_rows(&s.db, &index_id).await,
        expected_rows(&s.db, &table_id).await,
        "the index holds the item's current state only"
    );
    s.cleanup().await;
}

/// A queued update that lands after the backfill already wrote the same index
/// row. Applying the row's image with a plain INSERT failed with a duplicate key,
/// which rolled the queue row back to be retried forever and stalled every row
/// behind it in its partition.
#[tokio::test]
async fn queue_row_for_a_row_the_backfill_wrote_is_applied() {
    let test = "queue_row_for_a_row_the_backfill_wrote_is_applied";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    let key_info = create_table(&s).await;
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('index_propagation_delay_ms', '600000') \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .execute(&s.db)
    .await
    .expect("set a long propagation delay");
    add_gsi(&s, false).await;
    let key_info = s
        .engine
        .table_key_info(ACCOUNT, TABLE)
        .await
        .unwrap_or(key_info);
    let (table_id, index_id, _) = ids(&s.db).await;

    // Queue an update, then write its row into the index directly, as a backfill
    // reading the item after the write would.
    put(&s, &key_info, item(2, Some("v"), None)).await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO \"_ddb_{index_id}\" (pk, base_pk, base_sk_n, item_data) \
         SELECT item_data->'g'->>'S', pk, sk_n, item_data FROM \"_ddb_{table_id}\""
    )))
    .execute(&s.db)
    .await
    .expect("write the row the backfill would have");
    sqlx::query("UPDATE gsi_pending SET ready_at = NOW()")
        .execute(&s.db)
        .await
        .expect("release the row");
    wait_queue_empty(&s.db).await;
    assert_eq!(
        index_rows(&s.db, &index_id).await,
        expected_rows(&s.db, &table_id).await
    );
    s.cleanup().await;
}

/// A catalog with no delay row applies index rows in the write, so an index read
/// sent right after a put finds the item, as the service does.
#[tokio::test]
async fn a_catalog_with_no_delay_row_applies_index_rows_in_the_write() {
    let test = "a_catalog_with_no_delay_row_applies_index_rows_in_the_write";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    let key_info = create_table(&s).await;
    let rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM settings \
         WHERE key IN ('index_propagation_delay_ms', 'gsi_propagation_delay_ms')",
    )
    .fetch_one(&s.db)
    .await
    .expect("count delay rows");
    assert_eq!(rows, 0, "a fresh catalog must hold no delay row");
    add_gsi(&s, false).await;
    let (table_id, index_id, _) = ids(&s.db).await;
    put(&s, &key_info, item(1, Some("v"), None)).await;
    let queued: i64 = sqlx::query_scalar("SELECT count(*) FROM gsi_pending")
        .fetch_one(&s.db)
        .await
        .expect("queue depth");
    assert_eq!(queued, 0, "the put must not queue the index row");
    let expected = expected_rows(&s.db, &table_id).await;
    assert_eq!(expected.len(), 1);
    assert_eq!(index_rows(&s.db, &index_id).await, expected);
    s.cleanup().await;
}

/// A synchronous GSI write that finds index rows for its item already there,
/// with no old item to say so. Two ways to get there: the backfill wrote the row
/// while the put waited for the item's lock (same index key; a plain INSERT
/// failed the put with a duplicate key), and a write that predated the index
/// deleted the item without removing its row (a different index key; the put
/// inserted next to it and the item was indexed twice).
#[tokio::test]
async fn sync_write_over_an_existing_index_row_succeeds() {
    let test = "sync_write_over_an_existing_index_row_succeeds";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    let key_info = create_table(&s).await;
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('index_propagation_delay_ms', '0') \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .execute(&s.db)
    .await
    .expect("make index propagation synchronous");
    add_gsi(&s, false).await;
    let (table_id, index_id, _) = ids(&s.db).await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO \"_ddb_{index_id}\" (pk, base_pk, base_sk_n, item_data) \
         VALUES ('v', 'p3', 3, '{{}}'::jsonb), ('gone', 'p4', 4, '{{}}'::jsonb)"
    )))
    .execute(&s.db)
    .await
    .expect("write the rows a backfill and a stale delete would have left");
    put(&s, &key_info, item(3, Some("v"), None)).await;
    put(&s, &key_info, item(4, Some("new"), None)).await;
    assert_eq!(
        index_rows(&s.db, &index_id).await,
        expected_rows(&s.db, &table_id).await
    );
    s.cleanup().await;
}

/// Puts, deletes and conditional puts from several writers while the GSI is
/// built, with propagation synchronous and then asynchronous.
async fn concurrent_build(delay_ms: u32) {
    let s = scratch().await;
    let key_info = create_table(&s).await;
    // Several backfill pages' worth, so pages run while writers hold their rows.
    for n in 0..1200 {
        put(
            &s,
            &key_info,
            item(n, Some(&format!("g{}", n % 4)), Some(n)),
        )
        .await;
    }
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('index_propagation_delay_ms', $1) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .bind(delay_ms.to_string())
    .execute(&s.db)
    .await
    .expect("set the propagation delay");

    let stop = std::sync::atomic::AtomicBool::new(false);
    let maps = ExpressionMaps::default();
    let exists = extenddb_core::expression::parse_condition(
        &extenddb_core::expression::tokenize("attribute_exists(pk)").expect("tokenize"),
    )
    .expect("parse");
    let writer = |seed: u32| {
        let (s, key_info, stop, maps, exists) = (&s, &key_info, &stop, &maps, &exists);
        async move {
            let mut i = 0u32;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                i += 1;
                let n = (seed * 7919 + i * 31) % 1300;
                let result = match i % 4 {
                    0 => s
                        .engine
                        .delete_item(key_info, &item(n, None, None), false, None, maps, None)
                        .await
                        .map(|_| ()),
                    1 => s
                        .engine
                        .put_item(key_info, item(n, None, Some(i)), false, None, maps, None)
                        .await
                        .map(|_| ()),
                    2 => match s
                        .engine
                        .put_item(
                            key_info,
                            item(n, Some(&format!("c{}", i % 3)), Some(i)),
                            false,
                            Some(exists),
                            maps,
                            None,
                        )
                        .await
                    {
                        Err(extenddb_storage::error::StorageError::ConditionFailed(_)) => Ok(()),
                        other => other.map(|_| ()),
                    },
                    _ => s
                        .engine
                        .put_item(
                            key_info,
                            item(n, Some(&format!("w{}", i % 5)), Some(i)),
                            false,
                            None,
                            maps,
                            None,
                        )
                        .await
                        .map(|_| ()),
                };
                result.expect("a write during the build");
            }
        }
    };
    let build = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        add_gsi(&s, false).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
    };
    tokio::join!(writer(1), writer(2), writer(3), writer(4), build);

    let (table_id, index_id, _) = ids(&s.db).await;
    assert_eq!(wait_active(&s.db).await, "ACTIVE");
    wait_queue_empty(&s.db).await;
    assert_eq!(
        index_rows(&s.db, &index_id).await,
        expected_rows(&s.db, &table_id).await,
        "delay {delay_ms} ms"
    );
    s.cleanup().await;
}

#[tokio::test]
async fn concurrent_writes_during_a_build_leave_the_index_equal_to_the_table() {
    let test = "concurrent_writes_during_a_build_leave_the_index_equal_to_the_table";
    if base_conn().is_none() {
        return skip(test);
    }
    concurrent_build(0).await;
    concurrent_build(10).await;
}

/// A write carrying the key info cached before UpdateTable added a GSI with a
/// sort key on a new attribute. The engine drops that cache only when the
/// UpdateTable returns, so writes during the build carry definitions that do not
/// know the attribute; the index row was written without its sort key column.
#[tokio::test]
async fn write_with_key_info_older_than_a_new_gsi_indexes_its_sort_key() {
    let test = "write_with_key_info_older_than_a_new_gsi_indexes_its_sort_key";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    let stale = create_table(&s).await;
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('index_propagation_delay_ms', '0') \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .execute(&s.db)
    .await
    .expect("make index propagation synchronous");
    add_gsi(&s, true).await;
    let (_, index_id, _) = ids(&s.db).await;
    put(&s, &stale, item(9, Some("x"), Some(7))).await;
    let (rows, missing): (i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*), COUNT(*) FILTER (WHERE sk_n IS NULL) FROM \"_ddb_{index_id}\""
    )))
    .fetch_one(&s.db)
    .await
    .expect("count index rows");
    assert_eq!((rows, missing), (1, 0), "one index row, with its sort key");
    s.cleanup().await;
}

/// A synchronous write to a table with two synchronous GSIs, one of whose data
/// tables is gone (a GSI delete, or a failed build's removal, that the write's
/// catalog read predates). The write succeeds and the surviving index is right.
/// The two GSIs share one savepoint, so the first one's rows are rolled back
/// with the second's failure and have to be written again.
#[tokio::test]
async fn sync_write_survives_a_gsi_whose_table_is_gone() {
    let test = "sync_write_survives_a_gsi_whose_table_is_gone";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    let key_info = create_table(&s).await;
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('index_propagation_delay_ms', '0') \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .execute(&s.db)
    .await
    .expect("make index propagation synchronous");
    add_gsi(&s, false).await;
    let (table_id, kept_id, _) = ids(&s.db).await;
    // A second GSI on the same attribute, whose data table then disappears
    // without its catalog row: what a write that read the catalog just before a
    // GSI delete committed sees.
    let input: UpdateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": TABLE,
        "AttributeDefinitions": [{"AttributeName": "g", "AttributeType": "S"}],
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": "gone",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        }}],
    }))
    .expect("build the UpdateTable input");
    s.engine
        .update_table(ACCOUNT, input)
        .await
        .expect("add the second GSI");
    let gone_id: String =
        sqlx::query_scalar("SELECT index_id FROM indexes WHERE index_name = 'gone'")
            .fetch_one(&s.db)
            .await
            .expect("second index id");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TABLE \"_ddb_{gone_id}\""
    )))
    .execute(&s.db)
    .await
    .expect("drop the second index's table behind the catalog's back");

    // The catalog returns the two GSIs in no fixed order. Whichever runs first,
    // the final rows must be right; when the kept one runs first its rows are
    // rolled back with the other's failure and written again.
    put(&s, &key_info, item(1, Some("a"), None)).await;
    put(&s, &key_info, item(1, Some("b"), None)).await;
    put(&s, &key_info, item(2, Some("c"), None)).await;
    assert_eq!(
        index_rows(&s.db, &kept_id).await,
        expected_rows(&s.db, &table_id).await,
        "the surviving index holds the items' current state"
    );
    s.cleanup().await;
}

/// While a GSI is CREATING: a second Create, and a Delete of another GSI, are
/// refused with the service's LimitExceeded sentence; a Delete of the building
/// GSI is not refused that way; and a Query or Scan naming the building index is
/// told the table has no such index (which is what the engine puts on the wire
/// for `IndexNotFound`), and resolves again once the index is ACTIVE.
#[tokio::test]
async fn a_creating_gsi_refuses_a_second_change_and_reads() {
    let test = "a_creating_gsi_refuses_a_second_change_and_reads";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    create_table(&s).await;
    add_gsi(&s, false).await;
    let (table_id, index_id, _) = ids(&s.db).await;
    // What a concurrent DescribeTable sees mid-build; the build has finished,
    // so the row is put back the way it looked.
    sqlx::query("UPDATE indexes SET index_status = 'CREATING' WHERE index_id = $1")
        .bind(&index_id)
        .execute(&s.db)
        .await
        .expect("mark CREATING");

    let second: UpdateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": TABLE,
        "AttributeDefinitions": [{"AttributeName": "g", "AttributeType": "S"}],
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": "second",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        }}],
    }))
    .expect("build the UpdateTable input");
    let refused = s.engine.update_table(ACCOUNT, second).await;
    let Err(extenddb_storage::error::StorageError::LimitExceeded(msg)) = refused else {
        panic!("a second create during a build was not refused with LimitExceeded");
    };
    assert_eq!(msg, extenddb_core::types::ONLINE_INDEX_LIMIT);
    assert!(
        matches!(
            s.engine.index_info_by_table_id(&table_id, "gidx").await,
            Err(extenddb_storage::error::StorageError::IndexBackfilling(name))
                if name == "gidx"
        ),
        "a read of a CREATING index is refused as backfilling"
    );
    sqlx::query("UPDATE indexes SET index_status = 'ACTIVE' WHERE index_id = $1")
        .bind(&index_id)
        .execute(&s.db)
        .await
        .expect("mark ACTIVE");
    s.engine
        .index_info_by_table_id(&table_id, "gidx")
        .await
        .expect("an ACTIVE index resolves");

    // A Delete of another GSI while one builds is refused the same way; a
    // Delete of the building index itself is not (the service accepts it once
    // the backfill is under way).
    let other: UpdateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": TABLE,
        "AttributeDefinitions": [{"AttributeName": "g", "AttributeType": "S"}],
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": "other",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        }}],
    }))
    .expect("build the UpdateTable input");
    s.engine
        .update_table(ACCOUNT, other)
        .await
        .expect("add a second GSI while none builds");
    // "other" also backfills in a detached task now; wait for it to finish so the
    // only CREATING index below is the one this test marks by hand.
    assert_eq!(wait_named_active(&s.db, "other").await, "ACTIVE");
    sqlx::query("UPDATE indexes SET index_status = 'CREATING' WHERE index_id = $1")
        .bind(&index_id)
        .execute(&s.db)
        .await
        .expect("mark CREATING again");
    let delete_other: UpdateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": TABLE,
        "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "other"}}],
    }))
    .expect("build the UpdateTable input");
    let refused = s.engine.update_table(ACCOUNT, delete_other).await;
    let Err(extenddb_storage::error::StorageError::LimitExceeded(msg)) = refused else {
        panic!("deleting another GSI during a build was not refused with LimitExceeded");
    };
    assert_eq!(msg, extenddb_core::types::ONLINE_INDEX_LIMIT);
    let other_left: i64 =
        sqlx::query_scalar("SELECT count(*) FROM indexes WHERE index_name = 'other'")
            .fetch_one(&s.db)
            .await
            .expect("count the other index");
    assert_eq!(
        other_left, 1,
        "the refused Delete left the other index alone"
    );
    let delete_own: UpdateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": TABLE,
        "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "gidx"}}],
    }))
    .expect("build the UpdateTable input");
    let own = s.engine.update_table(ACCOUNT, delete_own).await;
    assert!(
        !matches!(
            own,
            Err(extenddb_storage::error::StorageError::LimitExceeded(_))
        ),
        "deleting the index that is building is not refused as a second change"
    );
    s.cleanup().await;
}

/// DeleteTable while the propagation queue holds a claimed row for the table.
/// The worker holds its claimed queue row and takes the base row `FOR SHARE`; a
/// drop that took the tables first and the queue rows second deadlocked with it
/// and, as the victim, left the data tables behind once the catalog rows were
/// gone. The drop now stops the queue and waits for the claim before it touches a
/// table. The claim is held by hand here, so the wait is the thing tested rather
/// than a race: the delete must block on it, then finish once it is released.
#[tokio::test]
async fn delete_table_waits_for_a_claimed_queue_row_then_drops_everything() {
    let test = "delete_table_waits_for_a_claimed_queue_row_then_drops_everything";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    let key_info = create_table(&s).await;
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('index_propagation_delay_ms', '600000') \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .execute(&s.db)
    .await
    .expect("hold queue rows back so one can be claimed by hand");
    add_gsi(&s, false).await;
    let (table_id, index_id, _) = ids(&s.db).await;
    put(&s, &key_info, item(1, Some("g"), None)).await;

    // A worker mid-apply: the claim lock on the pending row, as `FOR UPDATE SKIP
    // LOCKED` leaves it, and the base row share lock it takes next.
    let mut claim = s.db.begin().await.expect("begin the fake claim");
    let claimed: i64 = sqlx::query_scalar(
        "SELECT id FROM gsi_pending WHERE table_id = $1 ORDER BY id LIMIT 1 FOR UPDATE",
    )
    .bind(&table_id)
    .fetch_one(&mut *claim)
    .await
    .expect("claim the pending row");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT 1 FROM \"_ddb_{table_id}\" WHERE pk = 'p1' FOR SHARE"
    )))
    .execute(&mut *claim)
    .await
    .expect("share-lock the base row");

    let input: extenddb_core::types::DeleteTableInput =
        serde_json::from_value(serde_json::json!({"TableName": TABLE})).expect("input");
    let engine = &s.engine;
    let mut delete = Box::pin(engine.delete_table(ACCOUNT, input));
    let early = tokio::time::timeout(Duration::from_millis(1_500), &mut delete).await;
    assert!(
        early.is_err(),
        "DeleteTable finished while a claim for the table was still held"
    );
    // With the claim held nothing has been dropped and the catalog row is
    // still there. On this layout (one database) the drop runs in
    // DeleteTable's own transaction, its pending-row delete waiting on the
    // claim, so nothing commits (no queue hold either) until the claim ends.
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM tables WHERE table_id = $1")
        .bind(&table_id)
        .fetch_one(&s.db)
        .await
        .expect("count the catalog row");
    assert_eq!(rows, 1, "the catalog row stays until the drop commits");
    let base_exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(format!("\"_ddb_{table_id}\""))
        .fetch_one(&s.db)
        .await
        .expect("check the base table");
    assert!(base_exists, "nothing is dropped while a claim is in flight");

    claim.commit().await.expect("release the claim");
    tokio::time::timeout(Duration::from_secs(30), &mut delete)
        .await
        .expect("DeleteTable finished once the claim was released")
        .expect("DeleteTable");
    drop(delete);
    let _ = claimed;
    for name in [
        format!("\"_ddb_{table_id}\""),
        format!("\"_ddb_{index_id}\""),
    ] {
        let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(&name)
            .fetch_one(&s.db)
            .await
            .expect("check the table");
        assert!(!exists, "{name} was left behind");
    }
    let (holds, pending): (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM vector_index_holds WHERE table_id = $1), \
                (SELECT count(*) FROM gsi_pending WHERE table_id = $1)",
    )
    .bind(&table_id)
    .fetch_one(&s.db)
    .await
    .expect("count leftovers");
    assert_eq!(
        (holds, pending),
        (0, 0),
        "no hold and no queue row left behind"
    );
    s.cleanup().await;
}

/// UpdateItem that sets a GSI key attribute to the wrong type is refused, as the
/// service, PutItem, and TransactWriteItems already refuse it.
#[tokio::test]
async fn update_item_rejects_a_wrong_typed_gsi_key() {
    let test = "update_item_rejects_a_wrong_typed_gsi_key";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    let key_info = create_table(&s).await;
    add_gsi(&s, false).await;
    put(&s, &key_info, item(1, Some("a"), None)).await;
    let actions = extenddb_core::expression::parse_update(
        &extenddb_core::expression::tokenize("SET g = :v").expect("tokenize"),
    )
    .expect("parse");
    let maps = ExpressionMaps::new(
        std::collections::HashMap::new(),
        std::collections::HashMap::from([("v".to_owned(), AttributeValue::N("9".to_owned()))]),
    );
    let result = s
        .engine
        .update_item(
            &key_info,
            &item(1, None, None),
            &actions,
            false,
            false,
            None,
            &maps,
            None,
        )
        .await;
    let Err(extenddb_storage::error::StorageError::Validation(msg)) = result else {
        panic!("a wrong-typed index key on UpdateItem was not a ValidationException");
    };
    assert!(msg.contains("Type mismatch for Index Key g"), "{msg}");
    s.cleanup().await;
}

/// The same UpdateItem while UpdateTable is still building the GSI, carrying the
/// key info cached before the UpdateTable, as every write does until it returns.
/// That key info lists no index, so the engine's statement check passes it; the
/// storage layer's catalog read lists the CREATING index, and the refusal is the
/// service's per-index wording for a literal operand, not the wording for a value
/// computed from the item. The build is held open by a client holding one base
/// row: the backfill passes over it and then waits for its lock.
#[tokio::test]
async fn update_item_during_a_gsi_build_names_the_index_for_a_wrong_typed_literal() {
    let test = "update_item_during_a_gsi_build_names_the_index_for_a_wrong_typed_literal";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    let cached = create_table(&s).await;
    put(&s, &cached, item(1, Some("held"), None)).await;
    put(&s, &cached, item(2, Some("a"), None)).await;
    let table_id = data_table_id(&s.db).await;
    let mut holder = s.db.begin().await.expect("begin the holder");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT 1 FROM \"_ddb_{table_id}\" WHERE pk = 'p1' AND sk_n = 1 FOR UPDATE"
    )))
    .execute(&mut *holder)
    .await
    .expect("hold a base row");

    let mut build = Box::pin(add_gsi(&s, false));
    let early = tokio::time::timeout(Duration::from_secs(3), &mut build).await;
    assert!(
        early.is_err(),
        "UpdateTable returned while its backfill waited on a held row"
    );
    assert_eq!(ids(&s.db).await.2, "CREATING");

    let actions = extenddb_core::expression::parse_update(
        &extenddb_core::expression::tokenize("SET g = :v").expect("tokenize"),
    )
    .expect("parse");
    let maps = ExpressionMaps::new(
        std::collections::HashMap::new(),
        std::collections::HashMap::from([("v".to_owned(), AttributeValue::N("9".to_owned()))]),
    );
    let result = s
        .engine
        .update_item(
            &cached,
            &item(2, None, None),
            &actions,
            false,
            false,
            None,
            &maps,
            None,
        )
        .await;
    let Err(extenddb_storage::error::StorageError::Validation(msg)) = result else {
        panic!("a wrong-typed index key during the build was not a ValidationException");
    };
    assert_eq!(
        msg,
        "One or more parameter values were invalid: Type mismatch for Index Key g \
         Expected: S Actual: N IndexName: gidx"
    );

    holder.commit().await.expect("release the held row");
    tokio::time::timeout(Duration::from_secs(30), &mut build)
        .await
        .expect("UpdateTable finished once the row was released");
    drop(build);
    assert_eq!(ids(&s.db).await.2, "ACTIVE");
    let g: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT item_data->'g'->>'S' FROM \"_ddb_{table_id}\" WHERE pk = 'p2' AND sk_n = 2"
    )))
    .fetch_one(&s.db)
    .await
    .expect("read the refused item");
    assert_eq!(g.as_deref(), Some("a"), "the refused update wrote nothing");
    s.cleanup().await;
}

/// A base row held open by a client does not hold up the rest of its queue
/// partition. The worker claims the lowest due id; with the held item's rows
/// first in line, every row behind them used to wait for the whole hold, since
/// the timed-out row was claimed again at once. The held item has three rows
/// queued, as a table with several asynchronous indexes or a few writes inside
/// the propagation delay produces: passing over a single row at a time would
/// not move the partition either, since by the time the second row had timed out
/// the first would be due again. Every item here has the same partition key, so
/// they share a partition whatever the hash.
#[tokio::test]
async fn a_held_base_row_does_not_hold_up_its_queue_partition() {
    let test = "a_held_base_row_does_not_hold_up_its_queue_partition";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    let key_info = create_table(&s).await;
    add_gsi(&s, false).await;
    let (table_id, index_id, _) = ids(&s.db).await;
    put(&s, &key_info, item(0, Some("before"), None)).await;
    let db = &s.db;
    let set_delay = |ms: &'static str| async move {
        sqlx::query(
            "INSERT INTO settings (key, value) VALUES ('index_propagation_delay_ms', $1) \
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        )
        .bind(ms)
        .execute(db)
        .await
        .expect("set the propagation delay");
    };
    set_delay("500").await;
    wait_queue_empty(&s.db).await;

    // The held item's updates go in first, due no sooner than 750 ms from now so
    // the worker cannot reach them before the row is held; then the base row is
    // held open.
    set_delay("1500").await;
    for g in ["held-1", "held-2", "held"] {
        put(&s, &key_info, item(0, Some(g), None)).await;
    }
    set_delay("500").await;
    let queued: i64 = sqlx::query_scalar("SELECT count(*) FROM gsi_pending")
        .fetch_one(&s.db)
        .await
        .expect("count the held item's rows");
    assert_eq!(queued, 3, "three rows queued for the held item");
    let mut holder = s.db.begin().await.expect("begin the holder");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT 1 FROM \"_ddb_{table_id}\" WHERE pk = 'p0' AND sk_n = 0 FOR UPDATE"
    )))
    .execute(&mut *holder)
    .await
    .expect("hold the base row");
    // Rows behind it in the same partition (pk p0, so the same partition).
    let behind: Vec<u32> = (1..=10).map(|i| i * 5).collect();
    for n in &behind {
        put(&s, &key_info, item(*n, Some("behind"), None)).await;
    }

    // The hold lasts 10 s; the rows behind it must be in the index well before.
    let start = std::time::Instant::now();
    let mut done = false;
    while start.elapsed() < Duration::from_secs(6) {
        let n: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM \"_ddb_{index_id}\" WHERE pk = 'behind'"
        )))
        .fetch_one(&s.db)
        .await
        .expect("count indexed rows");
        if usize::try_from(n).unwrap_or(0) == behind.len() {
            done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let reached = start.elapsed();
    assert!(
        done,
        "the rows behind the held one did not reach the index while it was held"
    );
    let held_row: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT pk FROM \"_ddb_{index_id}\" WHERE base_sk_n = 0"
    )))
    .fetch_one(&s.db)
    .await
    .expect("read the held item's index row");
    assert_eq!(held_row, "before", "the held item has not moved yet");

    tokio::time::sleep(Duration::from_secs(10).saturating_sub(reached)).await;
    holder.commit().await.expect("release the hold");
    wait_queue_empty(&s.db).await;
    assert_eq!(
        index_rows(&s.db, &index_id).await,
        expected_rows(&s.db, &table_id).await,
        "once released, the held item's update applies too"
    );
    s.cleanup().await;
}

/// A request that reaches the data database after a DeleteTable dropped the
/// table is told the table is not there, as the service tells it, rather than
/// getting the 500 that PostgreSQL's undefined_table used to become: PutItem,
/// GetItem, TransactWriteItems and TransactGetItems.
#[tokio::test]
async fn a_write_to_a_dropped_data_table_is_table_not_found() {
    let test = "a_write_to_a_dropped_data_table_is_table_not_found";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    let key_info = create_table(&s).await;
    let table_id = data_table_id(&s.db).await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TABLE \"_ddb_{table_id}\""
    )))
    .execute(&s.db)
    .await
    .expect("drop the data table behind the catalog's back");
    let put = s
        .engine
        .put_item(
            &key_info,
            item(1, Some("x"), None),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await;
    assert!(
        matches!(put, Err(extenddb_storage::error::StorageError::TableNotFound(ref n)) if n == TABLE),
        "a put to a dropped data table: {}",
        put.as_ref()
            .map(|_| "ok")
            .unwrap_or("an error other than TableNotFound")
    );
    let get = s
        .engine
        .get_item(&key_info, &item(1, None, None), ReadOptions::default())
        .await;
    assert!(
        matches!(
            get,
            Err(extenddb_storage::error::StorageError::TableNotFound(_))
        ),
        "a get from a dropped data table is TableNotFound too"
    );
    let maps = ExpressionMaps::default();
    let new_item = item(2, Some("x"), None);
    let ops = [extenddb_storage::TransactWriteOp::Put {
        key_info: &key_info,
        item: &new_item,
        condition: None,
        maps: &maps,
        return_values_on_ccf: extenddb_core::types::ReturnValuesOnConditionCheckFailure::None,
        stream: None,
    }];
    let twi = s.engine.transact_write_items(&ops, None).await;
    assert!(
        matches!(twi, Err(extenddb_storage::error::StorageError::TableNotFound(ref n)) if n == TABLE),
        "TransactWriteItems against a dropped data table is TableNotFound"
    );
    let key = item(1, None, None);
    let gets = [extenddb_storage::TransactGetOp {
        key_info: &key_info,
        key: &key,
    }];
    let tgi = s.engine.transact_get_items(&gets).await;
    assert!(
        matches!(
            tgi,
            Err(extenddb_storage::error::StorageError::TableNotFound(_))
        ),
        "TransactGetItems against a dropped data table is TableNotFound"
    );
    s.cleanup().await;
}

/// A GSI a crash left `CREATING`, with part of its rows written and some of them
/// stale, is finished by the recovery sweep: complete, current, and `ACTIVE`.
#[tokio::test]
async fn recovery_finishes_a_gsi_left_creating() {
    let test = "recovery_finishes_a_gsi_left_creating";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = scratch().await;
    let key_info = create_table(&s).await;
    for n in 0..40 {
        put(
            &s,
            &key_info,
            item(n, Some(&format!("g{}", n % 3)), Some(n)),
        )
        .await;
    }
    add_gsi(&s, true).await;
    let (table_id, index_id, status) = ids(&s.db).await;
    assert_eq!(status, "ACTIVE");

    // What a build that died partway leaves: CREATING, some rows missing, one
    // stale, and one for an item that no longer exists.
    sqlx::query("UPDATE indexes SET index_status = 'CREATING' WHERE index_id = $1")
        .bind(&index_id)
        .execute(&s.db)
        .await
        .expect("mark CREATING");
    let idx = format!("\"_ddb_{index_id}\"");
    let base = format!("\"_ddb_{table_id}\"");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {idx} WHERE base_sk_n >= 20"
    )))
    .execute(&s.db)
    .await
    .expect("drop half the rows");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {idx} SET pk = 'stale', item_data = '{{}}'::jsonb WHERE base_sk_n = 3"
    )))
    .execute(&s.db)
    .await
    .expect("make one row stale");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {base} WHERE sk_n = 5"
    )))
    .execute(&s.db)
    .await
    .expect("remove one base item behind the index's back");

    // The build that ran inside UpdateTable held the ownership lock on a
    // connection of its own, which the server releases when it notices that
    // connection closed. Until then the sweep skips the index, as it would for a
    // build still running, so give it a few passes.
    let mut finished = 0;
    for _ in 0..50 {
        finished = extenddb_storage_postgres::reconcile_creating_gsis(&s.engine)
            .await
            .expect("run the recovery sweep");
        if finished > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(finished, 1);
    let (_, _, status) = ids(&s.db).await;
    assert_eq!(status, "ACTIVE");
    assert_eq!(
        index_rows(&s.db, &index_id).await,
        expected_rows(&s.db, &table_id).await
    );
    let range_ok: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {idx} WHERE sk_n IS NULL"
    )))
    .fetch_one(&s.db)
    .await
    .expect("check the sort key column");
    assert_eq!(range_ok, 0, "every row carries the index sort key");
    s.cleanup().await;
}

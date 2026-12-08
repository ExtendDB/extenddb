// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The index table of a GSI that UpdateTable adds, on more than one node:
//! the `cassandra-two-nodes` job runs this binary on two nodes.

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use extenddb_core::expression::{Expr, ExpressionMaps, KeyCondition, PathElement};
use extenddb_core::types::{AttributeValue, Item, TableKeyInfo};
use extenddb_storage::error::StorageError;
use extenddb_storage::management_store::SettingsStore;
use extenddb_storage::{CancellationToken, DataEngine, TableEngine};
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::migrations::wait_for_schema_agreement;
use extenddb_storage_cassandra::workers::{
    recover_stale_gsi_backfills_for_tests, spawn_gsi_backfill_recovery_for_tests,
};

use super::{deployment, helpers_tables, migrator_sessions};
use crate::helpers;
use crate::migrations_support::{new_prefix, session};

const ACCOUNT: &str = "111111111111";

/// The items of each table, all under the index key `g`.
const ITEMS: usize = 3;

/// #1610: UpdateTable that adds a GSI answered while another node did not
/// have the new index table yet. The GSI backfill recovery dropped the index
/// table, created it again and wrote into it, each step before every node
/// had the last one. For each of 10 tables, the test adds a synchronous GSI,
/// reads the account keyspace's tables through a session on each node,
/// writes items that go into the index table at once, and then runs one
/// recovery pass, which builds the index. With one node both sessions reach
/// the same node.
#[tokio::test]
async fn a_new_gsi_is_on_every_node_before_update_table_returns_and_its_backfill_writes() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (first_node, second_node) = migrator_sessions().await;
    let (prefix, _drops) = new_prefix("gsiall");
    let account = deployment(&session, &prefix).await;
    // A table is ACTIVE when CreateTable returns, and a write to a table
    // with a GSI writes its index rows into the index table at once.
    let engine = engines(
        &prefix,
        1,
        &[
            ("control_plane_delay_seconds", "0"),
            ("index_propagation_delay_ms", "0"),
        ],
    )
    .await
    .remove(0);
    for i in 0..10 {
        let name = format!("t{i}");
        let key_info = table_with_items(&engine, &name, 0..ITEMS).await;
        add_gsi(&engine, &name).await;
        assert_eq!(
            helpers_tables(&first_node, &account).await,
            helpers_tables(&second_node, &account).await,
            "{name}: the two nodes list different tables when UpdateTable returns"
        );
        put_items(&engine, &key_info, ITEMS..2 * ITEMS).await;

        recover_stale_gsi_backfills_for_tests(&engine, ACCOUNT, Duration::from_secs(120))
            .await
            .expect("the recovery pass");
        assert_eq!(
            gsi_status(&engine, &name).await.as_deref(),
            Some("ACTIVE"),
            "{name}: the index after the recovery pass"
        );
        assert_eq!(
            query_gsi(&engine, &key_info)
                .await
                .expect("Query the index"),
            2 * ITEMS,
            "{name}: the items the index answers after the recovery pass"
        );
    }
}

/// A recovery pass takes an index whose backfill stopped long ago, as after
/// a crash: its claim's condition holds for the stale heartbeat it read.
#[tokio::test]
async fn a_recovery_pass_takes_an_index_with_a_stale_heartbeat() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("gsistale");
    deployment(&session, &prefix).await;
    let engine = engines(&prefix, 1, &[("control_plane_delay_seconds", "0")])
        .await
        .remove(0);
    let key_info = table_with_items(&engine, "t", 0..ITEMS).await;
    add_gsi(&engine, "t").await;
    extenddb_storage_cassandra::cassandra_util::execute::<StorageError>(
        &engine.session_arc(),
        &format!(
            "UPDATE {}.indexes SET backfill_heartbeat = ? WHERE table_id = ? AND index_name = 'g'",
            engine.catalog_keyspace()
        ),
        cdrs_tokio::query_values!(
            extenddb_storage_cassandra::cassandra_util::now_millis() - 600_000,
            key_info.table_id.as_str()
        ),
        "a heartbeat 10 minutes old",
    )
    .await
    .expect("write the heartbeat");

    recover_stale_gsi_backfills_for_tests(&engine, ACCOUNT, Duration::from_secs(120))
        .await
        .expect("the recovery pass");
    assert_eq!(gsi_status(&engine, "t").await.as_deref(), Some("ACTIVE"));
    assert_eq!(
        query_gsi(&engine, &key_info)
            .await
            .expect("Query the index"),
        ITEMS
    );
}

/// The tables of each case below, and the items of each table.
const TABLES: usize = 6;
const TABLE_ITEMS: usize = 300;

/// A recovery pass took each CREATING index its scan read, with no claim on
/// the index row. A pass that a wake from another
/// UpdateTable started, or the pass of another server, dropped and created
/// the table of an index whose backfill was running or had ended, and the
/// index answered ACTIVE with fewer items or with an error. For one server,
/// and for two servers on one keyspace (two engines), each running the
/// recovery worker, the test adds a GSI to each of 6 tables at once, through
/// the servers in turn. Until every index has been ACTIVE for 10 s, each
/// read of an ACTIVE index must answer all of its table's items.
#[tokio::test]
async fn gsis_added_at_once_answer_every_item_while_active() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    for servers in [1, 2] {
        let (prefix, _drops) = new_prefix("gsiclaim");
        deployment(&session, &prefix).await;
        let engines = engines(&prefix, servers, &[("control_plane_delay_seconds", "0")]).await;
        let mut tables = Vec::new();
        for i in 0..TABLES {
            tables.push(table_with_items(&engines[0], &format!("t{i}"), 0..TABLE_ITEMS).await);
        }
        let shutdown = CancellationToken::new();
        let workers: Vec<_> = engines
            .iter()
            .map(|engine| {
                spawn_gsi_backfill_recovery_for_tests(
                    engine.clone(),
                    ACCOUNT,
                    Duration::from_secs(120),
                    Duration::from_secs(60),
                    shutdown.clone(),
                )
            })
            .collect();
        let started = tokio::time::Instant::now();
        futures::future::join_all(
            tables
                .iter()
                .enumerate()
                .map(|(i, table)| add_gsi(&engines[i % servers], &table.table_name)),
        )
        .await;

        let deadline = started + Duration::from_secs(180);
        let mut all_active_since = None;
        loop {
            let mut active = 0;
            for table in &tables {
                if gsi_status(&engines[0], &table.table_name).await.as_deref() != Some("ACTIVE") {
                    continue;
                }
                active += 1;
                let read = query_gsi(&engines[0], table).await;
                assert!(
                    matches!(read, Ok(TABLE_ITEMS)),
                    "{servers} server(s), {}: an ACTIVE index answered {read:?} of \
                     {TABLE_ITEMS} items",
                    table.table_name
                );
            }
            let now = tokio::time::Instant::now();
            if active < TABLES {
                assert!(
                    now < deadline,
                    "{servers} server(s): {active} of {TABLES} ACTIVE"
                );
                all_active_since = None;
            } else if now - *all_active_since.get_or_insert(now) > Duration::from_secs(10) {
                break;
            }
        }
        println!(
            "{servers} server(s): every index ACTIVE {:?} after the UpdateTables began",
            all_active_since.map(|since| since - started)
        );
        shutdown.cancel();
        for worker in workers {
            worker.await.expect("the worker does not panic");
        }
    }
}

/// `count` engines on the keyspaces of `prefix`, as servers that share
/// them, with each of `settings` stored in their catalog.
async fn engines(
    prefix: &str,
    count: usize,
    settings: &[(&str, &str)],
) -> Vec<Arc<CassandraEngine>> {
    let mut config = helpers::test_config();
    config.keyspace_prefix = prefix.to_owned();
    config.cached_connection_string = None;
    config.ensure_cached_connection_string();
    let mut engines = Vec::new();
    for _ in 0..count {
        engines.push(Arc::new(
            CassandraEngine::new(&config, "us-east-1")
                .await
                .expect("engine"),
        ));
    }
    let store = helpers::create_catalog_store(&engines[0], &config);
    for (key, value) in settings {
        store.set_setting(key, value).await.expect("set a setting");
    }
    engines
}

/// The table `name`, keyed on `pk`, with the items of [`put_items`].
async fn table_with_items(
    engine: &CassandraEngine,
    name: &str,
    items: Range<usize>,
) -> TableKeyInfo {
    let created = engine
        .create_table(
            ACCOUNT,
            serde_json::from_value(serde_json::json!({
                "TableName": name,
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST"
            }))
            .expect("CreateTable input"),
        )
        .await
        .expect("CreateTable");
    // Every node has the data table before the writes below (#1606).
    wait_for_schema_agreement(&engine.session_arc())
        .await
        .expect("agreement after CreateTable");
    let key_info = TableKeyInfo {
        table_name: name.to_owned(),
        account_id: ACCOUNT.to_owned(),
        table_id: created.table_id,
        key_schema: created.key_schema.clone(),
        base_key_schema: created.key_schema,
        attribute_definitions: created.attribute_definitions,
        ..Default::default()
    };
    put_items(engine, &key_info, items).await;
    key_info
}

/// PutItem of the item `p<n>` for each `n` of `items`, under the index key
/// `g`.
async fn put_items(engine: &CassandraEngine, key_info: &TableKeyInfo, items: Range<usize>) {
    let maps = ExpressionMaps::default();
    for n in items {
        let item: Item = [("pk", format!("p{n}")), ("gk", "g".to_owned())]
            .into_iter()
            .map(|(attribute, value)| (attribute.to_owned(), AttributeValue::S(value)))
            .collect();
        engine
            .put_item(key_info, item, false, None, &maps, None)
            .await
            .unwrap_or_else(|e| panic!("{}: PutItem p{n}: {e}", key_info.table_name));
    }
}

/// UpdateTable that adds the GSI `g`, keyed on `gk`, to the table `name`.
async fn add_gsi(engine: &CassandraEngine, name: &str) {
    engine
        .update_table(
            ACCOUNT,
            serde_json::from_value(serde_json::json!({
                "TableName": name,
                "AttributeDefinitions": [
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "gk", "AttributeType": "S"}
                ],
                "GlobalSecondaryIndexUpdates": [{"Create": {
                    "IndexName": "g",
                    "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"}
                }}]
            }))
            .expect("UpdateTable input"),
        )
        .await
        .unwrap_or_else(|e| panic!("{name}: UpdateTable: {e}"));
}

/// The status DescribeTable answers for the GSI of the table `name`.
async fn gsi_status(engine: &CassandraEngine, name: &str) -> Option<String> {
    engine
        .describe_table(
            ACCOUNT,
            serde_json::from_value(serde_json::json!({"TableName": name}))
                .expect("DescribeTable input"),
        )
        .await
        .expect("DescribeTable")
        .global_secondary_indexes
        .and_then(|indexes| indexes.into_iter().next())
        .map(|index| index.index_status)
}

/// The number of items a Query of the GSI `g` answers for the key `g`.
async fn query_gsi(
    engine: &CassandraEngine,
    key_info: &TableKeyInfo,
) -> Result<usize, StorageError> {
    let mut values = ExpressionMaps::default();
    values
        .values
        .insert(":g".to_owned(), AttributeValue::S("g".to_owned()));
    let key = KeyCondition {
        pk_path: vec![PathElement::Attribute("gk".to_owned())],
        pk_value: Expr::Placeholder(":g".to_owned()),
        extra_pk_conditions: vec![],
        sk_condition: None,
        extra_sk_conditions: vec![],
    };
    let (items, _) = engine
        .query(key_info, &key, &values, true, None, None, Some("g"))
        .await?;
    Ok(items.len())
}

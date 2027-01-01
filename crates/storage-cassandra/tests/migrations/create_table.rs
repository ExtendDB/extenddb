// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! CreateTable on more than one node: the `cassandra-two-nodes` job runs
//! this binary on two nodes.

use extenddb_core::types::TableStatus;
use extenddb_storage::TableEngine;
use extenddb_storage::management_store::SettingsStore;
use extenddb_storage_cassandra::CassandraEngine;

use super::{deployment, helpers_tables, migrator_sessions};
use crate::helpers;
use crate::migrations_support::{new_prefix, session};

/// A table with a hash key and one GSI, so CreateTable makes a data table
/// and an index table.
fn table_with_index(name: &str) -> extenddb_core::types::CreateTableInput {
    serde_json::from_value(serde_json::json!({
        "TableName": name,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gk", "AttributeType": "S"}
        ],
        "GlobalSecondaryIndexes": [{
            "IndexName": "g",
            "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }],
        "BillingMode": "PAY_PER_REQUEST"
    }))
    .expect("CreateTable input")
}

/// #1606: CreateTable answered, and DescribeTable then answered ACTIVE,
/// while another node did not have the new data table or index table yet,
/// so a write that reached that node failed. Right after each CreateTable,
/// with the default control-plane delay and with a delay of 0, the test
/// reads the account keyspace's tables through a session on each node.
/// With one node both sessions reach the same node.
#[tokio::test]
async fn create_table_is_applied_on_every_node_when_it_returns() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (first_node, second_node) = migrator_sessions().await;
    let (prefix, _drops) = new_prefix("ctall");
    let account = deployment(&session, &prefix).await;
    let mut config = helpers::test_config();
    config.keyspace_prefix = prefix;
    config.cached_connection_string = None;
    config.ensure_cached_connection_string();
    let engine = CassandraEngine::new(&config, "us-east-1")
        .await
        .expect("engine");
    let settings = helpers::create_catalog_store(&engine, &config);
    for delay in [None, Some("0")] {
        if let Some(delay) = delay {
            settings
                .set_setting("control_plane_delay_seconds", delay)
                .await
                .expect("set the delay");
        }
        for i in 0..5 {
            let name = format!("t{i}_{}", delay.unwrap_or("default"));
            let created = engine
                .create_table("111111111111", table_with_index(&name))
                .await
                .expect("CreateTable");
            // The answer gives the GSI the status of the table (#1687).
            let (table, gsi) = if delay.is_some() {
                (TableStatus::Active, "ACTIVE")
            } else {
                (TableStatus::Creating, "CREATING")
            };
            let gsis = created.global_secondary_indexes.iter().flatten();
            let gsis: Vec<&str> = gsis.map(|g| g.index_status.as_str()).collect();
            assert_eq!((created.table_status, gsis), (table, vec![gsi]), "{name}");
            let data_table = format!("items_{}", created.table_id.replace('-', "_"));
            let first = helpers_tables(&first_node, &account).await;
            let second = helpers_tables(&second_node, &account).await;
            assert!(
                first.contains(&data_table),
                "{name}: the first node does not list {data_table} when CreateTable returns"
            );
            assert_eq!(
                first, second,
                "{name}: the two nodes list different tables when CreateTable returns"
            );
        }
    }
}

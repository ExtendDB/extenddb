// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The index table of a GSI that UpdateTable adds, on more than one node:
//! the `cassandra-two-nodes` job runs this binary on two nodes.

use std::sync::Arc;
use std::time::Duration;

use extenddb_core::expression::{Expr, ExpressionMaps, KeyCondition, PathElement};
use extenddb_core::types::{AttributeValue, Item, TableKeyInfo};
use extenddb_storage::management_store::SettingsStore;
use extenddb_storage::{DataEngine, TableEngine};
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::migrations::wait_for_schema_agreement;
use extenddb_storage_cassandra::workers::recover_stale_gsi_backfills_for_tests;

use super::{deployment, helpers_tables, migrator_sessions};
use crate::helpers;
use crate::migrations_support::{new_prefix, session};

const ACCOUNT: &str = "111111111111";

/// The items of each table, all under the index key `g`.
const ITEMS: usize = 3;

/// #1610: UpdateTable that adds a GSI answered while another node did not
/// have the new index table yet. The GSI backfill recovery dropped the index
/// table, created it again and wrote into it, each step before every node
/// had the last one. For each of 10 tables, the test adds a GSI, reads the
/// account keyspace's tables through a session on each node, and then runs
/// one recovery pass, which builds the index. With one node both sessions
/// reach the same node.
#[tokio::test]
async fn a_new_gsi_is_on_every_node_before_update_table_returns_and_its_backfill_writes() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (first_node, second_node) = migrator_sessions().await;
    let (prefix, _drops) = new_prefix("gsiall");
    let account = deployment(&session, &prefix).await;
    let mut config = helpers::test_config();
    config.keyspace_prefix = prefix;
    config.cached_connection_string = None;
    config.ensure_cached_connection_string();
    let engine = Arc::new(
        CassandraEngine::new(&config, "us-east-1")
            .await
            .expect("engine"),
    );
    // A table is ACTIVE when CreateTable returns.
    helpers::create_catalog_store(&engine, &config)
        .set_setting("control_plane_delay_seconds", "0")
        .await
        .expect("set the delay");
    for i in 0..10 {
        let name = format!("t{i}");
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
        wait_for_schema_agreement(&session)
            .await
            .expect("agreement after CreateTable");
        let key_info = TableKeyInfo {
            table_name: name.clone(),
            account_id: ACCOUNT.to_owned(),
            table_id: created.table_id,
            key_schema: created.key_schema.clone(),
            base_key_schema: created.key_schema,
            attribute_definitions: created.attribute_definitions,
            ..Default::default()
        };
        let maps = ExpressionMaps::default();
        for n in 0..ITEMS {
            let item: Item = [("pk", format!("p{n}")), ("gk", "g".to_owned())]
                .into_iter()
                .map(|(attribute, value)| (attribute.to_owned(), AttributeValue::S(value)))
                .collect();
            engine
                .put_item(&key_info, item, false, None, &maps, None)
                .await
                .expect("PutItem");
        }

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
            .expect("UpdateTable");
        assert_eq!(
            helpers_tables(&first_node, &account).await,
            helpers_tables(&second_node, &account).await,
            "{name}: the two nodes list different tables of {account} when UpdateTable returns"
        );

        recover_stale_gsi_backfills_for_tests(&engine, ACCOUNT, Duration::from_secs(120))
            .await
            .expect("the recovery pass");
        let described = engine
            .describe_table(
                ACCOUNT,
                serde_json::from_value(serde_json::json!({"TableName": name}))
                    .expect("DescribeTable input"),
            )
            .await
            .expect("DescribeTable");
        let status = described
            .global_secondary_indexes
            .and_then(|indexes| indexes.into_iter().next())
            .map(|index| index.index_status);
        assert_eq!(
            status.as_deref(),
            Some("ACTIVE"),
            "{name}: the index after the recovery pass"
        );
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
            .query(&key_info, &key, &values, true, None, None, Some("g"))
            .await
            .expect("Query the index");
        assert_eq!(
            items.len(),
            ITEMS,
            "{name}: the items the index answers after the recovery pass"
        );
    }
}

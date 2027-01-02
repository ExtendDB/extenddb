// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Direct tests for an UpdateTable GSI Create that races a DeleteTable of the
//! same table, and the helpers of `index_dropped_table_hooks.rs`.
//!
//! Amazon DynamoDB answers a GSI Create on a DELETING table with 400
//! `ResourceInUseException` `Attempt to change a resource which is still in
//! use: Table is being deleted: <name>`, and after the table is gone with 400
//! `ResourceNotFoundException` (measured in us-east-1 on 2026-12-24 on 12
//! tables, and on 2026-12-28 on two tables, each request twice). A GSI
//! Create sent 5 to 80 ms after a DeleteTable got that
//! `ResourceInUseException` in 4 of 4 runs on 2026-12-28. No index of the
//! deleted table remains.
//!
//! On this backend DeleteTable reads the index rows once, drops the tables,
//! then deletes the index rows of the table id and the `tables` row. A GSI
//! Create sent 5 ms later reads the table before the delete removes it. The
//! race here runs several times, because it depends on timing; the tests in
//! `index_dropped_table_hooks.rs` order each step with a pause.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use cdrs_tokio::types::IntoRustByName as _;
use extenddb_core::types::{
    AttributeDefinition, BillingMode, CreateGsiAction, CreateTableInput, DeleteTableInput,
    DescribeTableInput, GlobalSecondaryIndexUpdate, GsiInput, KeySchemaElement, KeyType,
    Projection, ProjectionType, ScalarAttributeType, TableStatus, UpdateTableInput,
};
use extenddb_storage::TableEngine;
use extenddb_storage::error::StorageError;
use extenddb_storage_cassandra::CassandraEngine;

use crate::helpers::{TestAccount, setup_engine, test_config};

const ITERATIONS: usize = 5;
const OFFSET: Duration = Duration::from_millis(5);

pub(crate) fn attr(name: &str) -> AttributeDefinition {
    AttributeDefinition {
        attribute_name: name.to_owned(),
        attribute_type: ScalarAttributeType::S,
    }
}

pub(crate) fn hash(name: &str) -> Vec<KeySchemaElement> {
    vec![KeySchemaElement {
        attribute_name: name.to_owned(),
        key_type: KeyType::Hash,
    }]
}

fn all() -> Projection {
    Projection {
        projection_type: ProjectionType::All,
        non_key_attributes: None,
    }
}

/// An on-demand table keyed on `key`, with the GSI `gsi1` on `h` when
/// `with_gsi` is set.
pub(crate) fn create_input(table_name: &str, key: &str, with_gsi: bool) -> CreateTableInput {
    let mut attribute_definitions = vec![attr(key)];
    let mut global_secondary_indexes = None;
    if with_gsi {
        attribute_definitions.push(attr("h"));
        global_secondary_indexes = Some(vec![GsiInput {
            index_name: "gsi1".to_owned(),
            key_schema: hash("h"),
            projection: all(),
            provisioned_throughput: None,
            warm_throughput: None,
        }]);
    }
    CreateTableInput {
        table_name: table_name.to_owned(),
        key_schema: hash(key),
        attribute_definitions,
        local_secondary_indexes: None,
        global_secondary_indexes,
        vector_indexes: None,
        billing_mode: Some(BillingMode::PayPerRequest),
        table_throughput_mode: None,
        provisioned_throughput: None,
        on_demand_throughput: None,
        stream_specification: None,
        sse_specification: None,
        tags: None,
        table_class: None,
        deletion_protection_enabled: None,
        warm_throughput: None,
    }
}

/// UpdateTable that creates the GSI `gsi2` on `g`.
pub(crate) fn gsi_create(table_name: &str) -> UpdateTableInput {
    gsi_update(
        table_name,
        GlobalSecondaryIndexUpdate {
            create: Some(CreateGsiAction {
                index_name: "gsi2".to_owned(),
                key_schema: hash("g"),
                projection: all(),
                provisioned_throughput: None,
                warm_throughput: None,
            }),
            update: None,
            delete: None,
        },
        Some(vec![attr("g")]),
    )
}

pub(crate) fn gsi_update(
    table_name: &str,
    update: GlobalSecondaryIndexUpdate,
    attribute_definitions: Option<Vec<AttributeDefinition>>,
) -> UpdateTableInput {
    UpdateTableInput {
        table_name: table_name.to_owned(),
        billing_mode: None,
        provisioned_throughput: None,
        deletion_protection_enabled: None,
        global_secondary_index_updates: Some(vec![update]),
        attribute_definitions,
        stream_specification: None,
        table_class: None,
        on_demand_throughput: None,
        table_throughput_mode: None,
        vector_index_updates: None,
        warm_throughput: None,
        sse_specification: None,
        replica_updates: None,
    }
}

/// Create the table and wait until it is ACTIVE. Returns its table id.
pub(crate) async fn create_active(
    engine: &CassandraEngine,
    account_id: &str,
    input: CreateTableInput,
) -> String {
    let name = input.table_name.clone();
    let table_id = engine
        .create_table(account_id, input)
        .await
        .expect("CreateTable")
        .table_id;
    wait_active(engine, account_id, &name).await;
    table_id
}

/// Run the control-plane transitions until the table `name` is ACTIVE.
pub(crate) async fn wait_active(engine: &CassandraEngine, account_id: &str, name: &str) {
    for _ in 0..400 {
        engine
            .process_control_plane_transitions()
            .await
            .expect("control-plane transitions");
        let status = engine
            .describe_table(
                account_id,
                DescribeTableInput {
                    table_name: name.to_owned(),
                },
            )
            .await
            .expect("DescribeTable")
            .table_status;
        if status == TableStatus::Active {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("{name} did not become ACTIVE");
}

async fn rows_of(
    engine: &CassandraEngine,
    cql: &str,
    values: cdrs_tokio::query::QueryValues,
) -> Vec<cdrs_tokio::types::rows::Row> {
    extenddb_storage_cassandra::cassandra_util::query_rows::<StorageError>(
        &engine.session_arc(),
        cql,
        values,
        "index_dropped_table",
    )
    .await
    .expect("read the catalog")
}

/// The names of the index rows the catalog holds for `table_id`, with any
/// column set.
pub(crate) async fn index_rows(engine: &CassandraEngine, table_id: &str) -> Vec<String> {
    rows_of(
        engine,
        &format!(
            "SELECT index_name FROM {}.indexes WHERE table_id = ?",
            engine.catalog_keyspace()
        ),
        cdrs_tokio::query_values!(table_id),
    )
    .await
    .iter()
    .map(|row| row.get_r_by_name("index_name").expect("index_name"))
    .collect()
}

/// The index data tables (`index_*`) of the keyspace of `account_id`.
pub(crate) async fn index_tables(engine: &CassandraEngine, account_id: &str) -> Vec<String> {
    let mut tables: Vec<String> =
        extenddb_storage_cassandra::cassandra_util::system_read::<StorageError>(
            &engine.session_arc(),
            "SELECT table_name FROM system_schema.tables WHERE keyspace_name = ?",
            cdrs_tokio::query_values!(engine.account_keyspace(account_id)),
            "index_tables",
        )
        .await
        .expect("read the schema")
        .iter()
        .map(|row| -> String { row.get_r_by_name("table_name").expect("table_name") })
        .filter(|name| name.starts_with("index_") && name != "index_propagation_holds")
        .collect();
    tables.sort();
    tables
}

/// The propagation holds (`table_id`, `index_id`) of the keyspace of
/// `account_id`.
pub(crate) async fn holds(engine: &CassandraEngine, account_id: &str) -> Vec<(String, String)> {
    rows_of(
        engine,
        &format!(
            "SELECT table_id, index_id FROM {}.index_propagation_holds",
            engine.account_keyspace(account_id)
        ),
        cdrs_tokio::query_values!(),
    )
    .await
    .iter()
    .map(|row| {
        (
            row.get_r_by_name("table_id").expect("table_id"),
            row.get_r_by_name("index_id").expect("index_id"),
        )
    })
    .collect()
}

/// On a failed test, removes the catalog rows the test leaves: the `tables`
/// rows of its account and the index rows of the table ids it recorded.
/// `TestAccount` drops only the account keyspace.
pub(crate) struct CatalogRows {
    catalog: String,
    account_id: String,
    table_ids: Mutex<Vec<String>>,
}

impl CatalogRows {
    pub(crate) fn new(engine: &CassandraEngine, account_id: &str) -> Self {
        Self {
            catalog: engine.catalog_keyspace(),
            account_id: account_id.to_owned(),
            table_ids: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn record(&self, table_id: &str) {
        self.table_ids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(table_id.to_owned());
    }
}

impl Drop for CatalogRows {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            return;
        }
        let mut statements = vec![format!(
            "DELETE FROM {}.tables WHERE account_id = '{}'",
            self.catalog, self.account_id
        )];
        for table_id in self
            .table_ids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
        {
            statements.push(format!(
                "DELETE FROM {}.indexes WHERE table_id = '{table_id}'",
                self.catalog
            ));
        }
        // A thread of its own, as the test's runtime is unwinding.
        let _ = std::thread::spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            runtime.block_on(async move {
                let Ok(session) = CassandraEngine::create_session(&test_config()).await else {
                    return;
                };
                for statement in statements {
                    let _ = tokio::time::timeout(Duration::from_secs(10), session.query(statement))
                        .await;
                }
            });
        })
        .join();
    }
}

/// A GSI Create sent 5 ms after a DeleteTable of a table with a GSI leaves no
/// index row, index data table or propagation hold of the deleted table once
/// the backfill recovery has run, with the recovery worker running as in
/// `serve`. Before the fix the recovery pass that the GSI Create woke wrote
/// its heartbeat after DeleteTable removed the index rows, which wrote the
/// row of `gsi2` again, and the data table of `gsi2` stayed.
#[tokio::test]
async fn a_gsi_create_racing_delete_table_leaves_no_index() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let account = TestAccount::new(&engine, &test_config().keyspace_prefix).await;
    let account_id = account.account_id.clone();
    let catalog_rows = CatalogRows::new(&engine, &account_id);
    let shutdown = extenddb_storage::CancellationToken::new();
    let worker = extenddb_storage_cassandra::workers::spawn_gsi_backfill_recovery_for_tests(
        engine.clone(),
        &account_id,
        Duration::from_secs(120),
        Duration::from_secs(60),
        shutdown.clone(),
    );

    let mut table_ids = Vec::new();
    let mut wrong = Vec::new();
    for i in 0..ITERATIONS {
        let name = format!("RaceDelete{i}");
        let table_id = create_active(&engine, &account_id, create_input(&name, "pk", true)).await;
        catalog_rows.record(&table_id);
        let delete = engine.delete_table(
            &account_id,
            DeleteTableInput {
                table_name: name.clone(),
            },
        );
        let update = async {
            tokio::time::sleep(OFFSET).await;
            engine.update_table(&account_id, gsi_create(&name)).await
        };
        let (deleted, updated) = tokio::join!(delete, update);
        deleted.expect("DeleteTable");
        if let Err(e) = &updated
            && !matches!(
                e,
                StorageError::TableNotFound(_) | StorageError::TableBeingDeleted(_)
            )
        {
            wrong.push(format!("iteration {i}: UpdateTable answered {e:?}"));
        }
        table_ids.push(table_id);
    }
    // The recovery passes that the GSI Creates woke run their steps after
    // the answers. The worker's next pass removes what they leave.
    tokio::time::sleep(Duration::from_secs(2)).await;
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(60), worker)
        .await
        .expect("the recovery worker stops")
        .expect("the recovery worker task");
    tokio::time::timeout(
        Duration::from_secs(120),
        extenddb_storage_cassandra::workers::recover_stale_gsi_backfills_for_tests(
            &engine,
            &account_id,
            Duration::from_secs(120),
        ),
    )
    .await
    .expect("the recovery pass ends within 120 s")
    .expect("the recovery pass");

    for table_id in &table_ids {
        let rows = index_rows(&engine, table_id).await;
        if !rows.is_empty() {
            wrong.push(format!(
                "index rows of the deleted table {table_id}: {rows:?}"
            ));
        }
    }
    let tables = index_tables(&engine, &account_id).await;
    if !tables.is_empty() {
        wrong.push(format!("index data tables of deleted tables: {tables:?}"));
    }
    let held = holds(&engine, &account_id).await;
    if !held.is_empty() {
        wrong.push(format!("propagation holds of deleted tables: {held:?}"));
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

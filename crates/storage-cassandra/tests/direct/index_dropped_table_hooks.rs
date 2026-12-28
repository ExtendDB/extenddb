// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Direct tests, ordered with pauses, for a GSI Create whose table a
//! DeleteTable removes, and for the backfill and its recovery when the index
//! row or the table goes while they run. See `index_dropped_table.rs` for
//! what DynamoDB answers.
//!
//! Some tests remove the `tables` row and the base data table with CQL, as a
//! DeleteTable that read the index rows before the GSI Create wrote its own
//! does. Such a DeleteTable drops neither the index data table nor the hold,
//! and when its delete of the index rows also ran first, it leaves the index
//! row too.

use std::sync::Arc;
use std::time::Duration;

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{
    AttributeValue, DeleteTableInput, DescribeTableInput, Item, TableDescription, TableKeyInfo,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::{DataEngine as _, TableEngine as _};
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::test_hooks::gsi_create::{
    pause_before_gsi_create_check, pause_recovery_before_heartbeat,
};
use extenddb_storage_cassandra::test_hooks::pause_before_backfill_token;
use futures::StreamExt as _;

use crate::helpers::{TestAccount, setup_engine, test_config};
use crate::index_dropped_table::{
    CatalogRows, attr, create_active, create_input, gsi_create, gsi_update, hash, holds,
    index_rows, index_tables, wait_active,
};

const BOUND: Duration = Duration::from_secs(180);

/// UpdateTable that deletes the GSI `gsi2`.
fn gsi_delete(table_name: &str) -> extenddb_core::types::UpdateTableInput {
    gsi_update(
        table_name,
        extenddb_core::types::GlobalSecondaryIndexUpdate {
            create: None,
            update: None,
            delete: Some(extenddb_core::types::DeleteGsiAction {
                index_name: "gsi2".to_owned(),
            }),
        },
        None,
    )
}

struct Fixture {
    engine: Arc<CassandraEngine>,
    account_id: String,
    catalog_rows: CatalogRows,
    _account: TestAccount,
}

async fn fixture() -> Fixture {
    let engine = Arc::new(setup_engine().await);
    let account = TestAccount::new(&engine, &test_config().keyspace_prefix).await;
    let account_id = account.account_id.clone();
    Fixture {
        catalog_rows: CatalogRows::new(&engine, &account_id),
        engine,
        account_id,
        _account: account,
    }
}

impl Fixture {
    /// An ACTIVE table `name` keyed on `pk` with `items` items, each with
    /// `g` set. Returns its table id.
    async fn table(&self, name: &str, items: usize) -> String {
        let table_id = create_active(
            &self.engine,
            &self.account_id,
            create_input(name, "pk", false),
        )
        .await;
        self.catalog_rows.record(&table_id);
        let key_info = TableKeyInfo {
            table_name: name.to_owned(),
            account_id: self.account_id.clone(),
            table_id: table_id.clone(),
            key_schema: hash("pk"),
            base_key_schema: hash("pk"),
            attribute_definitions: vec![attr("pk")],
            has_lsi: false,
            global_secondary_indexes: Vec::new(),
            local_secondary_indexes: Vec::new(),
            vector_indexes: Vec::new(),
            stream_specification: None,
            creation_date_time: 0.0,
        };
        futures::stream::iter(0..items)
            .for_each_concurrent(32, |n| {
                let key_info = &key_info;
                async move {
                    let mut item = Item::new();
                    item.insert("pk".to_owned(), AttributeValue::S(format!("p{n:04}")));
                    item.insert("g".to_owned(), AttributeValue::S("x".to_owned()));
                    self.engine
                        .put_item(key_info, item, false, None, &Default::default(), None)
                        .await
                        .expect("PutItem");
                }
            })
            .await;
        table_id
    }

    /// A GSI Create of `gsi2` on `name`.
    async fn create_gsi(&self, name: &str) {
        self.engine
            .update_table(&self.account_id, gsi_create(name))
            .await
            .expect("GSI Create");
    }

    async fn describe(&self, name: &str) -> Result<TableDescription, StorageError> {
        self.engine
            .describe_table(
                &self.account_id,
                DescribeTableInput {
                    table_name: name.to_owned(),
                },
            )
            .await
    }

    /// What a DeleteTable that read the index rows before a GSI Create wrote
    /// its own leaves: the base data table dropped and the `tables` row
    /// deleted; with `index_rows`, the index rows of the table id deleted
    /// too.
    async fn delete_table_unread(&self, name: &str, table_id: &str, index_rows: bool) {
        let session = self.engine.session_arc();
        let catalog = self.engine.catalog_keyspace();
        let mut statements = vec![format!(
            "DROP TABLE IF EXISTS {}.items_{}",
            self.engine.account_keyspace(&self.account_id),
            table_id.replace('-', "_")
        )];
        if index_rows {
            statements.push(format!(
                "DELETE FROM {catalog}.indexes WHERE table_id = '{table_id}'"
            ));
        }
        statements.push(format!(
            "DELETE FROM {catalog}.tables WHERE account_id = '{}' AND table_name = '{name}'",
            self.account_id
        ));
        for statement in statements {
            session
                .query(statement)
                .await
                .expect("the CQL of a DeleteTable");
        }
    }

    /// A recovery pass over this account's keyspace, in a task.
    fn pass(&self) -> tokio::task::JoinHandle<Result<(), StorageError>> {
        let engine = self.engine.clone();
        let account_id = self.account_id.clone();
        tokio::spawn(async move {
            extenddb_storage_cassandra::workers::recover_stale_gsi_backfills_for_tests(
                &engine,
                &account_id,
                Duration::from_secs(120),
            )
            .await
        })
    }

    /// What the account keeps of the indexes of `table_id`: index rows,
    /// index data tables of the keyspace and holds, each listed when not
    /// empty.
    async fn leftovers(&self, table_id: &str) -> Vec<String> {
        let mut left = Vec::new();
        let rows = index_rows(&self.engine, table_id).await;
        if !rows.is_empty() {
            left.push(format!("index rows {rows:?}"));
        }
        let tables = index_tables(&self.engine, &self.account_id).await;
        if !tables.is_empty() {
            left.push(format!("index data tables {tables:?}"));
        }
        let held = holds(&self.engine, &self.account_id).await;
        if !held.is_empty() {
            left.push(format!("propagation holds {held:?}"));
        }
        left
    }

    /// The engine's UpdateTable handler, as the server runs it.
    fn context(&self) -> extenddb_engine::OperationContext {
        let storage: Arc<CassandraEngine> = Arc::clone(&self.engine);
        extenddb_engine::OperationContext {
            storage,
            backup: Arc::new(extenddb_engine::BackupRuntime::new(1)),
            limits: Arc::new(extenddb_core::limits::LimitsConfig::default()),
            region: Arc::from("us-east-1"),
            account_id: Arc::from(self.account_id.as_str()),
            import_paths: Arc::from(Vec::new()),
            export_paths: Arc::from(Vec::new()),
            authorized_key_info: extenddb_engine::AuthorizedKeyInfo::new(),
            auth_cache: Default::default(),
            table_key_info_lookup: None,
            item_authorizer: None,
        }
    }

    /// A GSI Create of `gsi2` on `name` through the handler, in a task.
    fn wire_gsi_create(
        &self,
        name: &str,
    ) -> tokio::task::JoinHandle<Result<serde_json::Value, DynamoDbError>> {
        let ctx = self.context();
        let body = serde_json::json!({
            "TableName": name,
            "AttributeDefinitions": [{"AttributeName": "g", "AttributeType": "S"}],
            "GlobalSecondaryIndexUpdates": [{"Create": {
                "IndexName": "gsi2",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }}]
        });
        tokio::spawn(async move { extenddb_engine::handle_update_table(body, &ctx).await })
    }
}

/// The answer DynamoDB gives a GSI Create on a table being deleted.
fn assert_being_deleted(answer: Result<serde_json::Value, DynamoDbError>, name: &str) {
    match answer {
        Err(DynamoDbError::ResourceInUseException(message)) => assert_eq!(
            message,
            format!(
                "Attempt to change a resource which is still in use: Table is being deleted: {name}"
            )
        ),
        other => panic!("expected ResourceInUseException, got {other:?}"),
    }
}

/// A GSI Create whose table a DeleteTable removes after the GSI's data table
/// exists, a DeleteTable that read the index rows before the GSI Create wrote
/// its own, answers that the table is being deleted and removes the index
/// row, the data table and the hold that it wrote.
#[tokio::test]
async fn a_gsi_create_on_a_table_deleted_meanwhile_answers_table_being_deleted() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let f = fixture().await;
    let name = "GsiCreateDeleted";
    let table_id = f.table(name, 0).await;
    let pause = pause_before_gsi_create_check(&f.account_id);
    let update = f.wire_gsi_create(name);
    tokio::time::timeout(BOUND, pause.reached())
        .await
        .expect("the GSI Create creates its data table");
    f.delete_table_unread(name, &table_id, true).await;
    pause.release();
    let answer = tokio::time::timeout(BOUND, update)
        .await
        .expect("the GSI Create answers")
        .expect("the GSI Create task");
    assert_being_deleted(answer, name);
    let left = f.leftovers(&table_id).await;
    assert!(left.is_empty(), "the GSI Create left {left:?}");
}

/// The same, with the index row left by the DeleteTable, as when its delete
/// of the index rows ran before the GSI Create wrote its row.
#[tokio::test]
async fn a_gsi_create_on_a_table_deleted_meanwhile_removes_its_index_row() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let f = fixture().await;
    let name = "GsiCreateDeletedRow";
    let table_id = f.table(name, 0).await;
    let pause = pause_before_gsi_create_check(&f.account_id);
    let update = f.wire_gsi_create(name);
    tokio::time::timeout(BOUND, pause.reached())
        .await
        .expect("the GSI Create creates its data table");
    f.delete_table_unread(name, &table_id, false).await;
    pause.release();
    let answer = tokio::time::timeout(BOUND, update)
        .await
        .expect("the GSI Create answers")
        .expect("the GSI Create task");
    assert_being_deleted(answer, name);
    let left = f.leftovers(&table_id).await;
    assert!(left.is_empty(), "the GSI Create left {left:?}");
}

/// A GSI Create whose table is deleted and created again under the name with
/// another key schema, after the GSI's data table exists, answers that the
/// table is being deleted, not 200 with the new table, and leaves the new
/// table as CreateTable made it. Before the fix it answered 200 with the
/// description of the new table, CREATING and without the GSI.
#[tokio::test]
async fn a_gsi_create_on_a_table_created_again_does_not_describe_the_new_table() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let f = fixture().await;
    let name = "GsiCreateRecreated";
    let table_id = f.table(name, 0).await;
    let pause = pause_before_gsi_create_check(&f.account_id);
    let update = f.wire_gsi_create(name);
    tokio::time::timeout(BOUND, pause.reached())
        .await
        .expect("the GSI Create creates its data table");
    f.engine
        .delete_table(
            &f.account_id,
            DeleteTableInput {
                table_name: name.to_owned(),
            },
        )
        .await
        .expect("DeleteTable");
    let created = f
        .engine
        .create_table(&f.account_id, create_input(name, "other", false))
        .await
        .expect("CreateTable of the name again");
    f.catalog_rows.record(&created.table_id);
    pause.release();
    let answer = tokio::time::timeout(BOUND, update)
        .await
        .expect("the GSI Create answers")
        .expect("the GSI Create task");
    assert_being_deleted(answer, name);

    wait_active(&f.engine, &f.account_id, name).await;
    let described = f
        .describe(name)
        .await
        .expect("DescribeTable of the new table");
    assert_eq!(described.table_id, created.table_id);
    assert_eq!(described.key_schema, hash("other"));
    assert_eq!(described.attribute_definitions, vec![attr("other")]);
    assert!(
        described
            .global_secondary_indexes
            .is_none_or(|g| g.is_empty()),
        "the new table has a GSI"
    );
    let left = f.leftovers(&table_id).await;
    assert!(left.is_empty(), "the GSI Create left {left:?}");
    assert!(index_rows(&f.engine, &created.table_id).await.is_empty());
    f.engine
        .delete_table(
            &f.account_id,
            DeleteTableInput {
                table_name: name.to_owned(),
            },
        )
        .await
        .expect("DeleteTable of the new table");
}

/// A GSI Delete sent while the backfill of the GSI runs, after its first and
/// only full page: the switch to ACTIVE that ends the backfill writes no row
/// of the deleted GSI, so DescribeTable answers without it, and a GSI Create
/// of the name again goes ACTIVE. Before the fix the switch wrote a row
/// holding only `index_status`, and DescribeTable answered 500.
#[tokio::test]
async fn a_gsi_delete_during_the_backfill_leaves_no_row() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let f = fixture().await;
    let name = "GsiDeleteDuringBackfill";
    let table_id = f.table(name, 500).await;
    f.create_gsi(name).await;
    let pause = pause_before_backfill_token(&table_id);
    let pass = f.pass();
    tokio::time::timeout(BOUND, pause.reached())
        .await
        .expect("the backfill indexes its first page");
    f.engine
        .update_table(&f.account_id, gsi_delete(name))
        .await
        .expect("GSI Delete");
    pause.release();
    tokio::time::timeout(BOUND, pass)
        .await
        .expect("the recovery pass ends")
        .expect("the recovery pass task")
        .expect("the recovery pass");

    let described = f
        .describe(name)
        .await
        .expect("DescribeTable after the GSI Delete");
    assert!(
        described
            .global_secondary_indexes
            .is_none_or(|g| g.is_empty()),
        "DescribeTable lists a deleted GSI"
    );
    let left = f.leftovers(&table_id).await;
    assert!(left.is_empty(), "the GSI Delete left {left:?}");

    f.create_gsi(name).await;
    tokio::time::timeout(BOUND, f.pass())
        .await
        .expect("the recovery pass ends")
        .expect("the recovery pass task")
        .expect("the recovery pass");
    let described = f.describe(name).await.expect("DescribeTable");
    let gsis = described.global_secondary_indexes.unwrap_or_default();
    assert_eq!(gsis.len(), 1, "{gsis:?}");
    assert_eq!(gsis[0].index_status, "ACTIVE");
    assert_eq!(index_tables(&f.engine, &f.account_id).await.len(), 1);
    assert!(holds(&f.engine, &f.account_id).await.is_empty());
}

/// A backfill whose index row is removed after its first page (as the batch
/// of a GSI Delete removes it before the DROP TABLE) writes the second page,
/// finds its heartbeat not applied and stops: it reads no third page, and
/// its data table and hold go.
#[tokio::test]
async fn a_backfill_stops_once_its_index_row_is_gone() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let f = fixture().await;
    let name = "BackfillRowGone";
    let table_id = f.table(name, 1000).await;
    f.create_gsi(name).await;
    let first = pause_before_backfill_token(&table_id);
    let mut pass = f.pass();
    tokio::time::timeout(BOUND, first.reached())
        .await
        .expect("the backfill indexes its first page");
    f.engine
        .session_arc()
        .query(format!(
            "DELETE FROM {}.indexes WHERE table_id = '{table_id}' AND index_name = 'gsi2'",
            f.engine.catalog_keyspace()
        ))
        .await
        .expect("delete the index row");
    let second = pause_before_backfill_token(&table_id);
    first.release();
    let mut wrong = Vec::new();
    let ended = tokio::time::timeout(BOUND, async {
        tokio::select! {
            ended = &mut pass => ended,
            () = second.reached() => {
                wrong.push("the backfill went on past the page whose heartbeat did not apply");
                second.release();
                pass.await
            }
        }
    })
    .await
    .expect("the recovery pass ends");
    ended
        .expect("the recovery pass task")
        .expect("the recovery pass");
    let left = f.leftovers(&table_id).await;
    assert!(wrong.is_empty() && left.is_empty(), "{wrong:?} {left:?}");
}

/// A recovery pass whose heartbeat does not apply, because a GSI Delete
/// removed the index row after the pass dropped the data table, creates no
/// data table again and runs no backfill, and the hold goes.
#[tokio::test]
async fn a_recovery_pass_whose_heartbeat_does_not_apply_creates_no_table() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let f = fixture().await;
    let name = "RecoveryRowGone";
    let table_id = f.table(name, 600).await;
    f.create_gsi(name).await;
    let before_heartbeat = pause_recovery_before_heartbeat(&table_id);
    let backfill = pause_before_backfill_token(&table_id);
    let mut pass = f.pass();
    tokio::time::timeout(BOUND, before_heartbeat.reached())
        .await
        .expect("the recovery pass drops the data table");
    f.engine
        .update_table(&f.account_id, gsi_delete(name))
        .await
        .expect("GSI Delete");
    before_heartbeat.release();
    let mut wrong = Vec::new();
    let ended = tokio::time::timeout(BOUND, async {
        tokio::select! {
            ended = &mut pass => ended,
            () = backfill.reached() => {
                wrong.push("the pass ran a backfill of the deleted GSI");
                backfill.release();
                pass.await
            }
        }
    })
    .await
    .expect("the recovery pass ends");
    ended
        .expect("the recovery pass task")
        .expect("the recovery pass");
    let left = f.leftovers(&table_id).await;
    assert!(wrong.is_empty() && left.is_empty(), "{wrong:?} {left:?}");
}

/// The recovery removes what a DeleteTable that did not read a GSI leaves: an
/// index row whose table is gone (with its data table and hold), and a data
/// table and hold whose row is gone too. The GSI of a live table in the
/// same pass goes ACTIVE.
#[tokio::test]
async fn the_recovery_removes_the_index_of_a_deleted_table() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let f = fixture().await;
    let live = f.table("RecoveryLive", 0).await;
    let with_row = f.table("RecoveryDeletedRow", 0).await;
    let without_row = f.table("RecoveryDeletedNoRow", 0).await;
    for name in ["RecoveryLive", "RecoveryDeletedRow", "RecoveryDeletedNoRow"] {
        f.create_gsi(name).await;
    }
    f.delete_table_unread("RecoveryDeletedRow", &with_row, false)
        .await;
    f.delete_table_unread("RecoveryDeletedNoRow", &without_row, true)
        .await;
    tokio::time::timeout(BOUND, f.pass())
        .await
        .expect("the recovery pass ends")
        .expect("the recovery pass task")
        .expect("the recovery pass");

    let mut wrong = Vec::new();
    for table_id in [&with_row, &without_row] {
        let rows = index_rows(&f.engine, table_id).await;
        if !rows.is_empty() {
            wrong.push(format!("index rows of {table_id}: {rows:?}"));
        }
    }
    let tables = index_tables(&f.engine, &f.account_id).await;
    if tables.len() != 1 {
        wrong.push(format!("index data tables {tables:?}, one expected"));
    }
    let held = holds(&f.engine, &f.account_id).await;
    if !held.is_empty() {
        wrong.push(format!("propagation holds {held:?}"));
    }
    let gsis = f
        .describe("RecoveryLive")
        .await
        .expect("DescribeTable")
        .global_secondary_indexes
        .unwrap_or_default();
    if gsis.len() != 1 || gsis[0].index_status != "ACTIVE" {
        wrong.push(format!("the live table's GSIs {gsis:?}"));
    }
    assert_eq!(index_rows(&f.engine, &live).await, vec!["gsi2".to_owned()]);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A backfill whose table a DeleteTable that did not read the GSI removes
/// after the first page fails on its next read, and removes the index row,
/// the data table and the hold.
#[tokio::test]
async fn a_backfill_of_a_table_deleted_meanwhile_leaves_no_index() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let f = fixture().await;
    let name = "BackfillTableGone";
    let table_id = f.table(name, 600).await;
    f.create_gsi(name).await;
    let pause = pause_before_backfill_token(&table_id);
    let pass = f.pass();
    tokio::time::timeout(BOUND, pause.reached())
        .await
        .expect("the backfill indexes its first page");
    f.delete_table_unread(name, &table_id, false).await;
    pause.release();
    tokio::time::timeout(BOUND, pass)
        .await
        .expect("the recovery pass ends")
        .expect("the recovery pass task")
        .expect("the recovery pass");
    let left = f.leftovers(&table_id).await;
    assert!(left.is_empty(), "the backfill left {left:?}");
}

/// A backfill whose base data table is dropped after the first page, while
/// the `tables` row and the index row are still there, as in a DeleteTable
/// between its drops and its row deletes, keeps its hold. Once the rows are
/// gone, the next recovery pass removes the index data table and the hold.
#[tokio::test]
async fn a_backfill_whose_base_table_is_dropped_keeps_its_hold_for_the_next_pass() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let f = fixture().await;
    let name = "BackfillBaseDropped";
    let table_id = f.table(name, 600).await;
    f.create_gsi(name).await;
    let pause = pause_before_backfill_token(&table_id);
    let pass = f.pass();
    tokio::time::timeout(BOUND, pause.reached())
        .await
        .expect("the backfill indexes its first page");
    f.engine
        .session_arc()
        .query(format!(
            "DROP TABLE {}.items_{}",
            f.engine.account_keyspace(&f.account_id),
            table_id.replace('-', "_")
        ))
        .await
        .expect("drop the base data table");
    pause.release();
    tokio::time::timeout(BOUND, pass)
        .await
        .expect("the recovery pass ends")
        .expect("the recovery pass task")
        .expect("the recovery pass");
    let held = holds(&f.engine, &f.account_id).await;
    assert_eq!(
        held.len(),
        1,
        "the hold after the failed backfill: {held:?}"
    );

    f.delete_table_unread(name, &table_id, true).await;
    tokio::time::timeout(BOUND, f.pass())
        .await
        .expect("the recovery pass ends")
        .expect("the recovery pass task")
        .expect("the recovery pass");
    let left = f.leftovers(&table_id).await;
    assert!(left.is_empty(), "the recovery left {left:?}");
}

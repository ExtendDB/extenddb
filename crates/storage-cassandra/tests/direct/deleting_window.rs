// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Direct tests for what the control plane answers while a table is
//! `DELETING`.
//!
//! Amazon DynamoDB answers a second `DeleteTable` and an `UpdateTable` in that
//! window with `ResourceInUseException` and the sentence `Attempt to change a
//! resource which is still in use: Table is being deleted: <name>` (measured
//! 2026-10-24). On this backend `DeleteTable` drops the data and the catalog
//! row in one call and never sets `DELETING` itself; the removal of a restore
//! target does. The window is produced here by setting the row's status
//! directly.
//!
//! The catalog keyspace is shared by every test in this binary, and the
//! control-plane sweep (`process_control_plane_transitions`) removes any
//! `DELETING` row whose `status_transition_at` has passed, then clears the
//! table's TTL entries in the account keyspace. A fresh table carries its
//! activation deadline in that column, so a row left as `DELETING` with it
//! would be swept by whichever test runs the sweep next; after this test's
//! account keyspace is dropped, that sweep fails on the missing keyspace and
//! takes an unrelated test down with it. `set_status` therefore clears the
//! column, as activation does, which keeps the row out of the sweep, and each
//! test removes its row before it returns.

use extenddb_core::types::{DeleteTableInput, UpdateTableInput};
use extenddb_storage::TableEngine;
use extenddb_storage::error::StorageError;
use extenddb_storage_cassandra::CassandraEngine;

use crate::helpers::{TestAccount, TestTable, setup_engine, test_config};

const TABLE: &str = "DeletingWindowTable";

/// Sets the row's status and clears its transition deadline, so the
/// control-plane sweep leaves the row alone for the rest of the test.
async fn set_status(engine: &CassandraEngine, account_id: &str, status: &str) {
    let query = format!(
        "UPDATE {}.tables SET table_status = ?, status_transition_at = null \
         WHERE account_id = ? AND table_name = ? IF EXISTS",
        engine.catalog_keyspace()
    );
    engine
        .session()
        .query_with_values(&query, cdrs_tokio::query_values!(status, account_id, TABLE))
        .await
        .expect("set the table status");
}

/// Removes the catalog row the test set to a non-ACTIVE status; the account
/// keyspace goes with the `TestAccount`.
async fn remove_row(engine: &CassandraEngine, account_id: &str) {
    let query = format!(
        "DELETE FROM {}.tables WHERE account_id = ? AND table_name = ? IF EXISTS",
        engine.catalog_keyspace()
    );
    engine
        .session()
        .query_with_values(&query, cdrs_tokio::query_values!(account_id, TABLE))
        .await
        .expect("remove the table row");
}

async fn status_of(engine: &CassandraEngine, account_id: &str) -> Option<String> {
    use cdrs_tokio::types::IntoRustByName;
    let query = format!(
        "SELECT table_status FROM {}.tables WHERE account_id = ? AND table_name = ?",
        engine.catalog_keyspace()
    );
    let rows = engine
        .session()
        .query_with_values(&query, cdrs_tokio::query_values!(account_id, TABLE))
        .await
        .expect("read the row")
        .response_body()
        .expect("response body")
        .into_rows()
        .unwrap_or_default();
    rows.first()
        .map(|row| row.get_r_by_name("table_status").expect("table_status"))
}

fn update_input() -> UpdateTableInput {
    UpdateTableInput {
        table_name: TABLE.to_owned(),
        billing_mode: None,
        provisioned_throughput: None,
        deletion_protection_enabled: Some(true),
        global_secondary_index_updates: None,
        attribute_definitions: None,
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

/// An engine, an account, an ACTIVE `TABLE`, and its row set to `DELETING`.
async fn open_window() -> (CassandraEngine, TestAccount, TestTable) {
    let engine = setup_engine().await;
    let account = TestAccount::new(&engine, &test_config().keyspace_prefix).await;
    let table = TestTable::with_account(&engine, &account.account_id, TABLE, false).await;
    set_status(&engine, &account.account_id, "DELETING").await;
    (engine, account, table)
}

/// A second DeleteTable during the window reports the table as being deleted,
/// not as absent, and does not run the drop: the row stays.
#[tokio::test]
async fn a_second_delete_table_during_the_window_is_table_being_deleted() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let (engine, account, _table) = open_window().await;

    let err = engine
        .delete_table(
            &account.account_id,
            DeleteTableInput {
                table_name: TABLE.to_owned(),
            },
        )
        .await
        .expect_err("DeleteTable on a DELETING table");
    assert!(
        matches!(&err, StorageError::TableBeingDeleted(name) if name == TABLE),
        "expected TableBeingDeleted({TABLE:?}), got {err:?}"
    );
    assert_eq!(
        status_of(&engine, &account.account_id).await.as_deref(),
        Some("DELETING")
    );
    remove_row(&engine, &account.account_id).await;
}

/// UpdateTable during the window reports the table as being deleted, not with
/// the sentence for the other non-ACTIVE statuses.
#[tokio::test]
async fn update_table_during_the_window_is_table_being_deleted() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let (engine, account, _table) = open_window().await;

    let err = engine
        .update_table(&account.account_id, update_input())
        .await
        .expect_err("UpdateTable on a DELETING table");
    assert!(
        matches!(&err, StorageError::TableBeingDeleted(name) if name == TABLE),
        "expected TableBeingDeleted({TABLE:?}), got {err:?}"
    );
    remove_row(&engine, &account.account_id).await;
}

/// An UpdateTable that read the row ACTIVE and writes it after a DeleteTable
/// claim moved it to DELETING does not apply: the write is conditional on a
/// status other than DELETING, and answers TableBeingDeleted from the columns
/// of the unapplied answer. The same write applies once the row is ACTIVE.
#[tokio::test]
async fn the_tables_write_does_not_apply_to_a_deleting_row() {
    use cdrs_tokio::types::IntoRustByName;
    use cdrs_tokio::types::value::Value;

    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let (engine, account, _table) = open_window().await;
    let set = [("deletion_protection_enabled", Value::from(true))];
    let read = || async {
        let query = format!(
            "SELECT table_id, deletion_protection_enabled FROM {}.tables \
             WHERE account_id = ? AND table_name = ?",
            engine.catalog_keyspace()
        );
        let rows = engine
            .session()
            .query_with_values(
                &query,
                cdrs_tokio::query_values!(account.account_id.as_str(), TABLE),
            )
            .await
            .expect("read the row")
            .response_body()
            .expect("response body")
            .into_rows()
            .unwrap_or_default();
        let id: String = rows[0].get_r_by_name("table_id").expect("table_id");
        let dp: Option<bool> = rows[0]
            .get_by_name("deletion_protection_enabled")
            .ok()
            .flatten();
        (id, dp)
    };
    let (table_id, before) = read().await;

    for bound in [false, true] {
        let read_value = bound.then_some(None);
        let err = engine
            .write_tables_row(
                &account.account_id,
                TABLE,
                &set,
                &table_id,
                read_value,
                read_value,
                bound.then_some((None, None)),
                bound.then_some(None),
                read_value,
                read_value,
            )
            .await
            .expect_err("a write to a DELETING row");
        assert!(
            matches!(&err, StorageError::TableBeingDeleted(name) if name == TABLE),
            "bound {bound}: expected TableBeingDeleted({TABLE:?}), got {err:?}"
        );
        assert_eq!(read().await.1, before, "bound {bound}: the write applied");
    }

    set_status(&engine, &account.account_id, "ACTIVE").await;
    let applied = engine
        .write_tables_row(
            &account.account_id,
            TABLE,
            &set,
            &table_id,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write");
    assert!(applied, "the write did not apply to an ACTIVE row");
    assert_eq!(read().await.1, Some(true), "the applied write is stored");
    remove_row(&engine, &account.account_id).await;
}

/// Runs an UpdateTable of `input` and, once it has read the row and stopped
/// before its write, runs `change` on the row, then lets the write go.
#[cfg(feature = "test-hooks")]
async fn update_table_with_row_change<F, Fut>(
    engine: &CassandraEngine,
    account_id: &str,
    input: UpdateTableInput,
    change: F,
) -> Result<extenddb_core::types::TableDescription, StorageError>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let pause = extenddb_storage_cassandra::test_hooks::pause_before_update_table_write(account_id);
    let update = engine.update_table(account_id, input);
    tokio::pin!(update);
    tokio::select! {
        early = &mut update => panic!("the UpdateTable ended before its write: {early:?}"),
        () = pause.reached() => {}
    }
    change().await;
    pause.release();
    update.await
}

#[cfg(feature = "test-hooks")]
fn warm_input() -> UpdateTableInput {
    UpdateTableInput {
        deletion_protection_enabled: None,
        warm_throughput: Some(extenddb_core::types::WarmThroughput {
            read_units_per_second: Some(20_000),
            write_units_per_second: Some(5_000),
        }),
        ..update_input()
    }
}

async fn set_column(engine: &CassandraEngine, account_id: &str, assignment: &str) {
    let query = format!(
        "UPDATE {}.tables SET {assignment} WHERE account_id = ? AND table_name = ? IF EXISTS",
        engine.catalog_keyspace()
    );
    engine
        .session()
        .query_with_values(&query, cdrs_tokio::query_values!(account_id, TABLE))
        .await
        .expect("change the row");
}

/// An UpdateTable that read the row ACTIVE and finds it DELETING at its write
/// answers TableBeingDeleted, on the plain path and inside the warm
/// throughput retry loop.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn update_table_whose_row_turns_deleting_after_its_read_is_table_being_deleted() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    for input in [update_input(), warm_input()] {
        let engine = setup_engine().await;
        let account = TestAccount::new(&engine, &test_config().keyspace_prefix).await;
        let _table = TestTable::with_account(&engine, &account.account_id, TABLE, false).await;
        let id = account.account_id.clone();
        set_status(&engine, &id, "ACTIVE").await;
        let err = update_table_with_row_change(&engine, &id, input, || async {
            set_status(&engine, &id, "DELETING").await;
        })
        .await
        .expect_err("UpdateTable on a row that turned DELETING");
        assert!(
            matches!(&err, StorageError::TableBeingDeleted(name) if name == TABLE),
            "expected TableBeingDeleted({TABLE:?}), got {err:?}"
        );
        remove_row(&engine, &id).await;
    }
}

/// A row that holds another table of the same name (deleted and created
/// again) is not refused as DELETING: the request answers TableNotFound.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn update_table_whose_row_holds_another_table_is_table_not_found() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let account = TestAccount::new(&engine, &test_config().keyspace_prefix).await;
    let _table = TestTable::with_account(&engine, &account.account_id, TABLE, false).await;
    let id = account.account_id.clone();
    set_status(&engine, &id, "ACTIVE").await;
    let err = update_table_with_row_change(&engine, &id, update_input(), || async {
        set_column(
            &engine,
            &id,
            "table_id = 'another-table-id', table_status = 'DELETING', \
             status_transition_at = null",
        )
        .await;
    })
    .await
    .expect_err("UpdateTable on a row of another table");
    assert!(
        matches!(&err, StorageError::TableNotFound(name) if name == TABLE),
        "expected TableNotFound({TABLE:?}), got {err:?}"
    );
    remove_row(&engine, &id).await;
}

/// A write that does not apply because another UpdateTable stored the warm
/// throughput first is retried over what that request wrote; it is not
/// refused as DELETING while the row is ACTIVE.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn update_table_that_loses_a_warm_throughput_race_on_an_active_row_applies() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let account = TestAccount::new(&engine, &test_config().keyspace_prefix).await;
    let _table = TestTable::with_account(&engine, &account.account_id, TABLE, false).await;
    let id = account.account_id.clone();
    set_status(&engine, &id, "ACTIVE").await;
    update_table_with_row_change(&engine, &id, warm_input(), || async {
        set_column(
            &engine,
            &id,
            "warm_throughput = '{\"ReadUnitsPerSecond\":15000,\"WriteUnitsPerSecond\":4000}'",
        )
        .await;
    })
    .await
    .expect("the retried write applies");
    assert_eq!(
        status_of(&engine, &id).await.as_deref(),
        Some("ACTIVE"),
        "the row stays ACTIVE"
    );
    let stored: serde_json::Value = serde_json::from_str(
        &column_of(&engine, &id, "warm_throughput")
            .await
            .expect("a stored warm throughput"),
    )
    .expect("warm throughput JSON");
    assert_eq!(
        (
            &stored["ReadUnitsPerSecond"],
            &stored["WriteUnitsPerSecond"]
        ),
        (&serde_json::json!(20_000), &serde_json::json!(5_000)),
        "the retried write stores the request's warm throughput: {stored}"
    );
    remove_row(&engine, &id).await;
}

/// The text of `column` in the row of `TABLE`, `None` when the row or the
/// value is missing.
#[cfg(feature = "test-hooks")]
async fn column_of(engine: &CassandraEngine, account_id: &str, column: &str) -> Option<String> {
    use cdrs_tokio::types::IntoRustByName;
    let query = format!(
        "SELECT {column} FROM {}.tables WHERE account_id = ? AND table_name = ?",
        engine.catalog_keyspace()
    );
    let rows = engine
        .session()
        .query_with_values(&query, cdrs_tokio::query_values!(account_id, TABLE))
        .await
        .expect("read the row")
        .response_body()
        .expect("response body")
        .into_rows()
        .unwrap_or_default();
    rows.first()
        .and_then(|row| row.get_by_name(column).ok().flatten())
}

/// An UpdateTable whose row is removed after its read answers TableNotFound
/// and does not write a row: the write is conditional on `table_id`.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn update_table_whose_row_is_removed_after_its_read_writes_no_row() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let account = TestAccount::new(&engine, &test_config().keyspace_prefix).await;
    let _table = TestTable::with_account(&engine, &account.account_id, TABLE, false).await;
    let id = account.account_id.clone();
    set_status(&engine, &id, "ACTIVE").await;
    let err = update_table_with_row_change(&engine, &id, update_input(), || async {
        remove_row(&engine, &id).await;
    })
    .await
    .expect_err("UpdateTable on a removed row");
    assert!(
        matches!(&err, StorageError::TableNotFound(name) if name == TABLE),
        "expected TableNotFound({TABLE:?}), got {err:?}"
    );
    assert_eq!(
        column_of(&engine, &id, "table_name").await,
        None,
        "the write left a row"
    );
}

/// An UpdateTable whose row holds another ACTIVE table of the same name
/// after its read answers TableNotFound and leaves that table's row as it is.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn update_table_whose_row_holds_another_active_table_leaves_it() {
    use cdrs_tokio::types::IntoRustByName;

    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let account = TestAccount::new(&engine, &test_config().keyspace_prefix).await;
    let _table = TestTable::with_account(&engine, &account.account_id, TABLE, false).await;
    let id = account.account_id.clone();
    set_status(&engine, &id, "ACTIVE").await;
    let err = update_table_with_row_change(&engine, &id, update_input(), || async {
        set_column(
            &engine,
            &id,
            "table_id = 'another-table-id', deletion_protection_enabled = false",
        )
        .await;
    })
    .await
    .expect_err("UpdateTable on a row of another table");
    assert!(
        matches!(&err, StorageError::TableNotFound(name) if name == TABLE),
        "expected TableNotFound({TABLE:?}), got {err:?}"
    );
    let query = format!(
        "SELECT deletion_protection_enabled FROM {}.tables \
         WHERE account_id = ? AND table_name = ?",
        engine.catalog_keyspace()
    );
    let rows = engine
        .session()
        .query_with_values(&query, cdrs_tokio::query_values!(id.as_str(), TABLE))
        .await
        .expect("read the row")
        .response_body()
        .expect("response body")
        .into_rows()
        .unwrap_or_default();
    let protection: Option<bool> = rows[0]
        .get_by_name("deletion_protection_enabled")
        .ok()
        .flatten();
    assert_eq!(protection, Some(false), "the other table's row changed");
    remove_row(&engine, &id).await;
}

/// An UpdateTable whose write applied answers with the status the row had
/// then, ACTIVE, when a DeleteTable claims the row before the description is
/// read. The service never answers an applied UpdateTable with DELETING.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn update_table_whose_row_turns_deleting_after_its_write_answers_active() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let account = TestAccount::new(&engine, &test_config().keyspace_prefix).await;
    let _table = TestTable::with_account(&engine, &account.account_id, TABLE, false).await;
    let id = account.account_id.clone();
    set_status(&engine, &id, "ACTIVE").await;
    let pause = extenddb_storage_cassandra::test_hooks::pause_after_update_table_write(&id);
    let update = engine.update_table(&id, update_input());
    tokio::pin!(update);
    tokio::select! {
        early = &mut update => panic!("the UpdateTable ended before its pause: {early:?}"),
        () = pause.reached() => {}
    }
    set_status(&engine, &id, "DELETING").await;
    pause.release();
    let desc = update.await.expect("the applied UpdateTable");
    assert_eq!(
        desc.table_status,
        extenddb_core::types::TableStatus::Active,
        "the applied UpdateTable answered {:?}",
        desc.table_status
    );
    remove_row(&engine, &id).await;
}

/// A CREATING table that is not a restore target is refused as being
/// created, from the read that refuses it.
#[tokio::test]
async fn update_table_on_a_creating_table_is_table_being_created() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let (engine, account, _table) = open_window().await;
    set_status(&engine, &account.account_id, "CREATING").await;

    let err = engine
        .update_table(&account.account_id, update_input())
        .await
        .expect_err("UpdateTable on a CREATING table");
    assert!(
        matches!(&err, StorageError::TableBeingCreated(name) if name == TABLE),
        "expected TableBeingCreated({TABLE:?}), got {err:?}"
    );
    remove_row(&engine, &account.account_id).await;
}

/// DeleteTable of a table that CreateTable is still creating (`CREATING`
/// with a transition time), with and without deletion protection, is refused
/// as being created, and the row stays. A `CREATING` row with no transition
/// time and no restore source, as a restore of 0.1.14 or earlier left its
/// target, is deleted. The transition time is an hour away, so no sweep of
/// another test moves the row.
#[tokio::test]
async fn delete_table_refuses_a_table_that_create_table_is_creating() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let (engine, account, _table) = open_window().await;
    let delete = || DeleteTableInput {
        table_name: TABLE.to_owned(),
    };
    let in_an_hour = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("the clock")
        .as_millis()
        + 3_600_000;
    for protected in [false, true] {
        set_column(
            &engine,
            &account.account_id,
            &format!(
                "table_status = 'CREATING', status_transition_at = {in_an_hour}, \
                 deletion_protection_enabled = {protected}"
            ),
        )
        .await;
        let err = engine
            .delete_table(&account.account_id, delete())
            .await
            .expect_err("DeleteTable of a table that CreateTable is creating");
        assert!(
            matches!(&err, StorageError::TableBeingCreated(name) if name == TABLE),
            "protected={protected}: expected TableBeingCreated({TABLE:?}), got {err:?}"
        );
        assert_eq!(
            status_of(&engine, &account.account_id).await.as_deref(),
            Some("CREATING"),
            "protected={protected}"
        );
    }

    set_column(
        &engine,
        &account.account_id,
        "deletion_protection_enabled = false",
    )
    .await;
    set_status(&engine, &account.account_id, "CREATING").await;
    engine
        .delete_table(&account.account_id, delete())
        .await
        .expect("DeleteTable of a CREATING row with no transition time");
    assert_eq!(status_of(&engine, &account.account_id).await, None);
}

/// UpdateTimeToLive during the window writes the catalog row, the way the
/// service runs its ordinary TTL rules there (measured 2026-10-25), and leaves
/// the status alone. A CREATING table keeps `TableNotActive`, ExtendDB's
/// current answer: the service answers `ResourceNotFoundException` for a
/// CREATING table (measured 2026-11-20). The enable reports ENABLING, as on an
/// ACTIVE table before its backfill runs. The enable is undone before the row
/// is removed so the account keyspace's TTL entries do not outlive the test.
#[tokio::test]
async fn update_ttl_during_the_window_is_served() {
    use extenddb_core::types::TimeToLiveStatus;
    use extenddb_storage::MetadataEngine;

    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let (engine, account, _table) = open_window().await;

    engine
        .update_ttl(&account.account_id, TABLE, "ttl", true)
        .await
        .expect("UpdateTimeToLive on a DELETING table");
    let desc = engine
        .describe_ttl(&account.account_id, TABLE)
        .await
        .expect("the TTL description");
    assert_eq!(desc.attribute_name.as_deref(), Some("ttl"));
    assert_eq!(desc.time_to_live_status, TimeToLiveStatus::Enabling);
    assert_eq!(
        status_of(&engine, &account.account_id).await.as_deref(),
        Some("DELETING"),
        "the write must not change the status"
    );

    engine
        .update_ttl(&account.account_id, TABLE, "ttl", false)
        .await
        .expect("the disable direction during the window");

    set_status(&engine, &account.account_id, "CREATING").await;
    let err = engine
        .update_ttl(&account.account_id, TABLE, "ttl", true)
        .await
        .expect_err("UpdateTimeToLive on a CREATING table");
    assert!(
        matches!(&err, StorageError::TableNotActive(name) if name == TABLE),
        "expected TableNotActive({TABLE:?}), got {err:?}"
    );

    remove_row(&engine, &account.account_id).await;
}

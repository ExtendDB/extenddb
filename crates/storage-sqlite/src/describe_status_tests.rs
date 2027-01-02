// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DescribeTable` reports a vector index created with its table in the
//! table's status while the control-plane pass activates both. Measured in
//! us-east-1 on 2026-12-15, two tables polled every 0.5 s: every answer while
//! the table was `CREATING` reported the index `CREATING`, and the first
//! answer with the index `ACTIVE` reported the table `ACTIVE`. A GSI created
//! with its table does the same (measured in us-east-1 on 2026-12-18, six
//! tables polled every 1.5 s). A vector index that `UpdateTable` adds reports
//! `Backfilling` false first.

use extenddb_core::types::{
    CreateTableInput, DescribeTableInput, DistanceFunction, IndexStatus, Projection,
    ProjectionType, TableDescription, TableStatus, UpdateTableInput, VectorAttribute,
    VectorIndexSpecification, VectorIndexUpdate,
};
use extenddb_storage::TableEngine;

use crate::SqliteEngine;
use crate::sqlite_util::format_timestamp;

const ACCOUNT: &str = "123456789012";
const TABLE: &str = "describe_pause_vector";

/// A file-backed engine (a pool of four connections reading WAL snapshots, as
/// a server's is) on a scratch database under the cargo target directory,
/// with a control-plane delay of `delay_seconds`.
async fn file_engine(delay_seconds: u32) -> (SqliteEngine, tempfile::TempDir) {
    let exe = std::env::current_exe().expect("the test binary's path");
    let target = exe
        .ancestors()
        .nth(3)
        .expect("<target>/<profile>/deps/<binary>");
    let parent = target.join("describe-scratch");
    std::fs::create_dir_all(&parent).expect("create the scratch parent");
    let dir = tempfile::tempdir_in(&parent).expect("scratch directory");
    let path = dir.path().join("catalog.sqlite");
    let engine = crate::test_engine::file_engine(&path, 4, delay_seconds, ACCOUNT).await;
    (engine, dir)
}

fn input() -> CreateTableInput {
    let mut input: CreateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": TABLE,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    }))
    .expect("input");
    input.vector_indexes = Some(vec![VectorIndexSpecification {
        index_name: "vix".to_owned(),
        dimensions: 3,
        distance_function: DistanceFunction::Cosine,
        vector_attribute: VectorAttribute {
            attribute_name: "embedding".to_owned(),
        },
        search_schema: None,
        projection: Some(Projection {
            projection_type: ProjectionType::KeysOnly,
            non_key_attributes: None,
        }),
    }]);
    input
}

/// `input` with the GSI `by-g` on `g`.
fn input_with_gsi() -> CreateTableInput {
    let mut with_gsi = input();
    with_gsi.attribute_definitions.push(
        serde_json::from_value(serde_json::json!({"AttributeName": "g", "AttributeType": "S"}))
            .expect("attribute"),
    );
    with_gsi.global_secondary_indexes = Some(vec![
        serde_json::from_value(serde_json::json!({
            "IndexName": "by-g",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "KEYS_ONLY"}
        }))
        .expect("GSI"),
    ]);
    with_gsi
}

/// The table's status, the vector index's and the GSI's in `desc`.
fn statuses(desc: TableDescription) -> (TableStatus, IndexStatus, String) {
    let index = desc.vector_indexes.expect("the vector index")[0].index_status;
    let gsi = desc.global_secondary_indexes.expect("the GSI")[0]
        .index_status
        .clone();
    (desc.table_status, index, gsi)
}

/// The statuses of `table_name`, as `DescribeTable` reports them.
async fn states(engine: &SqliteEngine, table_name: &str) -> (TableStatus, IndexStatus, String) {
    statuses(
        engine
            .describe_table(
                ACCOUNT,
                DescribeTableInput {
                    table_name: table_name.to_owned(),
                },
            )
            .await
            .expect("describe"),
    )
}

/// A `DescribeTable` that has read the table row `CREATING` when the pass
/// activating the table and its indexes commits reports the indexes
/// `CREATING` too: it reads every catalog row from one snapshot. The startup
/// rebuild of `CREATING` GSIs leaves the GSI alone while the table is
/// `CREATING`, and the pass leaves the GSI of a table that is not due
/// `CREATING`.
#[tokio::test]
async fn a_description_read_across_the_activation_reports_one_status() {
    let (engine, _dir) = file_engine(60).await;
    let with_gsi = input_with_gsi();
    // A second table that is not due when the pass runs.
    let later = "describe_pause_later";
    let mut second = with_gsi.clone();
    second.table_name = later.to_owned();
    engine
        .create_table_impl(ACCOUNT, second, false)
        .await
        .expect("create the table that is not due");
    let created = engine
        .create_table_impl(ACCOUNT, with_gsi, false)
        .await
        .expect("create");
    assert_eq!(
        (
            created.table_status,
            created.global_secondary_indexes.expect("the GSI")[0]
                .index_status
                .as_str()
        ),
        (TableStatus::Creating, "CREATING")
    );
    let creating = (
        TableStatus::Creating,
        IndexStatus::Creating,
        "CREATING".to_owned(),
    );
    assert_eq!(states(&engine, TABLE).await, creating);
    assert_eq!(
        engine.reconcile_incomplete_gsis().await.expect("reconcile"),
        0,
        "the GSI has no build"
    );
    assert_eq!(states(&engine, TABLE).await, creating);

    let mut pause = crate::describe_pause::arm(TABLE);
    let reached = pause.take_reached();
    let activate = async {
        tokio::time::timeout(std::time::Duration::from_secs(30), reached)
            .await
            .expect("the description never reached the pause")
            .expect("the description reaches the pause");
        sqlx::query("UPDATE tables SET status_transition_at = ? WHERE table_name = ?")
            .bind(format_timestamp(time::OffsetDateTime::UNIX_EPOCH))
            .bind(TABLE)
            .execute(&engine.pool)
            .await
            .expect("make the transition due");
        let done = engine
            .process_control_plane_transitions()
            .await
            .expect("the control-plane pass");
        assert_eq!(done, [(TABLE.to_owned(), "CREATING → active")]);
        pause.resume();
    };
    let ((), held) = tokio::join!(activate, states(&engine, TABLE));
    assert_eq!(held, creating, "the description held across the activation");
    assert_eq!(
        states(&engine, TABLE).await,
        (
            TableStatus::Active,
            IndexStatus::Active,
            "ACTIVE".to_owned()
        )
    );
    let not_due = engine
        .describe_table(
            ACCOUNT,
            DescribeTableInput {
                table_name: later.to_owned(),
            },
        )
        .await
        .expect("describe the table that is not due");
    assert_eq!(
        (
            not_due.table_status,
            not_due.global_secondary_indexes.expect("the GSI")[0]
                .index_status
                .as_str()
        ),
        (TableStatus::Creating, "CREATING"),
        "the pass leaves the GSI of a table that is not due CREATING"
    );
}

/// The pass activates a table and the indexes created with it in one
/// transaction. Held in that transaction after its writes, the pass reads the
/// table and its indexes `ACTIVE` on the transaction's connection, and a
/// `DescribeTable` at that point, which reads only committed rows, reports them
/// all `CREATING`.
#[tokio::test]
async fn the_pass_activates_a_table_and_its_indexes_in_one_transaction() {
    let (engine, _dir) = file_engine(60).await;
    let held = "describe_pause_activation";
    let mut request = input_with_gsi();
    request.table_name = held.to_owned();
    engine
        .create_table_impl(ACCOUNT, request, false)
        .await
        .expect("create");
    sqlx::query("UPDATE tables SET status_transition_at = ? WHERE table_name = ?")
        .bind(format_timestamp(time::OffsetDateTime::UNIX_EPOCH))
        .bind(held)
        .execute(&engine.pool)
        .await
        .expect("make the transition due");

    let mut pause = crate::activation_pause::arm(ACCOUNT, held);
    let reached = pause.take_reached();
    let read = async {
        tokio::time::timeout(std::time::Duration::from_secs(30), reached)
            .await
            .expect("the pass never reached the pause")
            .expect("the pass reaches the pause");
        let in_transaction =
            crate::activation_pause::read_in_transaction().expect("the pass's read");
        let committed = states(&engine, held).await;
        pause.resume();
        (statuses(in_transaction), committed)
    };
    let (done, (in_transaction, committed)) =
        tokio::join!(engine.process_control_plane_transitions(), read);
    assert_eq!(
        done.expect("the control-plane pass"),
        [(held.to_owned(), "CREATING → active")]
    );
    assert_eq!(
        committed,
        (
            TableStatus::Creating,
            IndexStatus::Creating,
            "CREATING".to_owned()
        ),
        "DescribeTable while the activation transaction is open"
    );
    assert_eq!(
        in_transaction,
        (
            TableStatus::Active,
            IndexStatus::Active,
            "ACTIVE".to_owned()
        ),
        "the activation transaction's own read"
    );
}

/// A vector index that `UpdateTable` adds reports `CREATING` with
/// `Backfilling` false for `control_plane_delay_seconds` when
/// `vector_allocation_phase_delay_ms` is unset, then `Backfilling` true for
/// `vector_index_min_creating_ms`, then `ACTIVE`: the phases measured in
/// us-east-1 on 2026-12-16.
///
/// A poll every 50 ms reads the three states in this order. The times have
/// lower bounds only, so a slow host shifts them and cannot reorder them.
#[tokio::test]
async fn an_added_vector_index_reports_backfilling_false_then_true() {
    use std::time::Duration;
    // Not `TABLE`: the first test's description pause is keyed by table name
    // in this process, and a poll of `TABLE` from here can take it (#3219).
    const ADDED: &str = "describe_added_vector";
    let (engine, _dir) = file_engine(0).await;
    let mut table = input();
    table.table_name = ADDED.to_owned();
    let update = UpdateTableInput {
        vector_index_updates: Some(vec![VectorIndexUpdate {
            create: table.vector_indexes.take().map(|mut v| v.remove(0)),
            delete: None,
        }]),
        ..serde_json::from_value(serde_json::json!({ "TableName": ADDED })).expect("update")
    };
    engine
        .create_table_impl(ACCOUNT, table, false)
        .await
        .expect("create");
    // Set after the CreateTable, which is ACTIVE at once only with a delay of
    // 0: a first phase of 2 s and a second phase of at least 3 s.
    for (key, value) in [
        ("control_plane_delay_seconds", "2"),
        ("vector_index_min_creating_ms", "3000"),
    ] {
        sqlx::query(
            "INSERT INTO settings (key, value) VALUES (?, ?) \
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        )
        .bind(key)
        .bind(value)
        .execute(&engine.pool)
        .await
        .expect("setting");
    }
    let start = tokio::time::Instant::now();
    engine
        .update_table(ACCOUNT, update)
        .await
        .expect("add the vector index");
    // Each state in the order read, when its first answer arrived, and when
    // its last request was sent, as times since the UpdateTable.
    let mut states: Vec<((IndexStatus, Option<bool>), Duration, Duration)> = Vec::new();
    while states
        .last()
        .is_none_or(|(state, ..)| state.0 != IndexStatus::Active)
    {
        assert!(start.elapsed() < Duration::from_secs(30), "{states:?}");
        let sent = start.elapsed();
        let desc = engine
            .describe_table(
                ACCOUNT,
                DescribeTableInput {
                    table_name: ADDED.to_owned(),
                },
            )
            .await
            .expect("describe");
        let index = &desc.vector_indexes.expect("the vector index")[0];
        let state = (index.index_status, index.backfilling);
        if states.last().is_some_and(|(last, ..)| *last == state) {
            states.last_mut().expect("a state").2 = sent;
        } else {
            states.push((state, start.elapsed(), sent));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let read: Vec<_> = states.iter().map(|(state, ..)| *state).collect();
    assert_eq!(
        read,
        [
            (IndexStatus::Creating, Some(false)),
            (IndexStatus::Creating, Some(true)),
            (IndexStatus::Active, None),
        ]
    );
    // The flip waits out the first phase. ACTIVE waits out the floor after
    // the flip, which came after the last request that read `false`.
    assert!(states[1].1 >= Duration::from_millis(1_950), "{states:?}");
    assert!(
        states[2].1 >= states[0].2 + Duration::from_millis(2_950),
        "{states:?}"
    );
}

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DescribeTable` reports a vector index created with its table in the
//! table's status while the control-plane pass activates both. Measured in
//! us-east-1 on 2026-12-15, two tables polled every 0.5 s: every answer while
//! the table was `CREATING` reported the index `CREATING`, and the first
//! answer with the index `ACTIVE` reported the table `ACTIVE`. A vector index
//! that `UpdateTable` adds reports `Backfilling` false first.

use extenddb_core::types::{
    CreateTableInput, DescribeTableInput, DistanceFunction, IndexStatus, Projection,
    ProjectionType, TableStatus, UpdateTableInput, VectorAttribute, VectorIndexSpecification,
    VectorIndexUpdate,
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

async fn states(engine: &SqliteEngine) -> (TableStatus, IndexStatus) {
    let desc = engine
        .describe_table(
            ACCOUNT,
            DescribeTableInput {
                table_name: TABLE.to_owned(),
            },
        )
        .await
        .expect("describe");
    let index = desc.vector_indexes.expect("the vector index")[0].index_status;
    (desc.table_status, index)
}

/// A `DescribeTable` that has read the table row `CREATING` when the pass
/// activating the table and its vector index commits reports the index
/// `CREATING` too: it reads every catalog row from one snapshot.
#[tokio::test]
async fn a_description_read_across_the_activation_reports_one_status() {
    let (engine, _dir) = file_engine(60).await;
    let created = engine
        .create_table_impl(ACCOUNT, input(), false)
        .await
        .expect("create");
    assert_eq!(created.table_status, TableStatus::Creating);
    assert_eq!(
        states(&engine).await,
        (TableStatus::Creating, IndexStatus::Creating)
    );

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
    let ((), held) = tokio::join!(activate, states(&engine));
    assert_eq!(
        held,
        (TableStatus::Creating, IndexStatus::Creating),
        "the description held across the activation"
    );
    assert_eq!(
        states(&engine).await,
        (TableStatus::Active, IndexStatus::Active)
    );
}

/// A vector index that `UpdateTable` adds reports `CREATING` with
/// `Backfilling` false for `control_plane_delay_seconds` when
/// `vector_allocation_phase_delay_ms` is unset, then `Backfilling` true for
/// `vector_index_min_creating_ms` (1 s by default): the two phases measured
/// in us-east-1 on 2026-12-16.
#[tokio::test]
async fn an_added_vector_index_reports_backfilling_false_then_true() {
    let (engine, _dir) = file_engine(0).await;
    let mut table = input();
    let update = UpdateTableInput {
        vector_index_updates: Some(vec![VectorIndexUpdate {
            create: table.vector_indexes.take().map(|mut v| v.remove(0)),
            delete: None,
        }]),
        ..serde_json::from_value(serde_json::json!({ "TableName": TABLE })).expect("update")
    };
    engine
        .create_table_impl(ACCOUNT, table, false)
        .await
        .expect("create");
    // Set after the CreateTable, which is ACTIVE at once only with a delay of 0.
    sqlx::query("UPDATE settings SET value = '2' WHERE key = 'control_plane_delay_seconds'")
        .execute(&engine.pool)
        .await
        .expect("a control-plane delay of 2 s");
    engine
        .update_table(ACCOUNT, update)
        .await
        .expect("add the vector index");
    // Read after a phase of 0 s would have ended, one task spawn after the
    // UpdateTable, and well before this phase of 2 s ends. The second read
    // is 0.5 s into the second phase, which lasts 1 s.
    for (wait_ms, backfilling) in [(500, false), (2_000, true)] {
        tokio::time::sleep(std::time::Duration::from_millis(wait_ms)).await;
        let desc = engine
            .describe_table(
                ACCOUNT,
                DescribeTableInput {
                    table_name: TABLE.to_owned(),
                },
            )
            .await
            .expect("describe");
        let index = &desc.vector_indexes.expect("the vector index")[0];
        assert_eq!(
            (index.index_status, index.backfilling),
            (IndexStatus::Creating, Some(backfilling))
        );
    }
}

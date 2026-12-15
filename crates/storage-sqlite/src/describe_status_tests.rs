// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DescribeTable` reports a vector index created with its table in the
//! table's status while the control-plane pass activates both. Measured in
//! us-east-1 on 2026-12-15, two tables polled every 0.5 s: every answer while
//! the table was `CREATING` reported the index `CREATING`, and the first
//! answer with the index `ACTIVE` reported the table `ACTIVE`.

use extenddb_core::types::{
    CreateTableInput, DescribeTableInput, DistanceFunction, IndexStatus, Projection,
    ProjectionType, TableStatus, VectorAttribute, VectorIndexSpecification,
};
use extenddb_storage::TableEngine;

use crate::SqliteEngine;
use crate::sqlite_util::format_timestamp;

const ACCOUNT: &str = "123456789012";
const TABLE: &str = "describe_pause_vector";

/// A file-backed engine (a pool of four connections reading WAL snapshots, as
/// a server's is) on a scratch database under the cargo target directory,
/// with a control-plane delay that leaves a new table `CREATING`.
async fn file_engine() -> (SqliteEngine, tempfile::TempDir) {
    let exe = std::env::current_exe().expect("the test binary's path");
    let target = exe
        .ancestors()
        .nth(3)
        .expect("<target>/<profile>/deps/<binary>");
    let parent = target.join("describe-scratch");
    std::fs::create_dir_all(&parent).expect("create the scratch parent");
    let dir = tempfile::tempdir_in(&parent).expect("scratch directory");
    let path = dir.path().join("catalog.sqlite");
    let engine = SqliteEngine::new(path.to_str().expect("UTF-8 path"), 4, "us-east-1", 409_600)
        .await
        .expect("file engine");
    crate::migrations::apply_for_tests(&engine.pool).await;
    for (key, value) in [
        ("control_plane_delay_seconds", "60"),
        ("index_propagation_delay_ms", "0"),
    ] {
        sqlx::query("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)")
            .bind(key)
            .bind(value)
            .execute(&engine.pool)
            .await
            .expect("setting");
    }
    sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES (?, 'default')")
        .bind(ACCOUNT)
        .execute(&engine.pool)
        .await
        .expect("account");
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
    let (engine, _dir) = file_engine().await;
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

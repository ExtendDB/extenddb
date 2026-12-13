// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A restore of a backup whose items include a stored value under the vector
//! attribute that the target's vector index cannot hold.
//!
//! Such an item exists on any source table where it was written before the
//! vector index, and the backup carries it as stored. The restore loads it
//! into the base table and leaves it out of the vector index, and the target
//! reaches ACTIVE with its index.

use extenddb_core::types::Item;
use extenddb_storage::restore_engine::{Finished, RestoreEngine};

use crate::restore_job_tests::{
    available_backup, base_rows, engine, file, register, stream, table_status, vector_indexes,
    vector_rows,
};

fn item(sk: u32, emb: serde_json::Value) -> Item {
    serde_json::from_value(serde_json::json!({
        "pk": {"S": "p"},
        "sk": {"N": sk.to_string()},
        "emb": emb,
    }))
    .expect("item")
}

/// One item with a vector, one with a string and one with a two-component
/// list under the three-dimension index's attribute: the load succeeds, the
/// base table holds all three, the vector index holds only the vector, and
/// the flip leaves the table and the index ACTIVE.
#[tokio::test]
async fn a_restored_item_whose_vector_attribute_is_not_a_vector_is_loaded_unindexed() {
    let engine = engine().await;
    let row = available_backup(&engine, "Music").await;
    let (_desc, key, claim) = register(&engine, &row, "Restored", true, None).await;
    let items = vec![
        item(
            1,
            serde_json::json!({"L": [{"N": "1"}, {"N": "0"}, {"N": "0"}]}),
        ),
        item(2, serde_json::json!({"S": "not a vector"})),
        item(3, serde_json::json!({"L": [{"N": "1"}, {"N": "2"}]})),
    ];
    let applied = engine
        .bulk_load(&key, claim.as_ref(), file(0, 0), stream(items))
        .await
        .expect("the load succeeds");
    assert_eq!(applied, 3);
    assert_eq!(base_rows(&engine, &key.table_id).await, 3);
    assert_eq!(
        vector_rows(&engine, &key.table_id).await,
        1,
        "only the vector is indexed"
    );
    let (index_id, _, _) = vector_indexes(&engine, &key.table_id)
        .await
        .pop()
        .expect("the vector index");
    let indexed: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT item_data FROM {}",
        crate::data::vector_table_name(&key.table_id, &index_id)
    )))
    .fetch_all(&engine.pool)
    .await
    .expect("indexed rows");
    let indexed: Vec<serde_json::Value> = indexed
        .iter()
        .map(|data| {
            serde_json::from_str::<serde_json::Value>(data).expect("item_data")["sk"].clone()
        })
        .collect();
    assert_eq!(
        indexed,
        vec![serde_json::json!({"N": "1"})],
        "the row is the vector's"
    );

    assert_eq!(
        engine
            .finish_restore(&key, claim.as_ref(), 3, 300)
            .await
            .expect("finish"),
        Finished::Active
    );
    assert_eq!(
        table_status(&engine, "Restored").await.as_deref(),
        Some("ACTIVE")
    );
    assert_eq!(
        vector_indexes(&engine, &key.table_id)
            .await
            .into_iter()
            .map(|(_, status, backfilling)| (status, backfilling))
            .collect::<Vec<_>>(),
        vec![("ACTIVE".to_owned(), None)]
    );
    assert_eq!(base_rows(&engine, &key.table_id).await, 3);
    assert_eq!(vector_rows(&engine, &key.table_id).await, 1);
}

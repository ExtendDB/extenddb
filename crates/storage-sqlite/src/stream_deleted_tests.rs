// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A deleted table's stream on SQLite, against the rows measured on the
//! service on 2026-12-04: `DISABLED` with every shard closed, listed, and
//! readable until the retention window passes.

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{
    DescribeStreamInput, DescribeTableInput, StreamDescription, StreamStatus, StreamViewType,
};
use extenddb_storage::management_store::ManagementStore;
use extenddb_storage::{DataEngine, StreamCapture, StreamEngine, TableEngine};

use crate::store::SqliteEngine;

const ACCOUNT: &str = "123456789012";

async fn engine() -> SqliteEngine {
    let engine = SqliteEngine::new(":memory:", 1, "us-east-1", 400 * 1024)
        .await
        .unwrap();
    crate::migrations::apply_for_tests(&engine.pool).await;
    sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES (?, 'stream-test')")
        .bind(ACCOUNT)
        .execute(&engine.pool)
        .await
        .unwrap();
    engine
}

/// A stream-enabled table holding one record, and its stream ARN.
async fn create(engine: &SqliteEngine, name: &str) -> String {
    create_with(engine, name, false).await
}

/// `create`, with the shard ids earlier builds wrote when `legacy`.
async fn create_with(engine: &SqliteEngine, name: &str, legacy: bool) -> String {
    let input = serde_json::json!({
        "TableName": name,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST",
        "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"},
    });
    let table = engine
        .create_table(ACCOUNT, serde_json::from_value(input).unwrap())
        .await
        .unwrap();
    sqlx::query("UPDATE tables SET table_status = 'ACTIVE' WHERE table_name = ?")
        .bind(name)
        .execute(&engine.pool)
        .await
        .unwrap();
    if legacy {
        sqlx::query(
            "UPDATE stream_shards SET shard_id = 'shardId-' || table_id || '-' || \
             printf('%016d', CAST(substr(shard_id, -2) AS INTEGER))",
        )
        .execute(&engine.pool)
        .await
        .unwrap();
    }
    let key_info = engine.table_key_info(ACCOUNT, name).await.unwrap();
    let item = serde_json::from_value(serde_json::json!({"pk": {"S": "k"}})).unwrap();
    let capture = StreamCapture {
        view_type: StreamViewType::KeysOnly,
        user_identity: None,
        region: "us-east-1".into(),
    };
    engine
        .put_item(
            &key_info,
            item,
            false,
            None,
            &ExpressionMaps::default(),
            Some(&capture),
        )
        .await
        .unwrap();
    table.latest_stream_arn.unwrap()
}

/// DeleteTable through the direct path (`direct`) or the DELETING worker.
async fn delete(engine: &SqliteEngine, name: &str, direct: bool) {
    sqlx::query(
        "INSERT OR REPLACE INTO settings (key, value) \
         VALUES ('control_plane_delay_seconds', ?)",
    )
    .bind(if direct { "0" } else { "5" })
    .execute(&engine.pool)
    .await
    .unwrap();
    let input = serde_json::json!({"TableName": name});
    engine
        .delete_table(ACCOUNT, serde_json::from_value(input).unwrap())
        .await
        .unwrap();
    if !direct {
        let status: String = sqlx::query_scalar("SELECT table_status FROM tables")
            .fetch_one(&engine.pool)
            .await
            .unwrap();
        assert_eq!(status, "DELETING");
        sqlx::query("UPDATE tables SET status_transition_at = '2000-01-01T00:00:00.000Z'")
            .execute(&engine.pool)
            .await
            .unwrap();
        engine.process_control_plane_transitions().await.unwrap();
    }
    let gone = engine
        .describe_table(
            ACCOUNT,
            DescribeTableInput {
                table_name: name.to_owned(),
            },
        )
        .await;
    assert!(gone.is_err(), "{gone:?}");
}

async fn describe(engine: &SqliteEngine, arn: &str) -> StreamDescription {
    engine
        .describe_stream(
            ACCOUNT,
            &DescribeStreamInput {
                stream_arn: arn.to_owned(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .unwrap()
}

async fn records_read(engine: &SqliteEngine, arn: &str) -> usize {
    let mut n = 0;
    for shard in describe(engine, arn).await.shards {
        engine
            .validate_shard(ACCOUNT, arn, &shard.shard_id)
            .await
            .unwrap();
        n += engine
            .get_stream_records(ACCOUNT, arn, &shard.shard_id, None, 100)
            .await
            .unwrap()
            .0
            .len();
    }
    n
}

async fn listed(engine: &SqliteEngine, table_name: Option<&str>) -> Vec<String> {
    let (streams, _) = engine
        .list_streams(ACCOUNT, table_name, 100, None)
        .await
        .unwrap();
    streams.into_iter().map(|s| s.stream_arn).collect()
}

#[tokio::test]
async fn a_deleted_tables_stream_stays_describable_listed_and_readable() {
    for direct in [true, false] {
        let engine = engine().await;
        let arn = create(&engine, "gone").await;
        delete(&engine, "gone", direct).await;
        let d = describe(&engine, &arn).await;
        assert_eq!(d.stream_status, StreamStatus::Disabled, "direct {direct}");
        assert_eq!(d.table_name, "gone");
        assert_eq!(d.shards.len(), 4);
        assert!(
            d.shards
                .iter()
                .all(|s| s.sequence_number_range.ending_sequence_number.is_some())
        );
        assert_eq!(listed(&engine, Some("gone")).await, vec![arn.clone()]);
        assert_eq!(listed(&engine, None).await, vec![arn.clone()]);
        assert_eq!(records_read(&engine, &arn).await, 1, "direct {direct}");
        engine.pool.close().await;
    }
}

#[tokio::test]
async fn a_deleted_tables_legacy_stream_keeps_its_shards() {
    let engine = engine().await;
    let arn = create_with(&engine, "legacy", true).await;
    delete(&engine, "legacy", true).await;
    let d = describe(&engine, &arn).await;
    assert_eq!(d.stream_status, StreamStatus::Disabled);
    assert_eq!(d.stream_view_type, StreamViewType::KeysOnly);
    assert_eq!(d.shards.len(), 4);
    assert_eq!(listed(&engine, Some("legacy")).await, vec![arn.clone()]);
    assert_eq!(records_read(&engine, &arn).await, 1);
    engine.pool.close().await;
}

#[tokio::test]
async fn a_reused_name_lists_the_live_stream_first_and_keeps_the_old_one() {
    let engine = engine().await;
    let old = create(&engine, "reuse").await;
    delete(&engine, "reuse", true).await;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let new = create(&engine, "reuse").await;
    assert_eq!(
        listed(&engine, Some("reuse")).await,
        vec![new.clone(), old.clone()]
    );
    assert_eq!(
        describe(&engine, &old).await.stream_status,
        StreamStatus::Disabled
    );
    assert_eq!(
        describe(&engine, &new).await.stream_status,
        StreamStatus::Enabled
    );
    assert_eq!(records_read(&engine, &old).await, 1);
    engine.pool.close().await;
}

async fn count(engine: &SqliteEngine, sql: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .fetch_one(&engine.pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn the_retention_sweep_removes_a_deleted_tables_stream_only() {
    let engine = engine().await;
    let arn = create(&engine, "gone").await;
    delete(&engine, "gone", true).await;
    create(&engine, "live").await;
    engine
        .cleanup_expired_stream_records_at(time::OffsetDateTime::now_utc(), 24)
        .await
        .unwrap();
    assert_eq!(
        count(&engine, "SELECT COUNT(*) FROM stream_shards").await,
        8
    );
    let later = time::OffsetDateTime::now_utc() + time::Duration::hours(25);
    engine
        .cleanup_expired_stream_records_at(later, 24)
        .await
        .unwrap();
    assert_eq!(
        count(&engine, "SELECT COUNT(*) FROM deleted_table_streams").await,
        0
    );
    let shards = "SELECT COUNT(*) FROM stream_shards s JOIN tables t USING (table_id) \
                  WHERE t.table_name = 'live'";
    assert_eq!(count(&engine, shards).await, 4);
    assert_eq!(
        count(&engine, "SELECT COUNT(*) FROM stream_shards").await,
        4
    );
    assert!(describe_err(&engine, &arn).await);
    engine.pool.close().await;
}

/// A shard with no table row and no kept stream goes only once its records
/// have expired, so the sweep never cascades unexpired records.
#[tokio::test]
async fn the_retention_sweep_keeps_an_orphan_shard_until_its_records_expire() {
    let engine = engine().await;
    let now = time::OffsetDateTime::now_utc();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "INSERT INTO stream_shards (shard_id, table_id, starting_sequence_number) \
         VALUES ('orphan-0', 'no-table', '1'); \
         INSERT INTO stream_records (shard_id, sequence_number, table_id, event_name, \
         record_data, created_at) VALUES ('orphan-0', '2', 'no-table', 'INSERT', '{{}}', '{}')",
        crate::sqlite_util::format_epoch_millis(now.unix_timestamp() * 1000)
    )))
    .execute(&engine.pool)
    .await
    .unwrap();
    engine
        .cleanup_expired_stream_records_at(now, 24)
        .await
        .unwrap();
    assert_eq!(
        count(&engine, "SELECT COUNT(*) FROM stream_records").await,
        1
    );
    assert_eq!(
        count(&engine, "SELECT COUNT(*) FROM stream_shards").await,
        1
    );
    engine
        .cleanup_expired_stream_records_at(now + time::Duration::hours(25), 24)
        .await
        .unwrap();
    assert_eq!(
        count(&engine, "SELECT COUNT(*) FROM stream_shards").await,
        0
    );
    engine.pool.close().await;
}

async fn describe_err(engine: &SqliteEngine, arn: &str) -> bool {
    engine
        .describe_stream(
            ACCOUNT,
            &DescribeStreamInput {
                stream_arn: arn.to_owned(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .is_err()
}

#[tokio::test]
async fn deleting_the_account_removes_its_deleted_tables_streams() {
    let engine = engine().await;
    create(&engine, "gone").await;
    delete(&engine, "gone", true).await;
    let store = crate::SqliteCatalogStore::new(engine.pool.clone());
    store.delete_account(ACCOUNT).await.unwrap();
    for table in ["deleted_table_streams", "stream_shards", "stream_records"] {
        let sql = format!("SELECT COUNT(*) FROM {table}");
        assert_eq!(count(&engine, &sql).await, 0, "{table}");
    }
    engine.pool.close().await;
}

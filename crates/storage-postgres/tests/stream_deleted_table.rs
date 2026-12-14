// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A deleted table's stream stays describable, listed and readable,
//! `DISABLED` with every shard closed, until the retention sweep removes it,
//! as on the service (measured 2026-12-04).
//!
//! Needs `EXTENDDB_TEST_PG_CONNECTION_STRING` (host-only, e.g.
//! `postgres://user:pass@127.0.0.1:5432`); skips otherwise. Each test builds
//! its own scratch database and drops it afterwards.

#[path = "common/stream_disable_fixture.rs"]
mod fixture;

use extenddb_core::types::DeleteTableInput;
use fixture::*;

async fn delete(s: &Scratch, name: &str) {
    s.engine
        .delete_table(
            ACCOUNT,
            DeleteTableInput {
                table_name: name.to_owned(),
            },
        )
        .await
        .expect("delete table");
}

async fn create_with_record(s: &Scratch, name: &str) -> (String, String) {
    let table = s
        .engine
        .create_table(ACCOUNT, table_input(name, true))
        .await
        .expect("create");
    activate(s, name).await;
    put(s, name, "k0", StreamViewType::NewAndOldImages).await;
    (table.table_id, table.latest_stream_arn.expect("stream arn"))
}

fn assert_deleted_stream(d: &StreamDescription, name: &str) {
    assert_eq!(d.stream_status, StreamStatus::Disabled);
    assert_eq!(d.table_name, name);
    assert_eq!(d.key_schema[0].attribute_name, "pk");
    assert_eq!(d.stream_view_type, StreamViewType::NewAndOldImages);
    assert_eq!(d.shards.len(), 4);
    assert!(
        d.shards
            .iter()
            .all(|sh| sh.sequence_number_range.ending_sequence_number.is_some()),
        "every shard is closed: {:?}",
        d.shards
    );
}

async fn read_all(s: &Scratch, arn: &str, d: &StreamDescription) -> usize {
    let mut n = 0;
    for sh in &d.shards {
        s.engine
            .validate_shard(ACCOUNT, arn, &sh.shard_id)
            .await
            .expect("the shard is one of the stream's");
        let (records, _) = s
            .engine
            .get_stream_records(ACCOUNT, arn, &sh.shard_id, None, 100)
            .await
            .expect("get records");
        n += records.len();
    }
    n
}

#[tokio::test]
async fn a_deleted_tables_stream_stays_until_the_retention_sweep() {
    if base_conn().is_none() {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return;
    }
    let s = scratch().await;
    let (table_id, arn) = create_with_record(&s, "t518").await;
    delete(&s, "t518").await;

    let d = describe_stream(&s, &arn).await;
    assert_deleted_stream(&d, "t518");
    assert!(open_shard_ids(&s, &table_id).await.is_empty());
    assert_eq!(
        read_all(&s, &arn, &d).await,
        1,
        "the record written before the delete"
    );
    let (listed, _) = s
        .engine
        .list_streams(ACCOUNT, Some("t518"), 100, None)
        .await
        .expect("list streams");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].stream_arn, arn);
    let (all, _) = s
        .engine
        .list_streams(ACCOUNT, None, 100, None)
        .await
        .expect("list streams");
    assert!(all.iter().any(|x| x.stream_arn == arn));

    // Shards a DeleteTable failed to close are closed by the next
    // control-plane pass.
    sqlx::query("UPDATE stream_shards SET ending_sequence_number = NULL WHERE table_id = $1")
        .bind(&table_id)
        .execute(&s.db)
        .await
        .expect("reopen the shards");
    s.engine
        .process_control_plane_transitions()
        .await
        .expect("control-plane pass");
    assert!(open_shard_ids(&s, &table_id).await.is_empty());
    s.engine
        .cleanup_expired_stream_records(24)
        .await
        .expect("sweep");
    assert!(open_shard_ids(&s, &table_id).await.is_empty());
    assert_deleted_stream(&describe_stream(&s, &arn).await, "t518");

    // A retention of zero hours makes the deleted stream expire.
    s.engine
        .cleanup_expired_stream_records(0)
        .await
        .expect("sweep");
    let err = s
        .engine
        .describe_stream(
            ACCOUNT,
            &DescribeStreamInput {
                stream_arn: arn.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .expect_err("the stream is gone");
    assert!(matches!(err, StorageError::TableNotFound(_)), "{err:?}");
    let shards: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM stream_shards WHERE table_id = $1")
        .bind(&table_id)
        .fetch_one(&s.db)
        .await
        .expect("count shards");
    assert_eq!(shards, 0, "the sweep removes the shards with the stream");

    s.cleanup().await;
}

/// The orphan sweep leaves the shards of a deleted table whose stream is still
/// inside the window, even when the shards and records are older than it.
#[tokio::test]
async fn the_orphan_sweep_keeps_a_kept_streams_old_shards() {
    if base_conn().is_none() {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return;
    }
    let s = scratch().await;
    let (table_id, arn) = create_with_record(&s, "t518o").await;
    delete(&s, "t518o").await;
    let d = describe_stream(&s, &arn).await;
    assert_eq!(read_all(&s, &arn, &d).await, 1, "the record is numbered");
    for sql in [
        "UPDATE stream_shards SET created_at = NOW() - INTERVAL '48 hours' WHERE table_id = $1",
        "UPDATE stream_records SET created_at = NOW() - INTERVAL '48 hours' WHERE table_id = $1",
    ] {
        sqlx::query(sql)
            .bind(&table_id)
            .execute(&s.db)
            .await
            .expect("age the stream");
    }
    s.engine
        .cleanup_expired_stream_records(24)
        .await
        .expect("sweep");
    assert_deleted_stream(&describe_stream(&s, &arn).await, "t518o");

    s.cleanup().await;
}

/// The control plane's DELETING path keeps the stream too: `DISABLING`
/// while the table is `DELETING`, then `DISABLED` with every shard closed.
#[tokio::test]
async fn the_control_plane_delete_keeps_the_stream() {
    if base_conn().is_none() {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return;
    }
    let s = scratch().await;
    sqlx::query("UPDATE settings SET value = '60' WHERE key = 'control_plane_delay_seconds'")
        .execute(&s.db)
        .await
        .expect("defer the delete");
    let (table_id, arn) = create_with_record(&s, "t518w").await;
    delete(&s, "t518w").await;
    let during = describe_stream(&s, &arn).await;
    assert_eq!(during.stream_status, StreamStatus::Disabling);

    sqlx::query("UPDATE tables SET status_transition_at = NOW() WHERE table_id = $1")
        .bind(&table_id)
        .execute(&s.db)
        .await
        .expect("make the delete due");
    s.engine
        .process_control_plane_transitions()
        .await
        .expect("control-plane pass");
    let d = describe_stream(&s, &arn).await;
    assert_deleted_stream(&d, "t518w");
    assert_eq!(read_all(&s, &arn, &d).await, 1);

    s.cleanup().await;
}

/// A table created under the name of a deleted one lists its own stream
/// first, then the deleted table's, and each ARN reads its own records.
#[tokio::test]
async fn a_reused_name_lists_the_live_stream_then_the_deleted_one() {
    if base_conn().is_none() {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return;
    }
    let s = scratch().await;
    let (_, old) = create_with_record(&s, "t518r").await;
    delete(&s, "t518r").await;
    let (_, new) = create_with_record(&s, "t518r").await;

    let (listed, _) = s
        .engine
        .list_streams(ACCOUNT, Some("t518r"), 100, None)
        .await
        .expect("list streams");
    let arns: Vec<&str> = listed.iter().map(|x| x.stream_arn.as_str()).collect();
    assert_eq!(arns, [new.as_str(), old.as_str()]);
    let d = describe_stream(&s, &old).await;
    assert_deleted_stream(&d, "t518r");
    assert_eq!(read_all(&s, &old, &d).await, 1);
    let live = describe_stream(&s, &new).await;
    assert_eq!(live.stream_status, StreamStatus::Enabled);
    assert_eq!(read_all(&s, &new, &live).await, 1);

    s.cleanup().await;
}

/// Deleting the account removes its deleted tables' streams: an account
/// created again under the id finds none of them, and the orphan sweep then
/// takes the shards.
#[tokio::test]
async fn deleting_the_account_removes_its_deleted_tables_streams() {
    use extenddb_storage::management_store::ManagementStore;
    if base_conn().is_none() {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return;
    }
    let s = scratch().await;
    let (table_id, arn) = create_with_record(&s, "t518a").await;
    delete(&s, "t518a").await;
    let store = extenddb_storage_postgres::PostgresCatalogStore::new(s.db.clone());
    store.delete_account(ACCOUNT).await.expect("delete account");
    store
        .create_account(ACCOUNT, "again")
        .await
        .expect("create the account again");

    let kept: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM deleted_table_streams")
        .fetch_one(&s.db)
        .await
        .expect("count deleted rows");
    assert_eq!(kept, 0);
    let (listed, _) = s
        .engine
        .list_streams(ACCOUNT, None, 100, None)
        .await
        .expect("list streams");
    assert!(listed.is_empty(), "{listed:?}");
    let err = s
        .engine
        .describe_stream(
            ACCOUNT,
            &DescribeStreamInput {
                stream_arn: arn,
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .expect_err("the stream is gone");
    assert!(matches!(err, StorageError::TableNotFound(_)), "{err:?}");

    s.engine
        .cleanup_expired_stream_records(0)
        .await
        .expect("sweep");
    let shards: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM stream_shards WHERE table_id = $1")
        .bind(&table_id)
        .fetch_one(&s.db)
        .await
        .expect("count shards");
    assert_eq!(shards, 0, "the orphan sweep removes the shards");

    drop(store);
    s.cleanup().await;
}

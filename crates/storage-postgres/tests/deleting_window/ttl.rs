// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `UpdateTimeToLive` while a table is `DELETING`, on the window the parent
//! module opens. The storage write is admitted beside `ACTIVE` and refused
//! for the other statuses. The engine handler serves a change in the first
//! moments of a `DELETING` window and refuses it after, as Amazon DynamoDB
//! does (measured 2026-12-28 and 2026-12-31). A mark that lands after the
//! handler's check is seen by the read after the write, and then the engine
//! sends no index DDL, because the delete removes the data table with its
//! index.

use std::sync::Arc;
use std::time::{Duration, Instant};

use extenddb_storage::MetadataEngine;
use serde_json::json;

use super::{
    ACCOUNT, Scratch, TABLE, base_conn, create_table_named, open_window, scratch, skip,
    start_deleting, status_of,
};

/// [`start_deleting`], with the mark moved 5 s back, past the first moments
/// in which the engine handler serves a TTL change.
async fn start_deleting_5_s_ago(s: &Scratch) {
    start_deleting(s).await;
    sqlx::query(
        "UPDATE tables SET status_transition_at = status_transition_at - interval '5 seconds' \
         WHERE account_id = $1 AND table_name = $2",
    )
    .bind(ACCOUNT)
    .bind(TABLE)
    .execute(&s.catalog)
    .await
    .expect("move the mark back");
}

/// UpdateTimeToLive by the status of `TABLE`'s catalog row, on one window,
/// row after row. DELETING is admitted beside ACTIVE in both directions, for
/// a change the engine handler serves in the first moments of the window and
/// for a mark that lands after its status check: the write lands on the row
/// and leaves the status alone. A CREATING table keeps `TableNotActive` and a
/// missing one `TableNotFound`; the engine turns a CREATING refusal into the
/// service's answer for the table's age and kind (#1455).
#[tokio::test]
async fn update_ttl_by_table_status() {
    // (status of `TABLE`, table named, the calls' `enabled` in order, the
    // stored `ttl_attribute` after them or the last call's error)
    type Row = (
        &'static str,
        &'static str,
        &'static [bool],
        Result<Option<&'static str>, String>,
    );
    if base_conn().is_none() {
        return skip("update_ttl_by_table_status");
    }
    let s = scratch().await;
    open_window(&s).await;

    let rows: [Row; 4] = [
        ("DELETING", TABLE, &[true], Ok(Some("ttl"))),
        ("DELETING", TABLE, &[true, false], Ok(None)),
        (
            "CREATING",
            TABLE,
            &[true],
            Err(format!("TableNotActive({TABLE:?})")),
        ),
        (
            "DELETING",
            "t_absent",
            &[true],
            Err("TableNotFound(\"t_absent\")".to_owned()),
        ),
    ];
    for (status, table, calls, expected) in rows {
        let row = format!("{status} {table} {calls:?}");
        sqlx::query(
            "UPDATE tables SET table_status = $1 WHERE account_id = $2 AND table_name = $3",
        )
        .bind(status)
        .bind(ACCOUNT)
        .bind(TABLE)
        .execute(&s.catalog)
        .await
        .expect("set the status");
        let (last, earlier) = calls.split_last().expect("one call at least");
        for &enabled in earlier {
            s.engine
                .update_ttl(ACCOUNT, table, "ttl", enabled)
                .await
                .unwrap_or_else(|e| panic!("{row}: an earlier call failed: {e:?}"));
        }
        let result = s.engine.update_ttl(ACCOUNT, table, "ttl", *last).await;
        match expected {
            Ok(attribute) => {
                result.unwrap_or_else(|e| panic!("{row}: {e:?}"));
                let stored: Option<String> = sqlx::query_scalar(
                    "SELECT ttl_attribute FROM tables WHERE account_id = $1 AND table_name = $2",
                )
                .bind(ACCOUNT)
                .bind(table)
                .fetch_one(&s.catalog)
                .await
                .expect("read the TTL attribute");
                assert_eq!(stored.as_deref(), attribute, "{row}");
            }
            Err(error) => assert_eq!(format!("{:?}", result.expect_err(&row)), error, "{row}"),
        }
        assert_eq!(
            status_of(&s.catalog, TABLE).await.as_deref(),
            Some(status),
            "{row}: the write must not change the status"
        );
    }

    s.cleanup().await;
}

/// The TTL index names in the scratch data database, which holds one table.
async fn ttl_indexes(s: &Scratch) -> Vec<String> {
    sqlx::query_scalar("SELECT indexname FROM pg_indexes WHERE indexname LIKE 'idx\\_ttl\\_%'")
        .fetch_all(s.engine.data_pool())
        .await
        .expect("list the TTL indexes")
}

/// The engine's request context over the scratch engine.
pub(super) fn engine_context(s: &Scratch) -> extenddb_engine::OperationContext {
    extenddb_engine::OperationContext {
        storage: Arc::new(s.engine.clone()),
        backup: Arc::new(extenddb_engine::BackupRuntime::new(1)),
        limits: Arc::new(extenddb_core::limits::LimitsConfig::default()),
        region: Arc::from("us-east-1"),
        account_id: Arc::from(ACCOUNT),
        import_paths: Arc::from(Vec::new()),
        export_paths: Arc::from(Vec::new()),
        authorized_key_info: extenddb_engine::AuthorizedKeyInfo::default(),
        auth_cache: extenddb_auth::AuthCacheRegistry::empty(),
        table_key_info_lookup: None,
        item_authorizer: None,
    }
}

/// Create `TABLE`, enable TTL on `ttl` and build its index while the table is
/// ACTIVE. Returns the index names.
async fn table_with_a_ttl_index(s: &Scratch) -> Vec<String> {
    create_table_named(s, TABLE).await;
    s.engine
        .update_ttl(ACCOUNT, TABLE, "ttl", true)
        .await
        .expect("enable TTL while ACTIVE");
    s.engine
        .create_ttl_index(ACCOUNT, TABLE, "ttl")
        .await
        .expect("build the TTL index while ACTIVE");
    let built = ttl_indexes(s).await;
    assert_eq!(built.len(), 1, "one TTL index before the delete: {built:?}");
    built
}

/// The disable request the handler tests send.
fn disable_ttl() -> serde_json::Value {
    json!({"TableName": TABLE,
           "TimeToLiveSpecification": {"Enabled": false, "AttributeName": "ttl"}})
}

/// Assert what a disable through the handler left: no DROP INDEX was sent
/// (the index built while the table was ACTIVE is still there), the catalog
/// write landed, and the row is DELETING.
async fn assert_disabled_without_drop_index(s: &Scratch, built: &[String]) {
    assert_eq!(ttl_indexes(s).await, built, "no DROP INDEX was sent");
    let attr: Option<String> = sqlx::query_scalar(
        "SELECT ttl_attribute FROM tables WHERE account_id = $1 AND table_name = $2",
    )
    .bind(ACCOUNT)
    .bind(TABLE)
    .fetch_one(&s.catalog)
    .await
    .expect("read the TTL attribute");
    assert_eq!(attr, None, "the catalog write landed");
    assert_eq!(
        status_of(&s.catalog, TABLE).await.as_deref(),
        Some("DELETING")
    );
}

/// UpdateTimeToLive disabling TTL 5 s into the window, through the engine
/// handler, is refused as the service refuses it (measured 2026-12-28): no
/// catalog write and no DROP INDEX.
#[tokio::test]
async fn update_ttl_disable_during_the_window_is_refused() {
    if base_conn().is_none() {
        return skip("update_ttl_disable_during_the_window_is_refused");
    }
    let s = scratch().await;
    let built = table_with_a_ttl_index(&s).await;
    start_deleting_5_s_ago(&s).await;

    let ctx = engine_context(&s);
    let out = extenddb_engine::handle_update_time_to_live(disable_ttl(), &ctx).await;
    drop(ctx);
    let in_use = format!(
        "Attempt to change a resource which is still in use: Table {TABLE} is being deleted"
    );
    assert!(
        matches!(&out, Err(extenddb_core::error::DynamoDbError::ResourceInUseException(m))
            if *m == in_use),
        "UpdateTimeToLive disable during the window: {out:?}"
    );
    assert_eq!(ttl_indexes(&s).await, built, "no DROP INDEX was sent");
    let attr: Option<String> = sqlx::query_scalar(
        "SELECT ttl_attribute FROM tables WHERE account_id = $1 AND table_name = $2",
    )
    .bind(ACCOUNT)
    .bind(TABLE)
    .fetch_one(&s.catalog)
    .await
    .expect("read the TTL attribute");
    assert_eq!(attr.as_deref(), Some("ttl"), "no catalog write");

    s.cleanup().await;
}

/// A DELETING table whose TTL reads ENABLING, as an enable that raced the
/// DeleteTable mark leaves it (no index is built on a DELETING row), gets the
/// answers the service gives for an enabled table in the window (measured
/// 2026-12-28): already enabled, the different AttributeName text, and the
/// in-use refusal for a disable. It does not get the "being updated" text.
#[tokio::test]
async fn an_enabling_ttl_in_the_window_answers_as_enabled() {
    if base_conn().is_none() {
        return skip("an_enabling_ttl_in_the_window_answers_as_enabled");
    }
    let s = scratch().await;
    create_table_named(&s, TABLE).await;
    s.engine
        .update_ttl(ACCOUNT, TABLE, "ttl", true)
        .await
        .expect("enable TTL with no index build");
    start_deleting_5_s_ago(&s).await;
    let ctx = engine_context(&s);
    let before = s
        .engine
        .describe_ttl(ACCOUNT, TABLE)
        .await
        .expect("the TTL description");
    assert_eq!(
        before.time_to_live_status,
        extenddb_core::types::TimeToLiveStatus::Enabling,
        "the row must read ENABLING for this test"
    );

    let in_use = format!(
        "Attempt to change a resource which is still in use: Table {TABLE} is being deleted"
    );
    let other = "TimeToLive is active on a different AttributeName: current AttributeName is ttl"
        .to_owned();
    for (enabled, attribute, in_use_answer, text) in [
        (false, "ttl", true, in_use.clone()),
        (
            true,
            "ttl",
            false,
            "TimeToLive is already enabled".to_owned(),
        ),
        (true, "other", false, other.clone()),
        (false, "other", false, other),
    ] {
        let row = format!("{enabled} {attribute}");
        let out = extenddb_engine::handle_update_time_to_live(
            json!({"TableName": TABLE,
                   "TimeToLiveSpecification": {"Enabled": enabled, "AttributeName": attribute}}),
            &ctx,
        )
        .await;
        match out {
            Err(extenddb_core::error::DynamoDbError::ResourceInUseException(m))
                if in_use_answer =>
            {
                assert_eq!(m, text, "{row}");
            }
            Err(extenddb_core::error::DynamoDbError::ValidationException(m)) if !in_use_answer => {
                assert_eq!(m, text, "{row}");
            }
            other => panic!("{row}: {other:?}"),
        }
    }
    drop(ctx);
    let attr: Option<String> = sqlx::query_scalar(
        "SELECT ttl_attribute FROM tables WHERE account_id = $1 AND table_name = $2",
    )
    .bind(ACCOUNT)
    .bind(TABLE)
    .fetch_one(&s.catalog)
    .await
    .expect("read the TTL attribute");
    assert_eq!(attr.as_deref(), Some("ttl"), "no catalog write");

    s.cleanup().await;
}

/// An enable sent right after the DeleteTable mark is served, as the service
/// served one 0.1 to 1.0 s after `DeleteTable` (measured 2026-12-31, six
/// tables). No index is built on the DELETING row, so it reads ENABLING, and a
/// second enable gets `TimeToLive is already enabled`, as on the service. On
/// an ACTIVE table the same ENABLING row answers the "being updated" text:
/// only a DELETING row is checked as ENABLED.
#[tokio::test]
async fn an_enable_in_the_first_moments_of_the_window_is_served() {
    use extenddb_core::error::DynamoDbError;
    if base_conn().is_none() {
        return skip("an_enable_in_the_first_moments_of_the_window_is_served");
    }
    let enable = || {
        json!({"TableName": TABLE,
               "TimeToLiveSpecification": {"Enabled": true, "AttributeName": "ttl"}})
    };
    let s = scratch().await;
    create_table_named(&s, TABLE).await;
    s.engine
        .update_ttl(ACCOUNT, TABLE, "ttl", true)
        .await
        .expect("enable TTL with no index build");
    let ctx = engine_context(&s);
    let err = extenddb_engine::handle_update_time_to_live(enable(), &ctx)
        .await
        .expect_err("an ENABLING ACTIVE table refuses an enable");
    assert!(
        matches!(&err, DynamoDbError::ValidationException(m)
            if m.starts_with("Time to live is being updated for this table.")),
        "ACTIVE, ENABLING: {err:?}"
    );
    drop(ctx);
    s.cleanup().await;

    let s = scratch().await;
    create_table_named(&s, TABLE).await;
    start_deleting(&s).await;
    let ctx = engine_context(&s);
    let out = extenddb_engine::handle_update_time_to_live(enable(), &ctx)
        .await
        .expect("an enable at the mark is served");
    assert_eq!(
        out["TimeToLiveSpecification"],
        json!({"Enabled": true, "AttributeName": "ttl"})
    );
    let err = extenddb_engine::handle_update_time_to_live(enable(), &ctx)
        .await
        .expect_err("a second enable is refused");
    assert!(
        matches!(&err, DynamoDbError::ValidationException(m)
            if m == "TimeToLive is already enabled"),
        "second enable: {err:?}"
    );
    drop(ctx);
    assert_eq!(
        ttl_indexes(&s).await,
        Vec::<String>::new(),
        "no index built"
    );
    assert_eq!(
        status_of(&s.catalog, TABLE).await.as_deref(),
        Some("DELETING")
    );

    s.cleanup().await;
}

/// UpdateTimeToLive on a CREATING table, through the engine handler, gets the
/// service's answers (measured 2026-12-30, two tables each). The enable
/// reaches the storage refusal, the disable the TTL state check. A table less
/// than 2 s old answers both forms as missing. An older one answers the enable
/// `Table <name> is being created` and the disable `TimeToLive is already
/// disabled`. A restore target answers both forms as still in use.
#[tokio::test]
async fn update_ttl_on_a_creating_table_gets_the_service_answers() {
    use extenddb_core::error::DynamoDbError;
    if base_conn().is_none() {
        return skip("update_ttl_on_a_creating_table_gets_the_service_answers");
    }
    let s = scratch().await;
    create_table_named(&s, TABLE).await;
    let set = |sql: &'static str| {
        let catalog = s.catalog.clone();
        async move {
            sqlx::query(sql)
                .bind(ACCOUNT)
                .bind(TABLE)
                .execute(&catalog)
                .await
                .expect(sql);
        }
    };
    let ctx = engine_context(&s);
    let send = |enabled: bool| {
        extenddb_engine::handle_update_time_to_live(
            json!({"TableName": TABLE,
                   "TimeToLiveSpecification": {"Enabled": enabled, "AttributeName": "ttl"}}),
            &ctx,
        )
    };
    let in_use = "Attempt to change a resource which is still in use";
    let created = format!("{in_use}: Table {TABLE} is being created");

    set(
        "UPDATE tables SET table_status = 'CREATING', creation_date_time = now() \
         WHERE account_id = $1 AND table_name = $2",
    )
    .await;
    for enabled in [true, false] {
        let err = send(enabled).await.expect_err("refused while CREATING");
        assert!(
            matches!(&err, DynamoDbError::ResourceNotFoundException(_)),
            "new, Enabled {enabled}: {err:?}"
        );
    }

    set(
        "UPDATE tables SET creation_date_time = now() - interval '10 seconds' \
         WHERE account_id = $1 AND table_name = $2",
    )
    .await;
    let err = send(true).await.expect_err("enable refused while CREATING");
    assert!(
        matches!(&err, DynamoDbError::ResourceInUseException(m) if *m == created),
        "old, enable: {err:?}"
    );
    let err = send(false)
        .await
        .expect_err("disable refused while CREATING");
    assert!(
        matches!(&err, DynamoDbError::ValidationException(m)
            if m == "TimeToLive is already disabled"),
        "old, disable: {err:?}"
    );

    set(
        "INSERT INTO table_restores (table_id, source_backup_arn, source_table_arn, \
         restore_date_time, status, kind, owner_generation, heartbeat_at) \
         SELECT table_id, 'arn:b', 'arn:t', now(), 'RUNNING', 'manifest', 1, now() FROM tables \
         WHERE account_id = $1 AND table_name = $2",
    )
    .await;
    for enabled in [true, false] {
        let err = send(enabled).await.expect_err("refused while restoring");
        assert!(
            matches!(&err, DynamoDbError::ResourceInUseException(m) if m == in_use),
            "restore target, Enabled {enabled}: {err:?}"
        );
    }
    drop(ctx);
    assert_eq!(
        status_of(&s.catalog, TABLE).await.as_deref(),
        Some("CREATING")
    );

    s.cleanup().await;
}

/// A disable whose status read after the write fails still drops the TTL
/// index of the ACTIVE table: skipping it, as an enable skips its index
/// work, left the index on the table. The read fails because
/// `table_restores`, which `describe_table` reads and the TTL write does not,
/// is renamed for the call.
#[tokio::test]
async fn a_failed_status_read_after_a_disable_still_drops_the_index() {
    if base_conn().is_none() {
        return skip("a_failed_status_read_after_a_disable_still_drops_the_index");
    }
    let s = scratch().await;
    table_with_a_ttl_index(&s).await;
    sqlx::query("ALTER TABLE table_restores RENAME TO table_restores_hidden")
        .execute(&s.catalog)
        .await
        .expect("hide table_restores");

    let ctx = engine_context(&s);
    let out = extenddb_engine::handle_update_time_to_live(disable_ttl(), &ctx).await;
    drop(ctx);
    sqlx::query("ALTER TABLE table_restores_hidden RENAME TO table_restores")
        .execute(&s.catalog)
        .await
        .expect("restore table_restores");
    let out = out.expect("UpdateTimeToLive disable with a failed status read");
    assert_eq!(
        out["TimeToLiveSpecification"],
        json!({"Enabled": false, "AttributeName": "ttl"})
    );
    assert_eq!(ttl_indexes(&s).await, Vec::<String>::new(), "the drop ran");
    assert_eq!(
        status_of(&s.catalog, TABLE).await.as_deref(),
        Some("ACTIVE")
    );

    s.cleanup().await;
}

/// A DELETING mark that commits while the handler's UpdateTimeToLive write
/// waits for the row lock is seen by the handler's status read, which comes
/// after the write, so the disable sends no DROP INDEX. The test holds the
/// row with `SELECT ... FOR UPDATE`, as the control-plane pass holds a due
/// DELETING row, sends the disable, waits until the handler's UPDATE waits for
/// that lock, then marks the row DELETING and commits. A status read made
/// before the write would have read ACTIVE and dropped the index.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mark_committed_during_the_ttl_write_sends_no_drop_index() {
    if base_conn().is_none() {
        return skip("a_mark_committed_during_the_ttl_write_sends_no_drop_index");
    }
    let s = scratch().await;
    let built = table_with_a_ttl_index(&s).await;

    let mut holder = s.catalog.begin().await.expect("begin the row lock holder");
    sqlx::query("SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2 FOR UPDATE")
        .bind(ACCOUNT)
        .bind(TABLE)
        .fetch_one(&mut *holder)
        .await
        .expect("lock the catalog row");

    let ctx = engine_context(&s);
    let disable = tokio::spawn(async move {
        extenddb_engine::handle_update_time_to_live(disable_ttl(), &ctx).await
    });
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
             AND wait_event_type = 'Lock' AND query LIKE 'UPDATE tables SET ttl_attribute%'",
        )
        .fetch_one(&s.catalog)
        .await
        .expect("read pg_stat_activity");
        if waiting == 1 {
            break;
        }
        assert!(
            Instant::now() < deadline && !disable.is_finished(),
            "the handler's TTL write never waited for the row lock"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    sqlx::query(
        "UPDATE tables SET table_status = 'DELETING' WHERE account_id = $1 AND table_name = $2",
    )
    .bind(ACCOUNT)
    .bind(TABLE)
    .execute(&mut *holder)
    .await
    .expect("mark the row DELETING");
    holder.commit().await.expect("commit the mark");

    let out = disable
        .await
        .expect("the handler task")
        .expect("UpdateTimeToLive disable");
    assert_eq!(
        out["TimeToLiveSpecification"],
        json!({"Enabled": false, "AttributeName": "ttl"})
    );
    assert_disabled_without_drop_index(&s, &built).await;

    s.cleanup().await;
}

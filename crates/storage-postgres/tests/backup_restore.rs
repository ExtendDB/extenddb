// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! Storage-level tests for PostgreSQL backup restore.
//!
//! The wire suite (`tests/test_backup_restore_fidelity.py`) checks round trips
//! on every backend. Two cases are only reachable here, because they need a
//! `backup_items` row the current binary would not write:
//!
//! - a backup written before the sort-key fix, whose rows carry the item with
//!   `sk` NULL, must restore with its sort keys (they are read from the item);
//! - a backup whose copy fails part-way must not leave the target table
//!   behind in CREATING, where nothing would ever move it on and its name
//!   would stay taken;
//! - a backup with two rows for one key must fail rather than collapse them;
//! - a backup of a multi-part key table (a preview gated by
//!   `enable_multipart_keys`) must be refused, not restored wrongly;
//! - the reconciler's duties on a dead or failed restore, which need a crash
//!   to reach through the server and are driven here through the
//!   `BackupCatalog` methods the reconciler calls.
//!
//! Each test builds a throwaway catalog and data database and drops them when
//! it ends, passing or failing. The tests run one at a time: each opens its
//! own pools, and running them all at once can exhaust the server's
//! connection limit. Requires `EXTENDDB_TEST_PG_CONNECTION_STRING` (a base URL with no database
//! component); without it every test reports a skip and passes.

use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{
    AttributeDefinition, BillingMode, CreateTableInput, DescribeTableInput, Item, KeySchemaElement,
    KeyType, ScalarAttributeType, TableDescription, TableKeyInfo, TableStatus,
};
use extenddb_core::validation::validate_create_table;
use extenddb_storage::error::StorageError;
use extenddb_storage::migrations::Runner;
use extenddb_storage::{
    DataEngine, JobPermit, LegacyBackupReader, ReadOptions, RestoreRequest, RestoreTableOverrides,
    TableEngine,
};
use extenddb_storage_postgres::migrations::{PostgresMigrations, PostgresTarget};
use extenddb_storage_postgres::{PostgresConfig, PostgresEngine};
use futures::FutureExt;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

const ACCOUNT: &str = "123456789012";
/// A second account, for the cross-account checks.
const OTHER_ACCOUNT: &str = "210987654321";
const REGION: &str = "us-east-1";
use extenddb_storage_postgres::RESTORE_LOCK_SEED;

mod migrations_support;

/// A catalog database and a separate data database, the layout `extenddb
/// init` creates. They must be separate here: the catalog schema carries a
/// legacy `stream_shards` table with a foreign key to `tables`, which would
/// shadow the data schema's table if both were applied to one database.
struct Scratch {
    engine: PostgresEngine,
    /// The data database.
    db: PgPool,
    catalog: PgPool,
    admin: PgPool,
    /// The catalog's URL, for a second engine on the same catalog.
    catalog_url: String,
    db_names: [String; 2],
    _guard: DbGuard,
    _serial: tokio::sync::MutexGuard<'static, ()>,
}

/// Drops the scratch databases if the test panics, from the moment they are
/// created, including during setup.
struct DbGuard {
    names: Vec<String>,
}

/// One test at a time; see the module comment.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

impl Scratch {
    /// Close the pools and drop the scratch databases. Also run, on a fresh
    /// runtime, if a test panics before calling it.
    async fn cleanup(self) {
        self.db.close().await;
        self.catalog.close().await;
        drop_databases(&self.admin, &self.db_names).await;
        self.admin.close().await;
    }
}

async fn drop_databases(admin: &PgPool, names: &[String]) {
    for name in names {
        let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)"
        )))
        .execute(admin)
        .await;
    }
}

impl Drop for DbGuard {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            return;
        }
        // A failed test: drop its databases on a separate thread and runtime,
        // since the test's own runtime is unwinding.
        let (Some(base), names) = (base_conn(), self.names.clone()) else {
            return;
        };
        let _ = std::thread::spawn(move || {
            let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            rt.block_on(async {
                if let Ok(admin) = PgPoolOptions::new()
                    .max_connections(1)
                    .connect(&format!("{base}/postgres"))
                    .await
                {
                    drop_databases(&admin, &names).await;
                    admin.close().await;
                }
            });
        })
        .join();
    }
}

/// The server's base URL, or `None` to skip. With `EXTENDDB_TEST_PG_REQUIRED`
/// set to any value but `0`, a job that must reach a server fails here
/// instead.
fn base_conn() -> Option<String> {
    let conn = std::env::var("EXTENDDB_TEST_PG_CONNECTION_STRING").unwrap_or_default();
    if conn.trim().is_empty() {
        let required =
            std::env::var("EXTENDDB_TEST_PG_REQUIRED").is_ok_and(|v| !v.is_empty() && v != "0");
        assert!(
            !required,
            "EXTENDDB_TEST_PG_CONNECTION_STRING is not set, and EXTENDDB_TEST_PG_REQUIRED says \
             this job must reach a PostgreSQL server"
        );
        return None;
    }
    Some(conn.trim_end_matches('/').to_owned())
}

async fn connect(url: &str) -> PgPool {
    PgPoolOptions::new()
        .max_connections(2)
        .connect(url)
        .await
        .expect("connect to a scratch database")
}

async fn scratch() -> Scratch {
    scratch_with_pool(4).await
}

async fn scratch_with_pool(pool_size: u32) -> Scratch {
    let serial = SERIAL.lock().await;
    let base = base_conn().expect("caller checks base_conn() first");
    let stem = format!("eddb_bkup_{}", uuid::Uuid::new_v4().simple())[..24].to_owned();
    let (catalog_name, data_name) = (format!("{stem}_c"), format!("{stem}_d"));
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&format!("{base}/postgres"))
        .await
        .expect("connect to the postgres maintenance database");
    let guard = DbGuard {
        names: vec![catalog_name.clone(), data_name.clone()],
    };
    for name in [&catalog_name, &data_name] {
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{name}\"")))
            .execute(&admin)
            .await
            .expect("create a scratch database");
    }
    let catalog_url = format!("{base}/{catalog_name}");
    let data_url = format!("{base}/{data_name}");
    // A fresh install, migrated by the runner as `init` does.
    let target = PostgresTarget::new(catalog_url.parse().expect("a postgres URL"), &data_name)
        .with_data_connection_row(&data_url);
    let runner = PostgresMigrations::open_unlocked(&target)
        .await
        .expect("open the migration runner");
    Runner::new(&runner, "test")
        .migrate()
        .await
        .expect("migrate the scratch databases");
    runner.close().await;
    let catalog = connect(&catalog_url).await;
    let db = connect(&data_url).await;
    for key in ["control_plane_delay_seconds", "index_propagation_delay_ms"] {
        // Zero: no control-plane delay, and synchronous index propagation,
        // as no queue worker runs here.
        sqlx::query(
            "INSERT INTO settings (key, value) VALUES ($1, '0') \
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        )
        .bind(key)
        .execute(&catalog)
        .await
        .expect("set a delay to zero");
    }
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('data_database_connection_string', $1) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .bind(&data_url)
    .execute(&catalog)
    .await
    .expect("point the catalog at the data database");
    for (account, suffix) in [(ACCOUNT, "a"), (OTHER_ACCOUNT, "b")] {
        sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES ($1, $2)")
            .bind(account)
            .bind(format!("acct-{stem}-{suffix}"))
            .execute(&catalog)
            .await
            .expect("seed the account row");
    }
    let engine = PostgresEngine::new(
        &PostgresConfig {
            connection_string: catalog_url.clone(),
            pool_size,
            max_item_size_bytes: 400_000,
        },
        REGION,
    )
    .await
    .expect("open a PostgresEngine on the scratch databases");
    Scratch {
        engine,
        db,
        catalog,
        admin,
        catalog_url,
        db_names: [catalog_name, data_name],
        _guard: guard,
        _serial: serial,
    }
}

fn composite_table(name: &str) -> CreateTableInput {
    let key = |name: &str, key_type| KeySchemaElement {
        attribute_name: name.to_owned(),
        key_type,
    };
    let attr = |name: &str, attribute_type| AttributeDefinition {
        attribute_name: name.to_owned(),
        attribute_type,
    };
    CreateTableInput {
        table_name: name.to_owned(),
        key_schema: vec![key("pk", KeyType::Hash), key("sk", KeyType::Range)],
        attribute_definitions: vec![
            attr("pk", ScalarAttributeType::S),
            attr("sk", ScalarAttributeType::N),
        ],
        billing_mode: Some(BillingMode::PayPerRequest),
        ..Default::default()
    }
}

/// A backup of an empty composite-key table, then `rows` written straight
/// into `backup_items` in the pre-fix shape: `sk` NULL, the item in
/// `item_data`.
async fn legacy_backup(s: &Scratch, source: &str, rows: &[serde_json::Value]) -> String {
    legacy_backup_of(s, composite_table(source), rows).await
}

async fn legacy_backup_of(
    s: &Scratch,
    source: CreateTableInput,
    rows: &[serde_json::Value],
) -> String {
    let source_name = source.table_name.clone();
    s.engine
        .create_table(ACCOUNT, source)
        .await
        .expect("create the source table");
    let backup = s
        .engine
        .create(ACCOUNT, &source_name, "legacy", JobPermit::detached())
        .await
        .expect("back up the empty source");
    for item in rows {
        sqlx::query(
            "INSERT INTO backup_items (backup_arn, pk, sk, item_data) VALUES ($1, $2, NULL, $3)",
        )
        .bind(&backup.backup_arn)
        .bind(item["pk"]["S"].as_str().unwrap_or("x"))
        .bind(item)
        .execute(&s.catalog)
        .await
        .expect("write a legacy backup row");
    }
    backup.backup_arn
}

async fn table_status(s: &Scratch, name: &str) -> Option<String> {
    sqlx::query_scalar("SELECT table_status FROM tables WHERE account_id = $1 AND table_name = $2")
        .bind(ACCOUNT)
        .bind(name)
        .fetch_optional(&s.catalog)
        .await
        .expect("read the table status")
}

async fn table_status_in(s: &Scratch, account: &str, name: &str) -> Option<String> {
    sqlx::query_scalar("SELECT table_status FROM tables WHERE account_id = $1 AND table_name = $2")
        .bind(account)
        .bind(name)
        .fetch_optional(&s.catalog)
        .await
        .expect("read the table status")
}

/// The ARN of a backup that does not exist, with a well-formed id: `arn`
/// with its last hex digit changed.
fn flip_last_hex(arn: &str) -> String {
    let (head, last) = arn.split_at(arn.len() - 1);
    format!("{head}{}", if last == "0" { "1" } else { "0" })
}

/// What the engine does before it calls storage (CONTRACT section 5, steps
/// 4-7): resolve the backup, run the refusals, build the input with no
/// overrides, and validate it as CreateTable would.
async fn restore_request(
    s: &Scratch,
    account: &str,
    target: &str,
    backup_arn: &str,
) -> Result<RestoreRequest, StorageError> {
    let source = s.engine.restore_source(account, backup_arn).await?;
    source.ensure_restorable()?;
    let input = source.restore_input(target, &RestoreTableOverrides::default());
    validate_create_table(&input, &LimitsConfig::default())
        .map_err(|e| StorageError::Validation(format!("{e:?}")))?;
    Ok(RestoreRequest {
        backup_arn: backup_arn.to_owned(),
        source_table_arn: source.source_table_arn.clone(),
        restore_date_time: source.backup_creation_date_time,
        input,
    })
}

/// Register a restore and return the backend's response, which comes back
/// once the CREATING target is registered, before its copy finishes.
async fn start_restore_in(
    s: &Scratch,
    account: &str,
    target: &str,
    backup_arn: &str,
) -> Result<TableDescription, StorageError> {
    let request = restore_request(s, account, target, backup_arn).await?;
    let desc = s
        .engine
        .restore(account, request, JobPermit::detached())
        .await?;
    assert_eq!(
        desc.table_status,
        TableStatus::Creating,
        "a restore responds CREATING"
    );
    Ok(desc)
}

async fn start_restore(
    s: &Scratch,
    target: &str,
    backup_arn: &str,
) -> Result<TableDescription, StorageError> {
    start_restore_in(s, ACCOUNT, target, backup_arn).await
}

/// Poll the catalog until `name` is neither CREATING nor DELETING (the
/// detached copy finished, or its failure path finished removing the target),
/// and return its status then (None: removed).
async fn settled_status_in(s: &Scratch, account: &str, name: &str) -> Option<String> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(90);
    loop {
        let status = table_status_in(s, account, name).await;
        if !matches!(status.as_deref(), Some("CREATING" | "DELETING")) {
            return status;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "restore target {name} still {status:?} after 90 s"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

async fn settled_status(s: &Scratch, name: &str) -> Option<String> {
    settled_status_in(s, ACCOUNT, name).await
}

/// Start a restore and wait for its detached copy to finish; returns the
/// CREATING response.
async fn restore(
    s: &Scratch,
    target: &str,
    backup_arn: &str,
) -> Result<TableDescription, StorageError> {
    let desc = start_restore(s, target, backup_arn).await?;
    settled_status(s, target).await;
    Ok(desc)
}

/// Hold `backup_items` ACCESS EXCLUSIVE: a restore's copy blocks on its first
/// read of the backup's items, after the target is registered. Commit the
/// returned transaction to let it go on.
async fn gate_copies(s: &Scratch) -> sqlx::Transaction<'static, sqlx::Postgres> {
    let mut gate = s.catalog.begin().await.expect("begin item-copy gate");
    sqlx::query("LOCK TABLE backup_items IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *gate)
        .await
        .expect("pause restores in their item copy");
    gate
}

/// How many sessions are waiting on the `backup_items` gate.
async fn copies_waiting(s: &Scratch) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM pg_locks WHERE relation = 'backup_items'::regclass AND NOT granted",
    )
    .fetch_one(&s.catalog)
    .await
    .expect("count blocked copies")
}

/// Wait until `n` copies are blocked on the gate.
async fn await_copies_waiting(s: &Scratch, n: i64) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    while copies_waiting(s).await < n {
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected {n} restore copies blocked on the gate, saw {}",
            copies_waiting(s).await
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// The backend pid holding the restore lock for `account`/`table`, if any.
async fn restore_lock_holder(s: &Scratch, account: &str, table: &str) -> Option<i32> {
    advisory_lock_holder(s, &format!("{account}/{table}")).await
}

/// The backend pid holding the claim lock of backup `backup_id`
/// (`backup:<id>` under the shared seed), if any.
async fn backup_lock_holder(s: &Scratch, backup_id: &str) -> Option<i32> {
    advisory_lock_holder(s, &format!("backup:{backup_id}")).await
}

/// The backend pid holding the advisory lock `hashtextextended(key,
/// RESTORE_LOCK_SEED)` on the catalog database, if any.
async fn advisory_lock_holder(s: &Scratch, key: &str) -> Option<i32> {
    sqlx::query_scalar(
        "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND granted \
         AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
         AND ((classid::bigint << 32) | objid::bigint) = hashtextextended($1, $2)",
    )
    .bind(key)
    .bind(RESTORE_LOCK_SEED)
    .fetch_optional(&s.catalog)
    .await
    .expect("find the advisory lock holder")
}

/// Rows of `table_restores` for a target: (source backup ARN, source table
/// ARN, restore time as epoch seconds).
async fn registration(s: &Scratch, table_id: &str) -> Option<(String, String, f64)> {
    sqlx::query_as(
        "SELECT source_backup_arn, source_table_arn, \
         EXTRACT(EPOCH FROM restore_date_time)::FLOAT8 FROM table_restores WHERE table_id = $1",
    )
    .bind(table_id)
    .fetch_optional(&s.catalog)
    .await
    .expect("read table_restores")
}

/// Data tables (`_ddb_*`) in the data database.
async fn data_table_count(s: &Scratch) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tablename LIKE '\\_ddb\\_%'",
    )
    .fetch_one(&s.db)
    .await
    .expect("count data tables")
}

#[tokio::test]
async fn legacy_composite_backup_restores_with_sort_keys() {
    if base_conn().is_none() {
        eprintln!("SKIP legacy_composite_backup_restores_with_sort_keys: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    let rows: Vec<serde_json::Value> = (0..12)
        .map(|i| {
            serde_json::json!({
                "pk": {"S": format!("p{}", i % 3)},
                "sk": {"N": format!("{}", i * 10 - 50)},
                "v": {"S": format!("value-{i}")},
            })
        })
        .collect();
    let arn = legacy_backup(&s, "legacy_src", &rows).await;

    restore(&s, "legacy_dst", &arn)
        .await
        .expect("restore a pre-fix backup");
    assert_eq!(
        table_status(&s, "legacy_dst").await.as_deref(),
        Some("ACTIVE")
    );

    let desc = s
        .engine
        .describe_table(
            ACCOUNT,
            DescribeTableInput {
                table_name: "legacy_dst".to_owned(),
            },
        )
        .await
        .expect("describe the restored table");
    // 0 and 0 at ACTIVE, as the service reports a restored table; the
    // items are counted below from the data table.
    assert_eq!((desc.item_count, desc.table_size_bytes), (0, 0));
    assert_eq!(data_rows(&s, &desc.table_id).await, 12);
    let key_info = TableKeyInfo {
        table_name: "legacy_dst".to_owned(),
        account_id: ACCOUNT.to_owned(),
        table_id: desc.table_id.clone(),
        key_schema: desc.key_schema.clone(),
        base_key_schema: desc.key_schema.clone(),
        attribute_definitions: desc.attribute_definitions.clone(),
        ..Default::default()
    };

    // Every row is addressable by its full key, so the sort key landed in its
    // typed column rather than being dropped.
    for row in &rows {
        let item: Item = serde_json::from_value(row.clone()).expect("item from json");
        let key: Item = item
            .iter()
            .filter(|(k, _)| *k == "pk" || *k == "sk")
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let got = s
            .engine
            .get_item(&key_info, &key, ReadOptions::default())
            .await
            .expect("point read");
        assert_eq!(got.as_ref(), Some(&item));
    }

    s.cleanup().await;
}

#[tokio::test]
async fn failed_restore_removes_the_partial_table() {
    if base_conn().is_none() {
        eprintln!("SKIP failed_restore_removes_the_partial_table: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    let rows = vec![
        serde_json::json!({"pk": {"S": "a"}, "sk": {"N": "1"}}),
        // No sort key: the copy cannot place this item.
        serde_json::json!({"pk": {"S": "b"}}),
    ];
    let arn = legacy_backup(&s, "broken_src", &rows).await;
    // A non-zero control-plane delay sends an ordinary DeleteTable through
    // DELETING; cleanup of a failed restore must not depend on that.
    sqlx::query("UPDATE settings SET value = '5' WHERE key = 'control_plane_delay_seconds'")
        .execute(&s.catalog)
        .await
        .expect("set a non-zero control-plane delay");

    // The failure is in the detached copy, so the request itself succeeds:
    // the target is registered and reported CREATING.
    let desc = start_restore(&s, "broken_dst", &arn)
        .await
        .expect("registration succeeds; the copy is what fails");
    assert_eq!(
        settled_status(&s, "broken_dst").await,
        None,
        "a backup row without its sort key cannot restore; the copy removes the target"
    );

    // Neither CREATING, DELETING, nor half-filled: the target, its
    // registration, and its data table are gone and the name is free.
    assert_eq!(registration(&s, &desc.table_id).await, None);
    assert_eq!(
        data_table_count(&s).await,
        1,
        "only the source table's data table remains"
    );
    s.engine
        .create_table(ACCOUNT, composite_table("broken_dst"))
        .await
        .expect("the target name is free again");

    s.cleanup().await;
}

#[tokio::test]
async fn duplicate_backup_rows_fail_the_restore() {
    if base_conn().is_none() {
        eprintln!("SKIP duplicate_backup_rows_fail_the_restore: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    // 1 and 1.0 are one N key value: a backup carrying both is corrupt, and
    // the restore must say so rather than keep one and report two.
    let rows = vec![
        serde_json::json!({"pk": {"S": "a"}, "sk": {"N": "1"}, "v": {"S": "first"}}),
        serde_json::json!({"pk": {"S": "a"}, "sk": {"N": "1.0"}, "v": {"S": "second"}}),
    ];
    let arn = legacy_backup(&s, "dup_src", &rows).await;
    start_restore(&s, "dup_dst", &arn)
        .await
        .expect("registration succeeds; the copy is what fails");
    assert_eq!(
        settled_status(&s, "dup_dst").await,
        None,
        "two rows for one key cannot restore"
    );
    assert_eq!(data_table_count(&s).await, 1);
    s.cleanup().await;
}

#[tokio::test]
async fn multipart_key_backup_is_refused() {
    if base_conn().is_none() {
        eprintln!("SKIP multipart_key_backup_is_refused: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    let key = |name: &str, key_type| KeySchemaElement {
        attribute_name: name.to_owned(),
        key_type,
    };
    let attr = |name: &str, attribute_type| AttributeDefinition {
        attribute_name: name.to_owned(),
        attribute_type,
    };
    let input = CreateTableInput {
        table_name: "multi_src".to_owned(),
        key_schema: vec![
            key("h1", KeyType::Hash),
            key("h2", KeyType::Hash),
            key("r1", KeyType::Range),
        ],
        attribute_definitions: vec![
            attr("h1", ScalarAttributeType::S),
            attr("h2", ScalarAttributeType::N),
            attr("r1", ScalarAttributeType::S),
        ],
        billing_mode: Some(BillingMode::PayPerRequest),
        ..Default::default()
    };
    let rows = vec![serde_json::json!({"h1": {"S": "a"}, "h2": {"N": "1"}, "r1": {"S": "x"}})];
    let arn = legacy_backup_of(&s, input, &rows).await;
    // Multi-part base keys are a preview the item paths address only by their
    // first parts, so no restore of one can be right; it must refuse, before
    // creating anything. The refusal is the engine's (ensure_restorable, run
    // by the helper as the engine runs it); this pins that the PostgreSQL
    // restore source carries the key schema it needs to refuse.
    let err = start_restore(&s, "multi_dst", &arn)
        .await
        .expect_err("a multi-part key backup is refused");
    assert!(matches!(err, StorageError::Unsupported(_)), "{err:?}");
    assert_eq!(table_status(&s, "multi_dst").await, None);
    s.cleanup().await;
}

/// A provisioned (pk S, sk N) table with one GSI and one LSI, holding 30
/// items, some of them outside each index.
async fn indexed_source(s: &Scratch, name: &str) -> String {
    indexed_source_with(s, name, 30).await
}

/// [`indexed_source`] with `items` items written through PutItem.
async fn indexed_source_with(s: &Scratch, name: &str, items: usize) -> String {
    let input: CreateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": name,
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "N"},
            {"AttributeName": "g", "AttributeType": "S"},
            {"AttributeName": "l", "AttributeType": "S"}
        ],
        "BillingMode": "PROVISIONED",
        "ProvisionedThroughput": {"ReadCapacityUnits": 7, "WriteCapacityUnits": 9},
        "GlobalSecondaryIndexes": [{
            "IndexName": "gix",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "KEYS_ONLY"},
            "ProvisionedThroughput": {"ReadCapacityUnits": 3, "WriteCapacityUnits": 4}
        }],
        "LocalSecondaryIndexes": [{
            "IndexName": "lix",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "l", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "ALL"}
        }]
    }))
    .expect("input");
    let desc = s
        .engine
        .create_table(ACCOUNT, input)
        .await
        .expect("create the source table");
    put_indexed_items(s, name, &desc, items).await;
    desc.table_id
}

/// Write `items` items through PutItem into the table `indexed_source`
/// created (`desc` its description): every item has `pk` and `sk`, every
/// second one `g` (the GSI's key), every third one `l` (the LSI's).
async fn put_indexed_items(s: &Scratch, name: &str, desc: &TableDescription, items: usize) {
    let key_info = TableKeyInfo {
        table_name: name.to_owned(),
        account_id: ACCOUNT.to_owned(),
        table_id: desc.table_id.clone(),
        key_schema: desc.key_schema.clone(),
        base_key_schema: desc.key_schema.clone(),
        attribute_definitions: desc.attribute_definitions.clone(),
        ..Default::default()
    };
    for i in 0..items {
        let mut item =
            serde_json::json!({"pk": {"S": format!("p{}", i % 3)}, "sk": {"N": i.to_string()}});
        if i % 2 == 0 {
            item["g"] = serde_json::json!({"S": format!("g{}", i % 4)});
        }
        if i % 3 == 0 {
            item["l"] = serde_json::json!({"S": format!("l{i}")});
        }
        let item: Item = serde_json::from_value(item).expect("item");
        s.engine
            .put_item(
                &key_info,
                item,
                false,
                None,
                &extenddb_core::expression::ExpressionMaps::default(),
                None,
            )
            .await
            .expect("put");
    }
}

/// `(index_name, index_id)` of a table's secondary indexes, by name.
async fn index_ids(s: &Scratch, table_id: &str) -> Vec<(String, String)> {
    sqlx::query_as(
        "SELECT index_name, index_id FROM indexes WHERE table_id = $1 ORDER BY index_name",
    )
    .bind(table_id)
    .fetch_all(&s.catalog)
    .await
    .expect("read indexes")
}

async fn data_rows(s: &Scratch, physical_id: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM \"_ddb_{physical_id}\""
    )))
    .fetch_one(&s.db)
    .await
    .expect("count rows")
}

async fn data_table_exists(s: &Scratch, physical_id: &str) -> bool {
    sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(format!("public.\"_ddb_{physical_id}\""))
        .fetch_one(&s.db)
        .await
        .expect("regclass")
}

async fn table_id_of(s: &Scratch, name: &str) -> Option<String> {
    sqlx::query_scalar("SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2")
        .bind(ACCOUNT)
        .bind(name)
        .fetch_optional(&s.catalog)
        .await
        .expect("table id")
}

/// Create a one-row source and return its id and quoted physical table name.
async fn snapshot_source(s: &Scratch, name: &str) -> (String, String) {
    let input = CreateTableInput {
        table_name: name.to_owned(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "pk".to_owned(),
            key_type: KeyType::Hash,
        }],
        attribute_definitions: vec![AttributeDefinition {
            attribute_name: "pk".to_owned(),
            attribute_type: ScalarAttributeType::S,
        }],
        billing_mode: Some(BillingMode::PayPerRequest),
        ..Default::default()
    };
    let desc = s
        .engine
        .create_table(ACCOUNT, input)
        .await
        .expect("create snapshot source");
    let table = format!("\"_ddb_{}\"", desc.table_id);
    insert_snapshot_item(&s.db, &table, "before").await;
    (desc.table_id, table)
}

async fn insert_snapshot_item(db: &PgPool, table: &str, key: &str) {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {table} (pk, item_data) VALUES ($1, $2)"
    )))
    .bind(key)
    .bind(serde_json::json!({"pk": {"S": key}}))
    .execute(db)
    .await
    .expect("insert snapshot item");
}

async fn snapshot_row_count(db: &PgPool, table: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT count(*) FROM {table}")))
        .fetch_one(db)
        .await
        .expect("count snapshot rows")
}

#[tokio::test]
async fn restore_recreates_indexes_and_throughput() {
    if base_conn().is_none() {
        eprintln!("SKIP restore_recreates_indexes_and_throughput: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    let src = indexed_source(&s, "idx_src").await;
    let backup = s
        .engine
        .create(ACCOUNT, "idx_src", "b", JobPermit::detached())
        .await
        .expect("backup");
    let desc = restore(&s, "idx_dst", &backup.backup_arn)
        .await
        .expect("restore");
    assert_eq!(table_status(&s, "idx_dst").await.as_deref(), Some("ACTIVE"));

    let restored = s
        .engine
        .describe_table(
            ACCOUNT,
            DescribeTableInput {
                table_name: "idx_dst".to_owned(),
            },
        )
        .await
        .expect("describe");
    let pt = restored.provisioned_throughput;
    assert_eq!((pt.read_capacity_units, pt.write_capacity_units), (7, 9));
    let gsis = restored.global_secondary_indexes.expect("gsis");
    assert_eq!(gsis.len(), 1);
    let gpt = gsis[0]
        .provisioned_throughput
        .as_ref()
        .expect("gsi throughput");
    assert_eq!((gpt.read_capacity_units, gpt.write_capacity_units), (3, 4));
    assert_eq!(restored.local_secondary_indexes.map(|l| l.len()), Some(1));

    // Each index holds exactly the rows the source's does.
    let src_idx = index_ids(&s, &src).await;
    let dst_idx = index_ids(&s, &desc.table_id).await;
    assert_eq!(
        dst_idx.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(),
        ["gix", "lix"]
    );
    for ((_, a), (_, b)) in src_idx.iter().zip(&dst_idx) {
        let want = data_rows(&s, a).await;
        assert!(want > 0);
        assert_eq!(data_rows(&s, b).await, want);
    }
    assert_eq!(data_rows(&s, &desc.table_id).await, 30);
    s.cleanup().await;
}

/// The reconciler's duty for a legacy restore whose owner died: a RUNNING
/// job record is dead once its heartbeat is older than the stale window on
/// the catalog's clock, whatever the table's age and whether or not the
/// advisory lock is free; a stale record is marked FAILED and its target
/// removed through `remove_restore_target`, with its data and index tables;
/// a fresh record, and a record that is no longer RUNNING, are left alone.
#[tokio::test]
async fn abandoned_restore_is_removed_only_when_its_heartbeat_is_stale() {
    use extenddb_storage::BackupCatalog;
    use extenddb_storage::backup_catalog::{RestoreKind, RestoreTargetKey};
    if base_conn().is_none() {
        eprintln!(
            "SKIP abandoned_restore_is_removed_only_when_its_heartbeat_is_stale: no PostgreSQL"
        );
        return;
    }
    let stale = std::time::Duration::from_secs(300);
    let s = scratch().await;
    indexed_source(&s, "ab_src").await;
    let backup = s
        .engine
        .create(ACCOUNT, "ab_src", "b", JobPermit::detached())
        .await
        .expect("backup");
    let desc = restore(&s, "ab_dst", &backup.backup_arn)
        .await
        .expect("restore");
    assert_eq!(table_status(&s, "ab_dst").await.as_deref(), Some("ACTIVE"));
    assert_eq!(
        job_status(&s, &desc.table_id).await.as_deref(),
        Some("DONE"),
        "a finished restore's record is DONE"
    );
    let indexes = index_ids(&s, &desc.table_id).await;
    let key = RestoreTargetKey {
        account_id: ACCOUNT.to_owned(),
        table_name: "ab_dst".to_owned(),
        table_id: desc.table_id.clone(),
    };

    // The state a process killed mid-copy leaves: the target CREATING with no
    // scheduled transition, its job record RUNNING with a heartbeat `age`
    // old, some of its copy's batches committed.
    let crash = |age: &'static str| {
        let catalog = s.catalog.clone();
        let id = desc.table_id.clone();
        async move {
            sqlx::query(
                "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL \
                 WHERE table_id = $1",
            )
            .bind(&id)
            .execute(&catalog)
            .await
            .expect("simulate a crash");
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE table_restores SET status = 'RUNNING', completed_at = NULL, \
                 heartbeat_at = NOW() - INTERVAL '{age}' WHERE table_id = $1"
            )))
            .bind(&id)
            .execute(&catalog)
            .await
            .expect("age the heartbeat");
        }
    };

    // A fresh heartbeat: a live restore, here or on another instance, even
    // though the table itself is old.
    crash("1 second").await;
    sqlx::query("UPDATE tables SET creation_date_time = NOW() - INTERVAL '10 minutes'")
        .execute(&s.catalog)
        .await
        .expect("age every table");
    assert!(
        s.engine
            .list_dead_restore_jobs(stale)
            .await
            .expect("list")
            .is_empty()
    );
    assert_eq!(
        table_status(&s, "ab_dst").await.as_deref(),
        Some("CREATING")
    );

    // A stale heartbeat: dead, whether or not its lock session is still
    // around (a free lock shows the session ended, not that the process did,
    // and the record's heartbeat is what the reconciler waits on).
    crash("10 minutes").await;
    let dead = s.engine.list_dead_restore_jobs(stale).await.expect("list");
    assert_eq!(dead.len(), 1, "{dead:?}");
    assert_eq!(dead[0].target, key);
    assert_eq!(dead[0].kind, RestoreKind::Legacy);
    assert_eq!(dead[0].source_backup_arn, backup.backup_arn);
    assert!(
        s.engine
            .fail_restore_job(
                &key,
                dead[0].owner_generation,
                dead[0].heartbeat_at,
                "owner dead"
            )
            .await
            .expect("fail")
    );
    assert_eq!(
        job_status(&s, &desc.table_id).await.as_deref(),
        Some("FAILED")
    );
    assert!(
        !s.engine
            .fail_restore_job(
                &key,
                dead[0].owner_generation,
                dead[0].heartbeat_at,
                "owner dead"
            )
            .await
            .expect("fail again"),
        "a record that is no longer RUNNING is not written twice"
    );
    assert!(s.engine.remove_restore_target(&key).await.expect("remove"));
    assert_eq!(table_status(&s, "ab_dst").await, None);
    assert!(!data_table_exists(&s, &desc.table_id).await);
    for (_, id) in &indexes {
        assert!(
            !data_table_exists(&s, id).await,
            "index table {id} left behind"
        );
    }
    assert!(
        !s.engine
            .remove_restore_target(&key)
            .await
            .expect("remove again"),
        "a removed target is removed once"
    );

    // An ACTIVE table is never a candidate, the name is free again, and a
    // key with the wrong table id (a table re-created under the name) does
    // not remove the new table.
    let again = restore(&s, "ab_dst", &backup.backup_arn)
        .await
        .expect("restore again");
    assert_eq!(table_status(&s, "ab_dst").await.as_deref(), Some("ACTIVE"));
    assert!(
        s.engine
            .list_dead_restore_jobs(stale)
            .await
            .expect("list")
            .is_empty()
    );
    assert!(
        !s.engine
            .remove_restore_target(&key)
            .await
            .expect("stale key")
    );
    sqlx::query(
        "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL WHERE table_id = $1",
    )
    .bind(&again.table_id)
    .execute(&s.catalog)
    .await
    .expect("make it a target again");
    assert!(
        !s.engine
            .remove_restore_target(&key)
            .await
            .expect("stale key"),
        "the old table id never removes the new table"
    );
    assert_eq!(
        table_status(&s, "ab_dst").await.as_deref(),
        Some("CREATING")
    );
    s.cleanup().await;
}

/// The job record's status column for a target.
async fn job_status(s: &Scratch, table_id: &str) -> Option<String> {
    sqlx::query_scalar("SELECT status FROM table_restores WHERE table_id = $1")
        .bind(table_id)
        .fetch_optional(&s.catalog)
        .await
        .expect("read the job status")
}

#[tokio::test]
async fn failed_restore_with_indexes_leaves_no_tables() {
    if base_conn().is_none() {
        eprintln!("SKIP failed_restore_with_indexes_leaves_no_tables: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    indexed_source(&s, "fi_src").await;
    let backup = s
        .engine
        .create(ACCOUNT, "fi_src", "b", JobPermit::detached())
        .await
        .expect("backup");
    sqlx::query("INSERT INTO backup_items (backup_arn, pk, item_data) VALUES ($1, 'x', $2)")
        .bind(&backup.backup_arn)
        .bind(serde_json::json!({"pk": {"S": "x"}}))
        .execute(&s.catalog)
        .await
        .expect("add a row without its sort key");
    let before: i64 =
        sqlx::query_scalar("SELECT count(*) FROM pg_tables WHERE schemaname = 'public'")
            .fetch_one(&s.db)
            .await
            .expect("tables");
    let desc = start_restore(&s, "fi_dst", &backup.backup_arn)
        .await
        .expect("registration succeeds; the copy is what fails");
    assert_eq!(
        settled_status(&s, "fi_dst").await,
        None,
        "a row without its sort key cannot restore"
    );
    assert_eq!(table_id_of(&s, "fi_dst").await, None);
    assert_eq!(registration(&s, &desc.table_id).await, None);
    let after: i64 =
        sqlx::query_scalar("SELECT count(*) FROM pg_tables WHERE schemaname = 'public'")
            .fetch_one(&s.db)
            .await
            .expect("tables");
    assert_eq!(
        after, before,
        "the target's data and index tables are dropped"
    );
    s.cleanup().await;
}

/// SSE and the on-demand limits are carried by the restore; the table class
/// is not (the service restores STANDARD; the engine's `restore_input` drops
/// it), so the restored row has no class.
#[tokio::test]
async fn restore_keeps_sse_and_on_demand_limits_but_not_table_class() {
    if base_conn().is_none() {
        eprintln!("SKIP restore_keeps_sse_and_on_demand_limits_but_not_table_class: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    let input: CreateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": "cls_src",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST",
        "TableClass": "STANDARD_INFREQUENT_ACCESS",
        "SSESpecification": {"Enabled": true, "SSEType": "KMS"},
        "OnDemandThroughput": {"MaxReadRequestUnits": 100, "MaxWriteRequestUnits": 50}
    }))
    .expect("input");
    let src = s.engine.create_table(ACCOUNT, input).await.expect("create");
    let backup = s
        .engine
        .create(ACCOUNT, "cls_src", "b", JobPermit::detached())
        .await
        .expect("backup");
    restore(&s, "cls_dst", &backup.backup_arn)
        .await
        .expect("restore");
    assert_eq!(table_status(&s, "cls_dst").await.as_deref(), Some("ACTIVE"));
    let read = |name: &'static str| {
        let catalog = s.catalog.clone();
        async move {
            sqlx::query_as::<
                _,
                (
                    String,
                    Option<String>,
                    Option<serde_json::Value>,
                    Option<serde_json::Value>,
                ),
            >(
                "SELECT billing_mode, table_class, sse_specification, on_demand_throughput \
                 FROM tables WHERE account_id = $1 AND table_name = $2",
            )
            .bind(ACCOUNT)
            .bind(name)
            .fetch_one(&catalog)
            .await
            .expect("row")
        }
    };
    let want = read("cls_src").await;
    assert_eq!(want.1.as_deref(), Some("STANDARD_INFREQUENT_ACCESS"));
    assert!(want.2.is_some() && want.3.is_some(), "{want:?}");
    let got = read("cls_dst").await;
    assert_eq!(got.1, None, "the restore does not carry the table class");
    assert_eq!((got.0, got.2, got.3), (want.0, want.2, want.3));
    drop(src);
    s.cleanup().await;
}

#[tokio::test]
async fn restore_crosses_batch_boundaries() {
    if base_conn().is_none() {
        eprintln!("SKIP restore_crosses_batch_boundaries: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    let src = indexed_source(&s, "many_src").await;
    // More rows than one item batch, and a few large enough that the byte
    // budget, not the row count, ends some batches.
    let desc_rows: Vec<serde_json::Value> = (0..1_234)
        .map(|i| {
            let mut v = serde_json::json!({
                "pk": {"S": format!("bulk{}", i % 11)},
                "sk": {"N": format!("{}", 1000 + i)},
                "g": {"S": format!("g{}", i % 4)},
            });
            if i % 97 == 0 {
                v["pad"] = serde_json::json!({"S": "x".repeat(300_000)});
            }
            v
        })
        .collect();
    let backup = s
        .engine
        .create(ACCOUNT, "many_src", "b", JobPermit::detached())
        .await
        .expect("backup");
    sqlx::query(
        "INSERT INTO backup_items (backup_arn, pk, item_data) \
         SELECT $1, '', d FROM UNNEST($2::jsonb[]) AS t(d)",
    )
    .bind(&backup.backup_arn)
    .bind(&desc_rows)
    .execute(&s.catalog)
    .await
    .expect("add rows to the backup");
    let desc = restore(&s, "many_dst", &backup.backup_arn)
        .await
        .expect("restore");
    assert_eq!(
        table_status(&s, "many_dst").await.as_deref(),
        Some("ACTIVE")
    );
    assert_eq!(data_rows(&s, &desc.table_id).await, 30 + 1_234);
    let src_gsi = &index_ids(&s, &src).await[0].1;
    let dst_gsi = &index_ids(&s, &desc.table_id).await[0].1;
    assert_eq!(
        data_rows(&s, dst_gsi).await,
        data_rows(&s, src_gsi).await + 1_234
    );
    s.cleanup().await;
}

/// A restore into a name whose restore lock another session holds, with no
/// CREATING row yet (the sliver before the owner's registration commits), is
/// refused as a taken name; once the owner's CREATING target is registered it
/// is `TableBeingRestored` naming that target's source backup.
#[tokio::test]
async fn restore_into_a_name_whose_restore_lock_is_held_is_refused() {
    if base_conn().is_none() {
        eprintln!("SKIP restore_into_a_name_whose_restore_lock_is_held_is_refused: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    indexed_source(&s, "lk_src").await;
    let backup = s
        .engine
        .create(ACCOUNT, "lk_src", "b", JobPermit::detached())
        .await
        .expect("backup");
    let mut other = s.catalog.acquire().await.expect("connection");
    sqlx::query("SELECT pg_advisory_lock(hashtextextended($2, $1))")
        .bind(RESTORE_LOCK_SEED)
        .bind(format!("{ACCOUNT}/lk_dst"))
        .execute(&mut *other)
        .await
        .expect("another restore owns the name");
    let err = start_restore(&s, "lk_dst", &backup.backup_arn)
        .await
        .expect_err("the name is being restored into already");
    assert!(
        matches!(err, StorageError::TableAlreadyExists(_)),
        "{err:?}"
    );
    assert_eq!(table_status(&s, "lk_dst").await, None);
    sqlx::query("SELECT pg_advisory_unlock_all()")
        .execute(&mut *other)
        .await
        .expect("release");
    drop(other);
    s.cleanup().await;
}

/// While a restore's target is CREATING (its copy held): a second
/// restore of the same backup is `BackupInUse`; a restore of another backup
/// into the target's name is `TableBeingRestored` naming the target and its
/// source backup; neither creates anything. Once the target is ACTIVE a
/// restore of the backup is accepted and a restore into the name is
/// `TableAlreadyExists`.
#[tokio::test]
async fn a_restore_is_refused_while_a_target_of_its_backup_is_creating() {
    if base_conn().is_none() {
        eprintln!(
            "SKIP a_restore_is_refused_while_a_target_of_its_backup_is_creating: no PostgreSQL"
        );
        return;
    }
    // Room for four gated copies plus the requests the test sends (the
    // default fixture pool of 4 would leave none).
    let s = scratch_with_pool(20).await;
    indexed_source(&s, "iu_src").await;
    let b1 = s
        .engine
        .create(ACCOUNT, "iu_src", "b1", JobPermit::detached())
        .await
        .expect("backup 1");
    let b2 = s
        .engine
        .create(ACCOUNT, "iu_src", "b2", JobPermit::detached())
        .await
        .expect("backup 2");
    // Backups for the other restores that run alongside, taken before the
    // gate (a backup writes `backup_items`, which the gate locks).
    const MORE_RESTORES: usize = 4;
    let mut more_backups = Vec::new();
    for i in 3..=(MORE_RESTORES + 1) {
        more_backups.push(
            s.engine
                .create(ACCOUNT, "iu_src", &format!("b{i}"), JobPermit::detached())
                .await
                .expect("backup")
                .backup_arn,
        );
    }
    let gate = gate_copies(&s).await;
    start_restore(&s, "iu_dst", &b1.backup_arn)
        .await
        .expect("first restore registers");
    await_copies_waiting(&s, 1).await;
    assert_eq!(
        table_status(&s, "iu_dst").await.as_deref(),
        Some("CREATING")
    );

    let second = start_restore(&s, "iu_dst2", &b1.backup_arn).await;
    assert!(
        matches!(&second, Err(StorageError::BackupInUse(m))
            if *m == format!("Backup is being used to restore another table: {}", b1.backup_arn)),
        "a second restore of a backup with a CREATING target answers the service's text: \
         {second:?}"
    );
    assert_eq!(table_status(&s, "iu_dst2").await, None);
    let into_target = start_restore(&s, "iu_dst", &b2.backup_arn).await;
    match into_target {
        Err(StorageError::TableBeingRestored {
            table_name,
            backup_arn,
        }) => {
            assert_eq!(table_name, "iu_dst");
            assert_eq!(backup_arn, b1.backup_arn);
        }
        other => panic!("a restore into a CREATING restore target: {other:?}"),
    }
    // What the engine's own name check reads before its job permit: the
    // target describes as CREATING with its source backup in the
    // RestoreSummary, which is what it answers TableInUse with.
    let described = s
        .engine
        .describe_table(
            ACCOUNT,
            DescribeTableInput {
                table_name: "iu_dst".to_owned(),
            },
        )
        .await
        .expect("describe the CREATING target");
    assert_eq!(described.table_status, TableStatus::Creating);
    assert_eq!(
        described
            .restore_summary
            .as_ref()
            .and_then(|r| r.source_backup_arn.as_deref()),
        Some(b1.backup_arn.as_str()),
        "the CREATING target names its source backup"
    );
    // The name is checked before the backup: the same backup into the same
    // name, and a backup that does not exist into it, are refused as the
    // name, naming the target's source backup.
    let missing_arn = flip_last_hex(&b2.backup_arn);
    let mut missing = restore_request(&s, ACCOUNT, "iu_dst", &b2.backup_arn)
        .await
        .expect("request");
    missing.backup_arn = missing_arn;
    for (what, result) in [
        (
            "the same backup into its CREATING target",
            start_restore(&s, "iu_dst", &b1.backup_arn).await,
        ),
        (
            "a missing backup into a CREATING restore target",
            s.engine
                .restore(ACCOUNT, missing, JobPermit::detached())
                .await,
        ),
    ] {
        match result {
            Err(StorageError::TableBeingRestored {
                table_name,
                backup_arn,
            }) => {
                assert_eq!(table_name, "iu_dst", "{what}");
                assert_eq!(backup_arn, b1.backup_arn, "{what}");
            }
            other => panic!("{what}: {other:?}"),
        }
    }
    // Only the first copy is waiting: the refused restores never started one.
    assert_eq!(copies_waiting(&s).await, 1);
    // With several copies running, a client retrying its own restore is
    // still answered at once.
    let mut more = Vec::new();
    for (i, backup) in more_backups.iter().enumerate() {
        let target = format!("iu_more{i}");
        start_restore(&s, &target, backup)
            .await
            .expect("a restore alongside the first");
        more.push(target);
    }
    await_copies_waiting(&s, i64::try_from(MORE_RESTORES).unwrap()).await;
    let retried = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        start_restore(&s, "iu_dst", &b1.backup_arn),
    )
    .await
    .expect("a retry into a CREATING restore target is answered at once");
    assert!(
        matches!(&retried, Err(StorageError::TableBeingRestored { table_name, .. }) if table_name == "iu_dst"),
        "{retried:?}"
    );

    gate.commit().await.expect("release the copies");
    assert_eq!(
        settled_status(&s, "iu_dst").await.as_deref(),
        Some("ACTIVE")
    );
    for target in &more {
        assert_eq!(settled_status(&s, target).await.as_deref(), Some("ACTIVE"));
    }
    restore(&s, "iu_dst2", &b1.backup_arn)
        .await
        .expect("a restore once the first target is ACTIVE");
    let taken = start_restore(&s, "iu_dst", &b2.backup_arn).await;
    assert!(
        matches!(&taken, Err(StorageError::TableAlreadyExists(n)) if n == "iu_dst"),
        "{taken:?}"
    );
    // The former target describes as ACTIVE, so the engine's name check
    // answers TableAlreadyExists for it too.
    let former = s
        .engine
        .describe_table(
            ACCOUNT,
            DescribeTableInput {
                table_name: "iu_dst".to_owned(),
            },
        )
        .await
        .expect("describe the former target");
    assert_eq!(former.table_status, TableStatus::Active);
    s.cleanup().await;
}

/// Simultaneous: four restores of one backup started together,
/// exactly one is accepted and three are `BackupInUse`; the registration
/// locks the backup row FOR UPDATE, so the check cannot be passed twice.
#[tokio::test]
async fn simultaneous_restores_of_one_backup_admit_exactly_one() {
    if base_conn().is_none() {
        eprintln!("SKIP simultaneous_restores_of_one_backup_admit_exactly_one: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    indexed_source(&s, "sim_src").await;
    let backup = s
        .engine
        .create(ACCOUNT, "sim_src", "b", JobPermit::detached())
        .await
        .expect("backup");
    let gate = gate_copies(&s).await;
    let mut requests = Vec::new();
    for i in 0..4 {
        requests.push(
            restore_request(&s, ACCOUNT, &format!("sim_dst{i}"), &backup.backup_arn)
                .await
                .expect("request"),
        );
    }
    let results = futures::future::join_all(
        requests
            .into_iter()
            .map(|request| s.engine.restore(ACCOUNT, request, JobPermit::detached())),
    )
    .await;
    let accepted: Vec<usize> = results
        .iter()
        .enumerate()
        .filter_map(|(i, r)| r.is_ok().then_some(i))
        .collect();
    assert_eq!(accepted.len(), 1, "exactly one is accepted: {results:?}");
    for (i, result) in results.iter().enumerate() {
        if i != accepted[0] {
            assert!(
                matches!(result, Err(StorageError::BackupInUse(_))),
                "restore {i}: {result:?}"
            );
        }
    }
    await_copies_waiting(&s, 1).await;
    gate.commit().await.expect("release the copy");
    let winner = format!("sim_dst{}", accepted[0]);
    assert_eq!(settled_status(&s, &winner).await.as_deref(), Some("ACTIVE"));
    s.cleanup().await;
}

/// A backup taken before catalog 0.0.4 has no definition row. Rolling the
/// catalog back to that shape, replaying migration 1's catalog file twice
/// (as a rerun after an interrupted upgrade would), and restoring must
/// give the table as restores did before: keys and items, no secondary
/// indexes, and 5/5 throughput for a provisioned table.
#[tokio::test]
async fn pre_0_0_4_backup_restores_after_migrating() {
    if base_conn().is_none() {
        eprintln!("SKIP pre_0_0_4_backup_restores_after_migrating: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    indexed_source(&s, "old_src").await;
    let backup = s
        .engine
        .create(ACCOUNT, "old_src", "b", JobPermit::detached())
        .await
        .expect("backup");
    sqlx::query("DROP TABLE backup_definitions")
        .execute(&s.catalog)
        .await
        .expect("roll the catalog back to 0.0.3");
    // Migration 1's catalog file, twice, as a rerun after an interrupted
    // upgrade runs it.
    for _ in 0..2 {
        sqlx::raw_sql(include_str!("../migrations/0001_baseline.sql"))
            .execute(&s.catalog)
            .await
            .expect("apply migration 1");
    }
    let recreated: bool =
        sqlx::query_scalar("SELECT to_regclass('public.backup_definitions') IS NOT NULL")
            .fetch_one(&s.catalog)
            .await
            .expect("look up backup_definitions");
    assert!(recreated);

    // A backup taken before 0.0.4 recorded every attribute definition of its
    // table, including those only its GSI and LSI used. It restores with no
    // secondary indexes, so the engine path keeps only the key's attribute
    // definitions; otherwise validate_create_table would refuse it.
    let source = s
        .engine
        .restore_source(ACCOUNT, &backup.backup_arn)
        .await
        .expect("legacy source");
    assert!(source.definition.is_none());
    assert_eq!(source.legacy_vector_index_count, 0);
    assert!(
        source.attribute_definitions.len() > source.key_schema.len(),
        "the fixture must record index-only attribute definitions, or this proves nothing"
    );
    let desc = restore(&s, "old_dst", &backup.backup_arn)
        .await
        .expect("restore a pre-0.0.4 backup of an indexed table");
    assert_eq!(
        settled_status(&s, "old_dst").await.as_deref(),
        Some("ACTIVE")
    );
    assert!(index_ids(&s, &desc.table_id).await.is_empty());
    assert_eq!(data_rows(&s, &desc.table_id).await, 30);
    let restored = s
        .engine
        .describe_table(
            ACCOUNT,
            DescribeTableInput {
                table_name: "old_dst".to_owned(),
            },
        )
        .await
        .expect("describe");
    assert_eq!(
        (
            restored.provisioned_throughput.read_capacity_units,
            restored.provisioned_throughput.write_capacity_units
        ),
        (5, 5)
    );
    s.cleanup().await;
}

/// A real CreateBackup pins its item snapshot before its final catalog INSERT.
/// Holding that INSERT proves exactly when the snapshot must already exist:
/// an item committed while the INSERT waits is live, but absent from the backup.
#[tokio::test]
async fn production_create_backup_excludes_item_committed_after_snapshot_pin() {
    if base_conn().is_none() {
        eprintln!(
            "SKIP production_create_backup_excludes_item_committed_after_snapshot_pin: no PostgreSQL"
        );
        return;
    }
    let s = scratch().await;
    let (_, table) = snapshot_source(&s, "prod_snap").await;

    let mut gate = s.catalog.begin().await.expect("begin backups gate");
    sqlx::query("LOCK TABLE backups IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *gate)
        .await
        .expect("block CreateBackup's catalog insert");

    let mut backup_fut = s
        .engine
        .create(ACCOUNT, "prod_snap", "b", JobPermit::detached());
    let early = tokio::time::timeout(std::time::Duration::from_secs(2), &mut backup_fut).await;
    assert!(
        early.is_err(),
        "CreateBackup did not wait at its final backups INSERT"
    );
    let insert_is_waiting: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM pg_locks \
         WHERE relation = 'backups'::regclass AND NOT granted)",
    )
    .fetch_one(&s.catalog)
    .await
    .expect("observe the blocked backup insert");
    assert!(
        insert_is_waiting,
        "CreateBackup was blocked somewhere other than its final backups INSERT"
    );

    // This commit is after the production path's relation SELECT, but before
    // its first item cursor. Without that SELECT, the later cursor is the first
    // snapshot-establishing statement and incorrectly includes this row.
    insert_snapshot_item(&s.db, &table, "after").await;
    gate.commit().await.expect("release the backup insert");
    let backup = backup_fut.await.expect("finish the production backup");

    let backed_up: i64 =
        sqlx::query_scalar("SELECT count(*) FROM backup_items WHERE backup_arn = $1")
            .bind(&backup.backup_arn)
            .fetch_one(&s.catalog)
            .await
            .expect("count production backup items");
    assert_eq!(backed_up, 1, "the backup included a post-snapshot item");
    assert_eq!(
        snapshot_row_count(&s.db, &table).await,
        2,
        "the concurrent item must have committed"
    );
    s.cleanup().await;
}

/// DeleteBackup wins the backup-row lock before restore registers its target.
/// Restore must wait, then observe the deleted backup and leave no target.
#[tokio::test]
async fn delete_backup_winning_before_restore_leaves_no_target() {
    if base_conn().is_none() {
        eprintln!("SKIP delete_backup_winning_before_restore_leaves_no_target: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    snapshot_source(&s, "delete_first_src").await;
    let backup = s
        .engine
        .create(ACCOUNT, "delete_first_src", "b", JobPermit::detached())
        .await
        .expect("backup");

    // DeleteBackup locks the backup FOR UPDATE before reading table_restores.
    // Gate that read so the lock is held while restore reaches its FOR SHARE.
    let mut gate = s.catalog.begin().await.expect("begin provenance gate");
    sqlx::query("LOCK TABLE table_restores IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *gate)
        .await
        .expect("block DeleteBackup after its row lock");
    let mut delete_fut = s.engine.delete(ACCOUNT, &backup.backup_arn);
    let early_delete =
        tokio::time::timeout(std::time::Duration::from_secs(2), &mut delete_fut).await;
    assert!(early_delete.is_err(), "DeleteBackup did not reach the gate");
    let delete_is_waiting: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM pg_locks \
         WHERE relation = 'table_restores'::regclass AND NOT granted)",
    )
    .fetch_one(&s.catalog)
    .await
    .expect("observe blocked DeleteBackup");
    assert!(
        delete_is_waiting,
        "DeleteBackup was not paused after its row lock"
    );

    let mut restore_fut = Box::pin(start_restore(&s, "delete_first_dst", &backup.backup_arn));
    let early_restore =
        tokio::time::timeout(std::time::Duration::from_millis(500), &mut restore_fut).await;
    assert!(
        early_restore.is_err(),
        "restore did not wait for DeleteBackup's row lock"
    );
    assert_eq!(
        table_id_of(&s, "delete_first_dst").await,
        None,
        "restore created its target before locking the backup"
    );

    gate.commit().await.expect("let DeleteBackup finish");
    delete_fut.await.expect("DeleteBackup wins the ordering");
    let err = restore_fut
        .await
        .expect_err("restore must observe that the backup was deleted");
    assert!(
        matches!(&err, StorageError::Validation(message) if message.contains("Backup not found")),
        "{err:?}"
    );
    assert_eq!(table_id_of(&s, "delete_first_dst").await, None);
    s.cleanup().await;
}

/// Restore commits its CREATING target and provenance before copying items.
/// DeleteBackup must then see the two rows together and return BackupInUse.
#[tokio::test]
async fn restore_registration_winning_before_delete_returns_backup_in_use() {
    if base_conn().is_none() {
        eprintln!(
            "SKIP restore_registration_winning_before_delete_returns_backup_in_use: no PostgreSQL"
        );
        return;
    }
    let s = scratch().await;
    snapshot_source(&s, "restore_first_src").await;
    let backup = s
        .engine
        .create(ACCOUNT, "restore_first_src", "b", JobPermit::detached())
        .await
        .expect("backup");

    let gate = gate_copies(&s).await;
    let desc = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        start_restore(&s, "restore_first_dst", &backup.backup_arn),
    )
    .await
    .expect("the restore responds once registered, without waiting for its copy")
    .expect("restore registers");
    await_copies_waiting(&s, 1).await;

    // One statement observes both rows, after the create-table transaction has
    // committed but before the copy can finish.
    let registered: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM tables t \
         JOIN table_restores r ON r.table_id = t.table_id \
         WHERE t.account_id = $1 AND t.table_name = $2 \
           AND t.table_status = 'CREATING' AND r.source_backup_arn = $3)",
    )
    .bind(ACCOUNT)
    .bind("restore_first_dst")
    .bind(&backup.backup_arn)
    .fetch_one(&s.catalog)
    .await
    .expect("observe atomic restore registration");
    assert!(registered, "target and provenance did not commit together");

    let err = s
        .engine
        .delete(ACCOUNT, &backup.backup_arn)
        .await
        .expect_err("a registered in-progress restore keeps its backup in use");
    assert!(matches!(err, StorageError::BackupInUse(_)), "{err:?}");

    gate.commit().await.expect("release the restore copy");
    assert_eq!(
        settled_status(&s, "restore_first_dst").await.as_deref(),
        Some("ACTIVE")
    );
    assert_eq!(data_rows(&s, &desc.table_id).await, 1);
    s.cleanup().await;
}

/// LOCK TABLE does not establish a REPEATABLE READ snapshot. This is the old
/// CreateBackup shape: after the catalog barrier would have been released, a
/// committed insert is visible to the first item SELECT.
#[tokio::test]
async fn backup_snapshot_with_lock_only_includes_later_insert() {
    if base_conn().is_none() {
        eprintln!("SKIP backup_snapshot_with_lock_only_includes_later_insert: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    let (_, table) = snapshot_source(&s, "old_snap").await;
    assert_eq!(snapshot_row_count(&s.db, &table).await, 1);

    let mut snapshot =
        s.db.begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await
            .expect("begin old-shape snapshot");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {table} IN ACCESS SHARE MODE"
    )))
    .execute(&mut *snapshot)
    .await
    .expect("lock the source relation");

    // This commits after the point where CreateBackup released its catalog
    // barrier. Because no SELECT fixed the snapshot, the item read sees it.
    insert_snapshot_item(&s.db, &table, "after").await;
    let visible: i64 =
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT count(*) FROM {table}")))
            .fetch_one(&mut *snapshot)
            .await
            .expect("read through the old snapshot shape");
    assert_eq!(visible, 2, "LOCK TABLE unexpectedly fixed the snapshot");
    snapshot.commit().await.expect("commit snapshot");
    s.cleanup().await;
}

/// A real relation SELECT fixes the backup's REPEATABLE READ snapshot before
/// the catalog barrier is released. A later committed item is live in the
/// database but absent from every subsequent read through that snapshot.
#[tokio::test]
async fn backup_snapshot_with_relation_read_excludes_later_insert() {
    if base_conn().is_none() {
        eprintln!("SKIP backup_snapshot_with_relation_read_excludes_later_insert: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    let (_, table) = snapshot_source(&s, "new_snap").await;

    let mut snapshot =
        s.db.begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await
            .expect("begin backup-shaped snapshot");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {table} IN ACCESS SHARE MODE"
    )))
    .execute(&mut *snapshot)
    .await
    .expect("lock the source relation");
    let first: Option<i32> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT 1 FROM {table} LIMIT 1"
    )))
    .fetch_optional(&mut *snapshot)
    .await
    .expect("fix the snapshot by reading the relation");
    assert_eq!(first, Some(1));

    // This is the first write after the catalog barrier is released.
    insert_snapshot_item(&s.db, &table, "after").await;
    let visible: i64 =
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT count(*) FROM {table}")))
            .fetch_one(&mut *snapshot)
            .await
            .expect("read through the fixed snapshot");
    assert_eq!(visible, 1, "the fixed snapshot included a later item");
    snapshot.commit().await.expect("commit snapshot");

    // Liveness beside the isolation assertion: the writer did commit and the
    // current database state moved, even though the backup snapshot did not.
    assert_eq!(snapshot_row_count(&s.db, &table).await, 2);
    s.cleanup().await;
}

/// A backup's ACCESS SHARE lock can delay DROP TABLE, but it must not make the
/// control-plane pass wait indefinitely or lose the DELETING row needed to
/// retry once the backup releases its snapshot.
#[tokio::test]
async fn control_plane_drop_timeout_leaves_table_deleting_for_retry() {
    if base_conn().is_none() {
        eprintln!("SKIP control_plane_drop_timeout_leaves_table_deleting_for_retry: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    let (table_id, table) = snapshot_source(&s, "drop_retry").await;
    sqlx::query(
        "UPDATE tables SET table_status = 'DELETING', status_transition_at = NOW() \
         WHERE table_id = $1",
    )
    .bind(&table_id)
    .execute(&s.catalog)
    .await
    .expect("schedule table deletion");

    let mut backup =
        s.db.begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await
            .expect("begin backup-shaped snapshot");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {table} IN ACCESS SHARE MODE"
    )))
    .execute(&mut *backup)
    .await
    .expect("hold the backup table lock");
    let _: Option<i32> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT 1 FROM {table} LIMIT 1"
    )))
    .fetch_optional(&mut *backup)
    .await
    .expect("fix the backup snapshot");

    let first = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        s.engine.process_control_plane_transitions(),
    )
    .await
    .expect("blocked DROP must respect its lock timeout")
    .expect("a timed-out drop is retriable, not a failed worker pass");
    assert!(!first.iter().any(|(name, _)| name == "drop_retry"));
    assert_eq!(
        table_status(&s, "drop_retry").await.as_deref(),
        Some("DELETING")
    );
    assert!(data_table_exists(&s, &table_id).await);

    backup.commit().await.expect("release the backup lock");
    let second = s
        .engine
        .process_control_plane_transitions()
        .await
        .expect("retry the data drop");
    assert!(
        second.iter().any(|(name, _)| name == "drop_retry"),
        "{second:?}"
    );
    assert_eq!(table_status(&s, "drop_retry").await, None);
    assert!(!data_table_exists(&s, &table_id).await);
    s.cleanup().await;
}

/// The table row is held FOR SHARE until the data snapshot is taken, so a
/// definition change cannot commit between the two: an UpdateTable blocked
/// on the row waits for the backup's barrier, and the backup records the
/// definition in force when its items were read.
#[tokio::test]
async fn backup_definition_and_items_share_one_instant() {
    if base_conn().is_none() {
        eprintln!("SKIP backup_definition_and_items_share_one_instant: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    indexed_source(&s, "bar_src").await;
    let table_id = table_id_of(&s, "bar_src").await.expect("table");

    // Hold the row the way UpdateTable does, and change the billing mode
    // without committing yet.
    let mut writer = s.catalog.begin().await.expect("writer");
    sqlx::query("SELECT 1 FROM tables WHERE table_id = $1 FOR UPDATE")
        .bind(&table_id)
        .execute(&mut *writer)
        .await
        .expect("lock the row");
    sqlx::query("UPDATE tables SET billing_mode = 'PAY_PER_REQUEST' WHERE table_id = $1")
        .bind(&table_id)
        .execute(&mut *writer)
        .await
        .expect("change the definition");

    // The backup must wait for the writer rather than read around it.
    let arn = {
        let backup = s
            .engine
            .create(ACCOUNT, "bar_src", "b", JobPermit::detached());
        tokio::pin!(backup);
        let early = tokio::time::timeout(std::time::Duration::from_millis(500), &mut backup).await;
        assert!(
            early.is_err(),
            "CreateBackup read the definition past an uncommitted change"
        );
        writer.commit().await.expect("commit the change");
        backup.await.expect("backup").backup_arn
    };

    let def: serde_json::Value =
        sqlx::query_scalar("SELECT definition FROM backup_definitions WHERE backup_arn = $1")
            .bind(&arn)
            .fetch_one(&s.catalog)
            .await
            .expect("definition");
    assert_eq!(def["BillingMode"], "PAY_PER_REQUEST");
    s.cleanup().await;
}

/// UpdateTable commits a new GSI's catalog row before it builds the index's
/// data table. A backup taken in between leaves that index out (it is not
/// part of the table yet), drops the attribute definition only it used, and
/// restores.
#[tokio::test]
async fn backup_leaves_out_a_gsi_still_being_built() {
    if base_conn().is_none() {
        eprintln!("SKIP backup_leaves_out_a_gsi_still_being_built: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    let src = indexed_source(&s, "unb_src").await;
    let gi = index_ids(&s, &src)
        .await
        .into_iter()
        .find(|(n, _)| n == "gix")
        .expect("gix")
        .1;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE \"_ddb_{gi}\"")))
        .execute(&s.db)
        .await
        .expect("make the GSI look half-built");
    let backup = s
        .engine
        .create(ACCOUNT, "unb_src", "b", JobPermit::detached())
        .await
        .expect("backup");
    let def: serde_json::Value =
        sqlx::query_scalar("SELECT definition FROM backup_definitions WHERE backup_arn = $1")
            .bind(&backup.backup_arn)
            .fetch_one(&s.catalog)
            .await
            .expect("definition");
    assert_eq!(def["GlobalSecondaryIndexes"], serde_json::json!([]));
    let attrs: serde_json::Value =
        sqlx::query_scalar("SELECT attribute_definitions FROM backups WHERE backup_arn = $1")
            .bind(&backup.backup_arn)
            .fetch_one(&s.catalog)
            .await
            .expect("attrs");
    let names: Vec<&str> = attrs
        .as_array()
        .expect("array")
        .iter()
        .filter_map(|a| a["AttributeName"].as_str())
        .collect();
    assert!(!names.contains(&"g"), "{names:?}");
    assert!(names.contains(&"l"), "the LSI still uses l: {names:?}");

    let desc = restore(&s, "unb_dst", &backup.backup_arn)
        .await
        .expect("restore");
    assert_eq!(table_status(&s, "unb_dst").await.as_deref(), Some("ACTIVE"));
    let names: Vec<String> = index_ids(&s, &desc.table_id)
        .await
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    assert_eq!(names, ["lix"]);
    s.cleanup().await;
}

/// (f) While the detached copy runs, the target and its source are
/// protected: DeleteTable on the target is refused (the engine maps
/// IndexesInUse to ResourceInUseException) and DeleteBackup of the source is
/// BackupInUse. Both are allowed once the copy has finished.
#[tokio::test]
async fn delete_table_and_delete_backup_are_refused_during_the_copy() {
    if base_conn().is_none() {
        eprintln!("SKIP delete_table_and_delete_backup_are_refused_during_the_copy: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    indexed_source(&s, "dt_src").await;
    let backup = s
        .engine
        .create(ACCOUNT, "dt_src", "b", JobPermit::detached())
        .await
        .expect("backup");
    let gate = gate_copies(&s).await;
    let desc = start_restore(&s, "dt_dst", &backup.backup_arn)
        .await
        .expect("restore registers");
    await_copies_waiting(&s, 1).await;

    let err = s
        .engine
        .delete_table(
            ACCOUNT,
            extenddb_core::types::DeleteTableInput {
                table_name: "dt_dst".to_owned(),
            },
        )
        .await
        .expect_err("DeleteTable of a target being restored is refused");
    assert!(matches!(err, StorageError::IndexesInUse(_)), "{err:?}");
    let err = s
        .engine
        .delete(ACCOUNT, &backup.backup_arn)
        .await
        .expect_err("DeleteBackup of a backup being restored from is refused");
    assert!(matches!(err, StorageError::BackupInUse(_)), "{err:?}");
    // The window was real: the copy had not finished when both were refused.
    assert_eq!(
        table_status(&s, "dt_dst").await.as_deref(),
        Some("CREATING")
    );
    assert_eq!(data_rows(&s, &desc.table_id).await, 0);

    gate.commit().await.expect("release the copy");
    assert_eq!(
        settled_status(&s, "dt_dst").await.as_deref(),
        Some("ACTIVE")
    );
    assert_eq!(data_rows(&s, &desc.table_id).await, 30);
    s.engine
        .delete(ACCOUNT, &backup.backup_arn)
        .await
        .expect("deletable once the restore is done");
    s.engine
        .delete_table(
            ACCOUNT,
            extenddb_core::types::DeleteTableInput {
                table_name: "dt_dst".to_owned(),
            },
        )
        .await
        .expect("deletable once the restore is done");
    s.cleanup().await;
}

/// DescribeTable reports where a restored table came from, in progress
/// while it is CREATING and done once ACTIVE; DeleteBackup is refused while a
/// restore from the backup is still running, and allowed afterwards, with
/// the summary still naming the deleted backup.
#[tokio::test]
async fn restore_summary_and_backup_in_use() {
    if base_conn().is_none() {
        eprintln!("SKIP restore_summary_and_backup_in_use: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    indexed_source(&s, "rs_src").await;
    let backup = s
        .engine
        .create(ACCOUNT, "rs_src", "b", JobPermit::detached())
        .await
        .expect("backup");
    let gate = gate_copies(&s).await;
    let desc = start_restore(&s, "rs_dst", &backup.backup_arn)
        .await
        .expect("restore registers");
    await_copies_waiting(&s, 1).await;
    let describe = |name: &'static str| {
        let engine = &s.engine;
        async move {
            engine
                .describe_table(
                    ACCOUNT,
                    DescribeTableInput {
                        table_name: name.to_owned(),
                    },
                )
                .await
                .expect("describe")
        }
    };
    let source = s
        .engine
        .restore_source(ACCOUNT, &backup.backup_arn)
        .await
        .expect("source");
    // (g) The registration records what the engine passed: the source table's
    // ARN, and the backup's creation time as the restore time.
    let (reg_backup, reg_table_arn, reg_time) =
        registration(&s, &desc.table_id).await.expect("registered");
    assert_eq!(reg_backup, backup.backup_arn);
    assert_eq!(reg_table_arn, source.source_table_arn);
    assert!(reg_table_arn.ends_with(":table/rs_src"), "{reg_table_arn}");
    assert_eq!(reg_time, backup.backup_creation_date_time);

    // While the restore is running: in progress, naming its source.
    let running = describe("rs_dst").await.restore_summary.expect("summary");
    assert!(running.restore_in_progress);
    assert_eq!(
        running.source_backup_arn.as_deref(),
        Some(backup.backup_arn.as_str())
    );
    assert_eq!(
        running.source_table_arn.as_deref(),
        Some(source.source_table_arn.as_str())
    );
    assert_eq!(running.restore_date_time, backup.backup_creation_date_time);
    assert!(describe("rs_src").await.restore_summary.is_none());
    let err = s
        .engine
        .delete(ACCOUNT, &backup.backup_arn)
        .await
        .expect_err("in use");
    assert!(matches!(err, StorageError::BackupInUse(_)), "{err:?}");

    gate.commit().await.expect("release the copy");
    assert_eq!(
        settled_status(&s, "rs_dst").await.as_deref(),
        Some("ACTIVE")
    );
    let done = describe("rs_dst").await.restore_summary.expect("summary");
    assert!(!done.restore_in_progress);
    s.engine
        .delete(ACCOUNT, &backup.backup_arn)
        .await
        .expect("deletable once the restore is done");
    let after = describe("rs_dst").await.restore_summary.expect("summary");
    assert_eq!(
        after.source_backup_arn.as_deref(),
        Some(backup.backup_arn.as_str())
    );
    s.cleanup().await;
}

/// DynamoDB sends these date members with at most three decimal places
/// (measured 2026-11-14, 2026-11-16 and 2026-11-20). The catalog keeps the
/// creation time to the microsecond, so the table is given a stored time
/// with a microsecond remainder before the reads that follow CreateTable.
#[tokio::test]
async fn date_members_carry_at_most_milliseconds() {
    if base_conn().is_none() {
        eprintln!("SKIP date_members_carry_at_most_milliseconds: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    let created = s
        .engine
        .create_table(ACCOUNT, composite_table("dm_od"))
        .await
        .expect("create the on-demand table");
    // The shortest decimal form, the one the JSON response carries.
    let text = created
        .creation_date_time
        .expect("CreateTable sends CreationDateTime")
        .to_string();
    let decimals = text
        .split_once('.')
        .map_or(0, |(_, fraction)| fraction.len());
    assert!(decimals <= 3, "CreateTable CreationDateTime is {text}");
    sqlx::query(
        "UPDATE tables SET creation_date_time = \
         TIMESTAMPTZ 'epoch' + INTERVAL '1794835907.194914 seconds' WHERE account_id = $1",
    )
    .bind(ACCOUNT)
    .execute(&s.catalog)
    .await
    .expect("store a creation time with microseconds");
    let described = s
        .engine
        .describe_table(
            ACCOUNT,
            DescribeTableInput {
                table_name: "dm_od".to_owned(),
            },
        )
        .await
        .expect("describe");
    let backup = s
        .engine
        .create(ACCOUNT, "dm_od", "b", JobPermit::detached())
        .await
        .expect("back up");
    let source_created = s
        .engine
        .describe(ACCOUNT, &backup.backup_arn)
        .await
        .expect("describe the backup")
        .source_table_details
        .table_creation_date_time;
    let deleted = s
        .engine
        .delete_table(
            ACCOUNT,
            extenddb_core::types::DeleteTableInput {
                table_name: "dm_od".to_owned(),
            },
        )
        .await
        .expect("delete");
    let pay_per_request = described
        .billing_mode_summary
        .as_ref()
        .and_then(|summary| summary.last_update_to_pay_per_request_date_time)
        .expect("an on-demand table's LastUpdateToPayPerRequestDateTime");
    // Truncated, not rounded: a stored .194914 reads as .194.
    assert_eq!(
        described
            .creation_date_time
            .expect("DescribeTable sends CreationDateTime")
            .to_string(),
        "1794835907.194"
    );
    assert_eq!(pay_per_request.to_string(), "1794835907.194");
    assert_eq!(
        deleted
            .creation_date_time
            .expect("the PostgreSQL DeleteTable result has CreationDateTime")
            .to_string(),
        "1794835907.194"
    );
    assert_eq!(source_created.to_string(), "1794835907.194");
    s.cleanup().await;
}

/// Backup rows for an [`indexed_source`] table, every one inside both the GSI
/// (`g`) and the LSI (`l`).
fn bulk_rows(n: usize) -> Vec<serde_json::Value> {
    (0..n)
        .map(|i| {
            serde_json::json!({
                "pk": {"S": format!("bulk{}", i % 11)},
                "sk": {"N": format!("{}", 1000 + i)},
                "g": {"S": format!("g{}", i % 4)},
                "l": {"S": format!("l{i}")},
            })
        })
        .collect()
}

async fn add_backup_rows(s: &Scratch, backup_arn: &str, rows: &[serde_json::Value]) {
    sqlx::query(
        "INSERT INTO backup_items (backup_arn, pk, item_data) \
         SELECT $1, '', d FROM UNNEST($2::jsonb[]) AS t(d)",
    )
    .bind(backup_arn)
    .bind(rows)
    .execute(&s.catalog)
    .await
    .expect("add rows to the backup");
}

/// Physical ids of a table's `gi` and `li` index tables.
async fn gi_li(s: &Scratch, table_id: &str) -> (String, String) {
    let ids = index_ids(s, table_id).await;
    let get = |n: &str| {
        ids.iter()
            .find(|(name, _)| name == n)
            .unwrap_or_else(|| panic!("index {n}"))
            .1
            .clone()
    };
    (get("gix"), get("lix"))
}

/// Distinct inserting transactions of a data table's rows.
async fn xmins(s: &Scratch, physical_id: &str) -> Vec<String> {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT DISTINCT xmin::text FROM \"_ddb_{physical_id}\" ORDER BY 1"
    )))
    .fetch_all(&s.db)
    .await
    .expect("xmins")
}

/// (a) RestoreTableFromBackup returns CREATING once the target is
/// registered, while the copy has not read a single item, and the detached
/// copy then fills the base table and both indexes across several batches
/// (each its own committed transaction) and flips the target ACTIVE.
#[tokio::test]
async fn restore_returns_creating_and_the_detached_copy_finishes() {
    if base_conn().is_none() {
        eprintln!("SKIP restore_returns_creating_and_the_detached_copy_finishes: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    let src = indexed_source(&s, "cr_src").await;
    let backup = s
        .engine
        .create(ACCOUNT, "cr_src", "b", JobPermit::detached())
        .await
        .expect("backup");
    add_backup_rows(&s, &backup.backup_arn, &bulk_rows(1_200)).await;

    let gate = gate_copies(&s).await;
    let desc = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        start_restore(&s, "cr_dst", &backup.backup_arn),
    )
    .await
    .expect("the restore must return before its copy completes")
    .expect("restore registers");
    await_copies_waiting(&s, 1).await;
    assert_eq!(
        table_status(&s, "cr_dst").await.as_deref(),
        Some("CREATING")
    );
    assert_eq!(data_rows(&s, &desc.table_id).await, 0);

    gate.commit().await.expect("release the copy");
    assert_eq!(
        settled_status(&s, "cr_dst").await.as_deref(),
        Some("ACTIVE")
    );
    let (src_gi, src_li) = gi_li(&s, &src).await;
    let (dst_gi, dst_li) = gi_li(&s, &desc.table_id).await;
    assert_eq!(data_rows(&s, &desc.table_id).await, 30 + 1_200);
    assert_eq!(
        data_rows(&s, &dst_gi).await,
        data_rows(&s, &src_gi).await + 1_200
    );
    assert_eq!(
        data_rows(&s, &dst_li).await,
        data_rows(&s, &src_li).await + 1_200
    );
    let restored = s
        .engine
        .describe_table(
            ACCOUNT,
            DescribeTableInput {
                table_name: "cr_dst".to_owned(),
            },
        )
        .await
        .expect("describe");
    assert_eq!((restored.item_count, restored.table_size_bytes), (0, 0));

    // 1,230 items at 500 per batch is three batches, each committed on its
    // own; every index row was written in its batch's transaction.
    let base = xmins(&s, &desc.table_id).await;
    assert_eq!(
        base.len(),
        3,
        "one committed transaction per batch: {base:?}"
    );
    for idx in [&dst_gi, &dst_li] {
        let x = xmins(&s, idx).await;
        assert!(x.iter().all(|t| base.contains(t)), "{x:?} vs {base:?}");
        assert_eq!(x.len(), 3, "index rows written per batch: {x:?}");
    }
    s.cleanup().await;
}

/// (b) A request dropped after its first poll (a client that disconnected)
/// does not stop the restore: the target appears and reaches ACTIVE with
/// every item.
#[tokio::test]
async fn a_dropped_restore_request_still_reaches_active() {
    if base_conn().is_none() {
        eprintln!("SKIP a_dropped_restore_request_still_reaches_active: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    indexed_source(&s, "drop_src").await;
    let backup = s
        .engine
        .create(ACCOUNT, "drop_src", "b", JobPermit::detached())
        .await
        .expect("backup");
    add_backup_rows(&s, &backup.backup_arn, &bulk_rows(1_200)).await;
    let request = restore_request(&s, ACCOUNT, "drop_dst", &backup.backup_arn)
        .await
        .expect("request");
    let fut = s.engine.restore(ACCOUNT, request, JobPermit::detached());
    assert!(
        fut.now_or_never().is_none(),
        "the request cannot have finished on its first poll"
    );

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    while table_status(&s, "drop_dst").await.is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the dropped request's restore must still create the target"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(
        settled_status(&s, "drop_dst").await.as_deref(),
        Some("ACTIVE")
    );
    let id = table_id_of(&s, "drop_dst").await.expect("id");
    assert_eq!(data_rows(&s, &id).await, 1_230);
    s.cleanup().await;
}

/// (d) The restore's lock session is terminated mid-copy. Either the
/// heartbeat notices and the copy stops and removes its target, or the
/// reconciler finds the record's heartbeat stale first; in both cases there
/// is one outcome, nothing is left behind, and the name restores again.
#[tokio::test]
async fn losing_the_lock_session_mid_copy_has_one_outcome() {
    use extenddb_storage::BackupCatalog;
    if base_conn().is_none() {
        eprintln!("SKIP losing_the_lock_session_mid_copy_has_one_outcome: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    indexed_source(&s, "hb_src").await;
    let backup = s
        .engine
        .create(ACCOUNT, "hb_src", "b", JobPermit::detached())
        .await
        .expect("backup");
    let tables_before = data_table_count(&s).await;
    let terminate = |pid: i32| {
        let catalog = s.catalog.clone();
        async move {
            let done: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
                .bind(pid)
                .fetch_one(&catalog)
                .await
                .expect("terminate");
            assert!(done, "terminated the lock session");
        }
    };

    // Heartbeat path: no sweep runs; the copy itself must notice the lost
    // session (within one heartbeat period, 15 s) and remove its target.
    let gate = gate_copies(&s).await;
    let first = start_restore(&s, "hb_dst", &backup.backup_arn)
        .await
        .expect("registers");
    await_copies_waiting(&s, 1).await;
    let pid = restore_lock_holder(&s, ACCOUNT, "hb_dst")
        .await
        .expect("the restore holds its lock while copying");
    terminate(pid).await;
    let started = std::time::Instant::now();
    assert_eq!(
        settled_status(&s, "hb_dst").await,
        None,
        "the copy stops and removes its target when its lock session is lost"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(40),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(registration(&s, &first.table_id).await, None);
    assert_eq!(data_table_count(&s).await, tables_before);
    gate.commit().await.expect("release the gate");

    // Reconciler path: the session is lost and the reconciler finds the
    // record's heartbeat stale before the copy's own heartbeat would notice;
    // it fails the record and removes the target, and the copy, released
    // afterwards, must not bring it back.
    let gate = gate_copies(&s).await;
    let second = start_restore(&s, "hb_dst", &backup.backup_arn)
        .await
        .expect("registers again");
    await_copies_waiting(&s, 1).await;
    let pid = restore_lock_holder(&s, ACCOUNT, "hb_dst")
        .await
        .expect("lock held");
    terminate(pid).await;
    sqlx::query(
        "UPDATE table_restores SET heartbeat_at = NOW() - INTERVAL '10 minutes' WHERE table_id = $1",
    )
    .bind(&second.table_id)
    .execute(&s.catalog)
    .await
    .expect("age the heartbeat past the stale window");
    let dead = s
        .engine
        .list_dead_restore_jobs(std::time::Duration::from_secs(300))
        .await
        .expect("list");
    assert_eq!(dead.len(), 1, "{dead:?}");
    assert!(
        s.engine
            .fail_restore_job(
                &dead[0].target,
                dead[0].owner_generation,
                dead[0].heartbeat_at,
                "owner dead"
            )
            .await
            .expect("fail")
    );
    assert!(
        s.engine
            .remove_restore_target(&dead[0].target)
            .await
            .expect("remove")
    );
    gate.commit().await.expect("release the copy");
    // Past the next heartbeat, so the stopped copy has run its cleanup.
    tokio::time::sleep(std::time::Duration::from_secs(16)).await;
    assert_eq!(table_status(&s, "hb_dst").await, None);
    assert_eq!(registration(&s, &second.table_id).await, None);
    assert!(!data_table_exists(&s, &second.table_id).await);
    assert_eq!(data_table_count(&s).await, tables_before);

    // Liveness: nothing stale holds the name or the backup.
    let third = restore(&s, "hb_dst", &backup.backup_arn)
        .await
        .expect("restore again");
    assert_eq!(table_status(&s, "hb_dst").await.as_deref(), Some("ACTIVE"));
    assert_eq!(data_rows(&s, &third.table_id).await, 30);
    s.cleanup().await;
}

/// (e) After a multi-batch restore, every base and index row is exactly the
/// row the write path (PutItem) wrote for the source: same key columns, same
/// projection, same membership.
/// (e) The restore heartbeat is conditioned on `status = 'RUNNING'`: when the
/// reconciler has failed a record whose copy is still alive (its heartbeat
/// found stale through a slow catalog, and its removal of the target then
/// errored, so the target is CREATING under a FAILED record), the copy's next
/// heartbeat refreshes nothing and the copy stops there, performing no
/// further store or table operation (design 4(e): "the owner itself aborts at
/// its next heartbeat"). Without the condition the heartbeat keeps confirming
/// on the FAILED record and the copy runs on. The copy is held at the gate
/// through the heartbeat, the record is written FAILED by hand (the state the
/// reconciler's write leaves), and the claim session's end is awaited before
/// the gate opens: the target is still CREATING, the record FAILED with its
/// heartbeat not refreshed, the data table empty, and the pair is what the
/// reconciler's FAILED-target duty then lists and removes.
#[tokio::test]
async fn a_copy_whose_record_the_reconciler_failed_stops_at_its_next_heartbeat() {
    use extenddb_storage::BackupCatalog;
    if base_conn().is_none() {
        eprintln!(
            "SKIP a_copy_whose_record_the_reconciler_failed_stops_at_its_next_heartbeat: no \
             PostgreSQL"
        );
        return;
    }
    let s = scratch().await;
    indexed_source(&s, "hf_src").await;
    let backup = s
        .engine
        .create(ACCOUNT, "hf_src", "b", JobPermit::detached())
        .await
        .expect("backup");
    let gate = gate_copies(&s).await;
    let desc = start_restore(&s, "hf_dst", &backup.backup_arn)
        .await
        .expect("registers");
    await_copies_waiting(&s, 1).await;
    assert!(
        restore_lock_holder(&s, ACCOUNT, "hf_dst").await.is_some(),
        "the copy holds its claim session while it waits at the gate"
    );
    let record = |s: &Scratch| {
        let catalog = s.catalog.clone();
        let table_id = desc.table_id.clone();
        async move {
            let row: (String, f64, Option<f64>) = sqlx::query_as(
                "SELECT status, EXTRACT(EPOCH FROM heartbeat_at)::FLOAT8, \
                 EXTRACT(EPOCH FROM completed_at)::FLOAT8 FROM table_restores WHERE table_id = $1",
            )
            .bind(&table_id)
            .fetch_one(&catalog)
            .await
            .expect("the job record");
            row
        }
    };
    let (status, heartbeat_before, _) = record(&s).await;
    assert_eq!(status, "RUNNING");

    // The reconciler's FAILED write, with its removal not landed.
    let written = sqlx::query(
        "UPDATE table_restores SET status = 'FAILED', completed_at = now(), \
         failure_reason = 'owner dead' WHERE table_id = $1 AND status = 'RUNNING'",
    )
    .bind(&desc.table_id)
    .execute(&s.catalog)
    .await
    .expect("fail the record")
    .rows_affected();
    assert_eq!(written, 1);

    // The copy's next heartbeat matches no row; the copy stops and its claim
    // session ends, with the gate still held. Observed through the advisory
    // lock the session holds rather than a sleep; the deadline is well past
    // one heartbeat period.
    let started = std::time::Instant::now();
    let deadline = tokio::time::Instant::now()
        + extenddb_storage::backup_catalog::JOB_HEARTBEAT_INTERVAL
        + std::time::Duration::from_secs(25);
    while restore_lock_holder(&s, ACCOUNT, "hf_dst").await.is_some() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the copy did not stop at its next heartbeat after its record was failed"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(
        started.elapsed() >= std::time::Duration::from_secs(5),
        "the copy stopped at a heartbeat, not at the write: {:?}",
        started.elapsed()
    );
    let (status, heartbeat_after, completed_at) = record(&s).await;
    assert_eq!(
        status, "FAILED",
        "the record is left as the reconciler wrote it"
    );
    assert_eq!(
        heartbeat_after, heartbeat_before,
        "a heartbeat on a FAILED record refreshes nothing"
    );
    assert!(completed_at.is_some());
    assert_eq!(
        table_status(&s, "hf_dst").await.as_deref(),
        Some("CREATING"),
        "the target is left to the reconciler, not removed by the copy"
    );
    gate.commit().await.expect("release the gate");
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert_eq!(
        data_rows(&s, &desc.table_id).await,
        0,
        "the stopped copy wrote nothing once the gate opened"
    );
    assert_eq!(
        table_status(&s, "hf_dst").await.as_deref(),
        Some("CREATING")
    );
    assert!(restore_lock_holder(&s, ACCOUNT, "hf_dst").await.is_none());

    // The pair is the FAILED-target duty's: listed once the record is stale,
    // and the removal lands.
    tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;
    let dead = s
        .engine
        .list_dead_restore_jobs(std::time::Duration::from_secs(1))
        .await
        .expect("list");
    assert_eq!(dead.len(), 1, "{dead:?}");
    assert_eq!(
        dead[0].status,
        extenddb_storage::backup_catalog::JobStatus::Failed
    );
    assert!(
        s.engine
            .remove_restore_target(&dead[0].target)
            .await
            .expect("remove")
    );
    assert_eq!(table_status(&s, "hf_dst").await, None);
    assert!(!data_table_exists(&s, &desc.table_id).await);
    s.cleanup().await;
}

#[tokio::test]
async fn restored_index_rows_match_the_write_path() {
    if base_conn().is_none() {
        eprintln!("SKIP restored_index_rows_match_the_write_path: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    let src = indexed_source_with(&s, "wp_src", 1_100).await;
    let backup = s
        .engine
        .create(ACCOUNT, "wp_src", "b", JobPermit::detached())
        .await
        .expect("backup");
    let desc = restore(&s, "wp_dst", &backup.backup_arn)
        .await
        .expect("restore");
    assert_eq!(table_status(&s, "wp_dst").await.as_deref(), Some("ACTIVE"));
    let rows = |id: String| {
        let db = s.db.clone();
        async move {
            sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
                "SELECT to_jsonb(t)::text FROM \"_ddb_{id}\" t ORDER BY 1"
            )))
            .fetch_all(&db)
            .await
            .expect("rows")
        }
    };
    let (src_gi, src_li) = gi_li(&s, &src).await;
    let (dst_gi, dst_li) = gi_li(&s, &desc.table_id).await;
    let base = rows(desc.table_id.clone()).await;
    assert_eq!(base.len(), 1_100);
    assert_eq!(base, rows(src.clone()).await);
    for (a, b) in [(src_gi, dst_gi), (src_li, dst_li)] {
        let want = rows(a).await;
        assert!(!want.is_empty() && want.len() < 1_100, "partial membership");
        assert_eq!(rows(b).await, want);
    }
    assert!(xmins(&s, &desc.table_id).await.len() >= 3);
    s.cleanup().await;
}

/// The definition read reports a lost connection as `Transient`, not
/// `Internal`: DescribeBackup answers without feature details only for a
/// definition that does not decode, so a failover must not reach it as
/// `Internal`. The engine's catalog sessions are terminated, as a failover or
/// an administrator restart would; the next read runs on one of them (the
/// pool does not test a connection before handing it out).
#[tokio::test]
async fn a_definition_read_that_loses_its_connection_is_transient() {
    if base_conn().is_none() {
        eprintln!("SKIP a_definition_read_that_loses_its_connection_is_transient: no PostgreSQL");
        return;
    }
    let s = scratch().await;
    let missing = format!("arn:aws:dynamodb:{REGION}:{ACCOUNT}:table/t/backup/01");
    match s.engine.restore_source(ACCOUNT, &missing).await {
        Err(StorageError::Validation(m)) => assert!(m.contains("Backup not found"), "{m}"),
        other => panic!("a missing backup before the failover: {:?}", other.err()),
    }

    let catalog_db = &s.db_names[0];
    sqlx::query(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
         WHERE datname = $1 AND pid <> pg_backend_pid()",
    )
    .bind(catalog_db)
    .execute(&s.admin)
    .await
    .expect("terminate the catalog sessions");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let left: i64 =
            sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE datname = $1")
                .bind(catalog_db)
                .fetch_one(&s.admin)
                .await
                .expect("pg_stat_activity");
        if left == 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{left} sessions survived"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    match s.engine.restore_source(ACCOUNT, &missing).await {
        Err(StorageError::Transient(m)) => assert!(m.contains("Database error"), "{m}"),
        other => panic!("a read on a terminated session must be Transient: {other:?}"),
    }
    // And the engine recovers: a later read reconnects.
    let mut recovered = false;
    for _ in 0..10 {
        if let Err(StorageError::Validation(_)) = s.engine.restore_source(ACCOUNT, &missing).await {
            recovered = true;
            break;
        }
    }
    assert!(recovered, "the pool reconnects after the failover");
    s.cleanup().await;
}

// --- U+0000 and U+0001 in restored keys, indexes and items ----------------------

#[path = "backup_restore/control_chars.rs"]
mod control_chars;

// --- the catalog index -----------------------------------------------------------

/// A catalog row for a backup of `table` in `account` minted now, with the
/// manifest fixture's source table, in the `catalog_index` module's store.
fn catalog_index_row(
    account: &str,
    table: &str,
    name: &str,
) -> extenddb_storage::backup_catalog::BackupRow {
    catalog_index::row(account, table, name)
}

mod catalog_index {
    use extenddb_core::backup_format::BackupArn;
    use extenddb_storage::BackupCatalog;
    use extenddb_storage::backup_catalog::{
        BackupRow, BackupStatus, DeleteStart, Heartbeat, JobStatus, RestoreTargetKey, StaleClock,
        StatusFields, StoreIdentity, StoreKind, TimeBounds, UNOWNED_GENERATION, WriteOutcome,
    };
    use std::sync::atomic::Ordering;

    use futures::TryStreamExt;

    use super::migrations_support::proxy::Proxy;
    use super::*;

    pub(super) fn store() -> StoreIdentity {
        StoreIdentity {
            store_kind: StoreKind::Filesystem,
            store_root: "/var/lib/extenddb/backups".to_owned(),
            store_id: "store-1".to_owned(),
        }
    }

    /// A row for a backup of `table` in `account` minted now, with the
    /// manifest fixture's source table.
    pub(super) fn row(account: &str, table: &str, name: &str) -> BackupRow {
        let backup_id = extenddb_storage::util::new_backup_id();
        let backup_arn = extenddb_storage::util::backup_arn(REGION, account, table, &backup_id);
        let manifest: serde_json::Value = serde_json::from_str(include_str!(
            "../../core/testdata/extenddb-manifest/v1.json"
        ))
        .expect("fixture");
        BackupRow {
            backup_id: backup_id.clone(),
            account_id: account.to_owned(),
            table_name: table.to_owned(),
            backup_arn: backup_arn.clone(),
            backup_name: name.to_owned(),
            status: BackupStatus::Creating,
            store: store(),
            size_bytes: 0,
            item_count: 0,
            created_at: extenddb_storage::util::backup_creation_date_time(&backup_id).unwrap(),
            completed_at: None,
            failure_reason: None,
            source_table_details_json: manifest["source_table"].clone(),
            owner_generation: 0,
            heartbeat_at: 0.0,
        }
    }

    fn arn_of(row: &BackupRow) -> BackupArn {
        BackupArn::parse(&row.backup_arn).unwrap()
    }

    /// The claim: a second claim of the same backup is refused while the
    /// first is held, the heartbeat confirms the claim and refreshes the
    /// row, a status write is conditioned on the generation and the `from`
    /// status, and the row is read back by account, backup id, table and ARN.
    #[tokio::test]
    async fn claim_backup_excludes_a_second_owner_and_fences_its_writes() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP claim_backup_excludes_a_second_owner_and_fences_its_writes: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        assert!(
            uuid::Uuid::parse_str(&s.engine.catalog_id().await.expect("id")).is_ok(),
            "the catalog has an id from the migration"
        );
        assert!(
            !s.engine
                .check_maintenance_claim(std::time::Duration::from_secs(300))
                .await
                .expect("check")
        );
        let row = row(ACCOUNT, "Music", "nightly");
        assert_eq!(backup_lock_holder(&s, &row.backup_id).await, None);
        let claim = s.engine.claim_backup(&row).await.expect("claim");
        assert_ne!(claim.generation(), UNOWNED_GENERATION);
        // The claim is the advisory lock on the claim session, held for the
        // claim's life: what excludes a second owner before any row exists.
        let holder = backup_lock_holder(&s, &row.backup_id)
            .await
            .expect("the claim session holds the backup's advisory lock");
        let second = s.engine.claim_backup(&row).await.err();
        assert!(
            matches!(second, Some(StorageError::AlreadyExists(_))),
            "{second:?}"
        );
        assert_eq!(
            backup_lock_holder(&s, &row.backup_id).await,
            Some(holder),
            "the refused claim took nothing"
        );
        let stored = s
            .engine
            .read_backup_row(&arn_of(&row))
            .await
            .expect("read")
            .expect("the row exists");
        assert_eq!(stored.status, BackupStatus::Creating);
        assert_eq!(stored.owner_generation, claim.generation());
        assert_eq!(stored.store, store());
        assert_eq!(stored.created_at, row.created_at);
        assert_eq!(
            stored.source_table_details_json,
            row.source_table_details_json
        );
        let before = stored.heartbeat_at;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert_eq!(
            claim.heartbeat().await.expect("heartbeat"),
            Heartbeat::Confirmed
        );
        let after = s
            .engine
            .read_backup_row(&arn_of(&row))
            .await
            .unwrap()
            .unwrap()
            .heartbeat_at;
        assert!(after > before, "{after} > {before}");

        // The same id under another account, table or region finds nothing.
        let other_account =
            BackupArn::new("aws", REGION, OTHER_ACCOUNT, "Music", &row.backup_id).unwrap();
        assert!(
            s.engine
                .read_backup_row(&other_account)
                .await
                .unwrap()
                .is_none()
        );
        let other_table = BackupArn::new("aws", REGION, ACCOUNT, "Other", &row.backup_id).unwrap();
        assert!(
            s.engine
                .read_backup_row(&other_table)
                .await
                .unwrap()
                .is_none()
        );
        let other_region =
            BackupArn::new("aws", "eu-west-1", ACCOUNT, "Music", &row.backup_id).unwrap();
        assert!(
            s.engine
                .read_backup_row(&other_region)
                .await
                .unwrap()
                .is_none()
        );

        // A write from the wrong state matches nothing; the right one matches
        // once, and the row then carries what it set.
        let fields = StatusFields {
            size_bytes: Some(1234),
            item_count: Some(5),
            failure_reason: None,
            source_table_details_json: None,
            completed: true,
        };
        assert_eq!(
            claim
                .set_status(JobStatus::Running, JobStatus::Available, &fields)
                .await
                .unwrap(),
            WriteOutcome::NotMatched
        );
        assert_eq!(
            claim
                .set_status(JobStatus::Creating, JobStatus::Available, &fields)
                .await
                .unwrap(),
            WriteOutcome::Matched
        );
        assert_eq!(
            claim
                .set_status(JobStatus::Creating, JobStatus::Available, &fields)
                .await
                .unwrap(),
            WriteOutcome::NotMatched
        );
        let read = claim.read().await.expect("read");
        assert_eq!(read.status, JobStatus::Available);
        assert_eq!(read.owner_generation, claim.generation());
        let stored = s
            .engine
            .read_backup_row(&arn_of(&row))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.status, BackupStatus::Available);
        assert_eq!(stored.size_bytes, 1234);
        assert_eq!(stored.item_count, 5);
        assert!(stored.completed_at.is_some());

        // A row another generation took over confirms nothing for this claim.
        sqlx::query(
            "UPDATE backup_index SET owner_generation = owner_generation + 1 WHERE backup_id = $1",
        )
        .bind(&row.backup_id)
        .execute(&s.catalog)
        .await
        .expect("take over");
        assert_eq!(claim.heartbeat().await.expect("heartbeat"), Heartbeat::Lost);
        assert_eq!(
            claim
                .set_status(
                    JobStatus::Available,
                    JobStatus::Failed,
                    &StatusFields::default()
                )
                .await
                .unwrap(),
            WriteOutcome::NotMatched
        );
        drop(claim);
        // The lock went with the claim's session (the server releases it when
        // the connection closes, a moment after the drop): the row can be
        // claimed by a successor only through its insert, which the existing
        // row refuses.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        while backup_lock_holder(&s, &row.backup_id).await.is_some() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the advisory lock outlived the dropped claim"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let third = s.engine.claim_backup(&row).await.err();
        assert!(
            matches!(third, Some(StorageError::AlreadyExists(_))),
            "{third:?}"
        );
        s.cleanup().await;
    }

    /// `start_backup_delete` runs under the `backup_index` row's lock: a
    /// transaction holding the row `FOR UPDATE` while it registers a CREATING
    /// target makes the delete wait, and when it commits the delete sees the
    /// registration and answers `InUse`, with the row left AVAILABLE. Without
    /// the `FOR UPDATE` the delete reads the row and the in-use rule past the
    /// uncommitted registration and then waits on the row in its DELETING
    /// write instead, so a wait alone cannot tell the two apart: the
    /// `pg_stat_activity` probe below is scoped to the `SELECT ... FOR
    /// UPDATE` text, and a delete that waits in its `UPDATE` never satisfies
    /// it and fails the probe's deadline. That probe is what pins the lock;
    /// the `InUse` answer after the commit is the second check.
    #[tokio::test]
    async fn start_backup_delete_waits_for_the_row_lock_and_then_sees_the_registration() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP start_backup_delete_waits_for_the_row_lock_and_then_sees_the_registration: no PostgreSQL"
            );
            return;
        }
        waits_for_the_row_lock_and_then_sees_the_registration(false).await;
    }

    /// `forget_available_backup_row` runs under the same lock: the outright
    /// removal waits in the `SELECT ... FOR UPDATE` while a registration
    /// holds the row, then answers `InUse` and leaves the row AVAILABLE.
    /// Without the lock it would wait in its `DELETE` instead, and then
    /// remove the row the committed registration reads.
    #[tokio::test]
    async fn forget_available_backup_row_waits_for_the_row_lock_and_then_sees_the_registration() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP forget_available_backup_row_waits_for_the_row_lock_and_then_sees_the_registration: no PostgreSQL"
            );
            return;
        }
        waits_for_the_row_lock_and_then_sees_the_registration(true).await;
    }

    /// The two cells above: `start_backup_delete`, or with `remove`
    /// `forget_available_backup_row`, against a registration holding the
    /// row's lock.
    async fn waits_for_the_row_lock_and_then_sees_the_registration(remove: bool) {
        let s = scratch().await;
        let row = row(ACCOUNT, "Music", "nightly");
        let key = row.key();
        let claim = s.engine.claim_backup(&row).await.expect("claim");
        assert_eq!(
            claim
                .set_status(
                    JobStatus::Creating,
                    JobStatus::Available,
                    &StatusFields::default()
                )
                .await
                .unwrap(),
            WriteOutcome::Matched
        );
        indexed_source(&s, "lk_target").await;
        let target_id = table_id_of(&s, "lk_target").await.unwrap();

        // The registration's side: lock the row, then register the target,
        // in one transaction that stays open.
        let mut registration = s.catalog.begin().await.expect("begin");
        let status: String = sqlx::query_scalar(
            "SELECT status FROM backup_index WHERE account_id = $1 AND backup_id = $2 FOR UPDATE",
        )
        .bind(&key.account_id)
        .bind(&key.backup_id)
        .fetch_one(&mut *registration)
        .await
        .expect("lock the row");
        assert_eq!(status, "AVAILABLE");
        sqlx::query(
            "INSERT INTO table_restores (table_id, source_backup_arn, source_table_arn, \
             restore_date_time, status, kind, owner_generation, heartbeat_at) \
             VALUES ($1, $2, 'arn:aws:dynamodb:us-east-1:123456789012:table/Music', now(), \
             'RUNNING', 'manifest', 7, now())",
        )
        .bind(&target_id)
        .bind(&row.backup_arn)
        .execute(&mut *registration)
        .await
        .expect("register a target");
        sqlx::query(
            "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL \
             WHERE table_id = $1",
        )
        .bind(&target_id)
        .execute(&mut *registration)
        .await
        .expect("make it CREATING");

        let engine = s.engine.clone();
        let deleting = tokio::spawn(async move {
            let key = key;
            if remove {
                engine
                    .forget_available_backup_row(&key)
                    .await
                    .map(|answer| match answer {
                        extenddb_storage::backup_catalog::ForgetRow::Removed => {
                            DeleteStart::Deleting
                        }
                        extenddb_storage::backup_catalog::ForgetRow::InUse(table) => {
                            DeleteStart::InUse(table)
                        }
                        extenddb_storage::backup_catalog::ForgetRow::Status(status) => {
                            DeleteStart::Status(status)
                        }
                    })
            } else {
                engine.start_backup_delete(&key).await
            }
        });
        // The delete is waiting on the registration's transaction, in its
        // `SELECT ... FOR UPDATE` (scoped to this database and that statement:
        // other tests of this binary produce row-lock waits of their own, and
        // without the lock the wait would be the DELETING write's instead).
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
                 AND wait_event_type = 'Lock' \
                 AND query LIKE 'SELECT status FROM backup_index%FOR UPDATE'",
            )
            .fetch_one(&s.catalog)
            .await
            .expect("count waiters");
            if waiting >= 1 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the delete step (remove: {remove}) did not wait for the row lock"
            );
            assert!(
                !deleting.is_finished(),
                "the delete answered under the lock"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(
            !deleting.is_finished(),
            "the delete answered under the lock"
        );
        registration
            .commit()
            .await
            .expect("commit the registration");
        let answer = tokio::time::timeout(std::time::Duration::from_secs(30), deleting)
            .await
            .expect("the delete finishes once the lock is released")
            .expect("task")
            .expect("the delete step");
        assert_eq!(answer, DeleteStart::InUse("lk_target".to_owned()));
        assert_eq!(
            s.engine
                .read_backup_row(&arn_of(&row))
                .await
                .unwrap()
                .unwrap()
                .status,
            BackupStatus::Available,
            "the refused delete leaves the row AVAILABLE"
        );
        drop(claim);
        s.cleanup().await;
    }

    /// The FAILED-target duty's listing: a FAILED record whose table is
    /// still a CREATING restore target (the FAILED write landed and the
    /// removal did not) is not listed while the record is fresh (the job
    /// may still be on its own failure path), is listed once `completed_at`
    /// is older than the stale window, with its status, and its target is
    /// then removed with no second FAILED write; a FAILED record without a
    /// `completed_at` is aged by its heartbeat; a FAILED record whose table
    /// is ACTIVE is never listed. While the target is CREATING under the
    /// FAILED record the backup is in use (the rule reads the target's
    /// status, not the job's) and DeleteBackup is refused; the removal frees
    /// it.
    #[tokio::test]
    async fn a_failed_record_whose_target_removal_failed_is_listed_once_stale_and_removed() {
        use extenddb_storage::backup_catalog::RestoreKind;
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_failed_record_whose_target_removal_failed_is_listed_once_stale_and_removed: no PostgreSQL"
            );
            return;
        }
        let stale = std::time::Duration::from_secs(300);
        let s = scratch().await;
        indexed_source(&s, "ft_src").await;
        let backup = s
            .engine
            .create(ACCOUNT, "ft_src", "b", JobPermit::detached())
            .await
            .expect("backup");
        let desc = restore(&s, "ft_dst", &backup.backup_arn)
            .await
            .expect("restore");
        let key = RestoreTargetKey {
            account_id: ACCOUNT.to_owned(),
            table_name: "ft_dst".to_owned(),
            table_id: desc.table_id.clone(),
        };
        // The state the probe left: a dead restore, failed by the reconciler
        // (or by the job's own failure path), whose target removal failed.
        sqlx::query(
            "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL \
             WHERE table_id = $1",
        )
        .bind(&desc.table_id)
        .execute(&s.catalog)
        .await
        .expect("interrupt");
        sqlx::query(
            "UPDATE table_restores SET status = 'RUNNING', completed_at = NULL, \
             heartbeat_at = NOW() - INTERVAL '10 minutes' WHERE table_id = $1",
        )
        .bind(&desc.table_id)
        .execute(&s.catalog)
        .await
        .expect("age the heartbeat");
        let dead = s.engine.list_dead_restore_jobs(stale).await.expect("list");
        assert_eq!(dead.len(), 1);
        assert_eq!(dead[0].status, JobStatus::Running);
        assert!(
            s.engine
                .fail_restore_job(
                    &key,
                    dead[0].owner_generation,
                    dead[0].heartbeat_at,
                    "owner dead"
                )
                .await
                .expect("fail")
        );
        assert_eq!(
            job_status(&s, &desc.table_id).await.as_deref(),
            Some("FAILED")
        );
        assert_eq!(
            table_status(&s, "ft_dst").await.as_deref(),
            Some("CREATING")
        );

        // Fresh: the record was just failed; whoever failed it may still be
        // removing the target.
        assert!(
            s.engine
                .list_dead_restore_jobs(stale)
                .await
                .expect("list")
                .is_empty(),
            "a FAILED record within the stale window is left to its writer"
        );
        // Stale: listed, as FAILED, for the FAILED-target duty.
        sqlx::query(
            "UPDATE table_restores SET completed_at = NOW() - INTERVAL '10 minutes' \
             WHERE table_id = $1",
        )
        .bind(&desc.table_id)
        .execute(&s.catalog)
        .await
        .expect("age the FAILED record");
        let dead = s.engine.list_dead_restore_jobs(stale).await.expect("list");
        assert_eq!(dead.len(), 1, "{dead:?}");
        assert_eq!(dead[0].target, key);
        assert_eq!(dead[0].status, JobStatus::Failed);
        assert_eq!(dead[0].kind, RestoreKind::Legacy);
        assert_eq!(dead[0].source_backup_arn, backup.backup_arn);
        // A FAILED record without `completed_at` (a failure path that did
        // not stamp one) is aged by its heartbeat: fresh, not listed; stale,
        // listed.
        sqlx::query(
            "UPDATE table_restores SET completed_at = NULL, heartbeat_at = NOW() \
             WHERE table_id = $1",
        )
        .bind(&desc.table_id)
        .execute(&s.catalog)
        .await
        .expect("clear completed_at, fresh heartbeat");
        assert!(
            s.engine
                .list_dead_restore_jobs(stale)
                .await
                .expect("list")
                .is_empty()
        );
        sqlx::query(
            "UPDATE table_restores SET heartbeat_at = NOW() - INTERVAL '10 minutes' \
             WHERE table_id = $1",
        )
        .bind(&desc.table_id)
        .execute(&s.catalog)
        .await
        .expect("age the heartbeat");
        assert_eq!(
            s.engine
                .list_dead_restore_jobs(stale)
                .await
                .expect("list")
                .len(),
            1
        );
        // A FAILED record whose table the removal already moved to DELETING
        // (the claim landed, the drop did not) is the control plane's row.
        sqlx::query("UPDATE tables SET table_status = 'DELETING' WHERE table_id = $1")
            .bind(&desc.table_id)
            .execute(&s.catalog)
            .await
            .expect("DELETING");
        assert!(
            s.engine
                .list_dead_restore_jobs(stale)
                .await
                .expect("list")
                .is_empty()
        );
        sqlx::query("UPDATE tables SET table_status = 'CREATING' WHERE table_id = $1")
            .bind(&desc.table_id)
            .execute(&s.catalog)
            .await
            .expect("CREATING again");
        // The in-use rule reads the target's status, not the job's: with the
        // record FAILED and the target still CREATING, the backup is in use
        // (naming the target) and the legacy delete is refused.
        let backup_key = extenddb_storage::backup_catalog::BackupKey::from_arn(
            &extenddb_core::backup_format::BackupArn::parse(&backup.backup_arn).expect("arn"),
        );
        assert_eq!(
            s.engine
                .backup_in_use(&backup_key)
                .await
                .expect("in use")
                .as_deref(),
            Some("ft_dst"),
            "a CREATING target under a FAILED record keeps its backup in use"
        );
        let refused = s.engine.delete(ACCOUNT, &backup.backup_arn).await;
        assert!(
            matches!(refused, Err(StorageError::BackupInUse(_))),
            "DeleteBackup while the target is CREATING: {refused:?}"
        );
        // The reconciler's FAILED-target duty: no second FAILED write, the
        // target removed.
        assert!(
            !s.engine
                .fail_restore_job(
                    &key,
                    dead[0].owner_generation,
                    dead[0].heartbeat_at,
                    "owner dead"
                )
                .await
                .expect("fail again"),
            "a FAILED record is not RUNNING"
        );
        assert!(s.engine.remove_restore_target(&key).await.expect("remove"));
        assert_eq!(table_status(&s, "ft_dst").await, None);
        assert!(!data_table_exists(&s, &desc.table_id).await);
        // The removal frees the backup: no longer in use, and deletable.
        assert_eq!(
            s.engine.backup_in_use(&backup_key).await.expect("in use"),
            None
        );
        assert!(
            s.engine
                .list_dead_restore_jobs(stale)
                .await
                .expect("list")
                .is_empty()
        );

        // A FAILED record whose table is ACTIVE (a flip that won against a
        // late FAILED write) is nobody's duty.
        let again = restore(&s, "ft_dst", &backup.backup_arn)
            .await
            .expect("restore again");
        assert_eq!(table_status(&s, "ft_dst").await.as_deref(), Some("ACTIVE"));
        sqlx::query(
            "UPDATE table_restores SET status = 'FAILED', \
             completed_at = NOW() - INTERVAL '10 minutes' WHERE table_id = $1",
        )
        .bind(&again.table_id)
        .execute(&s.catalog)
        .await
        .expect("fail the record of an ACTIVE table");
        assert!(
            s.engine
                .list_dead_restore_jobs(stale)
                .await
                .expect("list")
                .is_empty(),
            "an ACTIVE table is never a target to remove"
        );
        s.engine
            .delete(ACCOUNT, &backup.backup_arn)
            .await
            .expect("DeleteBackup once no CREATING target reads the backup");
        s.cleanup().await;
    }

    /// The two conditions that make a target's removal exclusive with its
    /// ACTIVE flip and with every other table: `abort_restore`'s claim is
    /// conditional on CREATING, so against an ACTIVE table with the right id
    /// it does nothing (as does `remove_restore_target`); and
    /// `remove_restore_target` matches the account and name as well as the
    /// id, so the right id under another account or name removes nothing.
    #[tokio::test]
    async fn a_target_is_removed_only_while_creating_and_only_under_its_full_key() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_target_is_removed_only_while_creating_and_only_under_its_full_key: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        indexed_source(&s, "ex_src").await;
        let backup = s
            .engine
            .create(ACCOUNT, "ex_src", "b", JobPermit::detached())
            .await
            .expect("backup");
        let desc = restore(&s, "ex_dst", &backup.backup_arn)
            .await
            .expect("restore");
        assert_eq!(table_status(&s, "ex_dst").await.as_deref(), Some("ACTIVE"));
        let key = RestoreTargetKey {
            account_id: ACCOUNT.to_owned(),
            table_name: "ex_dst".to_owned(),
            table_id: desc.table_id.clone(),
        };

        // ACTIVE with the right id: the ordering where the copy's flip won.
        assert!(
            !s.engine
                .abort_restore(&desc.table_id)
                .await
                .expect("abort against ACTIVE"),
            "abort_restore claims only a CREATING table"
        );
        assert_eq!(table_status(&s, "ex_dst").await.as_deref(), Some("ACTIVE"));
        assert!(data_table_exists(&s, &desc.table_id).await);
        assert!(
            !s.engine
                .remove_restore_target(&key)
                .await
                .expect("remove against ACTIVE")
        );
        assert_eq!(table_status(&s, "ex_dst").await.as_deref(), Some("ACTIVE"));

        // CREATING, the right id, the wrong account or name: nothing.
        sqlx::query(
            "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL \
             WHERE table_id = $1",
        )
        .bind(&desc.table_id)
        .execute(&s.catalog)
        .await
        .expect("make it a target");
        let other_account = RestoreTargetKey {
            account_id: OTHER_ACCOUNT.to_owned(),
            ..key.clone()
        };
        let other_name = RestoreTargetKey {
            table_name: "ex_other".to_owned(),
            ..key.clone()
        };
        for (wrong, differs_in) in [(&other_account, "account"), (&other_name, "name")] {
            assert!(
                !s.engine
                    .remove_restore_target(wrong)
                    .await
                    .expect("remove under the wrong key"),
                "a key differing in its {differs_in} removes nothing"
            );
            assert_eq!(
                table_status(&s, "ex_dst").await.as_deref(),
                Some("CREATING")
            );
            assert!(data_table_exists(&s, &desc.table_id).await);
        }
        // The full key removes it.
        assert!(s.engine.remove_restore_target(&key).await.expect("remove"));
        assert_eq!(table_status(&s, "ex_dst").await, None);
        assert!(!data_table_exists(&s, &desc.table_id).await);
        s.cleanup().await;
    }

    /// DeleteBackup's first step and the tombstone writes: only an AVAILABLE
    /// row moves to DELETING; a CREATING row answers its status; a backup a
    /// CREATING restore target reads answers the target's name; DELETING
    /// moves to DELETED once; a DELETED row is removed once; a missing row is
    /// "Backup not found".
    #[tokio::test]
    async fn start_backup_delete_checks_the_status_and_the_in_use_rule_under_the_lock() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP start_backup_delete_checks_the_status_and_the_in_use_rule_under_the_lock: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let row = row(ACCOUNT, "Music", "nightly");
        let key = row.key();
        assert!(matches!(
            s.engine.start_backup_delete(&key).await,
            Err(StorageError::Validation(m)) if m.contains("Backup not found")
        ));
        let claim = s.engine.claim_backup(&row).await.expect("claim");
        assert_eq!(
            s.engine.start_backup_delete(&key).await.unwrap(),
            DeleteStart::Status(BackupStatus::Creating)
        );
        assert_eq!(
            claim
                .set_status(
                    JobStatus::Creating,
                    JobStatus::Available,
                    &StatusFields::default()
                )
                .await
                .unwrap(),
            WriteOutcome::Matched
        );
        assert_eq!(s.engine.backup_in_use(&key).await.unwrap(), None);

        // A CREATING restore target registered from the backup: in use,
        // naming the target; an ACTIVE one is not.
        indexed_source(&s, "del_target").await;
        let target_id = table_id_of(&s, "del_target").await.unwrap();
        sqlx::query(
            "INSERT INTO table_restores (table_id, source_backup_arn, source_table_arn, \
             restore_date_time, status, kind, owner_generation, heartbeat_at) \
             VALUES ($1, $2, 'arn:aws:dynamodb:us-east-1:123456789012:table/Music', now(), \
             'RUNNING', 'manifest', 7, now())",
        )
        .bind(&target_id)
        .bind(&row.backup_arn)
        .execute(&s.catalog)
        .await
        .expect("register a target");
        sqlx::query("UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL WHERE table_id = $1")
            .bind(&target_id)
            .execute(&s.catalog)
            .await
            .expect("make it CREATING");
        assert_eq!(
            s.engine.backup_in_use(&key).await.unwrap().as_deref(),
            Some("del_target")
        );
        assert_eq!(
            s.engine.start_backup_delete(&key).await.unwrap(),
            DeleteStart::InUse("del_target".to_owned())
        );
        assert_eq!(
            s.engine.forget_available_backup_row(&key).await.unwrap(),
            extenddb_storage::backup_catalog::ForgetRow::InUse("del_target".to_owned()),
            "the outright removal keeps the in-use rule"
        );
        assert_eq!(
            s.engine
                .read_backup_row(&arn_of(&row))
                .await
                .unwrap()
                .unwrap()
                .status,
            BackupStatus::Available,
            "a refused delete leaves the row AVAILABLE"
        );
        sqlx::query("UPDATE tables SET table_status = 'ACTIVE' WHERE table_id = $1")
            .bind(&target_id)
            .execute(&s.catalog)
            .await
            .expect("make it ACTIVE");
        assert_eq!(s.engine.backup_in_use(&key).await.unwrap(), None);

        assert_eq!(
            s.engine.start_backup_delete(&key).await.unwrap(),
            DeleteStart::Deleting
        );
        assert_eq!(
            s.engine.start_backup_delete(&key).await.unwrap(),
            DeleteStart::Status(BackupStatus::Deleting),
            "a retry finds the row DELETING"
        );
        assert_eq!(
            s.engine.forget_available_backup_row(&key).await.unwrap(),
            extenddb_storage::backup_catalog::ForgetRow::Status(BackupStatus::Deleting),
            "only an AVAILABLE row is removed outright"
        );
        // An AVAILABLE row goes outright, read and listed nowhere, with no
        // tombstone; a second removal finds no row.
        let mut adopted = catalog_index_row(ACCOUNT, "Music", "adopted");
        adopted.status = BackupStatus::Available;
        assert!(s.engine.insert_backup_row(&adopted).await.expect("insert"));
        assert_eq!(
            s.engine
                .forget_available_backup_row(&adopted.key())
                .await
                .unwrap(),
            extenddb_storage::backup_catalog::ForgetRow::Removed
        );
        assert!(
            s.engine
                .read_backup_row(&arn_of(&adopted))
                .await
                .unwrap()
                .is_none()
        );
        for status in [None, Some(BackupStatus::Available)] {
            let listed: Vec<BackupRow> = s
                .engine
                .list_backup_rows(status, &adopted.store)
                .try_collect()
                .await
                .unwrap();
            assert!(
                !listed.iter().any(|r| r.backup_arn == adopted.backup_arn),
                "{status:?}"
            );
        }
        let by_account: Vec<BackupRow> = s
            .engine
            .list_account_backup_rows(&adopted.account_id, None, &TimeBounds::default())
            .try_collect()
            .await
            .unwrap();
        assert!(
            !by_account
                .iter()
                .any(|r| r.backup_arn == adopted.backup_arn)
        );
        assert!(matches!(
            s.engine.forget_available_backup_row(&adopted.key()).await,
            Err(StorageError::Validation(m)) if m.contains("Backup not found")
        ));
        assert!(
            !s.engine
                .remove_backup_row(&key, row.store.store_kind, &row.store.store_root)
                .await
                .unwrap(),
            "DELETING is not a tombstone"
        );
        assert!(s.engine.set_backup_deleted(&key).await.unwrap());
        assert!(!s.engine.set_backup_deleted(&key).await.unwrap());
        let stored = s
            .engine
            .read_backup_row(&arn_of(&row))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.status, BackupStatus::Deleted);
        assert!(stored.completed_at.is_some());
        // A row another writer moved to another store after the caller read it
        // is left by a removal that names the store read.
        let moved_to = StoreIdentity {
            store_kind: row.store.store_kind,
            store_root: format!("{}-moved", row.store.store_root),
            store_id: "moved-1".to_owned(),
        };
        assert_eq!(
            s.engine
                .rewrite_store(
                    row.store.store_kind,
                    &row.store.store_root,
                    std::slice::from_ref(&key),
                    &moved_to
                )
                .await
                .unwrap(),
            1
        );
        assert!(
            !s.engine
                .remove_backup_row(&key, row.store.store_kind, &row.store.store_root)
                .await
                .unwrap(),
            "a row moved to another store is left"
        );
        assert_eq!(
            s.engine
                .read_backup_row(&arn_of(&row))
                .await
                .unwrap()
                .map(|r| (r.status, r.store)),
            Some((BackupStatus::Deleted, moved_to.clone()))
        );
        // The same root under the other kind is another store: a removal that
        // names the kind it read leaves the row.
        let other_kind = StoreIdentity {
            store_kind: if moved_to.store_kind == StoreKind::S3 {
                StoreKind::Filesystem
            } else {
                StoreKind::S3
            },
            ..moved_to.clone()
        };
        assert_eq!(
            s.engine
                .rewrite_store(
                    moved_to.store_kind,
                    &moved_to.store_root,
                    std::slice::from_ref(&key),
                    &other_kind
                )
                .await
                .unwrap(),
            1
        );
        assert!(
            !s.engine
                .remove_backup_row(&key, moved_to.store_kind, &moved_to.store_root)
                .await
                .unwrap(),
            "a row moved to the other kind is left"
        );
        let moved_to = other_kind;
        assert!(
            s.engine
                .remove_backup_row(&key, moved_to.store_kind, &moved_to.store_root)
                .await
                .unwrap()
        );
        assert!(
            !s.engine
                .remove_backup_row(&key, moved_to.store_kind, &moved_to.store_root)
                .await
                .unwrap()
        );
        assert!(
            s.engine
                .read_backup_row(&arn_of(&row))
                .await
                .unwrap()
                .is_none()
        );
        drop(claim);
        s.cleanup().await;
    }

    /// The listings: by account with an optional table and the time bounds
    /// (lower inclusive, upper exclusive) in (created_at, ARN) order, and by
    /// store and status.
    #[tokio::test]
    async fn the_listings_are_scoped_and_ordered() {
        if base_conn().is_none() {
            eprintln!("SKIP the_listings_are_scoped_and_ordered: no PostgreSQL");
            return;
        }
        let s = scratch().await;
        let mut rows = Vec::new();
        for (account, table, name) in [
            (ACCOUNT, "Music", "a"),
            (ACCOUNT, "Music", "b"),
            (ACCOUNT, "Other", "c"),
            (OTHER_ACCOUNT, "Music", "d"),
        ] {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            let row = row(account, table, name);
            let claim = s.engine.claim_backup(&row).await.expect("claim");
            if name == "b" {
                assert_eq!(
                    claim
                        .set_status(
                            JobStatus::Creating,
                            JobStatus::Failed,
                            &StatusFields::default()
                        )
                        .await
                        .unwrap(),
                    WriteOutcome::Matched
                );
            }
            rows.push((row, claim));
        }
        let names = |listed: Vec<BackupRow>| -> Vec<String> {
            listed.into_iter().map(|r| r.backup_name).collect()
        };
        let all: Vec<BackupRow> = s
            .engine
            .list_account_backup_rows(ACCOUNT, None, &TimeBounds::default())
            .try_collect()
            .await
            .unwrap();
        assert_eq!(
            names(all.clone()),
            ["a", "b", "c"],
            "every status, in creation order"
        );
        assert_eq!(all[1].status, BackupStatus::Failed);
        let music: Vec<BackupRow> = s
            .engine
            .list_account_backup_rows(ACCOUNT, Some("Music"), &TimeBounds::default())
            .try_collect()
            .await
            .unwrap();
        assert_eq!(names(music), ["a", "b"]);
        let bounds = TimeBounds {
            lower: Some(rows[1].0.created_at),
            upper: Some(rows[2].0.created_at),
        };
        let bounded: Vec<BackupRow> = s
            .engine
            .list_account_backup_rows(ACCOUNT, None, &bounds)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(names(bounded), ["b"], "lower inclusive, upper exclusive");
        let other: Vec<BackupRow> = s
            .engine
            .list_account_backup_rows(OTHER_ACCOUNT, None, &TimeBounds::default())
            .try_collect()
            .await
            .unwrap();
        assert_eq!(names(other), ["d"]);

        let by_store: Vec<BackupRow> = s
            .engine
            .list_backup_rows(None, &store())
            .try_collect()
            .await
            .unwrap();
        assert_eq!(names(by_store), ["a", "b", "c", "d"]);
        let failed: Vec<BackupRow> = s
            .engine
            .list_backup_rows(Some(BackupStatus::Failed), &store())
            .try_collect()
            .await
            .unwrap();
        assert_eq!(names(failed), ["b"]);
        let elsewhere = StoreIdentity {
            store_id: "store-2".to_owned(),
            ..store()
        };
        let none: Vec<BackupRow> = s
            .engine
            .list_backup_rows(None, &elsewhere)
            .try_collect()
            .await
            .unwrap();
        assert!(none.is_empty(), "another store's rows are not listed");

        // Two rows with one `created_at` order by the ARN in byte order
        // (`backup_arn` is `COLLATE "C"`), the order the engine merges and
        // pages by, not the database's collation: under `en_US` "a" sorts
        // before "B", in byte order "B" (0x42) before "a" (0x61). The
        // column's collation is asserted first, so the cell has teeth on a
        // cluster whose default collation is already `C` (where the two
        // orders agree and the rows alone would show nothing).
        let collation: String = sqlx::query_scalar(
            "SELECT c.collname FROM pg_attribute a JOIN pg_collation c ON c.oid = a.attcollation \
             WHERE a.attrelid = 'backup_index'::regclass AND a.attname = 'backup_arn'",
        )
        .fetch_one(&s.catalog)
        .await
        .expect("the column's collation");
        assert_eq!(collation, "C", "backup_index.backup_arn is COLLATE \"C\"");
        const CASE_ACCOUNT: &str = "333333333333";
        let mut same_instant = Vec::new();
        for table in ["a", "B"] {
            let mut r = row(CASE_ACCOUNT, table, table);
            r.created_at = 1_700_000_000.0;
            let claim = s.engine.claim_backup(&r).await.expect("claim");
            same_instant.push((r, claim));
        }
        let listed: Vec<BackupRow> = s
            .engine
            .list_account_backup_rows(CASE_ACCOUNT, None, &TimeBounds::default())
            .try_collect()
            .await
            .unwrap();
        assert_eq!(
            names(listed),
            ["B", "a"],
            "equal created_at: byte order of the ARN, whatever the database's collation"
        );
        drop(same_instant);
        drop(rows);
        s.cleanup().await;
    }

    /// A catalog at the shape before migration 6 holding a finished restore
    /// and a restore the stop interrupted (its target CREATING) migrates with
    /// the registrations backfilled: the finished one DONE, the interrupted
    /// one RUNNING with `heartbeat_at` at the epoch and the unowned
    /// generation, so the reconciler's first pass fails it and removes its
    /// target.
    #[tokio::test]
    async fn migration_6_backfills_the_registrations_and_the_reconciler_removes_the_interrupted_one()
     {
        if base_conn().is_none() {
            eprintln!(
                "SKIP migration_6_backfills_the_registrations_and_the_reconciler_removes_the_interrupted_one: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        indexed_source(&s, "bf_src").await;
        let backup = s
            .engine
            .create(ACCOUNT, "bf_src", "b", JobPermit::detached())
            .await
            .expect("backup");
        let finished = restore(&s, "bf_done", &backup.backup_arn)
            .await
            .expect("restore");
        let interrupted = restore(&s, "bf_cut", &backup.backup_arn)
            .await
            .expect("restore");
        let catalog_id = s.engine.catalog_id().await.expect("id");

        // Back to the shape before migration 6: the job record's columns and
        // index gone, the registrations as the old release wrote them, the
        // interrupted target CREATING, and migration 6's ledger row deleted,
        // so the next run applies migration 6 alone.
        sqlx::raw_sql(
            "DROP INDEX IF EXISTS idx_table_restores_status; \
             DELETE FROM extenddb_migrations WHERE id = 6; \
             ALTER TABLE table_restores DROP COLUMN status, DROP COLUMN kind, \
                 DROP COLUMN store_kind, DROP COLUMN store_root, DROP COLUMN store_id, \
                 DROP COLUMN owner_generation, DROP COLUMN heartbeat_at, DROP COLUMN spool_host, \
                 DROP COLUMN file_index, DROP COLUMN items_applied, DROP COLUMN failure_reason, \
                 DROP COLUMN completed_at;",
        )
        .execute(&s.catalog)
        .await
        .expect("drop the job record's columns");
        sqlx::query(
            "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL WHERE table_id = $1",
        )
        .bind(&interrupted.table_id)
        .execute(&s.catalog)
        .await
        .expect("interrupt the second restore");
        let target =
            PostgresTarget::new(s.catalog.connect_options().as_ref().clone(), &s.db_names[1]);
        let runner = PostgresMigrations::open_unlocked(&target)
            .await
            .expect("open the runner");
        let migrations = Runner::new(&runner, "test");
        let report = migrations.migrate().await.expect("migrate again");
        runner.close().await;
        assert_eq!(report.applied.iter().map(|a| a.id).collect::<Vec<_>>(), [6]);

        #[allow(clippy::type_complexity)]
        let records: Vec<(String, String, String, i64, f64, Option<f64>)> = sqlx::query_as(
            "SELECT t.table_name, r.status, r.kind, r.owner_generation, \
             EXTRACT(EPOCH FROM r.heartbeat_at)::FLOAT8, \
             EXTRACT(EPOCH FROM r.completed_at - t.creation_date_time)::FLOAT8 \
             FROM table_restores r JOIN tables t ON t.table_id = r.table_id ORDER BY t.table_name",
        )
        .fetch_all(&s.catalog)
        .await
        .expect("read the records");
        assert_eq!(records.len(), 2, "{records:?}");
        let (name, status, kind, generation, heartbeat, completed) = &records[0];
        assert_eq!(name, "bf_cut");
        assert_eq!(status, "RUNNING");
        assert_eq!(kind, "legacy");
        assert_eq!(*generation, i64::try_from(UNOWNED_GENERATION).unwrap());
        assert_eq!(*heartbeat, 0.0, "the epoch, not NULL");
        assert_eq!(*completed, None);
        let (name, status, kind, _, _, completed) = &records[1];
        assert_eq!(name, "bf_done");
        assert_eq!(status, "DONE");
        assert_eq!(kind, "legacy");
        assert_eq!(
            *completed,
            Some(0.0),
            "completed when the table was created"
        );
        assert_eq!(
            s.engine.catalog_id().await.expect("id"),
            catalog_id,
            "a second run keeps the catalog id"
        );

        // The first reconciler pass: the interrupted restore is dead.
        let dead = s
            .engine
            .list_dead_restore_jobs(std::time::Duration::from_secs(300))
            .await
            .expect("list");
        assert_eq!(dead.len(), 1, "{dead:?}");
        assert_eq!(
            dead[0].target,
            RestoreTargetKey {
                account_id: ACCOUNT.to_owned(),
                table_name: "bf_cut".to_owned(),
                table_id: interrupted.table_id.clone(),
            }
        );
        assert_eq!(dead[0].owner_generation, UNOWNED_GENERATION);
        assert!(
            s.engine
                .fail_restore_job(
                    &dead[0].target,
                    dead[0].owner_generation,
                    dead[0].heartbeat_at,
                    "owner dead"
                )
                .await
                .unwrap()
        );
        assert!(
            s.engine
                .remove_restore_target(&dead[0].target)
                .await
                .unwrap()
        );
        assert_eq!(table_status(&s, "bf_cut").await, None);
        assert!(!data_table_exists(&s, &interrupted.table_id).await);
        assert_eq!(table_status(&s, "bf_done").await.as_deref(), Some("ACTIVE"));
        assert_eq!(table_status(&s, "bf_src").await.as_deref(), Some("ACTIVE"));
        let _ = finished;
        s.cleanup().await;
    }

    /// The legacy restore registers through the job record: RUNNING under
    /// the claim's generation while the copy runs, DONE with the ACTIVE flip.
    #[tokio::test]
    async fn a_legacy_restore_registers_a_running_job_record_and_finishes_it_done() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_legacy_restore_registers_a_running_job_record_and_finishes_it_done: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        indexed_source(&s, "jr_src").await;
        let backup = s
            .engine
            .create(ACCOUNT, "jr_src", "b", JobPermit::detached())
            .await
            .expect("backup");
        let gate = gate_copies(&s).await;
        let desc = start_restore(&s, "jr_dst", &backup.backup_arn)
            .await
            .expect("registers");
        await_copies_waiting(&s, 1).await;
        let record: (String, String, i64, f64) = sqlx::query_as(
            "SELECT status, kind, owner_generation, EXTRACT(EPOCH FROM now() - heartbeat_at)::FLOAT8 \
             FROM table_restores WHERE table_id = $1",
        )
        .bind(&desc.table_id)
        .fetch_one(&s.catalog)
        .await
        .expect("record");
        assert_eq!(record.0, "RUNNING");
        assert_eq!(record.1, "legacy");
        assert_ne!(record.2, i64::try_from(UNOWNED_GENERATION).unwrap());
        assert!(record.3 < 60.0, "a fresh heartbeat: {} s old", record.3);
        assert!(
            s.engine
                .list_dead_restore_jobs(std::time::Duration::from_secs(300))
                .await
                .unwrap()
                .is_empty(),
            "a running restore is not dead"
        );
        gate.commit().await.expect("release");
        assert_eq!(
            settled_status(&s, "jr_dst").await.as_deref(),
            Some("ACTIVE")
        );
        let record: (String, Option<f64>) = sqlx::query_as(
            "SELECT status, EXTRACT(EPOCH FROM completed_at)::FLOAT8 FROM table_restores WHERE table_id = $1",
        )
        .bind(&desc.table_id)
        .fetch_one(&s.catalog)
        .await
        .expect("record");
        assert_eq!(record.0, "DONE");
        assert!(record.1.is_some());
        s.cleanup().await;
    }

    /// `read_store_ids`: the distinct ids of the rows for a root, of every
    /// status, scoped to the kind and the root.
    #[tokio::test]
    async fn read_store_ids_lists_the_distinct_ids_of_a_root() {
        if base_conn().is_none() {
            eprintln!("SKIP read_store_ids_lists_the_distinct_ids_of_a_root: no PostgreSQL");
            return;
        }
        let s = scratch().await;
        let root = &store().store_root;
        assert!(
            s.engine
                .read_store_ids(StoreKind::Filesystem, root)
                .await
                .expect("ids")
                .is_empty()
        );
        let first = row(ACCOUNT, "Music", "a");
        let _c1 = s.engine.claim_backup(&first).await.expect("claim");
        let second = row(ACCOUNT, "Music", "b");
        let c2 = s.engine.claim_backup(&second).await.expect("claim");
        c2.set_status(
            JobStatus::Creating,
            JobStatus::Failed,
            &StatusFields::default(),
        )
        .await
        .expect("fail");
        assert_eq!(
            s.engine
                .read_store_ids(StoreKind::Filesystem, root)
                .await
                .expect("ids"),
            ["store-1"],
            "two rows of one store, of two statuses, are one id"
        );
        let mut other = row(ACCOUNT, "Songs", "c");
        other.store.store_id = "store-2".to_owned();
        let _c3 = s.engine.claim_backup(&other).await.expect("claim");
        assert_eq!(
            s.engine
                .read_store_ids(StoreKind::Filesystem, root)
                .await
                .expect("ids"),
            ["store-1", "store-2"]
        );
        assert!(
            s.engine
                .read_store_ids(StoreKind::S3, root)
                .await
                .expect("ids")
                .is_empty(),
            "another kind at the same root is another store"
        );
        assert!(
            s.engine
                .read_store_ids(StoreKind::Filesystem, "/elsewhere")
                .await
                .expect("ids")
                .is_empty()
        );
        s.cleanup().await;
    }

    /// A row of `row(ACCOUNT, table, name)` with `status`, under the store
    /// of `kind`, `root` and `id`.
    fn row_at(
        table: &str,
        name: &str,
        status: BackupStatus,
        (kind, root, id): (StoreKind, &str, &str),
    ) -> BackupRow {
        let mut row = row(ACCOUNT, table, name);
        row.status = status;
        row.store = StoreIdentity {
            store_kind: kind,
            store_root: root.to_owned(),
            store_id: id.to_owned(),
        };
        row.size_bytes = 10;
        row.item_count = 2;
        row
    }

    /// The ARNs of `rows` in the listings' (`created_at`, `backup_arn`)
    /// order.
    fn in_listing_order(rows: &[&BackupRow]) -> Vec<String> {
        let mut rows = rows.to_vec();
        rows.sort_by(|a, b| {
            a.created_at
                .total_cmp(&b.created_at)
                .then_with(|| a.backup_arn.cmp(&b.backup_arn))
        });
        rows.into_iter().map(|r| r.backup_arn.clone()).collect()
    }

    /// `list_backup_rows_by_root`: every row of the kind and root, whatever
    /// its id, of every status or of one, whole and in the listings' order;
    /// nothing of a root that differs by one byte (a trailing `/`, one
    /// character fewer), of an S3 root that differs by its `?endpoint=`
    /// suffix, or of the other kind at the same label.
    #[tokio::test]
    async fn list_backup_rows_by_root_returns_every_id_and_status_of_the_root_and_nothing_else() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP list_backup_rows_by_root_returns_every_id_and_status_of_the_root_and_nothing_else: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let root = "/srv/backups-old";
        let at = |id| (StoreKind::Filesystem, root, id);
        let mut of_root = Vec::new();
        for (i, status) in [
            BackupStatus::Available,
            BackupStatus::Deleting,
            BackupStatus::Deleted,
            BackupStatus::Failed,
        ]
        .into_iter()
        .enumerate()
        {
            let id = if i % 2 == 0 { "store-1" } else { "store-2" };
            of_root.push(row_at("Music", &format!("r{i}"), status, at(id)));
        }
        // Inserted newest first: the order asserted is the listing's.
        for row in of_root.iter().rev() {
            assert!(s.engine.insert_backup_row(row).await.expect("insert"));
        }
        let creating = row_at("Music", "job", BackupStatus::Creating, at("store-1"));
        let claim = s.engine.claim_backup(&creating).await.expect("claim");
        let slash = format!("{root}/");
        let s3 = "s3://bucket/prefix";
        let s3_endpoint = "s3://bucket/prefix?endpoint=http://127.0.0.1:9200";
        let others = [
            row_at(
                "Music",
                "slash",
                BackupStatus::Available,
                (StoreKind::Filesystem, &slash, "store-1"),
            ),
            row_at(
                "Music",
                "shorter",
                BackupStatus::Available,
                (StoreKind::Filesystem, "/srv/backups-ol", "store-1"),
            ),
            row_at(
                "Music",
                "kind",
                BackupStatus::Available,
                (StoreKind::S3, root, "store-1"),
            ),
            row_at(
                "Music",
                "s3",
                BackupStatus::Available,
                (StoreKind::S3, s3, "store-3"),
            ),
            row_at(
                "Music",
                "endpoint",
                BackupStatus::Available,
                (StoreKind::S3, s3_endpoint, "store-3"),
            ),
        ];
        for row in &others {
            assert!(s.engine.insert_backup_row(row).await.expect("insert"));
        }
        let listed = |kind: StoreKind, root: String, status: Option<BackupStatus>| {
            let engine = &s.engine;
            async move {
                let rows: Vec<BackupRow> = engine
                    .list_backup_rows_by_root(kind, &root, status)
                    .try_collect()
                    .await
                    .expect("listing");
                rows
            }
        };
        let arns = |rows: Vec<BackupRow>| -> Vec<String> {
            rows.into_iter().map(|r| r.backup_arn).collect()
        };
        let mut all: Vec<&BackupRow> = of_root.iter().collect();
        all.push(&creating);
        let whole = listed(StoreKind::Filesystem, root.to_owned(), None).await;
        assert_eq!(arns(whole.clone()), in_listing_order(&all));
        for row in &whole {
            assert_eq!(
                Some(row),
                s.engine
                    .read_backup_row(&arn_of(row))
                    .await
                    .expect("read")
                    .as_ref(),
                "the listing returns rows whole"
            );
        }
        for status in BackupStatus::ALL {
            let of_status: Vec<&BackupRow> =
                all.iter().copied().filter(|r| r.status == status).collect();
            assert_eq!(
                arns(listed(StoreKind::Filesystem, root.to_owned(), Some(status)).await),
                in_listing_order(&of_status),
                "{status}"
            );
        }
        for (kind, label, row) in [
            (StoreKind::Filesystem, slash.as_str(), &others[0]),
            (StoreKind::Filesystem, "/srv/backups-ol", &others[1]),
            (StoreKind::S3, root, &others[2]),
            (StoreKind::S3, s3, &others[3]),
            (StoreKind::S3, s3_endpoint, &others[4]),
        ] {
            assert_eq!(
                arns(listed(kind, label.to_owned(), None).await),
                std::slice::from_ref(&row.backup_arn),
                "{kind} {label}"
            );
        }
        assert!(
            listed(StoreKind::Filesystem, "/srv/backups".to_owned(), None)
                .await
                .is_empty()
        );
        drop(claim);
        s.cleanup().await;
    }

    /// `rewrite_store`: of the keys given, the rows still of the old kind
    /// and root and not CREATING get the new store, with every other column
    /// left, and are counted; a CREATING row, a row of another root, a row
    /// of the other kind at the same label and a key with no row are left
    /// and not counted; a second call counts 0; a row another writer moved
    /// to a third root before the call is left there.
    #[tokio::test]
    async fn rewrite_store_moves_only_the_old_roots_rows_that_are_not_creating() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP rewrite_store_moves_only_the_old_roots_rows_that_are_not_creating: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let old = (StoreKind::Filesystem, "/srv/backups-old", "old-1");
        let to = StoreIdentity {
            store_kind: StoreKind::Filesystem,
            store_root: "/srv/backups-new".to_owned(),
            store_id: "new-1".to_owned(),
        };
        let mut movable = Vec::new();
        for (i, status) in [
            BackupStatus::Available,
            BackupStatus::Deleting,
            BackupStatus::Deleted,
            BackupStatus::Failed,
        ]
        .into_iter()
        .enumerate()
        {
            movable.push(row_at("Music", &format!("m{i}"), status, old));
        }
        let moved_away = row_at("Music", "away", BackupStatus::Available, old);
        let other_root = row_at(
            "Music",
            "other-root",
            BackupStatus::Available,
            (StoreKind::Filesystem, "/srv/backups-other", "old-1"),
        );
        let other_kind = row_at(
            "Music",
            "other-kind",
            BackupStatus::Available,
            (StoreKind::S3, "/srv/backups-old", "old-1"),
        );
        for row in movable
            .iter()
            .chain([&moved_away, &other_root, &other_kind])
        {
            assert!(s.engine.insert_backup_row(row).await.expect("insert"));
        }
        let creating = row_at("Music", "job", BackupStatus::Creating, old);
        let claim = s.engine.claim_backup(&creating).await.expect("claim");
        let stored = |row: &BackupRow| {
            let engine = &s.engine;
            let arn = arn_of(row);
            async move {
                engine
                    .read_backup_row(&arn)
                    .await
                    .expect("read")
                    .expect("the row exists")
            }
        };
        let mut before = Vec::new();
        for row in &movable {
            before.push(stored(row).await);
        }
        // Another writer moves one row to a third root first.
        let third = StoreIdentity {
            store_kind: StoreKind::Filesystem,
            store_root: "/srv/backups-third".to_owned(),
            store_id: "third-1".to_owned(),
        };
        assert_eq!(
            s.engine
                .rewrite_store(old.0, old.1, &[moved_away.key()], &third)
                .await
                .expect("rewrite"),
            1
        );
        let mut ghost = row_at("Music", "ghost", BackupStatus::Available, old).key();
        ghost.backup_id = extenddb_storage::util::new_backup_id();
        let keys: Vec<extenddb_storage::backup_catalog::BackupKey> = movable
            .iter()
            .chain([&creating, &moved_away, &other_root, &other_kind])
            .map(BackupRow::key)
            .chain([ghost])
            .collect();
        assert_eq!(
            s.engine
                .rewrite_store(old.0, old.1, &keys, &to)
                .await
                .expect("rewrite"),
            4,
            "the four rows of the old root that are not CREATING"
        );
        for (row, before) in movable.iter().zip(&before) {
            assert_eq!(
                stored(row).await,
                BackupRow {
                    store: to.clone(),
                    ..before.clone()
                },
                "only the store changed"
            );
        }
        let creating_now = stored(&creating).await;
        assert_eq!(
            (creating_now.status, creating_now.store.store_root.as_str()),
            (BackupStatus::Creating, old.1)
        );
        assert_eq!(creating_now.owner_generation, claim.generation());
        assert_eq!(stored(&moved_away).await.store, third);
        assert_eq!(stored(&other_root).await.store, other_root.store);
        assert_eq!(stored(&other_kind).await.store, other_kind.store);
        assert_eq!(
            s.engine
                .rewrite_store(old.0, old.1, &keys, &to)
                .await
                .expect("rewrite"),
            0,
            "a second call finds nothing left to move"
        );
        let listed: Vec<BackupRow> = s
            .engine
            .list_backup_rows(None, &to)
            .try_collect()
            .await
            .expect("listing");
        let movable_refs: Vec<&BackupRow> = movable.iter().collect();
        assert_eq!(
            listed.into_iter().map(|r| r.backup_arn).collect::<Vec<_>>(),
            in_listing_order(&movable_refs)
        );
        assert_eq!(
            s.engine.read_store_ids(old.0, old.1).await.expect("ids"),
            ["old-1"],
            "the CREATING row keeps the old root"
        );
        assert_eq!(
            s.engine
                .rewrite_store(old.0, old.1, &[], &to)
                .await
                .expect("rewrite"),
            0
        );
        drop(claim);
        s.cleanup().await;
    }

    /// The store root of each row of `rows`, as the catalog holds it now.
    async fn roots_of(s: &Scratch, rows: &[&BackupRow]) -> Vec<String> {
        let mut roots = Vec::new();
        for row in rows {
            let root: String =
                sqlx::query_scalar("SELECT store_root FROM backup_index WHERE backup_id = $1")
                    .bind(&row.backup_id)
                    .fetch_one(&s.catalog)
                    .await
                    .expect("read a row's root");
            roots.push(root);
        }
        roots
    }

    /// How many backends of the scratch catalog run the rewrite's
    /// statement, waiting on a lock when `waiting`.
    async fn rewrites_running(s: &Scratch, waiting: bool) -> i64 {
        sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = $1 \
             AND query LIKE 'UPDATE backup_index SET store_kind%' \
             AND state <> 'idle' AND (NOT $2 OR wait_event_type = 'Lock')",
        )
        .bind(&s.db_names[0])
        .bind(waiting)
        .fetch_one(&s.admin)
        .await
        .expect("read pg_stat_activity")
    }

    /// Hold `FOR UPDATE` on the `backup_index` row of `row` in a
    /// transaction of the scratch catalog's pool, until it ends.
    async fn hold_row_lock(
        s: &Scratch,
        row: &BackupRow,
    ) -> sqlx::Transaction<'static, sqlx::Postgres> {
        let mut tx = s.catalog.begin().await.expect("begin");
        sqlx::query("SELECT 1 FROM backup_index WHERE backup_id = $1 FOR UPDATE")
            .bind(&row.backup_id)
            .execute(&mut *tx)
            .await
            .expect("lock the row");
        tx
    }

    /// A rewrite whose client dies while its statement waits on a row lock
    /// rewrites nothing, even when the lock is granted after the death: the
    /// statement runs in a transaction the client commits, and a dead client
    /// commits nothing. The client here is an engine on its own runtime,
    /// shut down while its statement waits; the lock is released well
    /// within `REWRITE_LOCK_TIMEOUT`, so the statement does get its lock.
    #[tokio::test]
    async fn a_rewrite_whose_client_dies_mid_statement_rewrites_nothing() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_rewrite_whose_client_dies_mid_statement_rewrites_nothing: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let old = (StoreKind::Filesystem, "/srv/backups-old", "old-1");
        let to = StoreIdentity {
            store_kind: StoreKind::Filesystem,
            store_root: "/srv/backups-new".to_owned(),
            store_id: "new-1".to_owned(),
        };
        let rows = [
            row_at("Music", "free", BackupStatus::Available, old),
            row_at("Music", "locked", BackupStatus::Available, old),
        ];
        for row in &rows {
            assert!(s.engine.insert_backup_row(row).await.expect("insert"));
        }
        let lock = hold_row_lock(&s, &rows[1]).await;
        let (stop, stopped) = std::sync::mpsc::channel::<()>();
        let client = {
            let url = s.catalog_url.clone();
            let keys: Vec<_> = rows.iter().map(BackupRow::key).collect();
            let to = to.clone();
            std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(1)
                    .enable_all()
                    .build()
                    .expect("a runtime");
                runtime.spawn(async move {
                    let engine = PostgresEngine::new(
                        &PostgresConfig {
                            connection_string: url,
                            pool_size: 2,
                            max_item_size_bytes: 400_000,
                        },
                        REGION,
                    )
                    .await
                    .expect("a second engine");
                    let _ = engine.rewrite_store(old.0, old.1, &keys, &to).await;
                    panic!("the rewrite returned while its row was locked");
                });
                stopped.recv().expect("the stop");
                // Every task and connection of the client goes with it.
                runtime.shutdown_timeout(std::time::Duration::from_secs(5));
            })
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while rewrites_running(&s, true).await == 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "the rewrite never waited"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        stop.send(()).expect("stop the client");
        client.join().expect("the client thread");
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        lock.commit().await.expect("release the row lock");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while rewrites_running(&s, false).await > 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "the statement never ended"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(
            roots_of(&s, &rows.iter().collect::<Vec<_>>()).await,
            [old.1, old.1],
            "no key is rewritten"
        );
        s.cleanup().await;
    }

    /// A rewrite that meets a row lock held past `REWRITE_LOCK_TIMEOUT`
    /// rolls back and runs again: a lock released after the first timeout
    /// lets the second attempt move every key; a lock held past every
    /// attempt is an error after `REWRITE_ATTEMPTS` waits, and no key moves,
    /// the unlocked one included.
    #[tokio::test]
    async fn a_rewrite_that_meets_a_held_row_lock_runs_again_a_bounded_number_of_times() {
        use extenddb_storage_postgres::{REWRITE_ATTEMPTS, REWRITE_LOCK_TIMEOUT};
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_rewrite_that_meets_a_held_row_lock_runs_again_a_bounded_number_of_times: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let old = (StoreKind::Filesystem, "/srv/backups-old", "old-1");
        let to = StoreIdentity {
            store_kind: StoreKind::Filesystem,
            store_root: "/srv/backups-new".to_owned(),
            store_id: "new-1".to_owned(),
        };
        let rows = [
            row_at("Music", "free", BackupStatus::Available, old),
            row_at("Music", "locked", BackupStatus::Available, old),
        ];
        for row in &rows {
            assert!(s.engine.insert_backup_row(row).await.expect("insert"));
        }
        let keys: Vec<_> = rows.iter().map(BackupRow::key).collect();
        let refs: Vec<&BackupRow> = rows.iter().collect();

        let lock = hold_row_lock(&s, &rows[1]).await;
        let started = std::time::Instant::now();
        let (rewritten, ()) =
            tokio::join!(s.engine.rewrite_store(old.0, old.1, &keys, &to), async {
                tokio::time::sleep(REWRITE_LOCK_TIMEOUT + std::time::Duration::from_millis(250))
                    .await;
                lock.commit().await.expect("release the row lock");
            });
        assert_eq!(rewritten.expect("the second attempt"), 2);
        assert!(
            started.elapsed() > REWRITE_LOCK_TIMEOUT,
            "{:?}",
            started.elapsed()
        );
        assert_eq!(roots_of(&s, &refs).await, [to.store_root.as_str(); 2]);

        let lock = hold_row_lock(&s, &rows[1]).await;
        let started = std::time::Instant::now();
        let refused = tokio::time::timeout(
            std::time::Duration::from_secs(60),
            s.engine.rewrite_store(
                to.store_kind,
                &to.store_root,
                &keys,
                &StoreIdentity {
                    store_kind: old.0,
                    store_root: old.1.to_owned(),
                    store_id: old.2.to_owned(),
                },
            ),
        )
        .await
        .expect("the attempts are bounded")
        .expect_err("the lock outlasts every attempt");
        // Three attempts with their two pauses (0.5 s, 1 s) take about 10.5 s;
        // no pause would end near 9 s, and a fourth attempt near 15 s.
        let took = started.elapsed();
        assert!(
            took > REWRITE_LOCK_TIMEOUT * REWRITE_ATTEMPTS + std::time::Duration::from_secs(1),
            "{took:?}: the attempts paused between them"
        );
        assert!(
            took < REWRITE_LOCK_TIMEOUT * REWRITE_ATTEMPTS + std::time::Duration::from_secs(3),
            "{took:?}: no more than {REWRITE_ATTEMPTS} attempts"
        );
        assert!(refused.to_string().contains("lock timeout"), "{refused}");
        assert_eq!(
            roots_of(&s, &refs).await,
            [to.store_root.as_str(); 2],
            "no key moves"
        );
        lock.rollback().await.expect("release the row lock");

        // The bounds are the transaction's own: set inside it (each read
        // there), and the connection the rewrite ran on reads the server's
        // defaults once it has committed.
        let (rewritten, inside, after) = s
            .engine
            .rewrite_store_settings_after(
                to.store_kind,
                &to.store_root,
                &keys,
                &StoreIdentity {
                    store_kind: old.0,
                    store_root: old.1.to_owned(),
                    store_id: old.2.to_owned(),
                },
            )
            .await
            .expect("a rewrite with no lock held");
        assert_eq!(rewritten, 2);
        assert_eq!(
            inside,
            [
                format!("{}s", REWRITE_LOCK_TIMEOUT.as_secs()),
                format!(
                    "{}s",
                    extenddb_storage_postgres::REWRITE_STATEMENT_TIMEOUT.as_secs()
                ),
            ],
            "the rewrite runs under its lock and statement bounds"
        );
        let mut defaults = Vec::new();
        for name in ["lock_timeout", "statement_timeout"] {
            let value: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SHOW {name}")))
                .fetch_one(&s.catalog)
                .await
                .expect("SHOW on another session");
            defaults.push(value);
        }
        assert_ne!(
            defaults, inside,
            "the server's defaults are not the rewrite's bounds"
        );
        assert_eq!(
            after.to_vec(),
            defaults,
            "the rewrite's settings stay with its transaction"
        );
        s.cleanup().await;
    }

    /// `rewrite_store` over more keys than one batch (`REWRITE_BATCH`)
    /// commits each batch in its own transaction: with a row lock on the
    /// last key held past every attempt, the call is an error and the first
    /// batch's rows are moved, the last row left under the old root; run
    /// again once the lock is gone, the call moves that row and counts it
    /// alone.
    #[tokio::test]
    async fn a_rewrite_of_more_keys_than_one_batch_commits_each_batch_on_its_own() {
        use extenddb_storage_postgres::REWRITE_BATCH;
        use futures::StreamExt as _;
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_rewrite_of_more_keys_than_one_batch_commits_each_batch_on_its_own: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let old = (StoreKind::Filesystem, "/srv/backups-old", "old-1");
        let to = StoreIdentity {
            store_kind: StoreKind::Filesystem,
            store_root: "/srv/backups-new".to_owned(),
            store_id: "new-1".to_owned(),
        };
        let rows: Vec<BackupRow> = (0..=REWRITE_BATCH)
            .map(|n| row_at("Music", &format!("b{n}"), BackupStatus::Available, old))
            .collect();
        let inserted: Vec<bool> = futures::stream::iter(&rows)
            .map(|row| s.engine.insert_backup_row(row))
            .buffer_unordered(16)
            .try_collect()
            .await
            .expect("insert");
        assert!(inserted.iter().all(|new| *new));
        let keys: Vec<_> = rows.iter().map(BackupRow::key).collect();
        let last = rows.last().expect("a row");
        let per_root = || async {
            sqlx::query_as::<_, (String, i64)>(
                "SELECT store_root, count(*) FROM backup_index GROUP BY store_root \
                 ORDER BY store_root",
            )
            .fetch_all(&s.catalog)
            .await
            .expect("count the rows per root")
        };

        let lock = hold_row_lock(&s, last).await;
        let refused = s
            .engine
            .rewrite_store(old.0, old.1, &keys, &to)
            .await
            .expect_err("the last batch's lock outlasts every attempt");
        assert!(refused.to_string().contains("lock timeout"), "{refused}");
        lock.rollback().await.expect("release the row lock");
        assert_eq!(
            per_root().await,
            [
                (to.store_root.clone(), i64::try_from(REWRITE_BATCH).unwrap()),
                (old.1.to_owned(), 1),
            ],
            "the first batch committed before the last one failed"
        );
        assert_eq!(roots_of(&s, &[last]).await, [old.1]);

        assert_eq!(
            s.engine
                .rewrite_store(old.0, old.1, &keys, &to)
                .await
                .expect("rewrite"),
            1,
            "only the row left is rewritten"
        );
        assert_eq!(
            per_root().await,
            [(to.store_root.clone(), i64::try_from(rows.len()).unwrap())]
        );
        s.cleanup().await;
    }

    /// `summarize_store_roots`: one count per kind, root, id and status with
    /// a row, in the one order; two ids of one root, two statuses of one id,
    /// two roots and the two kinds are each counted apart.
    #[tokio::test]
    async fn summarize_store_roots_counts_the_rows_of_each_store_and_status() {
        use extenddb_storage::backup_catalog::StoreRootCount;
        if base_conn().is_none() {
            eprintln!(
                "SKIP summarize_store_roots_counts_the_rows_of_each_store_and_status: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        assert!(
            s.engine
                .summarize_store_roots()
                .await
                .expect("summary")
                .is_empty()
        );
        let a1 = (StoreKind::Filesystem, "/srv/a", "id-1");
        let a2 = (StoreKind::Filesystem, "/srv/a", "id-2");
        let b1 = (StoreKind::Filesystem, "/srv/b", "id-1");
        let s3 = (StoreKind::S3, "s3://bucket/a", "id-1");
        let rows = [
            row_at("Music", "1", BackupStatus::Available, a1),
            row_at("Music", "2", BackupStatus::Available, a1),
            row_at("Music", "3", BackupStatus::Failed, a1),
            row_at("Music", "4", BackupStatus::Available, a2),
            row_at("Music", "5", BackupStatus::Deleting, b1),
            row_at("Music", "7", BackupStatus::Available, b1),
            row_at("Music", "6", BackupStatus::Available, s3),
        ];
        for row in &rows {
            assert!(s.engine.insert_backup_row(row).await.expect("insert"));
        }
        let creating = row_at("Music", "job", BackupStatus::Creating, b1);
        let claim = s.engine.claim_backup(&creating).await.expect("claim");
        let line = |(kind, root, id): (StoreKind, &str, &str), status, rows| StoreRootCount {
            store: StoreIdentity {
                store_kind: kind,
                store_root: root.to_owned(),
                store_id: id.to_owned(),
            },
            status,
            rows,
        };
        assert_eq!(
            s.engine.summarize_store_roots().await.expect("summary"),
            [
                line(a1, BackupStatus::Available, 2),
                line(a1, BackupStatus::Failed, 1),
                line(a2, BackupStatus::Available, 1),
                line(b1, BackupStatus::Creating, 1),
                line(b1, BackupStatus::Available, 1),
                line(b1, BackupStatus::Deleting, 1),
                line(s3, BackupStatus::Available, 1),
            ]
        );
        drop(claim);
        s.cleanup().await;
    }

    /// `insert_backup_row`: the row lands as given, unowned, with
    /// `completed_at` and `heartbeat_at` on the database's clock; a second
    /// insert, an insert over a CREATING row a claim holds, and an insert of
    /// the id under another account (the unique `backup_id`) answer `false`
    /// and change nothing; a claim over the inserted row is refused; the row
    /// is read and listed like a created one.
    #[tokio::test]
    async fn insert_backup_row_inserts_an_unowned_row_only_when_absent() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP insert_backup_row_inserts_an_unowned_row_only_when_absent: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let mut adopted = catalog_index_row(ACCOUNT, "Music", "adopted");
        adopted.status = BackupStatus::Available;
        adopted.size_bytes = 1234;
        adopted.item_count = 5;
        // Ignored: the insert sets these three itself.
        adopted.owner_generation = 99;
        adopted.completed_at = None;
        adopted.heartbeat_at = 0.0;
        // A year before the id's instant: the two clock columns must be
        // the database's clock at the insert, not the row's `created_at`.
        adopted.created_at -= 365.0 * 86_400.0;
        assert!(s.engine.insert_backup_row(&adopted).await.expect("insert"));
        let stored = s
            .engine
            .read_backup_row(&arn_of(&adopted))
            .await
            .expect("read")
            .expect("the row exists");
        assert_eq!(stored.owner_generation, UNOWNED_GENERATION);
        let completed_at = stored.completed_at.expect("completed_at is set");
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("the clock is after the epoch")
            .as_secs_f64();
        for at in [completed_at, stored.heartbeat_at] {
            assert!(
                (at - now).abs() < 60.0,
                "{at} is not the insert's instant {now}"
            );
        }
        assert_eq!(
            BackupRow {
                owner_generation: 99,
                completed_at: None,
                heartbeat_at: 0.0,
                ..stored.clone()
            },
            adopted,
            "every other column is the row as given"
        );

        // A second insert of the key, with other values, writes nothing.
        let mut again = adopted.clone();
        again.backup_name = "again".to_owned();
        again.size_bytes = 1;
        again.status = BackupStatus::Failed;
        assert!(!s.engine.insert_backup_row(&again).await.expect("insert"));
        // The id under another account: the unique `backup_id`.
        let mut elsewhere = adopted.clone();
        elsewhere.account_id = OTHER_ACCOUNT.to_owned();
        elsewhere.backup_arn =
            extenddb_storage::util::backup_arn(REGION, OTHER_ACCOUNT, "Music", &adopted.backup_id);
        assert!(
            !s.engine
                .insert_backup_row(&elsewhere)
                .await
                .expect("insert")
        );
        assert!(
            s.engine
                .read_backup_row(&arn_of(&elsewhere))
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            s.engine.read_backup_row(&arn_of(&adopted)).await.unwrap(),
            Some(stored.clone()),
            "the refused inserts changed nothing"
        );
        let claimed = s.engine.claim_backup(&adopted).await.err();
        assert!(
            matches!(claimed, Some(StorageError::AlreadyExists(_))),
            "{claimed:?}"
        );

        // Over a CREATING row a live claim holds.
        let creating = row(ACCOUNT, "Music", "job");
        let claim = s.engine.claim_backup(&creating).await.expect("claim");
        let mut over = creating.clone();
        over.status = BackupStatus::Available;
        assert!(!s.engine.insert_backup_row(&over).await.expect("insert"));
        let job_row = s
            .engine
            .read_backup_row(&arn_of(&creating))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(job_row.status, BackupStatus::Creating);
        assert_eq!(job_row.owner_generation, claim.generation());

        // Read and listed like a created row.
        let arns = |rows: Vec<BackupRow>| -> Vec<String> {
            rows.into_iter().map(|r| r.backup_arn).collect()
        };
        let available: Vec<BackupRow> = s
            .engine
            .list_backup_rows(Some(BackupStatus::Available), &store())
            .try_collect()
            .await
            .unwrap();
        assert_eq!(available, std::slice::from_ref(&stored));
        let creating_rows: Vec<BackupRow> = s
            .engine
            .list_backup_rows(Some(BackupStatus::Creating), &store())
            .try_collect()
            .await
            .unwrap();
        assert_eq!(
            arns(creating_rows),
            std::slice::from_ref(&creating.backup_arn)
        );
        for table in [None, Some("Music")] {
            let listed: Vec<BackupRow> = s
                .engine
                .list_account_backup_rows(ACCOUNT, table, &TimeBounds::default())
                .try_collect()
                .await
                .unwrap();
            assert!(
                listed.contains(&stored),
                "{table:?}: {:?}",
                arns(listed.clone())
            );
        }
        drop(claim);
        s.cleanup().await;
    }

    /// The maintenance claim: taken once, refused to a second holder naming
    /// the first, heartbeated, released; a holder whose session ended and
    /// whose heartbeat is older than the stale window is dead, so its claim
    /// is not reported held and is taken over, and its handle finds the claim
    /// lost.
    /// `remove_dead_creating_backup_row`: a CREATING row whose heartbeat is
    /// older than the window is removed outright; one with a live owner, one
    /// that is not CREATING, and one that is gone are left, answering
    /// `false`.
    #[tokio::test]
    async fn a_dead_creating_row_is_removed_and_a_live_or_moved_one_is_kept() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_dead_creating_row_is_removed_and_a_live_or_moved_one_is_kept: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let stale = std::time::Duration::from_secs(300);
        let age = |backup_id: String| {
            let catalog = s.catalog.clone();
            async move {
                sqlx::query(
                    "UPDATE backup_index SET heartbeat_at = now() - interval '10 minutes' \
                     WHERE backup_id = $1",
                )
                .bind(backup_id)
                .execute(&catalog)
                .await
                .expect("age");
            }
        };
        let creating = row(ACCOUNT, "Music", "a");
        let key = creating.key();
        let claim = s.engine.claim_backup(&creating).await.expect("claim");
        assert!(
            !s.engine
                .remove_dead_creating_backup_row(&key, stale)
                .await
                .unwrap(),
            "a live owner keeps its row"
        );
        age(creating.backup_id.clone()).await;
        assert!(
            s.engine
                .remove_dead_creating_backup_row(&key, stale)
                .await
                .unwrap()
        );
        assert!(
            s.engine
                .read_backup_row(&arn_of(&creating))
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            !s.engine
                .remove_dead_creating_backup_row(&key, stale)
                .await
                .unwrap(),
            "gone"
        );
        drop(claim);

        let available = row(ACCOUNT, "Music", "b");
        let claim = s.engine.claim_backup(&available).await.expect("claim");
        claim
            .set_status(
                JobStatus::Creating,
                JobStatus::Available,
                &StatusFields::default(),
            )
            .await
            .expect("available");
        age(available.backup_id.clone()).await;
        assert!(
            !s.engine
                .remove_dead_creating_backup_row(&available.key(), stale)
                .await
                .unwrap(),
            "only a CREATING row"
        );
        assert_eq!(
            s.engine
                .read_backup_row(&arn_of(&available))
                .await
                .unwrap()
                .unwrap()
                .status,
            BackupStatus::Available
        );
        drop(claim);
        s.cleanup().await;
    }

    /// `list_backup_rows_older_than` compares the named column with the
    /// database's `now()`: a FAILED row whose heartbeat is older than the age
    /// but whose completion is not is listed on the heartbeat clock and not
    /// on the completed clock (the two columns are told apart by waiting
    /// between the last heartbeat and the FAILED write, on the database's
    /// clock); a row crosses the window by waiting; a row of another store,
    /// another status, or with `completed_at` unset on the completed clock
    /// is not listed.
    #[tokio::test]
    async fn rows_older_than_are_listed_on_the_named_clock() {
        if base_conn().is_none() {
            eprintln!("SKIP rows_older_than_are_listed_on_the_named_clock: no PostgreSQL");
            return;
        }
        let s = scratch().await;
        let age = std::time::Duration::from_secs(1);
        let engine = &s.engine;
        let list = move |status: BackupStatus, store: StoreIdentity, clock: StaleClock| async move {
            let rows: Vec<BackupRow> = engine
                .list_backup_rows_older_than(status, &store, clock, age)
                .try_collect()
                .await
                .expect("list");
            rows.into_iter().map(|r| r.backup_name).collect::<Vec<_>>()
        };
        // `aged`: heartbeat now, then FAILED after the age has passed, so its
        // heartbeat is older than the age and its completion is not.
        let aged = row(ACCOUNT, "Music", "aged");
        let aged_claim = s.engine.claim_backup(&aged).await.expect("claim");
        // `fresh`: FAILED at once; both columns within the age.
        let fresh = row(ACCOUNT, "Music", "fresh");
        let fresh_claim = s.engine.claim_backup(&fresh).await.expect("claim");
        let failed = StatusFields {
            failure_reason: Some("the test's".to_owned()),
            completed: true,
            ..StatusFields::default()
        };
        assert_eq!(
            fresh_claim
                .set_status(JobStatus::Creating, JobStatus::Failed, &failed)
                .await
                .unwrap(),
            WriteOutcome::Matched
        );
        // `open`: FAILED without a completion stamp (`completed: false`).
        let open = row(ACCOUNT, "Music", "open");
        let open_claim = s.engine.claim_backup(&open).await.expect("claim");
        assert_eq!(
            open_claim
                .set_status(
                    JobStatus::Creating,
                    JobStatus::Failed,
                    &StatusFields {
                        failure_reason: Some("the test's".to_owned()),
                        ..StatusFields::default()
                    }
                )
                .await
                .unwrap(),
            WriteOutcome::Matched
        );
        // `creating`: stays CREATING with its heartbeat ageing.
        let creating = row(ACCOUNT, "Music", "creating");
        let _creating_claim = s.engine.claim_backup(&creating).await.expect("claim");
        // `elsewhere`: FAILED at once, in another store.
        let mut elsewhere = row(ACCOUNT, "Music", "elsewhere");
        elsewhere.store.store_id = "store-2".to_owned();
        let elsewhere_claim = s.engine.claim_backup(&elsewhere).await.expect("claim");
        assert_eq!(
            elsewhere_claim
                .set_status(JobStatus::Creating, JobStatus::Failed, &failed)
                .await
                .unwrap(),
            WriteOutcome::Matched
        );

        // Nothing is older than the age yet, on either clock.
        assert_eq!(
            list(BackupStatus::Failed, store(), StaleClock::Heartbeat).await,
            Vec::<String>::new()
        );
        assert_eq!(
            list(BackupStatus::Failed, store(), StaleClock::Completed).await,
            Vec::<String>::new()
        );

        tokio::time::sleep(age + std::time::Duration::from_millis(300)).await;
        assert_eq!(
            aged_claim
                .set_status(JobStatus::Creating, JobStatus::Failed, &failed)
                .await
                .unwrap(),
            WriteOutcome::Matched
        );
        // Heartbeat clock: every FAILED row of the store heartbeated before
        // the wait (`open` has no completion but has a heartbeat); not the
        // CREATING row, not the other store's.
        assert_eq!(
            list(BackupStatus::Failed, store(), StaleClock::Heartbeat).await,
            ["aged", "fresh", "open"]
        );
        // Completed clock: `aged` completed just now, `open` never.
        assert_eq!(
            list(BackupStatus::Failed, store(), StaleClock::Completed).await,
            ["fresh"]
        );
        assert_eq!(
            list(BackupStatus::Creating, store(), StaleClock::Heartbeat).await,
            ["creating"]
        );
        let mut other = store();
        other.store_id = "store-2".to_owned();
        assert_eq!(
            list(BackupStatus::Failed, other, StaleClock::Heartbeat).await,
            ["elsewhere"]
        );
        // `aged` crosses the completed window by waiting.
        tokio::time::sleep(age + std::time::Duration::from_millis(300)).await;
        assert_eq!(
            list(BackupStatus::Failed, store(), StaleClock::Completed).await,
            ["aged", "fresh"]
        );
        s.cleanup().await;
    }

    #[tokio::test]
    async fn the_maintenance_claim_excludes_a_second_holder_and_expires_when_stale() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP the_maintenance_claim_excludes_a_second_holder_and_expires_when_stale: \
                 no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let stale = std::time::Duration::from_secs(300);
        let check = || s.engine.check_maintenance_claim(stale);
        assert!(!check().await.expect("check"));
        let first = s
            .engine
            .maintenance_claim("purge on host-a", stale)
            .await
            .expect("claim");
        assert_ne!(first.generation(), UNOWNED_GENERATION);
        assert!(check().await.expect("check"), "a live claim is held");
        match s.engine.maintenance_claim("purge on host-b", stale).await {
            Err(StorageError::AlreadyExists(m)) => {
                assert!(m.contains("purge on host-a"), "{m}");
            }
            Err(other) => panic!("a second holder is refused with AlreadyExists: {other:?}"),
            Ok(_) => panic!("a second holder is refused"),
        }
        assert_eq!(
            first.heartbeat().await.expect("heartbeat"),
            Heartbeat::Confirmed
        );
        first.release().await.expect("release");
        assert!(!check().await.expect("check"), "released");
        first.release().await.expect("a second release is a no-op");

        // A dead holder: its session ended (the handle dropped) and its
        // heartbeat aged past the window.
        let dead = s
            .engine
            .maintenance_claim("purge on host-c", stale)
            .await
            .expect("claim");
        let dead_generation = dead.generation();
        drop(dead);
        // The drop closes the holder's session; the backend reaps it a
        // moment later. Wait for the exclusive lock to be gone, so the check
        // below is answered by the heartbeat arm alone and not by a lock
        // still being released.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let exclusive: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND mode = \
                 'ExclusiveLock' AND database = (SELECT oid FROM pg_database WHERE datname = \
                 current_database())",
            )
            .fetch_one(&s.catalog)
            .await
            .expect("pg_locks");
            if exclusive == 0 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the dropped holder's session still holds the lock"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        // The heartbeat arm: the lock is free (the session ended with the
        // handle) and the row's heartbeat is young, so the jobs still see
        // the claim held, as they must for a command that died a moment ago
        // or lost its claim while its row is young.
        assert!(
            check().await.expect("check"),
            "a dead session's row is held by its heartbeat until it ages"
        );
        // The take waits for the window too: the holder whose session
        // ended may still be running until its next beat finds the loss.
        match s.engine.maintenance_claim("purge on host-d", stale).await {
            Err(StorageError::AlreadyExists(m)) => {
                assert!(
                    m.contains("purge on host-c") && m.contains("younger than the stale window"),
                    "{m}"
                );
            }
            Err(other) => panic!("refused otherwise: {other:?}"),
            Ok(_) => panic!("a young row's claim is not taken over"),
        }
        let generation: i64 = sqlx::query_scalar("SELECT owner_generation FROM backup_maintenance")
            .fetch_one(&s.catalog)
            .await
            .expect("generation");
        assert_eq!(
            u64::try_from(generation).ok(),
            Some(dead_generation),
            "the refused take wrote nothing"
        );
        sqlx::query("UPDATE backup_maintenance SET heartbeat_at = now() - interval '10 minutes'")
            .execute(&s.catalog)
            .await
            .expect("age");
        assert!(!check().await.expect("check"), "a stale claim is not held");
        let taker = s
            .engine
            .maintenance_claim("purge on host-d", stale)
            .await
            .expect("a dead holder's claim is taken over");
        assert_ne!(taker.generation(), dead_generation);
        assert!(check().await.expect("check"));
        let holder: String = sqlx::query_scalar("SELECT holder FROM backup_maintenance")
            .fetch_one(&s.catalog)
            .await
            .expect("holder");
        assert_eq!(holder, "purge on host-d");
        // A holder whose session is still open is alive whatever its
        // heartbeat says: the lock is the proof of life on this backend.
        sqlx::query("UPDATE backup_maintenance SET heartbeat_at = now() - interval '10 minutes'")
            .execute(&s.catalog)
            .await
            .expect("age");
        assert!(
            matches!(
                s.engine.maintenance_claim("purge on host-e", stale).await,
                Err(StorageError::AlreadyExists(_))
            ),
            "a live session keeps the claim"
        );
        assert!(
            check().await.expect("check"),
            "the jobs' check sees a live session's claim held through the lock, whatever the \
             row's heartbeat says"
        );
        // The check holds no lock past its statement: after it, the only
        // advisory lock in the catalog is the holder's exclusive one, so no
        // pooled connection carries a shared lock a dropped request left.
        let modes: Vec<String> = sqlx::query_scalar(
            "SELECT mode FROM pg_locks WHERE locktype = 'advisory' AND database = \
             (SELECT oid FROM pg_database WHERE datname = current_database()) ORDER BY mode",
        )
        .fetch_all(&s.catalog)
        .await
        .expect("pg_locks");
        assert_eq!(
            modes,
            ["ExclusiveLock"],
            "the holder's lock and nothing else"
        );
        assert_eq!(
            taker.heartbeat().await.expect("heartbeat"),
            Heartbeat::Confirmed
        );
        assert!(check().await.expect("check"), "the heartbeat refreshed it");
        // The row's generation moved under the live holder (a takeover by
        // another writer): the holder's next heartbeat matches no row and
        // reports the claim lost, and its release leaves the other's row.
        sqlx::query("UPDATE backup_maintenance SET owner_generation = owner_generation + 1")
            .execute(&s.catalog)
            .await
            .expect("move the generation");
        assert_eq!(
            taker.heartbeat().await.expect("heartbeat"),
            Heartbeat::Lost,
            "a heartbeat under a moved generation reports the claim lost"
        );
        taker.release().await.expect("release");
        let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM backup_maintenance")
            .fetch_one(&s.catalog)
            .await
            .expect("count");
        assert_eq!(
            rows, 1,
            "a release by a holder that lost the claim leaves the row"
        );
        assert!(
            check().await.expect("check"),
            "the lock is free and the row young: held by the heartbeat arm"
        );
        sqlx::query("DELETE FROM backup_maintenance")
            .execute(&s.catalog)
            .await
            .expect("clear");
        assert!(!check().await.expect("check"));
        s.cleanup().await;
    }

    /// An engine on the scratch catalog whose connections pass through a
    /// proxy holding each chunk to the server for 100 ms. A close's
    /// Terminate then reaches the server 100 ms after the close returns, so
    /// a check right after a take sees only what the take unlocked.
    async fn slow_engine(s: &Scratch) -> (PostgresEngine, Proxy) {
        let upstream: sqlx::postgres::PgConnectOptions =
            s.catalog_url.parse().expect("a postgres URL");
        let proxy = Proxy::start((upstream.get_host().to_owned(), upstream.get_port())).await;
        proxy.to_server_delay_ms.store(100, Ordering::SeqCst);
        let engine = PostgresEngine::new(
            &PostgresConfig {
                connection_string: through_port(&s.catalog_url, proxy.port),
                pool_size: 2,
                max_item_size_bytes: 400_000,
            },
            REGION,
        )
        .await
        .expect("an engine through the proxy");
        (engine, proxy)
    }

    /// Whether the maintenance lock reads as held on the direct engine. A
    /// 1 ms window means a young row alone does not answer held.
    async fn lock_reads_held(s: &Scratch) -> bool {
        s.engine
            .check_maintenance_claim(std::time::Duration::from_millis(1))
            .await
            .expect("check")
    }

    /// A take refused for a young row unlocks its claim session before it
    /// closes it. The close returns before the server's backend exits, so a
    /// lock left to the close would read as a live claim to every
    /// CreateBackup's and RestoreTableFromBackup's check until then.
    #[tokio::test]
    async fn a_refused_maintenance_take_leaves_no_lock_behind() {
        if base_conn().is_none() {
            eprintln!("SKIP a_refused_maintenance_take_leaves_no_lock_behind: no PostgreSQL");
            return;
        }
        let s = scratch().await;
        // A young row with no session: a holder whose session ended a
        // moment ago.
        sqlx::query(
            "INSERT INTO backup_maintenance (singleton, holder, owner_generation) \
             VALUES (TRUE, 'purge on host-a', 1)",
        )
        .execute(&s.catalog)
        .await
        .expect("young row");
        let (slow, _proxy) = slow_engine(&s).await;
        let stale = std::time::Duration::from_secs(300);
        match slow.maintenance_claim("purge on host-b", stale).await {
            Err(StorageError::AlreadyExists(m)) => {
                assert!(m.contains("younger than the stale window"), "{m}");
            }
            Err(other) => panic!("refused otherwise: {other:?}"),
            Ok(_) => panic!("a young row's claim is not taken over"),
        }
        assert!(
            !lock_reads_held(&s).await,
            "the refused take's lock is still held after it returned"
        );
        drop(slow);
        s.cleanup().await;
    }

    /// A take stopped by a failing INSERT unlocks before it closes, as a
    /// refused one does. A BEFORE INSERT trigger that raises makes the
    /// INSERT fail after the young-row read found no row.
    #[tokio::test]
    async fn a_maintenance_take_whose_insert_fails_leaves_no_lock_behind() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_maintenance_take_whose_insert_fails_leaves_no_lock_behind: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        for ddl in [
            "CREATE FUNCTION refuse_maintenance_insert() RETURNS trigger \
             LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'insert refused'; END $$",
            "CREATE TRIGGER refuse_maintenance_insert BEFORE INSERT ON backup_maintenance \
             FOR EACH ROW EXECUTE FUNCTION refuse_maintenance_insert()",
        ] {
            sqlx::query(ddl).execute(&s.catalog).await.expect("trigger");
        }
        let (slow, _proxy) = slow_engine(&s).await;
        let stale = std::time::Duration::from_secs(300);
        assert!(
            slow.maintenance_claim("purge on host-b", stale)
                .await
                .is_err(),
            "the take's INSERT was refused by the trigger"
        );
        assert!(
            !lock_reads_held(&s).await,
            "the failed take's lock is still held after it returned"
        );
        drop(slow);
        s.cleanup().await;
    }

    /// A take stopped by a failing young-row read unlocks before it closes.
    /// With `heartbeat_at` renamed, the read fails on its own; the column
    /// is renamed back before the check, which reads it too.
    #[tokio::test]
    async fn a_maintenance_take_whose_young_row_read_fails_leaves_no_lock_behind() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_maintenance_take_whose_young_row_read_fails_leaves_no_lock_behind: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        sqlx::query("ALTER TABLE backup_maintenance RENAME COLUMN heartbeat_at TO heartbeat_at_x")
            .execute(&s.catalog)
            .await
            .expect("rename");
        let (slow, _proxy) = slow_engine(&s).await;
        let stale = std::time::Duration::from_secs(300);
        let taken = slow.maintenance_claim("purge on host-b", stale).await;
        sqlx::query("ALTER TABLE backup_maintenance RENAME COLUMN heartbeat_at_x TO heartbeat_at")
            .execute(&s.catalog)
            .await
            .expect("rename back");
        assert!(taken.is_err(), "the young-row read failed");
        assert!(
            !lock_reads_held(&s).await,
            "the failed take's lock is still held after it returned"
        );
        drop(slow);
        s.cleanup().await;
    }

    /// `url` with its host and port replaced by 127.0.0.1 and `port`.
    fn through_port(url: &str, port: u16) -> String {
        let (scheme, rest) = url.split_once("://").expect("a URL");
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        let user = authority
            .rsplit_once('@')
            .map_or_else(String::new, |(user, _)| format!("{user}@"));
        format!("{scheme}://{user}127.0.0.1:{port}/{path}")
    }

    /// `check_maintenance_claim` holds the claim's key shared for one
    /// statement, and a take that lands inside it finds the exclusive lock
    /// refused with no holder, so the take tries again on its claim
    /// connection. Held across every try, the shared lock makes the take
    /// refuse, naming no holder (there is no row). With the lock step given
    /// a long span, a shared lock released once the claim connection has
    /// made a failed try (seen in `pg_stat_activity`) is taken by a later
    /// try.
    #[tokio::test]
    async fn a_maintenance_take_tries_again_past_a_checks_shared_lock() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_maintenance_take_tries_again_past_a_checks_shared_lock: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let stale = std::time::Duration::from_secs(300);
        const SHARED: &str =
            "SELECT pg_advisory_xact_lock_shared(hashtextextended('backup_maintenance', $1))";

        let mut check = s.catalog.begin().await.expect("begin");
        sqlx::query(SHARED)
            .bind(RESTORE_LOCK_SEED)
            .execute(&mut *check)
            .await
            .expect("the check's shared lock");
        let started = std::time::Instant::now();
        match s.engine.maintenance_claim("purge on host-a", stale).await {
            Err(StorageError::AlreadyExists(m)) => {
                assert!(m.contains("another maintenance command"), "{m}");
            }
            Err(other) => panic!("refused otherwise: {other:?}"),
            Ok(_) => panic!("taken beside a held shared lock"),
        }
        assert!(
            started.elapsed() >= std::time::Duration::from_millis(10),
            "the take tried once: {:?}",
            started.elapsed()
        );
        check.rollback().await.expect("rollback");

        let mut check = s.catalog.begin().await.expect("begin");
        sqlx::query(SHARED)
            .bind(RESTORE_LOCK_SEED)
            .execute(&mut *check)
            .await
            .expect("the check's shared lock");
        let tried = std::sync::atomic::AtomicBool::new(false);
        let (taken, ()) = tokio::join!(
            async {
                let taken = s
                    .engine
                    .maintenance_lock_for_tests(10_000, std::time::Duration::from_millis(1))
                    .await;
                tried.store(true, std::sync::atomic::Ordering::SeqCst);
                taken
            },
            async {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
                loop {
                    let failed_try: bool = sqlx::query_scalar(
                        "SELECT EXISTS(SELECT 1 FROM pg_stat_activity \
                         WHERE pid <> pg_backend_pid() AND datname = current_database() \
                         AND query LIKE 'SELECT pg_try_advisory_lock(%')",
                    )
                    .fetch_one(&s.catalog)
                    .await
                    .expect("activity");
                    if failed_try
                        || tried.load(std::sync::atomic::Ordering::SeqCst)
                        || std::time::Instant::now() > deadline
                    {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
                check.rollback().await.expect("rollback");
            }
        );
        assert!(
            taken.expect("the lock step"),
            "a later try took the lock once the check's statement ended"
        );
        s.cleanup().await;
    }

    /// Purge's wait (`wait_for_quiet`) over this catalog, on a real claim.
    /// A FAILED restore record whose target is still CREATING (the state a
    /// stop between the FAILED write and the target's removal leaves) is
    /// returned by the zero-window dead-job listing with the RUNNING
    /// records; it is the reconciler's duty, not a running job, so the wait
    /// is quiet at its first read and runs no duty itself: the target is
    /// left CREATING for the server. A FAILED backup row whose heartbeat is
    /// within the window (a job that has not yet seen its claim lost may
    /// still write under its prefix) holds the wait to its limit, which
    /// names it; once the heartbeat has aged past the window it does not.
    #[tokio::test]
    async fn the_wait_passes_a_failed_record_and_holds_on_a_failed_row_with_a_live_heartbeat() {
        use extenddb_engine::HeldClaim;
        use extenddb_engine::maintenance::{Interrupt, Wait, WaitOutcome, wait_for_quiet};
        if base_conn().is_none() {
            eprintln!(
                "SKIP the_wait_passes_a_failed_record_and_holds_on_a_failed_row_with_a_live_heartbeat: \
                 no PostgreSQL"
            );
            return;
        }
        let stale = std::time::Duration::from_secs(300);
        let s = scratch().await;
        indexed_source(&s, "wq_src").await;
        let backup = s
            .engine
            .create(ACCOUNT, "wq_src", "b", JobPermit::detached())
            .await
            .expect("backup");
        let desc = restore(&s, "wq_dst", &backup.backup_arn)
            .await
            .expect("restore");
        sqlx::query(
            "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL \
             WHERE table_id = $1",
        )
        .bind(&desc.table_id)
        .execute(&s.catalog)
        .await
        .expect("the target back to CREATING");
        sqlx::query(
            "UPDATE table_restores SET status = 'FAILED', completed_at = NOW() - INTERVAL '1 hour' \
             WHERE table_id = $1",
        )
        .bind(&desc.table_id)
        .execute(&s.catalog)
        .await
        .expect("the record FAILED an hour ago");
        let listed = s
            .engine
            .list_dead_restore_jobs(std::time::Duration::ZERO)
            .await
            .expect("list");
        assert_eq!(listed.len(), 1, "{listed:?}");
        assert_eq!(
            listed[0].status,
            JobStatus::Failed,
            "the zero-window listing returns the FAILED record the wait reads"
        );

        let claim = s
            .engine
            .maintenance_claim("purge on host-a", stale)
            .await
            .expect("claim");
        let held = HeldClaim::start(claim, std::time::Duration::from_secs(1));
        let limit = std::time::Duration::from_secs(3);
        let wait = Wait {
            owner_window: stale,
            limit,
            poll: std::time::Duration::from_millis(200),
        };
        let announced: std::sync::Mutex<Vec<Vec<String>>> = std::sync::Mutex::new(Vec::new());
        let announce = |jobs: &[String]| announced.lock().unwrap().push(jobs.to_vec());
        let (_tx, mut interrupt) = Interrupt::new();
        let started = std::time::Instant::now();
        assert_eq!(
            wait_for_quiet(&s.engine, &[store()], &held, wait, &mut interrupt, announce).await,
            WaitOutcome::Quiet,
            "a FAILED restore record is the reconciler's duty, not a running job"
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(1),
            "quiet at the first read: {:?}",
            started.elapsed()
        );
        assert!(announced.lock().unwrap().is_empty());
        assert_eq!(
            table_status(&s, "wq_dst").await.as_deref(),
            Some("CREATING"),
            "the wait runs no duty: the target is left for the server's reconciler"
        );
        assert_eq!(
            job_status(&s, &desc.table_id).await.as_deref(),
            Some("FAILED")
        );

        // A FAILED backup row of the store whose heartbeat is this moment's.
        let failed = row(ACCOUNT, "Music", "f");
        let job = s.engine.claim_backup(&failed).await.expect("claim");
        job.set_status(
            JobStatus::Creating,
            JobStatus::Failed,
            &StatusFields {
                failure_reason: Some("the test's".to_owned()),
                ..StatusFields::default()
            },
        )
        .await
        .expect("failed");
        drop(job);
        let started = std::time::Instant::now();
        let expected = vec![format!(
            "the FAILED backup {} has a live owner (heartbeat within stale_job_after_secs)",
            failed.backup_arn
        )];
        assert_eq!(
            wait_for_quiet(&s.engine, &[store()], &held, wait, &mut interrupt, announce).await,
            WaitOutcome::Busy(expected.clone()),
            "a FAILED row with a live heartbeat holds the wait and is named"
        );
        assert!(started.elapsed() >= limit, "{:?}", started.elapsed());
        assert_eq!(*announced.lock().unwrap(), vec![expected]);
        // Aged past the window on the catalog's clock: a dead owner.
        sqlx::query(
            "UPDATE backup_index SET heartbeat_at = now() - interval '10 minutes' \
             WHERE backup_id = $1",
        )
        .bind(&failed.backup_id)
        .execute(&s.catalog)
        .await
        .expect("age");
        assert_eq!(
            wait_for_quiet(&s.engine, &[store()], &held, wait, &mut interrupt, announce).await,
            WaitOutcome::Quiet,
            "a FAILED row whose heartbeat has aged is not waited on"
        );
        held.release().await.expect("release");
        assert!(
            !s.engine
                .check_maintenance_claim(stale)
                .await
                .expect("check")
        );
        s.cleanup().await;
    }

    /// The factory (`create_server_components`) starts the GSI queue workers
    /// for a server only. Components opened `beside_server` (`backup list`,
    /// the purge's dry run) leave a pending index write where it is, for
    /// the server that owns the catalog; components opened as a server
    /// apply it.
    #[tokio::test]
    async fn components_opened_beside_a_server_apply_no_pending_index_write() {
        use extenddb_storage::server_components::ServerComponentsOptions;
        if base_conn().is_none() {
            eprintln!(
                "SKIP components_opened_beside_a_server_apply_no_pending_index_write: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        indexed_source_with(&s, "gq_src", 0).await;
        // An asynchronous index: from here a write queues its index update
        // in `gsi_pending` for a worker, instead of applying it in its own
        // transaction.
        sqlx::query("UPDATE settings SET value = '50' WHERE key = 'index_propagation_delay_ms'")
            .execute(&s.catalog)
            .await
            .expect("an asynchronous index");
        let pending = || async {
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM gsi_pending")
                .fetch_one(&s.db)
                .await
                .expect("count gsi_pending")
        };
        assert_eq!(pending().await, 0);
        let desc = s
            .engine
            .describe_table(
                ACCOUNT,
                DescribeTableInput {
                    table_name: "gq_src".to_owned(),
                },
            )
            .await
            .expect("describe");
        put_indexed_items(&s, "gq_src", &desc, 1).await;
        assert_eq!(pending().await, 1, "the write queued its index update");

        // The factory reads the encryption key `init` writes, and refuses
        // one that is not 32 bytes in base64.
        let key = extenddb_storage::bootstrapper::helpers::generate_encryption_key()
            .expect("generate key");
        sqlx::query(
            "INSERT INTO settings (key, value) VALUES ('encryption_key', $1) \
             ON CONFLICT (key) DO NOTHING",
        )
        .bind(&key)
        .execute(&s.catalog)
        .await
        .expect("encryption key");
        // Installed once per process; a second install is refused and that
        // is fine.
        let _ = extenddb_storage::set_backend(extenddb_storage_postgres::backend());
        let config = extenddb_storage_postgres::PostgresStorageConfig {
            connection_string: s.catalog_url.clone(),
            pool_size: 10,
            catalog_pool_size: Some(10),
        };
        let open = |beside_server: bool| {
            let mut options = ServerComponentsOptions::default();
            options.release = "test";
            options.beside_server = beside_server;
            extenddb_storage::create_server_components(&config, REGION, options)
        };

        let beside = open(true).await.expect("open beside a server");
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        assert_eq!(
            pending().await,
            1,
            "components opened beside a server start no worker: the row is left for the server"
        );
        drop(beside);

        let server = open(false).await.expect("open as a server");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while pending().await != 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "a server's workers apply the pending row"
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        drop(server);
        s.cleanup().await;
    }

    /// `maintenance_claim` itself (its six tries 2 ms apart) takes the lock
    /// past a check's shared lock that ends before the tries do: the shared
    /// lock is held until the take's first try has failed (seen in
    /// `pg_stat_activity`) and then released, and a later try takes the lock.
    /// With one try in place of six the take would be refused with no holder
    /// to name.
    #[tokio::test]
    async fn a_maintenance_take_passes_a_shared_lock_shorter_than_its_span() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_maintenance_take_passes_a_shared_lock_shorter_than_its_span: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let stale = std::time::Duration::from_secs(300);
        let mut check = s.catalog.begin().await.expect("begin");
        sqlx::query(
            "SELECT pg_advisory_xact_lock_shared(hashtextextended('backup_maintenance', $1))",
        )
        .bind(RESTORE_LOCK_SEED)
        .execute(&mut *check)
        .await
        .expect("the check's shared lock");
        let tried = std::sync::atomic::AtomicBool::new(false);
        let (taken, ()) = tokio::join!(
            async {
                let taken = s.engine.maintenance_claim("purge on host-a", stale).await;
                tried.store(true, std::sync::atomic::Ordering::SeqCst);
                taken
            },
            async {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
                loop {
                    let failed_try: bool = sqlx::query_scalar(
                        "SELECT EXISTS(SELECT 1 FROM pg_stat_activity \
                         WHERE pid <> pg_backend_pid() AND datname = current_database() \
                         AND query LIKE 'SELECT pg_try_advisory_lock(%')",
                    )
                    .fetch_one(&s.catalog)
                    .await
                    .expect("activity");
                    if failed_try
                        || tried.load(std::sync::atomic::Ordering::SeqCst)
                        || std::time::Instant::now() > deadline
                    {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
                check.rollback().await.expect("rollback");
            }
        );
        let claim = taken.expect("a later try of the take passed the check's shared lock");
        assert!(
            s.engine
                .check_maintenance_claim(stale)
                .await
                .expect("check"),
            "the take holds the claim"
        );
        claim.release().await.expect("release");
        s.cleanup().await;
    }

    /// `release` unlocks the advisory lock before it closes the session, so a
    /// `check_maintenance_claim` on another connection right after the
    /// release reads the claim free, every time: a CreateBackup sent the
    /// moment a purge exits is not refused. Twenty rounds, with no wait
    /// between the release and the check.
    #[tokio::test]
    async fn a_released_claim_reads_free_at_once() {
        if base_conn().is_none() {
            eprintln!("SKIP a_released_claim_reads_free_at_once: no PostgreSQL");
            return;
        }
        let s = scratch().await;
        let stale = std::time::Duration::from_secs(300);
        for round in 0..20 {
            let claim = s
                .engine
                .maintenance_claim("purge on host-a", stale)
                .await
                .expect("claim");
            assert!(
                s.engine
                    .check_maintenance_claim(stale)
                    .await
                    .expect("check")
            );
            claim.release().await.expect("release");
            assert!(
                !s.engine
                    .check_maintenance_claim(stale)
                    .await
                    .expect("check"),
                "round {round}: the claim reads held right after its release"
            );
        }
        s.cleanup().await;
    }

    /// The purge's wait set reads RUNNING restore records by status alone:
    /// a record whose heartbeat is ahead of the server's clock (coordinator
    /// skew, a backward clock step) or in this statement's instant is
    /// listed by `list_running_restore_jobs`, where the dead-job listing
    /// under a zero window, which compares the heartbeat with `now()`, does
    /// not list it.
    #[tokio::test]
    async fn running_restores_are_listed_by_status_whatever_their_heartbeat() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP running_restores_are_listed_by_status_whatever_their_heartbeat: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        indexed_source(&s, "rr_target").await;
        let target_id = table_id_of(&s, "rr_target").await.unwrap();
        sqlx::query(
            "INSERT INTO table_restores (table_id, source_backup_arn, source_table_arn, \
             restore_date_time, status, kind, owner_generation, heartbeat_at) \
             VALUES ($1, $2, 'arn:aws:dynamodb:us-east-1:123456789012:table/Music', now(), \
             'RUNNING', 'legacy', 7, now() + INTERVAL '60 seconds')",
        )
        .bind(&target_id)
        .bind(&row(ACCOUNT, "Music", "nightly").backup_arn)
        .execute(&s.catalog)
        .await
        .expect("a RUNNING record stamped ahead of the clock");
        let running = s
            .engine
            .list_running_restore_jobs()
            .await
            .expect("list running");
        assert_eq!(running.len(), 1, "{running:?}");
        assert_eq!(running[0].target.table_name, "rr_target");
        assert_eq!(running[0].status, JobStatus::Running);
        assert!(
            s.engine
                .list_dead_restore_jobs(std::time::Duration::ZERO)
                .await
                .expect("list dead")
                .is_empty(),
            "the age-based listing misses a heartbeat ahead of the clock"
        );
        sqlx::query("UPDATE table_restores SET status = 'DONE' WHERE table_id = $1")
            .bind(&target_id)
            .execute(&s.catalog)
            .await
            .expect("settle");
        assert!(
            s.engine
                .list_running_restore_jobs()
                .await
                .expect("list running")
                .is_empty()
        );
        s.cleanup().await;
    }
}

// --- the store identity file, over two engines on one catalog ----------------------

/// The identity checks of a configured store (`extenddb_engine::store_identity`)
/// run against this catalog and real filesystem stores: two instances of one
/// catalog starting against one empty root, and two instances with
/// host-local roots under one `store_root` label.
/// The catalog methods the store-backed backup job and the reconciler call:
/// the takeover of a dead owner's row, the age listings on the database's
/// clock, the AVAILABLE write's `source_table_details_json`, the claim
/// session's settings.
mod backup_job {
    use std::time::Duration;

    use extenddb_core::backup_format::BackupArn;
    use extenddb_storage::BackupCatalog;
    use extenddb_storage::backup_catalog::{
        BackupRow, BackupStatus, JobStatus, StatusFields, WriteOutcome,
    };

    use super::catalog_index::row as new_row;
    use super::*;

    fn arn_of(row: &BackupRow) -> BackupArn {
        BackupArn::parse(&row.backup_arn).unwrap()
    }

    async fn stored(s: &Scratch, row: &BackupRow) -> BackupRow {
        s.engine
            .read_backup_row(&arn_of(row))
            .await
            .expect("read")
            .expect("the row exists")
    }

    /// Wait until no session holds the backup's advisory lock (the server
    /// releases it a moment after the holding connection closes).
    async fn await_lock_free(s: &Scratch, backup_id: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while backup_lock_holder(s, backup_id).await.is_some() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the advisory lock outlived its session"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// `claim_dead_backup`: refused while the owner's session holds the
    /// lock, refused while the row's heartbeat is within the stale window
    /// though the lock is free (an owner that died a moment ago), taken over
    /// once the heartbeat is older than the window on the database's clock
    /// (the window is crossed by waiting, not by dating the row), with a
    /// fresh generation and `heartbeat_at` as the dead owner left it; the
    /// successor's AVAILABLE write carries the manifest's `source_table`
    /// into the row; a row that is no longer CREATING is not taken over.
    #[tokio::test]
    async fn claim_dead_backup_takes_over_a_stale_row_and_refuses_a_live_one() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP claim_dead_backup_takes_over_a_stale_row_and_refuses_a_live_one: no \
                 PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let window = Duration::from_secs(1);
        let row = new_row(ACCOUNT, "Music", "nightly");
        let key = row.key();
        let owner = s.engine.claim_backup(&row).await.expect("claim");
        // Alive: its session holds the lock.
        assert!(
            s.engine
                .claim_dead_backup(&key, window)
                .await
                .expect("takeover attempt")
                .is_none(),
            "a row whose owner holds the lock was taken over"
        );
        assert_eq!(stored(&s, &row).await.owner_generation, owner.generation());
        // The owner's session ends (a crash): the lock goes, the heartbeat
        // stays as written. Within the window the row is not yet dead.
        drop(owner);
        await_lock_free(&s, &row.backup_id).await;
        let left = stored(&s, &row).await;
        assert!(
            s.engine
                .claim_dead_backup(&key, window)
                .await
                .expect("takeover attempt")
                .is_none(),
            "a row whose heartbeat is within the stale window was taken over"
        );
        assert_eq!(
            backup_lock_holder(&s, &row.backup_id).await,
            None,
            "a refused takeover left its lock session behind"
        );
        tokio::time::sleep(window + Duration::from_millis(300)).await;
        let successor = s
            .engine
            .claim_dead_backup(&key, window)
            .await
            .expect("takeover")
            .expect("a stale CREATING row is taken over");
        assert_ne!(successor.generation(), left.owner_generation);
        let taken = stored(&s, &row).await;
        assert_eq!(taken.status, BackupStatus::Creating);
        assert_eq!(taken.owner_generation, successor.generation());
        assert_eq!(
            taken.heartbeat_at, left.heartbeat_at,
            "the takeover refreshed heartbeat_at"
        );
        assert!(
            backup_lock_holder(&s, &row.backup_id).await.is_some(),
            "the successor holds the lock"
        );
        // A second taker is refused by the lock while the successor lives.
        assert!(
            s.engine
                .claim_dead_backup(&key, window)
                .await
                .expect("second takeover attempt")
                .is_none()
        );
        // The successor's writes go through: the manifest's source table
        // replaces the row's, the FAILED write's `None` leaves it.
        let manifest_source = serde_json::json!({"table_name": "Music", "item_count": 42});
        let fields = StatusFields {
            size_bytes: Some(10),
            item_count: Some(42),
            source_table_details_json: Some(manifest_source.clone()),
            completed: true,
            ..StatusFields::default()
        };
        assert_eq!(
            successor
                .set_status(JobStatus::Creating, JobStatus::Available, &fields)
                .await
                .expect("write"),
            WriteOutcome::Matched
        );
        let available = stored(&s, &row).await;
        assert_eq!(available.status, BackupStatus::Available);
        assert_eq!(available.source_table_details_json, manifest_source);
        assert_eq!(available.item_count, 42);
        drop(successor);
        await_lock_free(&s, &row.backup_id).await;
        tokio::time::sleep(window + Duration::from_millis(300)).await;
        assert!(
            s.engine
                .claim_dead_backup(&key, window)
                .await
                .expect("takeover attempt")
                .is_none(),
            "an AVAILABLE row was taken over"
        );
        // A row that is gone.
        assert!(
            s.engine
                .claim_dead_backup(&new_row(ACCOUNT, "Music", "other").key(), window)
                .await
                .expect("takeover attempt")
                .is_none()
        );
        s.cleanup().await;
    }

    /// An owner whose claim session the server ended (`pg_terminate_backend`)
    /// gets `Unknown` from its next status write, not an error, and its
    /// re-read shows the row as it is: the fence the job and the reconciler
    /// act on. Once the heartbeat is stale the row is a successor's.
    #[tokio::test]
    async fn a_terminated_claim_session_reports_unknown_and_the_row_is_reread() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_terminated_claim_session_reports_unknown_and_the_row_is_reread: no \
                 PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let row = new_row(ACCOUNT, "Music", "nightly");
        let owner = s.engine.claim_backup(&row).await.expect("claim");
        let pid = backup_lock_holder(&s, &row.backup_id)
            .await
            .expect("the claim session holds the lock");
        let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
            .bind(pid)
            .fetch_one(&s.catalog)
            .await
            .expect("terminate");
        assert!(terminated);
        await_lock_free(&s, &row.backup_id).await;
        let outcome = owner
            .set_status(
                JobStatus::Creating,
                JobStatus::Available,
                &StatusFields {
                    size_bytes: Some(1),
                    completed: true,
                    ..StatusFields::default()
                },
            )
            .await
            .expect("a lost connection is an outcome, not an error");
        assert_eq!(outcome, WriteOutcome::Unknown);
        // The re-read runs on the pool, not the dead session.
        let read = owner.read().await.expect("re-read");
        assert_eq!(read.status, JobStatus::Creating);
        assert_eq!(read.owner_generation, owner.generation());
        // The heartbeat on the dead session is an error the caller treats as
        // `Lost`.
        assert!(owner.heartbeat().await.is_err());
        s.cleanup().await;
    }

    /// The claim session asks the server for TCP keepalives
    /// (`CLAIM_KEEPALIVES`), read back from the session with `SHOW`: idle
    /// 30 s, then a probe every 10 s, three unanswered, so a vanished host
    /// loses its lock after about a minute (design 4(e)). The literals, not
    /// the constant, so a constant at the server's defaults (7200 s idle)
    /// fails here.
    #[tokio::test]
    async fn the_claim_session_sets_tcp_keepalives() {
        if base_conn().is_none() {
            eprintln!("SKIP the_claim_session_sets_tcp_keepalives: no PostgreSQL");
            return;
        }
        let s = scratch().await;
        let names = [
            "tcp_keepalives_idle",
            "tcp_keepalives_interval",
            "tcp_keepalives_count",
        ];
        let values = extenddb_storage_postgres::claim_session_settings(
            &s.catalog,
            "backup:keepalive-test",
            &names,
        )
        .await
        .expect("open a claim session")
        .expect("the lock is free");
        assert_eq!(values, ["30", "10", "3"]);
        assert_eq!(
            extenddb_storage_postgres::CLAIM_KEEPALIVES,
            [
                ("tcp_keepalives_idle", 30),
                ("tcp_keepalives_interval", 10),
                ("tcp_keepalives_count", 3),
            ]
        );
        // A pooled connection has the server's defaults, not the claim's.
        let pooled: String = sqlx::query_scalar("SHOW tcp_keepalives_idle")
            .fetch_one(&s.catalog)
            .await
            .expect("show");
        assert_ne!(
            pooled, "30",
            "the test server's default is the claim's value"
        );
        s.cleanup().await;
    }
}

mod store_identity {
    use std::sync::Arc;

    use extenddb_backup_store::{BackupStore, FilesystemStore, byte_stream_from};
    use extenddb_core::backup_format::BackupArn;
    use extenddb_engine::StoreIdentityFile;
    use extenddb_engine::store_identity::{STORE_IDENTITY_KEY, StoreProblem, establish, recheck};
    use extenddb_storage::BackupCatalog;
    use extenddb_storage::backup_catalog::{JobStatus, StatusFields, StoreKind};

    use super::*;

    /// A private root: `tempfile` creates directories with the umask applied
    /// to 0777, which the store refuses.
    fn private_root() -> tempfile::TempDir {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))
            .expect("chmod");
        dir
    }

    async fn second_engine(s: &Scratch) -> PostgresEngine {
        PostgresEngine::new(
            &PostgresConfig {
                connection_string: s.catalog_url.clone(),
                pool_size: 4,
                max_item_size_bytes: 400_000,
            },
            REGION,
        )
        .await
        .expect("a second engine on the same catalog")
    }

    async fn read_file(store: &dyn BackupStore) -> StoreIdentityFile {
        use futures::TryStreamExt;
        let bytes: Vec<u8> = store
            .get(STORE_IDENTITY_KEY)
            .await
            .expect("the file")
            .try_fold(Vec::new(), |mut acc, chunk| async move {
                acc.extend_from_slice(&chunk);
                Ok(acc)
            })
            .await
            .expect("read");
        StoreIdentityFile::parse(&bytes).expect("parses")
    }

    /// Two instances of one catalog started against one empty root end with
    /// one id in the file, and a row either writes carries it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_instances_on_one_empty_root_end_with_one_id() {
        if base_conn().is_none() {
            eprintln!("SKIP two_instances_on_one_empty_root_end_with_one_id: no PostgreSQL");
            return;
        }
        let s = scratch().await;
        let other = second_engine(&s).await;
        let root = private_root();
        let store_a: Arc<dyn BackupStore> =
            Arc::new(FilesystemStore::open(root.path()).await.unwrap());
        let store_b: Arc<dyn BackupStore> =
            Arc::new(FilesystemStore::open(root.path()).await.unwrap());
        let label = root.path().canonicalize().unwrap().display().to_string();
        let (a, b) = tokio::join!(
            establish(
                &*store_a,
                StoreKind::Filesystem,
                &label,
                &s.engine,
                "postgres",
                false
            ),
            establish(
                &*store_b,
                StoreKind::Filesystem,
                &label,
                &other,
                "postgres",
                false
            ),
        );
        let (a, b) = (a.expect("instance a"), b.expect("instance b"));
        assert_eq!(a, b, "both instances use one id");
        let file = read_file(&*store_a).await;
        assert_eq!(file.store_id, a.store_id);
        assert_eq!(file.catalog_id, s.engine.catalog_id().await.unwrap());
        assert_eq!(file.backend, "postgres");
        // A row written under the identity carries it, and both instances
        // read it back as the root's one id.
        let mut row = super::catalog_index_row(ACCOUNT, "Music", "nightly");
        row.store = a.clone();
        let claim = s.engine.claim_backup(&row).await.expect("claim");
        drop(claim);
        for engine in [&s.engine, &other] {
            assert_eq!(
                engine
                    .read_store_ids(StoreKind::Filesystem, &label)
                    .await
                    .unwrap(),
                std::slice::from_ref(&a.store_id)
            );
            recheck(&*store_a, &a, engine, "postgres", false)
                .await
                .expect("still healthy");
        }
        s.cleanup().await;
    }

    /// Two instances of one catalog with host-local filesystem roots under
    /// one `store_root` label: the second, whose root has no file while the
    /// catalog has rows for the label, is unhealthy; with the first's file
    /// copied to it the manifest probe marks it unhealthy, because the
    /// newest AVAILABLE backup's manifest is not in its root.
    #[tokio::test]
    async fn host_local_roots_under_one_label_leave_the_second_instance_unhealthy() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP host_local_roots_under_one_label_leave_the_second_instance_unhealthy: \
                 no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let other = second_engine(&s).await;
        let root_a = private_root();
        let root_b = private_root();
        let store_a: Arc<dyn BackupStore> =
            Arc::new(FilesystemStore::open(root_a.path()).await.unwrap());
        let store_b: Arc<dyn BackupStore> =
            Arc::new(FilesystemStore::open(root_b.path()).await.unwrap());
        // One label for both: the path both hosts configured.
        let label = "/var/lib/extenddb/backups";

        // The first instance creates the file and an AVAILABLE backup with its
        // manifest in its own root.
        let a = establish(
            &*store_a,
            StoreKind::Filesystem,
            label,
            &s.engine,
            "postgres",
            false,
        )
        .await
        .expect("instance a");
        let mut row = super::catalog_index_row(ACCOUNT, "Music", "nightly");
        row.store = a.clone();
        let claim = s.engine.claim_backup(&row).await.expect("claim");
        let arn = BackupArn::parse(&row.backup_arn).unwrap();
        store_a
            .put(
                &format!("{}extenddb-manifest.json", arn.store_prefix()),
                byte_stream_from(b"{}".to_vec()),
            )
            .await
            .expect("manifest");
        claim
            .set_status(
                JobStatus::Creating,
                JobStatus::Available,
                &StatusFields::default(),
            )
            .await
            .expect("available");
        recheck(&*store_a, &a, &s.engine, "postgres", false)
            .await
            .expect("a is healthy");

        // The second instance: its root has no file and the catalog has rows
        // for the label.
        let err = establish(
            &*store_b,
            StoreKind::Filesystem,
            label,
            &other,
            "postgres",
            false,
        )
        .await
        .unwrap_err();
        assert_eq!(
            err,
            StoreProblem::FileMissingWithRows(vec![a.store_id.clone()])
        );
        assert!(
            store_b.head(STORE_IDENTITY_KEY).await.unwrap().is_none(),
            "nothing was created over the rows"
        );

        // The operator copies the first's file to the second root: the ids
        // agree and the probe finds the manifest missing.
        let file = read_file(&*store_a).await;
        store_b
            .put(STORE_IDENTITY_KEY, byte_stream_from(file.to_bytes()))
            .await
            .unwrap();
        let err = establish(
            &*store_b,
            StoreKind::Filesystem,
            label,
            &other,
            "postgres",
            false,
        )
        .await
        .unwrap_err();
        assert_eq!(
            err,
            StoreProblem::ManifestMissing {
                backup_arn: row.backup_arn.clone(),
            }
        );
        // The first instance is unaffected.
        recheck(&*store_a, &a, &s.engine, "postgres", false)
            .await
            .expect("a stays healthy");
        // A shared root (the second instance pointed at the first's
        // directory) passes.
        let shared: Arc<dyn BackupStore> =
            Arc::new(FilesystemStore::open(root_a.path()).await.unwrap());
        let b = establish(
            &*shared,
            StoreKind::Filesystem,
            label,
            &other,
            "postgres",
            false,
        )
        .await
        .expect("a shared root is healthy");
        assert_eq!(b, a);
        s.cleanup().await;
    }

    /// A root whose file names another catalog is unhealthy for this one
    /// until an operator changes the file; the first catalog's instance is
    /// unaffected.
    #[tokio::test]
    async fn a_root_owned_by_another_catalog_is_unhealthy() {
        if base_conn().is_none() {
            eprintln!("SKIP a_root_owned_by_another_catalog_is_unhealthy: no PostgreSQL");
            return;
        }
        let s = scratch().await;
        let root = private_root();
        let store: Arc<dyn BackupStore> =
            Arc::new(FilesystemStore::open(root.path()).await.unwrap());
        let label = root.path().canonicalize().unwrap().display().to_string();
        let foreign = StoreIdentityFile {
            format_version: 1,
            store_id: "s-foreign".to_owned(),
            catalog_id: "another-catalog".to_owned(),
            backend: "sqlite".to_owned(),
            created_at_ms: 0,
            ephemeral_catalog: false,
        };
        store
            .put(STORE_IDENTITY_KEY, byte_stream_from(foreign.to_bytes()))
            .await
            .unwrap();
        let err = establish(
            &*store,
            StoreKind::Filesystem,
            &label,
            &s.engine,
            "postgres",
            false,
        )
        .await
        .unwrap_err();
        assert_eq!(
            err,
            StoreProblem::ForeignCatalog {
                file_catalog_id: "another-catalog".to_owned(),
                catalog_id: s.engine.catalog_id().await.unwrap(),
            }
        );
        s.cleanup().await;
    }
}

/// The reconciler's fencing (design 4(e)): the FAILED write conditioned on
/// the listed claim, the ACTIVE flip guarded by the record, and a record this
/// build cannot read skipped by the listing.
mod reconciler_fencing {
    use extenddb_storage::BackupCatalog;
    use extenddb_storage::backup_catalog::{JobStatus, RestoreKind, RestoreTargetKey};

    use super::*;

    const STALE: std::time::Duration = std::time::Duration::from_secs(300);

    /// The record's `(status, owner_generation, heartbeat_at)`, the heartbeat
    /// as the listing reports it.
    async fn record_claim(s: &Scratch, table_id: &str) -> (String, u64, f64) {
        let (status, generation, heartbeat): (String, i64, f64) = sqlx::query_as(
            "SELECT status, owner_generation, EXTRACT(EPOCH FROM heartbeat_at)::FLOAT8 \
             FROM table_restores WHERE table_id = $1",
        )
        .bind(table_id)
        .fetch_one(&s.catalog)
        .await
        .expect("the record");
        (status, u64::try_from(generation).unwrap(), heartbeat)
    }

    fn key_of(desc: &TableDescription) -> RestoreTargetKey {
        RestoreTargetKey {
            account_id: ACCOUNT.to_owned(),
            table_name: desc.table_name.clone(),
            table_id: desc.table_id.clone(),
        }
    }

    /// The state a stopped process leaves: the target CREATING, the record
    /// RUNNING with a heartbeat `age` old.
    async fn crash(s: &Scratch, table_id: &str, age: &str) {
        sqlx::query(
            "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL \
             WHERE table_id = $1",
        )
        .bind(table_id)
        .execute(&s.catalog)
        .await
        .expect("crash");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE table_restores SET status = 'RUNNING', completed_at = NULL, \
             heartbeat_at = now() - interval '{age}' WHERE table_id = $1"
        )))
        .bind(table_id)
        .execute(&s.catalog)
        .await
        .expect("age");
    }

    /// `fail_restore_job` is conditioned on the `owner_generation` and
    /// `heartbeat_at` the listing read: a heartbeat that lands between the
    /// listing and the write (the owner is alive after all; measured by the
    /// reviewer with two servers on one catalog, where an 11.6 s old heartbeat
    /// was overwritten and the live target removed) makes the write match
    /// nothing, as does a generation that is not the record's; the record
    /// stays RUNNING under its owner's generation. With the listed values
    /// current, the write lands and sets a fresh generation.
    #[tokio::test]
    async fn the_failed_write_matches_only_the_listed_generation_and_heartbeat() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP the_failed_write_matches_only_the_listed_generation_and_heartbeat: no \
                 PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        indexed_source(&s, "fw_src").await;
        let backup = s
            .engine
            .create(ACCOUNT, "fw_src", "b", JobPermit::detached())
            .await
            .expect("backup");
        let desc = restore(&s, "fw_dst", &backup.backup_arn)
            .await
            .expect("restore");
        let key = key_of(&desc);
        crash(&s, &desc.table_id, "10 minutes").await;
        let dead = s.engine.list_dead_restore_jobs(STALE).await.expect("list");
        assert_eq!(dead.len(), 1, "{dead:?}");
        let listed = dead[0].clone();
        let (_, generation, heartbeat) = record_claim(&s, &desc.table_id).await;
        assert_eq!(
            (listed.owner_generation, listed.heartbeat_at),
            (generation, heartbeat)
        );

        // The owner's heartbeat lands after the listing.
        sqlx::query("UPDATE table_restores SET heartbeat_at = now() WHERE table_id = $1")
            .bind(&desc.table_id)
            .execute(&s.catalog)
            .await
            .expect("heartbeat");
        assert!(
            !s.engine
                .fail_restore_job(
                    &key,
                    listed.owner_generation,
                    listed.heartbeat_at,
                    "owner dead"
                )
                .await
                .expect("fail"),
            "a heartbeat after the listing keeps the record its owner's"
        );
        let (status, after, current_heartbeat) = record_claim(&s, &desc.table_id).await;
        assert_eq!(status, "RUNNING");
        assert_eq!(after, generation, "the generation is untouched");
        assert!(
            s.engine
                .list_dead_restore_jobs(STALE)
                .await
                .expect("list")
                .is_empty(),
            "a record with a fresh heartbeat is not dead"
        );
        // Another generation with the current heartbeat: no match either.
        assert!(
            !s.engine
                .fail_restore_job(&key, generation + 1, current_heartbeat, "owner dead")
                .await
                .expect("fail")
        );
        assert_eq!(record_claim(&s, &desc.table_id).await.0, "RUNNING");

        // Listed values that are still current: the write lands, under a
        // fresh generation.
        crash(&s, &desc.table_id, "10 minutes").await;
        let dead = s.engine.list_dead_restore_jobs(STALE).await.expect("list");
        assert_eq!(dead.len(), 1);
        assert!(
            s.engine
                .fail_restore_job(
                    &dead[0].target,
                    dead[0].owner_generation,
                    dead[0].heartbeat_at,
                    "owner dead"
                )
                .await
                .expect("fail")
        );
        let (status, fenced, _) = record_claim(&s, &desc.table_id).await;
        assert_eq!(status, "FAILED");
        assert_ne!(
            fenced, dead[0].owner_generation,
            "the FAILED write carries a fresh generation"
        );
        assert_ne!(fenced, extenddb_storage::backup_catalog::UNOWNED_GENERATION);
        assert!(s.engine.remove_restore_target(&key).await.expect("remove"));
        s.cleanup().await;
    }

    /// The ACTIVE flip is guarded by the job record: a record failed (by the
    /// reconciler's write, with a fresh generation) after the copy's last
    /// batch and before the flip leaves the target CREATING under the FAILED
    /// record, with every item written, and the copy's own FAILED write and
    /// removal match nothing; the FAILED-target duty then lists the pair once
    /// stale and removes the target. The copy is held between its last batch
    /// and the flip by a row lock on its record, which the reconciler's write
    /// is made under; without the `done == 1` guard the flip would make a
    /// table ACTIVE whose record says FAILED.
    #[tokio::test]
    async fn a_record_failed_after_the_last_batch_leaves_the_target_to_the_reconciler() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_record_failed_after_the_last_batch_leaves_the_target_to_the_reconciler: \
                 no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        indexed_source(&s, "lb_src").await;
        let backup = s
            .engine
            .create(ACCOUNT, "lb_src", "b", JobPermit::detached())
            .await
            .expect("backup");
        let gate = gate_copies(&s).await;
        let desc = start_restore(&s, "lb_dst", &backup.backup_arn)
            .await
            .expect("registers");
        await_copies_waiting(&s, 1).await;
        let key = key_of(&desc);
        let (_, generation, _) = record_claim(&s, &desc.table_id).await;

        // Hold the record's row: the copy's DONE write after its last batch
        // waits on it. Then let the copy run its batches.
        let mut holder = s.catalog.begin().await.expect("begin");
        sqlx::query("SELECT 1 FROM table_restores WHERE table_id = $1 FOR UPDATE")
            .bind(&desc.table_id)
            .execute(&mut *holder)
            .await
            .expect("lock the record");
        gate.commit().await.expect("release the copy");
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
                 AND wait_event_type = 'Lock' \
                 AND query LIKE 'UPDATE table_restores SET status = ''DONE''%'",
            )
            .fetch_one(&s.catalog)
            .await
            .expect("waiters");
            if waiting == 1 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the copy did not reach its DONE write"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(
            data_rows(&s, &desc.table_id).await,
            30,
            "every batch was written before the flip"
        );

        // The reconciler's write, under the row lock, then the lock released:
        // the copy's DONE write re-evaluates against the FAILED row and
        // matches nothing.
        let fenced = extenddb_storage::backup_catalog::new_generation();
        sqlx::query(
            "UPDATE table_restores SET status = 'FAILED', failure_reason = 'owner dead', \
             completed_at = now(), owner_generation = $2 WHERE table_id = $1 \
             AND status = 'RUNNING' AND owner_generation = $3",
        )
        .bind(&desc.table_id)
        .bind(i64::try_from(fenced).unwrap())
        .bind(i64::try_from(generation).unwrap())
        .execute(&mut *holder)
        .await
        .expect("fail the record");
        holder.commit().await.expect("release the record");

        // The copy stops: its claim session ends without flipping the table.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        while restore_lock_holder(&s, ACCOUNT, "lb_dst").await.is_some() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the copy did not end after its record was failed"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(
            table_status(&s, "lb_dst").await.as_deref(),
            Some("CREATING"),
            "a record that is not RUNNING under the copy's generation does not flip the table"
        );
        let (status, after, _) = record_claim(&s, &desc.table_id).await;
        assert_eq!(
            status, "FAILED",
            "the copy's own FAILED write matched nothing"
        );
        assert_eq!(
            after, fenced,
            "the record carries the reconciler's generation"
        );
        assert_eq!(data_rows(&s, &desc.table_id).await, 30);

        // The FAILED-target duty: listed once the record is stale, removed.
        sqlx::query(
            "UPDATE table_restores SET completed_at = now() - interval '10 minutes' \
             WHERE table_id = $1",
        )
        .bind(&desc.table_id)
        .execute(&s.catalog)
        .await
        .expect("age");
        let dead = s.engine.list_dead_restore_jobs(STALE).await.expect("list");
        assert_eq!(dead.len(), 1, "{dead:?}");
        assert_eq!(dead[0].status, JobStatus::Failed);
        assert_eq!(dead[0].target, key);
        assert!(s.engine.remove_restore_target(&key).await.expect("remove"));
        assert_eq!(table_status(&s, "lb_dst").await, None);
        assert!(!data_table_exists(&s, &desc.table_id).await);
        s.engine
            .delete(ACCOUNT, &backup.backup_arn)
            .await
            .expect("the backup is free");
        s.cleanup().await;
    }

    /// A record this build cannot read (a `kind` no release writes; the
    /// reviewer planted `manifest-v2` and every cycle failed) is logged and
    /// skipped by the dead listing, so the readable dead record beside it is
    /// listed and the cycle's other duties run.
    #[tokio::test]
    async fn an_unreadable_record_is_skipped_by_the_dead_listing() {
        if base_conn().is_none() {
            eprintln!("SKIP an_unreadable_record_is_skipped_by_the_dead_listing: no PostgreSQL");
            return;
        }
        let s = scratch().await;
        indexed_source(&s, "ur_src").await;
        let backup = s
            .engine
            .create(ACCOUNT, "ur_src", "b", JobPermit::detached())
            .await
            .expect("backup");
        let unreadable = restore(&s, "ur_unreadable", &backup.backup_arn)
            .await
            .expect("restore");
        let readable = restore(&s, "ur_readable", &backup.backup_arn)
            .await
            .expect("restore");
        for (desc, kind) in [(&unreadable, "manifest-v2"), (&readable, "legacy")] {
            crash(&s, &desc.table_id, "10 minutes").await;
            sqlx::query("UPDATE table_restores SET kind = $2 WHERE table_id = $1")
                .bind(&desc.table_id)
                .bind(kind)
                .execute(&s.catalog)
                .await
                .expect("kind");
        }
        let dead = s
            .engine
            .list_dead_restore_jobs(STALE)
            .await
            .expect("one unreadable row does not fail the listing");
        assert_eq!(dead.len(), 1, "{dead:?}");
        assert_eq!(dead[0].target, key_of(&readable));
        assert_eq!(dead[0].kind, RestoreKind::Legacy);
        s.cleanup().await;
    }
}

/// The legacy reader's half of `extenddb backup migrate-legacy`: the item
/// stream, `list_all` and the replacement by an index row.
mod legacy_migration {
    use extenddb_core::backup_format::BackupArn;
    use extenddb_storage::BackupCatalog;
    use extenddb_storage::backup_catalog::{
        BackupRow, BackupStatus, LegacyBackupKey, Replaced, UNOWNED_GENERATION,
    };
    use extenddb_storage::backup_definition::{LegacyVectorState, source_table_from_legacy};
    use futures::StreamExt;

    use super::*;

    /// A legacy backup named `nightly` of a new indexed table `name` with
    /// `items` items, its definition recorded.
    async fn legacy(s: &Scratch, name: &str, items: usize) -> String {
        indexed_source_with(s, name, items).await;
        s.engine
            .create(ACCOUNT, name, "nightly", JobPermit::detached())
            .await
            .expect("legacy backup")
            .backup_arn
    }

    /// The items `backup_arn` stores, by their JSON text, sorted.
    async fn stored(s: &Scratch, backup_arn: &str) -> Vec<String> {
        let rows: Vec<serde_json::Value> =
            sqlx::query_scalar("SELECT item_data FROM backup_items WHERE backup_arn = $1")
                .bind(backup_arn)
                .fetch_all(&s.catalog)
                .await
                .expect("stored items");
        let mut rows: Vec<String> = rows
            .into_iter()
            .map(|v| {
                let item: Item = serde_json::from_value(v).expect("item");
                serde_json::to_string(&item).expect("text")
            })
            .collect();
        rows.sort();
        rows
    }

    /// Items, definitions and the `backups` status of `backup_arn`.
    async fn counts(s: &Scratch, backup_arn: &str) -> (i64, i64, Option<String>) {
        let items: i64 =
            sqlx::query_scalar("SELECT count(*) FROM backup_items WHERE backup_arn = $1")
                .bind(backup_arn)
                .fetch_one(&s.catalog)
                .await
                .expect("items");
        let definitions: i64 =
            sqlx::query_scalar("SELECT count(*) FROM backup_definitions WHERE backup_arn = $1")
                .bind(backup_arn)
                .fetch_one(&s.catalog)
                .await
                .expect("definitions");
        let status: Option<String> =
            sqlx::query_scalar("SELECT backup_status FROM backups WHERE backup_arn = $1")
                .bind(backup_arn)
                .fetch_optional(&s.catalog)
                .await
                .expect("status");
        (items, definitions, status)
    }

    /// The index row of the store copy of `backup_arn`, as the migration
    /// builds it.
    async fn migrated_row(s: &Scratch, backup_arn: &str) -> BackupRow {
        let source = s
            .engine
            .restore_source(ACCOUNT, backup_arn)
            .await
            .expect("source");
        let table =
            source_table_from_legacy(&source, LegacyVectorState::NoneRecorded, REGION, ACCOUNT)
                .expect("source table");
        BackupRow {
            backup_id: BackupArn::parse(backup_arn)
                .expect("arn")
                .backup_id()
                .to_owned(),
            account_id: ACCOUNT.to_owned(),
            table_name: source.source_table_name.clone(),
            backup_arn: backup_arn.to_owned(),
            backup_name: "nightly".to_owned(),
            status: BackupStatus::Available,
            store: catalog_index::store(),
            size_bytes: 4321,
            item_count: source.item_count,
            created_at: source.backup_creation_date_time,
            completed_at: None,
            failure_reason: None,
            source_table_details_json: serde_json::to_value(&table).expect("json"),
            owner_generation: 77,
            heartbeat_at: 0.0,
        }
    }

    /// Sessions of the scratch catalog waiting on a lock.
    async fn lock_waiters(s: &Scratch) -> i64 {
        sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock'",
        )
        .fetch_one(&s.catalog)
        .await
        .expect("lock waiters")
    }

    async fn await_lock_waiters(s: &Scratch, n: i64) {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        while lock_waiters(s).await < n {
            assert!(
                tokio::time::Instant::now() < deadline,
                "expected {n} sessions waiting on a lock"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    /// [`await_lock_waiters`] that also returns, within the same bound, once
    /// `done` (a task expected to wait) has finished instead: the cell then
    /// goes on to its answers, which tell what the ordering was.
    async fn await_lock_waiters_or<T>(s: &Scratch, n: i64, done: &tokio::task::JoinHandle<T>) {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        while lock_waiters(s).await < n && !done.is_finished() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "expected {n} sessions waiting on a lock"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    /// The stream reads every stored item from the snapshot its first
    /// statement pinned: rows deleted after it, before the item read starts
    /// (held behind a lock on `backup_items`), are still read.
    #[tokio::test]
    async fn items_stream_every_stored_item_from_the_pinned_snapshot() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP items_stream_every_stored_item_from_the_pinned_snapshot: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let arn = legacy(&s, "lm_src", 30).await;
        add_backup_rows(&s, &arn, &bulk_rows(2500)).await;
        let expected = stored(&s, &arn).await;
        assert_eq!(expected.len(), 2530);

        let mut gate = gate_copies(&s).await;
        let opened = s.engine.items(ACCOUNT, &arn).await.expect("items");
        assert_eq!(opened.backup_name, "nightly");
        assert_eq!(
            opened.source,
            s.engine
                .restore_source(ACCOUNT, &arn)
                .await
                .expect("source")
        );
        assert_eq!(opened.vector_state, LegacyVectorState::NoneRecorded);
        let reader = tokio::spawn(opened.items.collect::<Vec<_>>());
        await_copies_waiting(&s, 1).await;
        // Committed after the snapshot, before the stream's read of the
        // items: not seen.
        sqlx::query("DELETE FROM backup_items WHERE backup_arn = $1")
            .bind(&arn)
            .execute(&mut *gate)
            .await
            .expect("delete the rows");
        gate.commit().await.expect("release the gate");
        let streamed = reader.await.expect("reader");
        let mut streamed: Vec<String> = streamed
            .into_iter()
            .map(|item| serde_json::to_string(&item.expect("an item")).expect("text"))
            .collect();
        streamed.sort();
        assert_eq!(streamed.len(), 2530);
        assert_eq!(streamed, expected);
        s.cleanup().await;
    }

    /// The AVAILABLE re-check is the snapshot's first statement: a
    /// DeleteBackup that commits after it and before the item read (the
    /// stream paused there) leaves every item in the stream, so the read is
    /// never short on this backend. Were the re-check outside the snapshot,
    /// the item read would pin a later snapshot and find none.
    #[tokio::test]
    async fn items_read_the_snapshot_their_available_recheck_pinned() {
        if base_conn().is_none() {
            eprintln!("SKIP items_read_the_snapshot_their_available_recheck_pinned: no PostgreSQL");
            return;
        }
        let s = scratch().await;
        let arn = legacy(&s, "lm_pinned", 40).await;
        let expected = stored(&s, &arn).await;
        let (arrived, proceed) = extenddb_storage_postgres::legacy_items_pause::arm(&arn);
        let engine = s.engine.clone();
        let opening = {
            let arn = arn.clone();
            tokio::spawn(async move { engine.items(ACCOUNT, &arn).await.map(|o| o.items) })
        };
        tokio::time::timeout(std::time::Duration::from_secs(30), arrived.notified())
            .await
            .expect("the open reached the pause");
        let deleted = s.engine.delete(ACCOUNT, &arn).await.expect("delete");
        assert_eq!(deleted.backup_details.backup_status, "DELETED");
        proceed.notify_one();
        let items = opening
            .await
            .expect("open")
            .expect("opened before the delete");
        let mut streamed: Vec<String> = items
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|item| serde_json::to_string(&item.expect("an item")).expect("text"))
            .collect();
        streamed.sort();
        assert_eq!(
            streamed, expected,
            "the whole backup, from the pinned snapshot"
        );
        s.cleanup().await;
    }

    #[tokio::test]
    async fn items_refuse_a_backup_that_is_not_available() {
        if base_conn().is_none() {
            eprintln!("SKIP items_refuse_a_backup_that_is_not_available: no PostgreSQL");
            return;
        }
        let s = scratch().await;
        let arn = legacy(&s, "lm_src", 3).await;
        for (account, backup_arn) in [(OTHER_ACCOUNT, arn.clone()), (ACCOUNT, flip_last_hex(&arn))]
        {
            let err = s.engine.items(account, &backup_arn).await.err();
            assert!(
                matches!(&err, Some(StorageError::Validation(m)) if m.contains("Backup not found")),
                "{err:?}"
            );
        }
        s.engine.delete(ACCOUNT, &arn).await.expect("delete");
        let err = s.engine.items(ACCOUNT, &arn).await.err();
        assert!(matches!(err, Some(StorageError::Validation(_))), "{err:?}");
        s.cleanup().await;
    }

    #[tokio::test]
    async fn list_all_lists_every_account_and_leaves_deleted_backups_out() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP list_all_lists_every_account_and_leaves_deleted_backups_out: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let mut arns = Vec::new();
        for name in ["lm_a", "lm_b", "lm_c"] {
            arns.push(legacy(&s, name, 2).await);
        }
        sqlx::query("UPDATE backups SET account_id = $1 WHERE backup_arn = $2")
            .bind(OTHER_ACCOUNT)
            .bind(&arns[1])
            .execute(&s.catalog)
            .await
            .expect("move");
        s.engine.delete(ACCOUNT, &arns[2]).await.expect("delete");
        assert_eq!(
            s.engine.list_all().await.expect("list"),
            vec![
                LegacyBackupKey {
                    account_id: ACCOUNT.to_owned(),
                    backup_arn: arns[0].clone(),
                    status: BackupStatus::Available,
                },
                LegacyBackupKey {
                    account_id: OTHER_ACCOUNT.to_owned(),
                    backup_arn: arns[1].clone(),
                    status: BackupStatus::Available,
                },
            ]
        );
        s.cleanup().await;
    }

    #[tokio::test]
    async fn a_replacement_inserts_the_unowned_row_and_removes_the_backup_in_one_step() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_replacement_inserts_the_unowned_row_and_removes_the_backup_in_one_step: \
                 no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let arn = legacy(&s, "lm_src", 7).await;
        let row = migrated_row(&s, &arn).await;
        assert_eq!(counts(&s, &arn).await, (7, 1, Some("AVAILABLE".to_owned())));
        assert_eq!(
            s.engine
                .replace_with_index_row(&row)
                .await
                .expect("replace"),
            Replaced::Replaced
        );
        let key = BackupArn::parse(&arn).unwrap();
        let read = s
            .engine
            .read_backup_row(&key)
            .await
            .expect("read")
            .expect("the index row");
        assert_eq!(read.owner_generation, UNOWNED_GENERATION);
        assert!(read.completed_at.is_some());
        assert!((read.created_at - row.created_at).abs() < 1e-3);
        // The source table is compared parsed: a float read back from the
        // catalog's JSON may differ from the one written in its last bit.
        let mut read = read;
        let read_table = read.source_table().expect("source table");
        let row_table = row.source_table().expect("source table");
        assert!(
            (read_table.table_creation_date_time - row_table.table_creation_date_time).abs() < 1e-3
        );
        assert_eq!(
            extenddb_core::backup_format::SourceTableSchema {
                table_creation_date_time: row_table.table_creation_date_time,
                ..read_table
            },
            row_table
        );
        read.source_table_details_json = row.source_table_details_json.clone();
        assert_eq!(
            BackupRow {
                owner_generation: row.owner_generation,
                completed_at: None,
                heartbeat_at: 0.0,
                created_at: row.created_at,
                ..read
            },
            row
        );
        // The `backups` row is gone with its items and definition, so no
        // DELETED row reads as a DeleteBackup's.
        assert_eq!(counts(&s, &arn).await, (0, 0, None));
        assert_eq!(
            s.engine.holder_status(ACCOUNT, &arn).await.expect("holder"),
            None
        );
        assert!(s.engine.list_deleted().await.expect("deleted").is_empty());
        assert!(s.engine.describe(ACCOUNT, &arn).await.is_err());
        assert!(s.engine.list(ACCOUNT, None).await.expect("list").is_empty());
        assert!(s.engine.list_all().await.expect("list").is_empty());
        assert_eq!(
            s.engine
                .replace_with_index_row(&row)
                .await
                .expect("replace"),
            Replaced::AlreadyReplaced
        );
        s.cleanup().await;
    }

    /// The migrated row records the source table's creation time cut to the
    /// millisecond, as DescribeTable sends it, while the catalog keeps
    /// `.194914`. A row that recorded microseconds (a store-backed backup
    /// taken before the fix of #1036) is described with `.194` too.
    #[tokio::test]
    async fn a_migrated_backup_records_the_table_time_to_the_millisecond() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_migrated_backup_records_the_table_time_to_the_millisecond: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let arn = legacy(&s, "lm_time", 3).await;
        sqlx::query(
            "UPDATE tables SET creation_date_time = \
             TIMESTAMPTZ 'epoch' + INTERVAL '1794835907.194914 seconds' \
             WHERE account_id = $1 AND table_name = 'lm_time'",
        )
        .bind(ACCOUNT)
        .execute(&s.catalog)
        .await
        .expect("store a creation time with microseconds");
        let row = migrated_row(&s, &arn).await;
        let recorded = row.source_table().expect("source table");
        assert_eq!(
            recorded.table_creation_date_time.to_string(),
            "1794835907.194"
        );
        assert_eq!(
            s.engine
                .replace_with_index_row(&row)
                .await
                .expect("replace"),
            Replaced::Replaced
        );
        sqlx::query(
            "UPDATE backup_index SET source_table_details_json = jsonb_set(\
             source_table_details_json, '{table_creation_date_time}', '1794835907.194914') \
             WHERE backup_arn = $1",
        )
        .bind(&arn)
        .execute(&s.catalog)
        .await
        .expect("record the time with microseconds");
        let read = s
            .engine
            .read_backup_row(&BackupArn::parse(&arn).unwrap())
            .await
            .expect("read")
            .expect("the index row");
        let stored = read.source_table().expect("source table");
        assert!((stored.table_creation_date_time - 1_794_835_907.194_914).abs() < 1e-6);
        let described = read.description().expect("describe");
        assert_eq!(
            described
                .source_table_details
                .table_creation_date_time
                .to_string(),
            "1794835907.194"
        );
        s.cleanup().await;
    }

    #[tokio::test]
    async fn a_replacement_over_an_adopted_copy_finishes_and_one_of_another_store_refuses() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_replacement_over_an_adopted_copy_finishes_and_one_of_another_store_refuses: \
                 no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let adopted = legacy(&s, "lm_src", 3).await;
        let row = migrated_row(&s, &adopted).await;
        assert!(s.engine.insert_backup_row(&row).await.expect("insert"));
        assert_eq!(
            s.engine
                .replace_with_index_row(&row)
                .await
                .expect("replace"),
            Replaced::AlreadyReplaced
        );
        assert_eq!(counts(&s, &adopted).await, (0, 0, None));

        let other = legacy(&s, "lm_other", 3).await;
        let row = migrated_row(&s, &other).await;
        let mut elsewhere = row.clone();
        elsewhere.store.store_root = "/srv/elsewhere".to_owned();
        assert!(
            s.engine
                .insert_backup_row(&elsewhere)
                .await
                .expect("insert")
        );
        let err = s.engine.replace_with_index_row(&row).await.err();
        assert!(
            matches!(&err, Some(StorageError::AlreadyExists(m)) if m.contains("/srv/elsewhere")),
            "{err:?}"
        );
        assert_eq!(
            counts(&s, &other).await,
            (3, 1, Some("AVAILABLE".to_owned()))
        );
        // Deleted since: the other store's row is still answered as such,
        // not as a backup that is no longer AVAILABLE.
        s.engine.delete(ACCOUNT, &other).await.expect("delete");
        let err = s.engine.replace_with_index_row(&row).await.err();
        assert!(
            matches!(&err, Some(StorageError::AlreadyExists(m)) if m.contains("/srv/elsewhere")),
            "{err:?}"
        );
        s.cleanup().await;
    }

    #[tokio::test]
    async fn a_replacement_refuses_an_in_use_or_unavailable_backup_and_writes_nothing() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_replacement_refuses_an_in_use_or_unavailable_backup_and_writes_nothing: \
                 no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let arn = legacy(&s, "lm_src", 4).await;
        let row = migrated_row(&s, &arn).await;
        let key = BackupArn::parse(&arn).unwrap();
        // A restore target of the backup, CREATING.
        indexed_source(&s, "lm_target").await;
        let target_id = table_id_of(&s, "lm_target").await.unwrap();
        sqlx::query(
            "INSERT INTO table_restores (table_id, source_backup_arn, source_table_arn, \
             restore_date_time, status, kind, owner_generation, heartbeat_at) \
             VALUES ($1, $2, 'arn:aws:dynamodb:us-east-1:123456789012:table/lm_src', now(), \
             'RUNNING', 'legacy', 7, now())",
        )
        .bind(&target_id)
        .bind(&arn)
        .execute(&s.catalog)
        .await
        .expect("register a target");
        let creating = |status: &'static str| {
            let catalog = s.catalog.clone();
            let target_id = target_id.clone();
            async move {
                sqlx::query("UPDATE tables SET table_status = $1 WHERE table_id = $2")
                    .bind(status)
                    .bind(&target_id)
                    .execute(&catalog)
                    .await
                    .expect("target status");
            }
        };
        creating("CREATING").await;
        assert_eq!(
            s.engine
                .replace_with_index_row(&row)
                .await
                .expect("replace"),
            Replaced::InUse("lm_target".to_owned())
        );
        assert_eq!(counts(&s, &arn).await, (4, 1, Some("AVAILABLE".to_owned())));
        assert!(
            s.engine
                .read_backup_row(&key)
                .await
                .expect("read")
                .is_none()
        );
        creating("ACTIVE").await;

        s.engine.delete(ACCOUNT, &arn).await.expect("delete");
        assert_eq!(
            s.engine
                .replace_with_index_row(&row)
                .await
                .expect("replace"),
            Replaced::NotAvailable("the in-catalog backup is DELETED".to_owned())
        );
        let mut missing = row.clone();
        missing.backup_arn = flip_last_hex(&arn);
        missing.backup_id = BackupArn::parse(&missing.backup_arn)
            .unwrap()
            .backup_id()
            .to_owned();
        assert!(matches!(
            s.engine.replace_with_index_row(&missing).await.expect("replace"),
            Replaced::NotAvailable(m) if m.contains("Backup not found")
        ));
        assert!(
            s.engine
                .read_backup_row(&key)
                .await
                .expect("read")
                .is_none()
        );
        s.cleanup().await;
    }

    /// `holder_status` answers for an in-catalog backup in any status,
    /// DELETED included, and for none the replacement replaced;
    /// `list_deleted` lists the backups a DeleteBackup left DELETED, of every
    /// account, and not a replaced one, which leaves no row.
    #[tokio::test]
    async fn holder_status_and_list_deleted_tell_a_delete_from_a_replacement() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP holder_status_and_list_deleted_tell_a_delete_from_a_replacement: no \
                 PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let deleted = legacy(&s, "lm_gone", 2).await;
        let replaced = legacy(&s, "lm_moved", 2).await;
        let kept = legacy(&s, "lm_kept", 1).await;
        assert_eq!(
            s.engine
                .holder_status(ACCOUNT, &deleted)
                .await
                .expect("holder"),
            Some(BackupStatus::Available)
        );
        s.engine.delete(ACCOUNT, &deleted).await.expect("delete");
        let row = migrated_row(&s, &replaced).await;
        assert_eq!(
            s.engine
                .replace_with_index_row(&row)
                .await
                .expect("replace"),
            Replaced::Replaced
        );
        assert_eq!(
            s.engine
                .holder_status(ACCOUNT, &deleted)
                .await
                .expect("holder"),
            Some(BackupStatus::Deleted)
        );
        assert_eq!(
            s.engine
                .holder_status(ACCOUNT, &replaced)
                .await
                .expect("holder"),
            None
        );
        assert_eq!(
            s.engine
                .holder_status(OTHER_ACCOUNT, &kept)
                .await
                .expect("holder"),
            None
        );
        assert_eq!(
            s.engine.list_deleted().await.expect("deleted"),
            vec![LegacyBackupKey {
                account_id: ACCOUNT.to_owned(),
                backup_arn: deleted.clone(),
                status: BackupStatus::Deleted,
            }]
        );
        let listed: Vec<String> = s
            .engine
            .list_all()
            .await
            .expect("list")
            .into_iter()
            .map(|k| k.backup_arn)
            .collect();
        assert_eq!(listed, std::slice::from_ref(&kept));
        // The row the replacement wrote is found by its id alone, whatever
        // its ARN and its account: the id is unique in the index
        // (`idx_backup_index_backup_id`), so an insert of the id under
        // another account conflicts on it too (the insert's cell).
        let by_id = s
            .engine
            .row_holding_backup_id(&row.backup_id)
            .await
            .expect("by id");
        assert_eq!(by_id.map(|r| r.backup_arn), Some(replaced.clone()));
        assert_eq!(
            s.engine
                .row_holding_backup_id("01791976430099-11110099")
                .await
                .expect("by id"),
            None
        );
        // The removal of a DeleteBackup's record: only a DELETED one of the
        // account, once.
        for (account, arn) in [
            (ACCOUNT, &kept),
            (OTHER_ACCOUNT, &deleted),
            (ACCOUNT, &replaced),
        ] {
            assert!(
                !s.engine.remove_deleted(account, arn).await.expect("remove"),
                "{account} {arn}"
            );
        }
        assert!(
            s.engine
                .remove_deleted(ACCOUNT, &deleted)
                .await
                .expect("remove")
        );
        assert!(
            !s.engine
                .remove_deleted(ACCOUNT, &deleted)
                .await
                .expect("remove")
        );
        assert!(s.engine.list_deleted().await.expect("deleted").is_empty());
        assert_eq!(
            s.engine
                .holder_status(ACCOUNT, &deleted)
                .await
                .expect("holder"),
            None
        );
        assert_eq!(
            s.engine
                .holder_status(ACCOUNT, &kept)
                .await
                .expect("holder"),
            Some(BackupStatus::Available)
        );
        s.cleanup().await;
    }

    /// A real replacement that holds the row lock (its insert held behind a
    /// lock on `backup_index`) while a legacy DeleteBackup queues on that
    /// lock: the replacement commits, and the delete then finds no row and
    /// answers not found. The backup lives on in the store.
    #[tokio::test]
    async fn a_delete_queued_behind_a_real_replacement_answers_not_found() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_delete_queued_behind_a_real_replacement_answers_not_found: no PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let arn = legacy(&s, "lm_src", 2).await;
        let row = migrated_row(&s, &arn).await;
        let mut gate = s.catalog.begin().await.expect("begin");
        sqlx::query("LOCK TABLE backup_index IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *gate)
            .await
            .expect("lock backup_index");
        let replacing = {
            let engine = s.engine.clone();
            let row = row.clone();
            tokio::spawn(async move { engine.replace_with_index_row(&row).await })
        };
        await_lock_waiters(&s, 1).await;
        let deleting = {
            let engine = s.engine.clone();
            let arn = arn.clone();
            tokio::spawn(async move { engine.delete(ACCOUNT, &arn).await })
        };
        // The delete queues on the row lock the replacement holds; one that
        // does not queue (no lock taken) ends first, and its answer below
        // says so.
        await_lock_waiters_or(&s, 2, &deleting).await;
        gate.commit().await.expect("release");
        let answer = deleting.await.expect("delete task");
        assert_eq!(
            replacing.await.expect("replace task").expect("replace"),
            Replaced::Replaced
        );
        assert!(
            matches!(&answer, Err(StorageError::Validation(m)) if m.contains("Backup not found")),
            "{answer:?}"
        );
        let key = BackupArn::parse(&arn).unwrap();
        let read = s.engine.read_backup_row(&key).await.expect("read");
        assert_eq!(read.map(|r| r.status), Some(BackupStatus::Available));
        s.cleanup().await;
    }

    /// The other order: a legacy DeleteBackup holds the row lock (its item
    /// deletion held behind a lock on `backup_items`) while a real
    /// replacement queues on it. The delete commits DELETED, and the
    /// replacement then reads the row DELETED under its lock, answers
    /// `NotAvailable` and writes no index row.
    #[tokio::test]
    async fn a_replacement_queued_behind_a_delete_writes_nothing() {
        if base_conn().is_none() {
            eprintln!("SKIP a_replacement_queued_behind_a_delete_writes_nothing: no PostgreSQL");
            return;
        }
        let s = scratch().await;
        let arn = legacy(&s, "lm_src", 2).await;
        let row = migrated_row(&s, &arn).await;
        let mut gate = s.catalog.begin().await.expect("begin");
        sqlx::query("LOCK TABLE backup_items IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *gate)
            .await
            .expect("lock backup_items");
        let deleting = {
            let engine = s.engine.clone();
            let arn = arn.clone();
            tokio::spawn(async move { engine.delete(ACCOUNT, &arn).await })
        };
        await_lock_waiters(&s, 1).await;
        let replacing = {
            let engine = s.engine.clone();
            let row = row.clone();
            tokio::spawn(async move { engine.replace_with_index_row(&row).await })
        };
        await_lock_waiters(&s, 2).await;
        gate.commit().await.expect("release");
        let deleted = deleting.await.expect("delete task");
        assert!(
            matches!(&deleted, Ok(d) if d.backup_details.backup_status == "DELETED"),
            "{deleted:?}"
        );
        let replaced = replacing.await.expect("replace task");
        assert!(
            matches!(&replaced, Ok(Replaced::NotAvailable(m)) if m == "the in-catalog backup is DELETED"),
            "{replaced:?}"
        );
        let key = BackupArn::parse(&arn).unwrap();
        assert!(
            s.engine
                .read_backup_row(&key)
                .await
                .expect("read")
                .is_none()
        );
        assert_eq!(
            s.engine.holder_status(ACCOUNT, &arn).await.expect("holder"),
            Some(BackupStatus::Deleted)
        );
        s.cleanup().await;
    }

    /// Two concurrent DeleteBackups of one in-catalog backup: the second,
    /// which looked the backup up before the first committed and waited on
    /// the row lock behind it, reads the row DELETED under the lock and
    /// answers not found. (A replacement deletes the row instead, the case
    /// `a_delete_queued_behind_a_real_replacement_answers_not_found` runs.)
    #[tokio::test]
    async fn a_legacy_delete_queued_behind_another_delete_answers_not_found() {
        if base_conn().is_none() {
            eprintln!(
                "SKIP a_legacy_delete_queued_behind_another_delete_answers_not_found: no \
                 PostgreSQL"
            );
            return;
        }
        let s = scratch().await;
        let arn = legacy(&s, "lm_src", 2).await;
        // The first DeleteBackup's side: the row lock, then its DELETED
        // write.
        let mut first = s.catalog.begin().await.expect("begin");
        sqlx::query("SELECT 1 FROM backups WHERE backup_arn = $1 FOR UPDATE")
            .bind(&arn)
            .execute(&mut *first)
            .await
            .expect("lock the row");
        let engine = s.engine.clone();
        let deleting = {
            let arn = arn.clone();
            tokio::spawn(async move { engine.delete(ACCOUNT, &arn).await })
        };
        await_lock_waiters(&s, 1).await;
        sqlx::query("UPDATE backups SET backup_status = 'DELETED' WHERE backup_arn = $1")
            .bind(&arn)
            .execute(&mut *first)
            .await
            .expect("the first delete's write");
        first.commit().await.expect("commit");
        let answer = deleting.await.expect("delete task");
        assert!(
            matches!(&answer, Err(StorageError::Validation(m)) if m.contains("Backup not found")),
            "{answer:?}"
        );
        s.cleanup().await;
    }
}

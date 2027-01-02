// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `CreateTable` and `UpdateTable` through their handlers, on an account with
//! a quota of 3 tables, per-table maxima of 100 and account maxima of 150.
//! The rows run in order, each on the tables that the rows above it created.
//! `provisioned_limits_tests.rs` pins the sentences against the measured ones.

use std::sync::Arc;

use extenddb_core::limits::LimitsConfig;
use extenddb_storage_sqlite::SqliteEngine;
use serde_json::{Value, json};

use crate::OperationContext;
use crate::create_table::handle_create_table;
use crate::update_table::handle_update_table;

const GUIDE: &str = "Refer to the Amazon DynamoDB Developer Guide for current limits and how \
                     to request higher limits.";

/// A request to one of the handlers.
enum Op {
    Create(Value),
    Update(Value),
    Import(Value),
    Delete(Value),
}

fn throughput(read: i64, write: i64) -> Value {
    json!({ "ReadCapacityUnits": read, "WriteCapacityUnits": write })
}

/// A `CreateTable` request for a provisioned table keyed on `pk`.
fn provisioned(name: &str, read: i64, write: i64) -> Value {
    json!({
        "TableName": name,
        "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }],
        "AttributeDefinitions": [{ "AttributeName": "pk", "AttributeType": "S" }],
        "ProvisionedThroughput": throughput(read, write),
    })
}

fn create(name: &str, read: i64, write: i64) -> Op {
    Op::Create(provisioned(name, read, write))
}

/// The index `gix` on the attribute `g`, at `read` and 1 write units.
fn gix(read: i64) -> Value {
    json!({
        "IndexName": "gix",
        "KeySchema": [{ "AttributeName": "g", "KeyType": "HASH" }],
        "Projection": { "ProjectionType": "ALL" },
        "ProvisionedThroughput": throughput(read, 1),
    })
}

/// A table at `read` and 1 write units with the index [`gix`] at
/// `index_read`.
fn create_with_index(name: &str, read: i64, index_read: i64) -> Op {
    let mut request = provisioned(name, read, 1);
    let definitions = request["AttributeDefinitions"]
        .as_array_mut()
        .expect("a list");
    definitions.push(json!({ "AttributeName": "g", "AttributeType": "S" }));
    request["GlobalSecondaryIndexes"] = json!([gix(index_read)]);
    Op::Create(request)
}

fn on_demand_request(name: &str) -> Value {
    json!({
        "TableName": name,
        "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }],
        "AttributeDefinitions": [{ "AttributeName": "pk", "AttributeType": "S" }],
        "BillingMode": "PAY_PER_REQUEST",
    })
}

fn on_demand(name: &str) -> Op {
    Op::Create(on_demand_request(name))
}

fn update(name: &str, read: i64, write: i64) -> Op {
    Op::Update(json!({ "TableName": name, "ProvisionedThroughput": throughput(read, write) }))
}

/// An `UpdateTable` of `name` that creates the index [`gix`] at `read`.
fn index_create(name: &str, read: i64) -> Op {
    Op::Update(json!({
        "TableName": name,
        "AttributeDefinitions": [{ "AttributeName": "g", "AttributeType": "S" }],
        "GlobalSecondaryIndexUpdates": [{ "Create": gix(read) }],
    }))
}

/// An `UpdateTable` of the missing table `lim-x` at 5 read and 1000000000001
/// write units, with `update` as its one index update.
fn past_the_bound(update: Value) -> Op {
    Op::Update(json!({
        "TableName": "lim-x",
        "ProvisionedThroughput": throughput(5, 1_000_000_000_001),
        "GlobalSecondaryIndexUpdates": [update],
    }))
}

/// The member constraint on the index name of the first index update.
fn index_name(action: &str, name: &str, constraint: &str) -> Option<(&'static str, String)> {
    Some((
        "ValidationException",
        format!(
            "1 validation error detected: Value '{name}' at \
             'globalSecondaryIndexUpdates.1.member.{action}.indexName' failed to satisfy \
             constraint: Member must {constraint}"
        ),
    ))
}

fn per_table(unit: &str, requested: i64) -> String {
    format!(
        "The requested {unit}, {requested}, is above the per table maximum for the account in \
         us-east-1. Per table maximum: 100. {GUIDE}"
    )
}

fn per_index(requested: i64) -> String {
    format!(
        "The requested ReadCapacityUnits for index gix, {requested}, is above the per index \
         maximum for the account in us-east-1. Per table maximum: 100. {GUIDE}"
    )
}

/// The account sentence for read units. `table` is what the table and its
/// indexes hold, on `UpdateTable`.
fn account(reserved: i64, table: Option<i64>, requested: i64) -> String {
    let table = table.map_or_else(String::new, |now| {
        format!(" Current ReadCapacityUnits provisioned for the table and indexes: {now}.")
    });
    format!(
        "This request would have caused the ReadCapacityUnits limit to be exceeded for the \
         account in us-east-1. Current ReadCapacityUnits reserved by the account: {reserved}. \
         Limit: 150.{table} Requested: {requested}. {GUIDE}"
    )
}

/// A row: its name, the request, and the error type and message it gets, or
/// `None` when it is accepted.
type Row = (&'static str, Op, Option<(&'static str, String)>);

fn rows() -> Vec<Row> {
    let limit = |message| Some(("LimitExceededException", message));
    let mut undefined_key = provisioned("lim-a", 101, 1);
    undefined_key["AttributeDefinitions"][0]["AttributeName"] = json!("x");
    let short = "have length greater than or equal to 3";
    let mut create_ab = gix(1);
    create_ab["IndexName"] = json!("ab");
    let bound = || {
        Some((
            "ValidationException",
            "Given value 1000000000001 for WriteCapacityUnits is out of bounds".to_owned(),
        ))
    };
    let mut two_hash_keys = provisioned("lim-x", 5, 1_000_000_000_001);
    two_hash_keys["KeySchema"] = json!([
        { "AttributeName": "pk", "KeyType": "HASH" },
        { "AttributeName": "sk", "KeyType": "HASH" },
    ]);
    two_hash_keys["AttributeDefinitions"] = json!([
        { "AttributeName": "pk", "AttributeType": "S" },
        { "AttributeName": "sk", "AttributeType": "S" },
    ]);
    vec![
        (
            "an undefined key at 101 RCU",
            Op::Create(undefined_key),
            Some((
                "ValidationException",
                "One or more parameter values were invalid: Some index key attributes are not \
                 defined in AttributeDefinitions. Keys: [pk], AttributeDefinitions: [x]"
                    .to_owned(),
            )),
        ),
        (
            "101 RCU",
            create("lim-a", 101, 1),
            limit(per_table("ReadCapacityUnits", 101)),
        ),
        (
            "101 WCU",
            create("lim-a", 1, 101),
            limit(per_table("WriteCapacityUnits", 101)),
        ),
        (
            "a GSI at 101 RCU",
            create_with_index("lim-a", 1, 101),
            limit(per_index(101)),
        ),
        (
            "51 RCU with a GSI at 50 RCU",
            create_with_index("lim-a", 51, 50),
            None,
        ),
        (
            "50 RCU with 101 reserved",
            create("lim-b", 50, 1),
            limit(account(101, None, 50)),
        ),
        ("49 RCU", create("lim-b", 49, 1), None),
        (
            "UpdateTable to 101 RCU",
            update("lim-b", 101, 1),
            limit(per_table("ReadCapacityUnits", 101)),
        ),
        (
            "UpdateTable to 60 RCU",
            update("lim-b", 60, 1),
            limit(account(150, Some(49), 60)),
        ),
        ("UpdateTable down to 39 RCU", update("lim-b", 39, 1), None),
        (
            "UpdateTable with a GSI create of 11 RCU",
            index_create("lim-b", 11),
            limit(account(140, Some(39), 50)),
        ),
        // Over the account maximum too: 140 - 101 + 51 + 50 + 11 = 151.
        (
            "UpdateTable with a GSI create naming an index the table holds",
            index_create("lim-a", 11),
            Some((
                "ValidationException",
                "Attempting to create an index which already exists".to_owned(),
            )),
        ),
        ("a third table, on-demand", on_demand("lim-c"), None),
        (
            "a fourth table",
            on_demand("lim-d"),
            limit("There is a soft account quota of 3 tables.".to_owned()),
        ),
        (
            "a taken name at the quota",
            create("lim-a", 1, 1),
            Some((
                "ResourceInUseException",
                "Table already exists: lim-a".to_owned(),
            )),
        ),
        // The table bound of 1000000000000 units against the checks around
        // it, measured in us-east-1 in December 2026 on a table that does not
        // exist, twice each. The minimum and an index name answer first. The
        // bound answers before an empty index update and before CreateTable's
        // key schema checks.
        (
            "UpdateTable at 9223372036854775808 RCU and 0 WCU",
            Op::Update(json!({
                "TableName": "lim-x",
                "ProvisionedThroughput": {
                    "ReadCapacityUnits": 9_223_372_036_854_775_808_u64,
                    "WriteCapacityUnits": 0,
                },
            })),
            Some((
                "ValidationException",
                "1 validation error detected: Value '0' at \
                 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member \
                 must have value greater than or equal to 1"
                    .to_owned(),
            )),
        ),
        (
            "two HASH keys at 1000000000001 WCU",
            Op::Create(two_hash_keys),
            bound(),
        ),
        (
            "an index Delete named ab at 1000000000001 WCU",
            past_the_bound(json!({ "Delete": { "IndexName": "ab" } })),
            index_name("delete", "ab", short),
        ),
        (
            "an index Create named ab at 1000000000001 WCU",
            past_the_bound(json!({ "Create": create_ab })),
            index_name("create", "ab", short),
        ),
        (
            "an index Update named ab at 1000000000001 WCU",
            past_the_bound(json!({ "Update": { "IndexName": "ab" } })),
            index_name("update", "ab", short),
        ),
        (
            "an index Delete named a$b at 1000000000001 WCU",
            past_the_bound(json!({ "Delete": { "IndexName": "a$b" } })),
            index_name(
                "delete",
                "a$b",
                "satisfy regular expression pattern: [a-zA-Z0-9_.-]+",
            ),
        ),
        (
            "an empty index update at 1000000000001 WCU",
            past_the_bound(json!({})),
            bound(),
        ),
    ]
}

/// A context on an empty in-memory catalog of the account 000000000000, with
/// `limits`.
async fn context(limits: LimitsConfig) -> OperationContext {
    let account = "000000000000";
    let storage = SqliteEngine::new_in_memory("us-east-1", account, 409_600)
        .await
        .expect("an in-memory catalog opens");
    let mut ctx = crate::test_context::context_on(Arc::new(storage), account);
    ctx.limits = Arc::new(limits);
    ctx
}

/// The limits read every page of the account's tables, 100 names to a page.
/// With 101 tables of 1 read unit each, the 101st counts toward the reserved
/// units and toward the quota. The rows run in order.
#[tokio::test]
async fn the_limits_read_every_page_of_the_account_tables() {
    let ctx = context(LimitsConfig {
        max_tables_per_account: 102,
        per_account_max_rcu: 102,
        ..LimitsConfig::default()
    })
    .await;
    for n in 0..101 {
        let input = serde_json::from_value(provisioned(&format!("page-{n:03}"), 1, 1));
        ctx.storage
            .create_table(&ctx.account_id, input.expect("a request"))
            .await
            .expect("a table");
    }
    let rows = [
        (
            create("page-x", 2, 1),
            Some(format!(
                "This request would have caused the ReadCapacityUnits limit to be exceeded for \
                 the account in us-east-1. Current ReadCapacityUnits reserved by the account: \
                 101. Limit: 102. Requested: 2. {GUIDE}"
            )),
        ),
        (create("page-x", 1, 1), None),
        (
            on_demand("page-y"),
            Some("There is a soft account quota of 102 tables.".to_owned()),
        ),
    ];
    for (op, want) in rows {
        let want = want.map(|message| (400, "LimitExceededException".to_owned(), message));
        assert_eq!(send(&ctx, op).await, want);
    }
}

/// The status, error type and message `op` gets, or `None` when it succeeds.
async fn send(ctx: &OperationContext, op: Op) -> Option<(u16, String, String)> {
    let answer = match op {
        Op::Create(request) => handle_create_table(request, ctx).await,
        Op::Update(request) => handle_update_table(request, ctx).await,
        Op::Import(request) => crate::import_export::handle_import_table(request, ctx).await,
        Op::Delete(request) => crate::delete_table::handle_delete_table(request, ctx).await,
    };
    answer.err().map(|e| {
        (
            e.status_code(),
            e.error_type().to_owned(),
            e.message().to_owned(),
        )
    })
}

/// An import root holding the empty file `items.json` of `ctx`'s account, set
/// as `ctx`'s one import path. The file lasts as long as the directory.
fn import_root(ctx: &mut OperationContext) -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::TempDir::new().expect("a directory");
    let root = dir.path().canonicalize().expect("a canonical path");
    let account: &str = &ctx.account_id;
    std::fs::create_dir_all(root.join(account)).expect("the account's directory");
    let file = root.join(account).join("items.json");
    std::fs::write(&file, "").expect("an empty file");
    ctx.import_paths = Arc::from(vec![Arc::new(root)]);
    (dir, file)
}

/// An `ImportTable` of `file` into the table that `parameters` describe.
fn import(file: &std::path::Path, parameters: Value) -> Value {
    json!({
        "FileSource": { "Path": file.display().to_string() },
        "InputFormat": "DYNAMODB_JSON",
        "TableCreationParameters": parameters,
    })
}

/// `ImportTable` creates its table under the limits `CreateTable` applies,
/// before it reads the file: a quota of 1 table and a per-table maximum of
/// 100 read units. The rows run in order.
#[tokio::test]
async fn import_table_applies_the_account_limits() {
    let mut ctx = context(LimitsConfig {
        max_tables_per_account: 1,
        per_table_max_rcu: 100,
        ..LimitsConfig::default()
    })
    .await;
    let (_dir, file) = import_root(&mut ctx);
    let rows = [
        (
            "imp-a",
            101,
            Some((
                "LimitExceededException",
                per_table("ReadCapacityUnits", 101),
            )),
        ),
        ("imp-a", 100, None),
        (
            "imp-b",
            1,
            Some((
                "LimitExceededException",
                "There is a soft account quota of 1 tables.".to_owned(),
            )),
        ),
        (
            "imp-a",
            1,
            Some((
                "ResourceInUseException",
                "Table already exists: imp-a".to_owned(),
            )),
        ),
    ];
    for (name, read, want) in rows {
        let mut request = provisioned(name, read, 1);
        request["BillingMode"] = json!("PROVISIONED");
        let answer = crate::import_export::handle_import_table(import(&file, request), &ctx).await;
        let got = answer
            .err()
            .map(|e| (e.error_type().to_owned(), e.message().to_owned()));
        let want = want.map(|(error_type, message)| (error_type.to_owned(), message));
        assert_eq!(got, want, "{name} at {read} read units");
    }
}

#[tokio::test]
async fn create_table_and_update_table_apply_the_account_limits() {
    let ctx = context(LimitsConfig {
        max_tables_per_account: 3,
        per_table_max_rcu: 100,
        per_table_max_wcu: 100,
        per_account_max_rcu: 150,
        per_account_max_wcu: 150,
        ..LimitsConfig::default()
    })
    .await;
    for (row, op, want) in rows() {
        let want = want.map(|(error_type, message)| (400, error_type.to_owned(), message));
        assert_eq!(send(&ctx, op).await, want, "{row}");
    }
    // The limits read refuses a taken name itself, ahead of the maxima, so a
    // DeleteTable of the name before the backend's create cannot let the
    // create through unchecked.
    let taken: extenddb_core::types::CreateTableInput =
        serde_json::from_value(provisioned("lim-a", 1_000, 1)).expect("a request");
    let answer = super::enforce_create_table(&ctx, &taken, false).await.err();
    assert_eq!(
        answer.as_ref().map(|e| (e.error_type(), e.message())),
        Some(("ResourceInUseException", "Table already exists: lim-a"))
    );
}

/// An `UpdateTable` that the store refuses, a `CreateTable` and an
/// `ImportTable` of the name, and a `DeleteTable`, sent to a `CREATING` table,
/// to a `CREATING` table with deletion protection and to a `CREATING` restore
/// target. A table that `CreateTable` is creating gets the `Table is being
/// created` sentence from the first two (measured 2026-12-18) and from the
/// `DeleteTable`, before its deletion protection is checked (measured
/// 2026-11-21), and `Table already exists` from the `ImportTable` (measured
/// 2026-12-19). A restore target keeps the answers it had (#2157, #1316).
#[tokio::test]
async fn a_creating_restore_target_keeps_its_refusals() {
    use extenddb_storage::backup_catalog::{
        BackupRow, BackupStatus, RestoreRegistrationRow, StoreIdentity, StoreKind,
    };
    let config = extenddb_storage_sqlite::SqliteConfig {
        path: ":memory:".to_owned(),
        pool_size: 1,
    };
    let components = (extenddb_storage_sqlite::backend().server_components)(
        &config,
        "us-east-1",
        extenddb_storage::server_components::ServerComponentsOptions::default(),
    )
    .await
    .expect("an in-memory catalog opens");
    // No worker runs here, so both tables stay CREATING.
    let catalog = components.catalog_store;
    catalog
        .set_setting("control_plane_delay_seconds", "600")
        .await
        .expect("the delay is set");
    let account = catalog
        .default_account_id()
        .await
        .expect("the account is read")
        .expect("a default account");
    let mut ctx = crate::test_context::context_on(components.engine, &account);
    let (_dir, file) = import_root(&mut ctx);
    assert_eq!(send(&ctx, on_demand("made")).await, None);
    let mut guarded = on_demand_request("guarded");
    guarded["DeletionProtectionEnabled"] = json!(true);
    assert_eq!(send(&ctx, Op::Create(guarded)).await, None);

    // The restore target, as RestoreTableFromBackup registers it.
    let backup_id = extenddb_storage::util::new_backup_id();
    let row = BackupRow {
        backup_arn: extenddb_storage::util::backup_arn("us-east-1", &account, "src", &backup_id),
        backup_id,
        account_id: account.clone(),
        table_name: "src".to_owned(),
        backup_name: "b".to_owned(),
        status: BackupStatus::Available,
        store: StoreIdentity {
            store_kind: StoreKind::Filesystem,
            store_root: "/backups".to_owned(),
            store_id: "store-1".to_owned(),
        },
        size_bytes: 0,
        item_count: 0,
        created_at: 1.0,
        completed_at: None,
        failure_reason: None,
        source_table_details_json: json!({}),
        owner_generation: 0,
        heartbeat_at: 0.0,
    };
    assert!(ctx.storage.insert_backup_row(&row).await.expect("a backup"));
    let registration = RestoreRegistrationRow {
        backup: row.key(),
        source_table_arn: format!("arn:aws:dynamodb:us-east-1:{account}:table/src"),
        restore_date_time: row.created_at,
        store: row.store.clone(),
        spool_host: None,
        owner_generation: 0,
    };
    let target = serde_json::from_value(on_demand_request("restored")).expect("a request");
    let (_restored, _claim) = ctx
        .storage
        .claim_restore(&account, target, &registration)
        .await
        .expect("the restore target");

    let in_use = |message: String| Some((400, "ResourceInUseException".to_owned(), message));
    let being_created = |name: &str| {
        in_use(format!(
            "Attempt to change a resource which is still in use: Table is being created: {name}"
        ))
    };
    let exists = |name: &str| in_use(format!("Table already exists: {name}"));
    for (name, update, create, delete) in [
        (
            "made",
            being_created("made"),
            being_created("made"),
            being_created("made"),
        ),
        (
            "guarded",
            being_created("guarded"),
            being_created("guarded"),
            being_created("guarded"),
        ),
        (
            "restored",
            in_use("Table restored is not in ACTIVE state".to_owned()),
            exists("restored"),
            in_use(
                "Attempt to change a resource which is still in use: Table is being restored: \
                 restored"
                    .to_owned(),
            ),
        ),
    ] {
        let protection = json!({ "TableName": name, "DeletionProtectionEnabled": false });
        assert_eq!(send(&ctx, Op::Update(protection)).await, update, "{name}");
        assert_eq!(send(&ctx, on_demand(name)).await, create, "{name}");
        let imported = send(&ctx, Op::Import(import(&file, on_demand_request(name)))).await;
        assert_eq!(imported, exists(name), "{name}");
        let deleted = send(&ctx, Op::Delete(json!({ "TableName": name }))).await;
        assert_eq!(deleted, delete, "{name}");
    }
}

/// A `CreateTable` of the name of a table that `CreateTable` is creating gets
/// `Table is being created` for `BEING_CREATED_SECONDS` after the table's
/// `CreationDateTime`, and `Table already exists` after that, or for a
/// restore target or a table that is not `CREATING`.
#[test]
fn a_taken_name_is_being_created_for_two_seconds() {
    use extenddb_core::types::{RestoreSummary, TableDescription, TableStatus};
    let creating = TableDescription {
        table_status: TableStatus::Creating,
        creation_date_time: Some(100.0),
        ..TableDescription::default()
    };
    let mut restoring = creating.clone();
    restoring.restore_summary = Some(RestoreSummary {
        source_backup_arn: None,
        source_table_arn: None,
        restore_date_time: 0.0,
        restore_in_progress: true,
    });
    let mut active = creating.clone();
    active.table_status = TableStatus::Active;
    for (desc, now, want) in [
        (&creating, 100.5, true),
        (&creating, 101.9, true),
        (&creating, 102.0, false),
        (&creating, 103.5, false),
        (&restoring, 100.5, false),
        (&active, 100.5, false),
    ] {
        let status = &desc.table_status;
        let summary = desc.restore_summary.is_some();
        let got = super::being_created_at(desc, now);
        assert_eq!(got, want, "{status:?}, restore summary {summary}, at {now}");
    }
}

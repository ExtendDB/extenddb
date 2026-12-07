// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! End-to-end integration test suite for Google Cloud Bigtable storage backend.
//!
//! Validates:
//! - Catalog bootstrapping, migrations, and table lifecycle.
//! - Guarded single-row CRUD operations (`PutItem`, `GetItem`, `UpdateItem`, `DeleteItem`) with expression parsing and arithmetic.
//! - Deterministic OCC-derived millisecond-aligned cell timestamps (`occ_version * 1_000`) and concurrent OCC/conditional serialization.
//! - 2PC multi-row transactions (`TransactWriteItems`), atomic rollback, idempotency replay/mismatch, and concurrent `TransactGetItems` read-through-log rule.
//! - Fenced single-item stream emission + simulated mid-flight crash roll-forward recovery without duplicates.
//! - Decimal number key encoding, exact numerical sorting, forward/reverse range scans, and parallel scan segment validation.
//! - GSI shadow table operations, FDB escape-encoded sort keys, range queries, update propagation, and deletion cleanup.
//! - TTL index maintenance, background sweep with live-item expiry verification, and fenced TTL service stream emission (`dynamodb.amazonaws.com`).
//!
//! These tests run when `BIGTABLE_EMULATOR_HOST` is set, and skip gracefully
//! otherwise unless `EXTENDDB_TEST_BIGTABLE_REQUIRED` is set to a non-empty,
//! non-`"0"` value (in which case missing or unreachable emulator endpoints
//! fail the test).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use extenddb_core::expression::{
    Expr, ExpressionMaps, KeyCondition, UpdateAction, parse_condition, parse_key_condition,
    parse_update, tokenize,
};
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, BillingMode, CreateTableInput, DescribeStreamInput,
    DescribeTableInput, GsiInput, Item, KeySchemaElement, KeyType, ListTablesInput, Projection,
    ProjectionType, ReturnValuesOnConditionCheckFailure, ScalarAttributeType, StreamEventName,
    StreamSpecification, StreamViewType, TableStatus, TimeToLiveStatus,
};
use extenddb_storage::bootstrapper::Bootstrapper;
use extenddb_storage::error::StorageError;
use extenddb_storage::migrations::{
    CatalogMigrations, CatalogStatus, MigrationId, RunKind, Target,
};
use extenddb_storage::{
    DataEngine, IdempotencyKey, MetadataEngine, StreamCapture, StreamEngine, TableEngine,
    TransactGetOp, TransactWriteOp,
};
use extenddb_storage_bigtable::data::admin::AdminClient;
use extenddb_storage_bigtable::migrations::BigtableCatalogMigrations;
use extenddb_storage_bigtable::ttl_worker::sweep_once;
use extenddb_storage_bigtable::{
    BigtableBootstrapper, BigtableClient, BigtableEngine, BigtableStorageConfig,
};
use googleapis_tonic_google_bigtable_v2::google::bigtable::v2::{
    MutateRowRequest, Mutation, ReadRowsRequest, RowSet, mutation,
};
use uuid::Uuid;

struct TestContext {
    config: BigtableStorageConfig,
    client: Arc<BigtableClient>,
    engine: Arc<BigtableEngine>,
    account_id: String,
}

fn unique_name(prefix: &str) -> String {
    format!(
        "{}_{}",
        prefix,
        &Uuid::new_v4().to_string().replace('-', "")[..12]
    )
}

fn parse_cond(expr_str: &str) -> Expr {
    let tokens = tokenize(expr_str).expect("tokenize condition");
    parse_condition(&tokens).expect("parse condition")
}

fn parse_upd(expr_str: &str) -> Vec<UpdateAction> {
    let tokens = tokenize(expr_str).expect("tokenize update");
    parse_update(&tokens).expect("parse update")
}

fn parse_kc(expr_str: &str) -> KeyCondition {
    let tokens = tokenize(expr_str).expect("tokenize key condition");
    parse_key_condition(&tokens).expect("parse key condition")
}

fn is_required_flag_enabled(raw: Option<&str>) -> bool {
    raw.is_some_and(|v| {
        let trimmed = v.trim();
        !trimmed.is_empty() && trimmed != "0"
    })
}

fn is_emulator_required() -> bool {
    is_required_flag_enabled(
        std::env::var("EXTENDDB_TEST_BIGTABLE_REQUIRED")
            .ok()
            .as_deref(),
    )
}

async fn resolve_reachable_emulator_host(
    config_for_probe: &BigtableStorageConfig,
) -> Option<(String, Arc<BigtableClient>)> {
    let required = is_emulator_required();
    let host = match std::env::var("BIGTABLE_EMULATOR_HOST") {
        Ok(h) if !h.trim().is_empty() => h,
        _ => {
            assert!(
                !required,
                "BIGTABLE_EMULATOR_HOST is not set, and EXTENDDB_TEST_BIGTABLE_REQUIRED requires a live Bigtable emulator"
            );
            return None;
        }
    };

    let mut cfg = config_for_probe.clone();
    cfg.emulator_host = Some(host.clone());

    let client = match BigtableClient::connect(&cfg).await {
        Ok(c) => Arc::new(c),
        Err(e) => {
            assert!(
                !required,
                "Bigtable emulator at {host} connect failed while EXTENDDB_TEST_BIGTABLE_REQUIRED is set: {e}"
            );
            eprintln!("Skipping Bigtable emulator integration test (connect failed): {e}");
            return None;
        }
    };
    let mut admin = match AdminClient::connect(&client).await {
        Ok(a) => a,
        Err(e) => {
            assert!(
                !required,
                "Bigtable emulator at {host} admin connect failed while EXTENDDB_TEST_BIGTABLE_REQUIRED is set: {e}"
            );
            eprintln!("Skipping Bigtable emulator integration test (admin connect failed): {e}");
            return None;
        }
    };
    if let Err(e) = admin.list_tables().await {
        assert!(
            !required,
            "Bigtable emulator at {host} list_tables probe failed while EXTENDDB_TEST_BIGTABLE_REQUIRED is set: {e}"
        );
        eprintln!("Skipping Bigtable emulator integration test (list_tables probe failed): {e}");
        return None;
    }

    Some((host, client))
}

async fn setup_emulator_context() -> Option<TestContext> {
    let suffix = &Uuid::new_v4().to_string().replace('-', "")[..8];
    let project_id =
        std::env::var("BIGTABLE_PROJECT_ID").unwrap_or_else(|_| format!("test-proj-{suffix}"));
    let instance_id =
        std::env::var("BIGTABLE_INSTANCE_ID").unwrap_or_else(|_| format!("test-inst-{suffix}"));

    let mut config = BigtableStorageConfig {
        project_id,
        instance_id,
        ..BigtableStorageConfig::default()
    };

    let (host, client) = resolve_reachable_emulator_host(&config).await?;
    config.emulator_host = Some(host);

    let bootstrapper = BigtableBootstrapper::new(config.clone());
    bootstrapper
        .create_catalog_db()
        .await
        .expect("create_catalog_db");
    bootstrapper.create_data_db().await.expect("create_data_db");

    let target = bootstrapper.init_target();
    let lock = BigtableCatalogMigrations
        .lock(&target, Duration::from_secs(10))
        .await
        .expect("lock migrations");
    BigtableCatalogMigrations
        .run(&lock, env!("CARGO_PKG_VERSION"), RunKind::Create)
        .await
        .expect("run baseline migrations");
    BigtableCatalogMigrations.release(lock).await;

    bootstrapper
        .bootstrap_encryption_key()
        .await
        .expect("bootstrap_encryption_key");
    bootstrapper
        .bootstrap_default_account()
        .await
        .expect("bootstrap_default_account");
    bootstrapper
        .bootstrap_admin_user(None, None)
        .await
        .expect("bootstrap_admin_user");

    let engine = Arc::new(BigtableEngine::new(
        client.clone(),
        client.clone(),
        config.intent_timeout_secs,
    ));
    let account_id = "123456789012".to_string();

    Some(TestContext {
        config,
        client,
        engine,
        account_id,
    })
}

async fn lookup_gsi_shadow_table(
    client: &BigtableClient,
    account_id: &str,
    table_name: &str,
    data_table: &str,
    index_name: &str,
) -> String {
    let cat = extenddb_storage_bigtable::catalog::Catalog::new(client);
    if let Ok(Some(row)) = cat
        .get(&extenddb_storage_bigtable::catalog::keys::table_meta(
            account_id, table_name,
        ))
        .await
        && let Some(shadow) = row
            .get("gsi_shadow_tables")
            .and_then(|v| v.get(index_name))
            .and_then(serde_json::Value::as_str)
    {
        return shadow.to_owned();
    }
    extenddb_storage_bigtable::gsi::shadow_table_id(data_table, index_name)
}

// -----------------------------------------------------------------------------
// Test 1: Bootstrapping, Migrations & Table Lifecycle
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_bootstrapping_and_table_lifecycle() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let bootstrapper = BigtableBootstrapper::new(ctx.config.clone());
    assert!(bootstrapper.has_admin_user().await.unwrap());

    #[cfg(feature = "test-hooks")]
    {
        assert!(bootstrapper.is_catalog_initialized().await.unwrap());
        let latest_expected = MigrationId::LATEST.number().to_string();
        assert_eq!(
            bootstrapper.read_catalog_version().await.unwrap(),
            Some(latest_expected)
        );
    }

    let mig_status = BigtableCatalogMigrations
        .status(&Target::at(ctx.config.connection_string()))
        .await
        .expect("migration status");
    assert_eq!(
        mig_status,
        CatalogStatus::Current {
            version: MigrationId::LATEST.number()
        }
    );

    let table_name = unique_name("tbl_lifecycle");
    let input = CreateTableInput {
        table_name: table_name.clone(),
        key_schema: vec![
            KeySchemaElement {
                attribute_name: "pk".to_string(),
                key_type: KeyType::Hash,
            },
            KeySchemaElement {
                attribute_name: "sk".to_string(),
                key_type: KeyType::Range,
            },
        ],
        attribute_definitions: vec![
            AttributeDefinition {
                attribute_name: "pk".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: "sk".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
        ],
        billing_mode: Some(BillingMode::PayPerRequest),
        deletion_protection_enabled: Some(false),
        ..CreateTableInput::default()
    };

    let desc = ctx
        .engine
        .create_table(&ctx.account_id, input)
        .await
        .expect("create_table failed");
    assert_eq!(desc.table_name, table_name);
    assert_eq!(desc.table_status, TableStatus::Active);

    let described = ctx
        .engine
        .describe_table(
            &ctx.account_id,
            DescribeTableInput {
                table_name: table_name.clone(),
            },
        )
        .await
        .expect("describe_table failed");
    assert_eq!(described.table_name, table_name);
    assert_eq!(described.key_schema.len(), 2);

    let list = ctx
        .engine
        .list_tables(
            &ctx.account_id,
            ListTablesInput {
                limit: None,
                exclusive_start_table_name: None,
            },
        )
        .await
        .expect("list_tables failed");
    assert!(list.table_names.contains(&table_name));

    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .expect("table_key_info failed");
    assert_eq!(key_info.table_name, table_name);
    assert_eq!(key_info.key_schema.len(), 2);
}

// -----------------------------------------------------------------------------
// Test 2: Guarded Single-Row CRUD Operations
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_guarded_single_row_crud() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let table_name = unique_name("tbl_crud");
    let input = CreateTableInput {
        table_name: table_name.clone(),
        key_schema: vec![
            KeySchemaElement {
                attribute_name: "pk".to_string(),
                key_type: KeyType::Hash,
            },
            KeySchemaElement {
                attribute_name: "sk".to_string(),
                key_type: KeyType::Range,
            },
        ],
        attribute_definitions: vec![
            AttributeDefinition {
                attribute_name: "pk".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: "sk".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
        ],
        billing_mode: Some(BillingMode::PayPerRequest),
        deletion_protection_enabled: Some(false),
        ..CreateTableInput::default()
    };

    ctx.engine
        .create_table(&ctx.account_id, input)
        .await
        .expect("create_table failed");
    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .expect("table_key_info failed");

    let mut item: Item = BTreeMap::new();
    item.insert("pk".to_string(), AttributeValue::S("user#1".to_string()));
    item.insert("sk".to_string(), AttributeValue::S("profile".to_string()));
    item.insert("name".to_string(), AttributeValue::S("Alice".to_string()));
    item.insert("age".to_string(), AttributeValue::N("30".to_string()));
    item.insert("counter".to_string(), AttributeValue::N("100".to_string()));
    item.insert("active".to_string(), AttributeValue::Bool(true));
    item.insert(
        "tags".to_string(),
        AttributeValue::SS(BTreeSet::from(["admin".to_string(), "eng".to_string()])),
    );

    let empty_maps = ExpressionMaps::default();
    let old = ctx
        .engine
        .put_item(&key_info, item.clone(), false, None, &empty_maps, None)
        .await
        .expect("put_item failed");
    assert!(old.is_none());

    let mut key: Item = BTreeMap::new();
    key.insert("pk".to_string(), AttributeValue::S("user#1".to_string()));
    key.insert("sk".to_string(), AttributeValue::S("profile".to_string()));

    let fetched = ctx
        .engine
        .get_item(&key_info, &key)
        .await
        .expect("get_item failed")
        .expect("item not found");
    assert_eq!(
        fetched.get("name"),
        Some(&AttributeValue::S("Alice".to_string()))
    );
    assert_eq!(
        fetched.get("age"),
        Some(&AttributeValue::N("30".to_string()))
    );
    assert_eq!(
        fetched.get("counter"),
        Some(&AttributeValue::N("100".to_string()))
    );
    assert_eq!(fetched.get("active"), Some(&AttributeValue::Bool(true)));

    let cond = parse_cond("attribute_not_exists(pk)");
    let ccf_result = ctx
        .engine
        .put_item(
            &key_info,
            item.clone(),
            false,
            Some(&cond),
            &empty_maps,
            None,
        )
        .await;
    assert!(matches!(ccf_result, Err(StorageError::ConditionFailed(_))));

    let mut update_maps = ExpressionMaps::default();
    update_maps
        .values
        .insert("new_age".to_string(), AttributeValue::N("31".to_string()));
    update_maps.values.insert(
        "email".to_string(),
        AttributeValue::S("alice@example.com".to_string()),
    );
    update_maps
        .values
        .insert("inc".to_string(), AttributeValue::N("25".to_string()));
    update_maps.values.insert(
        "expected_age".to_string(),
        AttributeValue::N("30".to_string()),
    );

    let update_actions =
        parse_upd("SET age = :new_age, email = :email, counter = counter + :inc REMOVE active");
    let update_cond = parse_cond("age = :expected_age");

    let (old_upd, new_upd) = ctx
        .engine
        .update_item(
            &key_info,
            &key,
            &update_actions,
            true,
            true,
            Some(&update_cond),
            &update_maps,
            None,
        )
        .await
        .expect("guarded update_item failed");

    assert_eq!(
        old_upd.unwrap().get("age"),
        Some(&AttributeValue::N("30".to_string()))
    );
    let new_upd = new_upd.expect("expected new item");
    assert_eq!(
        new_upd.get("age"),
        Some(&AttributeValue::N("31".to_string()))
    );
    assert_eq!(
        new_upd.get("counter"),
        Some(&AttributeValue::N("125".to_string()))
    );
    assert!(!new_upd.contains_key("active"));

    let failing_cond = parse_cond("age = :expected_age");
    let upd_fail = ctx
        .engine
        .update_item(
            &key_info,
            &key,
            &update_actions,
            false,
            false,
            Some(&failing_cond),
            &update_maps,
            None,
        )
        .await;
    assert!(matches!(upd_fail, Err(StorageError::ConditionFailed(_))));

    let del_fail = ctx
        .engine
        .delete_item(
            &key_info,
            &key,
            false,
            Some(&failing_cond),
            &update_maps,
            None,
        )
        .await;
    assert!(matches!(del_fail, Err(StorageError::ConditionFailed(_))));

    let del_ok = ctx
        .engine
        .delete_item(&key_info, &key, true, None, &empty_maps, None)
        .await
        .expect("delete_item failed");
    assert!(del_ok.is_some());

    let post_delete = ctx
        .engine
        .get_item(&key_info, &key)
        .await
        .expect("get_item failed");
    assert!(post_delete.is_none());

    // REMOVE-only UpdateItem on a missing item must write nothing and return (None, None).
    let remove_only = parse_upd("REMOVE active");
    let (ro_old, ro_new) = ctx
        .engine
        .update_item(
            &key_info,
            &key,
            &remove_only,
            true,
            true,
            None,
            &empty_maps,
            None,
        )
        .await
        .expect("remove-only update on missing item");
    assert!(ro_old.is_none());
    assert!(ro_new.is_none());
    assert!(
        ctx.engine
            .get_item(&key_info, &key)
            .await
            .unwrap()
            .is_none()
    );
}

// -----------------------------------------------------------------------------
// Test 3: 2PC Multi-Row Transactions, Rollback & Idempotency
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_transact_write_items_and_rollback() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let tbl1_name = unique_name("tbl_tx_orders");
    let tbl2_name = unique_name("tbl_tx_inventory");

    let input1 = CreateTableInput {
        table_name: tbl1_name.clone(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "order_id".to_string(),
            key_type: KeyType::Hash,
        }],
        attribute_definitions: vec![AttributeDefinition {
            attribute_name: "order_id".to_string(),
            attribute_type: ScalarAttributeType::S,
        }],
        billing_mode: Some(BillingMode::PayPerRequest),
        deletion_protection_enabled: Some(false),
        ..CreateTableInput::default()
    };
    ctx.engine
        .create_table(&ctx.account_id, input1)
        .await
        .unwrap();
    let key_info1 = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl1_name)
        .await
        .unwrap();

    let input2 = CreateTableInput {
        table_name: tbl2_name.clone(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "item_id".to_string(),
            key_type: KeyType::Hash,
        }],
        attribute_definitions: vec![AttributeDefinition {
            attribute_name: "item_id".to_string(),
            attribute_type: ScalarAttributeType::S,
        }],
        billing_mode: Some(BillingMode::PayPerRequest),
        deletion_protection_enabled: Some(false),
        ..CreateTableInput::default()
    };
    ctx.engine
        .create_table(&ctx.account_id, input2)
        .await
        .unwrap();
    let key_info2 = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl2_name)
        .await
        .unwrap();

    let empty_maps = ExpressionMaps::default();

    let mut order_item: Item = BTreeMap::new();
    order_item.insert(
        "order_id".to_string(),
        AttributeValue::S("ord#1001".to_string()),
    );
    order_item.insert("total".to_string(), AttributeValue::N("250".to_string()));

    let mut inv_item: Item = BTreeMap::new();
    inv_item.insert(
        "item_id".to_string(),
        AttributeValue::S("prod#50".to_string()),
    );
    inv_item.insert("stock".to_string(), AttributeValue::N("99".to_string()));

    let ops = vec![
        TransactWriteOp::Put {
            key_info: &key_info1,
            item: &order_item,
            condition: None,
            maps: &empty_maps,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        },
        TransactWriteOp::Put {
            key_info: &key_info2,
            item: &inv_item,
            condition: None,
            maps: &empty_maps,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        },
    ];

    let token_str = format!("tok-{}", Uuid::new_v4());
    let token = IdempotencyKey {
        account_id: &ctx.account_id,
        token: &token_str,
        fingerprint: "fp-ord1001",
    };

    ctx.engine
        .transact_write_items(&ops, Some(token))
        .await
        .expect("transact_write_items across distinct tables failed");

    let mut ord_key: Item = BTreeMap::new();
    ord_key.insert(
        "order_id".to_string(),
        AttributeValue::S("ord#1001".to_string()),
    );
    assert!(
        ctx.engine
            .get_item(&key_info1, &ord_key)
            .await
            .unwrap()
            .is_some()
    );

    let mut inv_key: Item = BTreeMap::new();
    inv_key.insert(
        "item_id".to_string(),
        AttributeValue::S("prod#50".to_string()),
    );
    assert!(
        ctx.engine
            .get_item(&key_info2, &inv_key)
            .await
            .unwrap()
            .is_some()
    );

    let replay_token = IdempotencyKey {
        account_id: &ctx.account_id,
        token: &token_str,
        fingerprint: "fp-ord1001",
    };
    assert!(matches!(
        ctx.engine
            .transact_write_items(&[], Some(replay_token))
            .await,
        Err(StorageError::IdempotentReplay)
    ));

    let mismatch_token = IdempotencyKey {
        account_id: &ctx.account_id,
        token: &token_str,
        fingerprint: "fp-mismatch",
    };
    assert!(matches!(
        ctx.engine
            .transact_write_items(&[], Some(mismatch_token))
            .await,
        Err(StorageError::IdempotentMismatch)
    ));

    let get_op1 = TransactGetOp {
        key_info: &key_info1,
        key: &ord_key,
    };
    let get_op2 = TransactGetOp {
        key_info: &key_info2,
        key: &inv_key,
    };
    let fetched_items = ctx
        .engine
        .transact_get_items(&[get_op1, get_op2])
        .await
        .unwrap();
    assert_eq!(fetched_items.len(), 2);
    assert!(fetched_items[0].is_some());
    assert!(fetched_items[1].is_some());

    let mut order_item2: Item = BTreeMap::new();
    order_item2.insert(
        "order_id".to_string(),
        AttributeValue::S("ord#1002".to_string()),
    );
    order_item2.insert("total".to_string(), AttributeValue::N("500".to_string()));

    let mut missing_inv_key: Item = BTreeMap::new();
    missing_inv_key.insert(
        "item_id".to_string(),
        AttributeValue::S("prod#9999".to_string()),
    );
    let fail_cond = parse_cond("attribute_exists(item_id)");

    let rollback_ops = vec![
        TransactWriteOp::Put {
            key_info: &key_info1,
            item: &order_item2,
            condition: None,
            maps: &empty_maps,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        },
        TransactWriteOp::ConditionCheck {
            key_info: &key_info2,
            key: &missing_inv_key,
            condition: &fail_cond,
            maps: &empty_maps,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
        },
    ];

    assert!(
        ctx.engine
            .transact_write_items(&rollback_ops, None)
            .await
            .is_err()
    );

    let mut ord2_key: Item = BTreeMap::new();
    ord2_key.insert(
        "order_id".to_string(),
        AttributeValue::S("ord#1002".to_string()),
    );
    assert!(
        ctx.engine
            .get_item(&key_info1, &ord2_key)
            .await
            .unwrap()
            .is_none()
    );
}

// -----------------------------------------------------------------------------
// Test 4: Decimal Number Key Encoding, Reverse Query & Parallel Scan Pagination
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_decimal_number_keys_and_range_scan() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let table_name = unique_name("tbl_decimal_keys");
    let input = CreateTableInput {
        table_name: table_name.clone(),
        key_schema: vec![
            KeySchemaElement {
                attribute_name: "sensor_id".to_string(),
                key_type: KeyType::Hash,
            },
            KeySchemaElement {
                attribute_name: "reading".to_string(),
                key_type: KeyType::Range,
            },
        ],
        attribute_definitions: vec![
            AttributeDefinition {
                attribute_name: "sensor_id".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: "reading".to_string(),
                attribute_type: ScalarAttributeType::N,
            },
        ],
        billing_mode: Some(BillingMode::PayPerRequest),
        deletion_protection_enabled: Some(false),
        ..CreateTableInput::default()
    };

    ctx.engine
        .create_table(&ctx.account_id, input)
        .await
        .unwrap();
    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();

    let readings = vec![
        "-1000.5", "-100.5", "-50.25", "-1.0", "0", "0.005", "0.5", "1.0", "10.5", "100.0",
        "999.99", "1000.5",
    ];

    let empty_maps = ExpressionMaps::default();
    for r in &readings {
        let mut item: Item = BTreeMap::new();
        item.insert(
            "sensor_id".to_string(),
            AttributeValue::S("sensor#1".to_string()),
        );
        item.insert("reading".to_string(), AttributeValue::N((*r).to_string()));
        item.insert("status".to_string(), AttributeValue::S("OK".to_string()));
        ctx.engine
            .put_item(&key_info, item, false, None, &empty_maps, None)
            .await
            .unwrap();
    }

    let mut query_maps = ExpressionMaps::default();
    query_maps
        .values
        .insert("sid".to_string(), AttributeValue::S("sensor#1".to_string()));
    query_maps
        .values
        .insert("lo".to_string(), AttributeValue::N("-50.25".to_string()));
    query_maps
        .values
        .insert("hi".to_string(), AttributeValue::N("10.5".to_string()));

    let kc = parse_kc("sensor_id = :sid AND reading BETWEEN :lo AND :hi");

    let (items, lek_all) = ctx
        .engine
        .query(&key_info, &kc, &query_maps, true, None, None, None)
        .await
        .expect("query failed");
    assert!(lek_all.is_none());

    let expected = vec!["-50.25", "-1.0", "0", "0.005", "0.5", "1.0", "10.5"];
    let actual: Vec<String> = items
        .iter()
        .map(|item| match item.get("reading").unwrap() {
            AttributeValue::N(s) => s.clone(),
            _ => panic!("expected N attribute"),
        })
        .collect();
    assert_eq!(actual, expected, "readings must match numerical sort order");

    // Reverse query (both full and paginated)
    let (rev_items, rev_lek) = ctx
        .engine
        .query(&key_info, &kc, &query_maps, false, None, None, None)
        .await
        .expect("reverse query failed");
    assert!(rev_lek.is_none());

    let mut rev_expected = expected.clone();
    rev_expected.reverse();
    let rev_actual: Vec<String> = rev_items
        .iter()
        .map(|item| match item.get("reading").unwrap() {
            AttributeValue::N(s) => s.clone(),
            _ => panic!("expected N attribute"),
        })
        .collect();
    assert_eq!(
        rev_actual, rev_expected,
        "reverse scan must match reversed numerical order"
    );

    // Reverse pagination check (3 + 4 = 7, with LastEvaluatedKey omitted on exact boundary!)
    let (rev_p1, rev_k1) = ctx
        .engine
        .query(&key_info, &kc, &query_maps, false, Some(3), None, None)
        .await
        .expect("reverse page 1");
    assert_eq!(rev_p1.len(), 3);
    assert!(rev_k1.is_some());
    let (rev_p2, rev_k2) = ctx
        .engine
        .query(
            &key_info,
            &kc,
            &query_maps,
            false,
            Some(4),
            rev_k1.as_ref(),
            None,
        )
        .await
        .expect("reverse page 2");
    assert_eq!(rev_p2.len(), 4);
    assert!(
        rev_k2.is_none(),
        "LastEvaluatedKey must be None when exact limit reaches end of range"
    );

    // Scan table with limit pagination (6 + 6 = 12)
    let (scanned_first, last_key) = ctx
        .engine
        .scan(&key_info, Some(6), None, None, None, None)
        .await
        .expect("scan first page");
    assert_eq!(scanned_first.len(), 6);
    assert!(last_key.is_some());

    let (scanned_second, second_lek) = ctx
        .engine
        .scan(&key_info, Some(6), last_key.as_ref(), None, None, None)
        .await
        .expect("scan second page");
    assert_eq!(scanned_second.len(), 6);
    assert!(second_lek.is_none());

    // Inverted BETWEEN (:lo > :hi) must return empty results cleanly in both
    // forward and reverse directions without sending an invalid RowRange RPC.
    let mut inv_maps = ExpressionMaps::default();
    inv_maps
        .values
        .insert("sid".to_string(), AttributeValue::S("sensor#1".to_string()));
    inv_maps
        .values
        .insert("lo".to_string(), AttributeValue::N("50.0".to_string()));
    inv_maps
        .values
        .insert("hi".to_string(), AttributeValue::N("-50.0".to_string()));
    for forward in [true, false] {
        let (inv_items, inv_lek) = ctx
            .engine
            .query(&key_info, &kc, &inv_maps, forward, Some(5), None, None)
            .await
            .expect("inverted BETWEEN query must not fail");
        assert!(inv_items.is_empty());
        assert!(inv_lek.is_none());
    }
}

// -----------------------------------------------------------------------------
// Test 5: GSI Shadow Table Operations & Queries
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_gsi_shadow_table_operations_and_query() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let table_name = unique_name("tbl_gsi_test");
    let index_name = "DepartmentSalaryIndex";

    let gsi = GsiInput {
        index_name: index_name.to_string(),
        key_schema: vec![
            KeySchemaElement {
                attribute_name: "department".to_string(),
                key_type: KeyType::Hash,
            },
            KeySchemaElement {
                attribute_name: "salary".to_string(),
                key_type: KeyType::Range,
            },
        ],
        projection: Projection {
            projection_type: ProjectionType::All,
            non_key_attributes: None,
        },
        provisioned_throughput: None,
        warm_throughput: None,
    };

    let input = CreateTableInput {
        table_name: table_name.clone(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "emp_id".to_string(),
            key_type: KeyType::Hash,
        }],
        attribute_definitions: vec![
            AttributeDefinition {
                attribute_name: "emp_id".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: "department".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: "salary".to_string(),
                attribute_type: ScalarAttributeType::N,
            },
        ],
        billing_mode: Some(BillingMode::PayPerRequest),
        global_secondary_indexes: Some(vec![gsi]),
        deletion_protection_enabled: Some(false),
        ..CreateTableInput::default()
    };

    ctx.engine
        .create_table(&ctx.account_id, input)
        .await
        .unwrap();
    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();

    let empty_maps = ExpressionMaps::default();

    for (id, dept, sal, name) in [
        ("emp#1", "Engineering", "120000", "Alice"),
        ("emp#2", "Engineering", "150000", "Bob"),
        ("emp#3", "Sales", "90000", "Carol"),
    ] {
        let mut emp: Item = BTreeMap::new();
        emp.insert("emp_id".to_string(), AttributeValue::S(id.to_string()));
        emp.insert(
            "department".to_string(),
            AttributeValue::S(dept.to_string()),
        );
        emp.insert("salary".to_string(), AttributeValue::N(sal.to_string()));
        emp.insert("name".to_string(), AttributeValue::S(name.to_string()));
        ctx.engine
            .put_item(&key_info, emp, false, None, &empty_maps, None)
            .await
            .unwrap();
    }

    let mut gsi_maps = ExpressionMaps::default();
    gsi_maps.values.insert(
        "dept".to_string(),
        AttributeValue::S("Engineering".to_string()),
    );
    let gsi_kc = parse_kc("department = :dept");

    let (gsi_items, _) = ctx
        .engine
        .query(
            &key_info,
            &gsi_kc,
            &gsi_maps,
            true,
            None,
            None,
            Some(index_name),
        )
        .await
        .expect("GSI query failed");

    assert_eq!(gsi_items.len(), 2);
    assert_eq!(
        gsi_items[0].get("emp_id"),
        Some(&AttributeValue::S("emp#1".to_string()))
    );
    assert_eq!(
        gsi_items[1].get("emp_id"),
        Some(&AttributeValue::S("emp#2".to_string()))
    );

    let mut upd_key: Item = BTreeMap::new();
    upd_key.insert("emp_id".to_string(), AttributeValue::S("emp#1".to_string()));

    let mut upd_maps = ExpressionMaps::default();
    upd_maps.values.insert(
        "new_dept".to_string(),
        AttributeValue::S("Management".to_string()),
    );
    upd_maps.values.insert(
        "new_salary".to_string(),
        AttributeValue::N("175000".to_string()),
    );
    let upd_actions = parse_upd("SET department = :new_dept, salary = :new_salary");

    ctx.engine
        .update_item(
            &key_info,
            &upd_key,
            &upd_actions,
            false,
            false,
            None,
            &upd_maps,
            None,
        )
        .await
        .expect("update emp1 failed");

    let (gsi_items_after, _) = ctx
        .engine
        .query(
            &key_info,
            &gsi_kc,
            &gsi_maps,
            true,
            None,
            None,
            Some(index_name),
        )
        .await
        .unwrap();
    assert_eq!(gsi_items_after.len(), 1);
    assert_eq!(
        gsi_items_after[0].get("emp_id"),
        Some(&AttributeValue::S("emp#2".to_string()))
    );

    let mut mgmt_maps = ExpressionMaps::default();
    mgmt_maps.values.insert(
        "dept".to_string(),
        AttributeValue::S("Management".to_string()),
    );
    let (mgmt_items, _) = ctx
        .engine
        .query(
            &key_info,
            &gsi_kc,
            &mgmt_maps,
            true,
            None,
            None,
            Some(index_name),
        )
        .await
        .unwrap();
    assert_eq!(mgmt_items.len(), 1);
    assert_eq!(
        mgmt_items[0].get("emp_id"),
        Some(&AttributeValue::S("emp#1".to_string()))
    );

    let mut del_key: Item = BTreeMap::new();
    del_key.insert("emp_id".to_string(), AttributeValue::S("emp#2".to_string()));
    ctx.engine
        .delete_item(&key_info, &del_key, false, None, &empty_maps, None)
        .await
        .expect("delete emp2 failed");

    let (gsi_items_after_del, _) = ctx
        .engine
        .query(
            &key_info,
            &gsi_kc,
            &gsi_maps,
            true,
            None,
            None,
            Some(index_name),
        )
        .await
        .unwrap();
    assert_eq!(gsi_items_after_del.len(), 0);

    // GSI Sort Key Ordering & BeginsWith test (FDB escape encoding)
    let str_gsi_table = unique_name("tbl_str_gsi");
    let str_gsi_name = "CategoryCodeIndex";
    let str_gsi = GsiInput {
        index_name: str_gsi_name.to_string(),
        key_schema: vec![
            KeySchemaElement {
                attribute_name: "category".to_string(),
                key_type: KeyType::Hash,
            },
            KeySchemaElement {
                attribute_name: "code".to_string(),
                key_type: KeyType::Range,
            },
        ],
        projection: Projection {
            projection_type: ProjectionType::All,
            non_key_attributes: None,
        },
        provisioned_throughput: None,
        warm_throughput: None,
    };
    let str_input = CreateTableInput {
        table_name: str_gsi_table.clone(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "id".to_string(),
            key_type: KeyType::Hash,
        }],
        attribute_definitions: vec![
            AttributeDefinition {
                attribute_name: "id".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: "category".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: "code".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
        ],
        billing_mode: Some(BillingMode::PayPerRequest),
        global_secondary_indexes: Some(vec![str_gsi]),
        deletion_protection_enabled: Some(false),
        ..CreateTableInput::default()
    };
    ctx.engine
        .create_table(&ctx.account_id, str_input)
        .await
        .unwrap();
    let str_key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &str_gsi_table)
        .await
        .unwrap();

    for (id_val, code_val) in [
        ("id#3", "B"),
        ("id#1", "A"),
        ("id#2", "AB"),
        ("id#4", "ABC"),
    ] {
        let mut it: Item = BTreeMap::new();
        it.insert("id".to_string(), AttributeValue::S(id_val.to_string()));
        it.insert(
            "category".to_string(),
            AttributeValue::S("cat1".to_string()),
        );
        it.insert("code".to_string(), AttributeValue::S(code_val.to_string()));
        ctx.engine
            .put_item(&str_key_info, it, false, None, &empty_maps, None)
            .await
            .unwrap();
    }

    let mut cat_maps = ExpressionMaps::default();
    cat_maps
        .values
        .insert("cat".to_string(), AttributeValue::S("cat1".to_string()));
    let cat_kc = parse_kc("category = :cat");
    let (all_items, _) = ctx
        .engine
        .query(
            &str_key_info,
            &cat_kc,
            &cat_maps,
            true,
            None,
            None,
            Some(str_gsi_name),
        )
        .await
        .unwrap();
    let codes: Vec<&str> = all_items
        .iter()
        .map(|it| match it.get("code").unwrap() {
            AttributeValue::S(s) => s.as_str(),
            _ => panic!(),
        })
        .collect();
    assert_eq!(codes, vec!["A", "AB", "ABC", "B"]);

    let mut bw_maps = ExpressionMaps::default();
    bw_maps
        .values
        .insert("cat".to_string(), AttributeValue::S("cat1".to_string()));
    bw_maps
        .values
        .insert("pfx".to_string(), AttributeValue::S("AB".to_string()));
    let bw_kc = parse_kc("category = :cat AND begins_with(code, :pfx)");
    let (bw_items, _) = ctx
        .engine
        .query(
            &str_key_info,
            &bw_kc,
            &bw_maps,
            true,
            None,
            None,
            Some(str_gsi_name),
        )
        .await
        .unwrap();
    let bw_codes: Vec<&str> = bw_items
        .iter()
        .map(|it| match it.get("code").unwrap() {
            AttributeValue::S(s) => s.as_str(),
            _ => panic!(),
        })
        .collect();
    assert_eq!(bw_codes, vec!["AB", "ABC"]);

    // Verify background GSI reconciler sweep succeeds cleanly against composite shadow keys
    extenddb_storage_bigtable::gsi_worker::sweep_once(&ctx.engine)
        .await
        .expect("GSI reconciler sweep_once");

    // Secondary-index key type/emptiness & missing-item REMOVE/DELETE validation
    let mut bad_gsi_item: Item = BTreeMap::new();
    bad_gsi_item.insert(
        "emp_id".to_string(),
        AttributeValue::S("emp#bad".to_string()),
    );
    bad_gsi_item.insert(
        "department".to_string(),
        AttributeValue::S("Engineering".to_string()),
    );
    bad_gsi_item.insert(
        "salary".to_string(),
        AttributeValue::S("not-a-number".to_string()),
    );
    assert!(
        matches!(
            ctx.engine
                .put_item(&key_info, bad_gsi_item, false, None, &empty_maps, None)
                .await,
            Err(StorageError::Validation(_))
        ),
        "PutItem with wrong GSI key scalar type must fail with Validation"
    );

    let mut bad_upd_maps = ExpressionMaps::default();
    bad_upd_maps
        .values
        .insert("empty_str".to_string(), AttributeValue::S(String::new()));
    let bad_upd_act = parse_upd("SET department = :empty_str");
    let mut emp3_key: Item = BTreeMap::new();
    emp3_key.insert("emp_id".to_string(), AttributeValue::S("emp#3".to_string()));
    assert!(
        matches!(
            ctx.engine
                .update_item(
                    &key_info,
                    &emp3_key,
                    &bad_upd_act,
                    false,
                    false,
                    None,
                    &bad_upd_maps,
                    None,
                )
                .await,
            Err(StorageError::Validation(_))
        ),
        "UpdateItem setting GSI key to empty string must fail with Validation"
    );

    // Invalid REMOVE/DELETE expression on a non-existent item must fail validation
    // BEFORE the `removes_only` missing-item no-op short-circuit (#478).
    let mut missing_emp_key: Item = BTreeMap::new();
    missing_emp_key.insert(
        "emp_id".to_string(),
        AttributeValue::S("emp#missing".to_string()),
    );
    let bad_del_act = parse_upd("DELETE tags :unbound_set_val");
    assert!(
        matches!(
            ctx.engine
                .update_item(
                    &key_info,
                    &missing_emp_key,
                    &bad_del_act,
                    false,
                    false,
                    None,
                    &empty_maps,
                    None,
                )
                .await,
            Err(StorageError::Validation(_))
        ),
        "Invalid DELETE operand on missing item must return Validation (#478)"
    );
}

// -----------------------------------------------------------------------------
// Test 6: TransactGetItems Read-Through-Log Rule
// -----------------------------------------------------------------------------
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_transact_get_items_read_through_log_rule() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let table_name = unique_name("tbl_tget_rule");
    let input = CreateTableInput {
        table_name: table_name.clone(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "pk".to_string(),
            key_type: KeyType::Hash,
        }],
        attribute_definitions: vec![AttributeDefinition {
            attribute_name: "pk".to_string(),
            attribute_type: ScalarAttributeType::S,
        }],
        billing_mode: Some(BillingMode::PayPerRequest),
        deletion_protection_enabled: Some(false),
        ..CreateTableInput::default()
    };
    ctx.engine
        .create_table(&ctx.account_id, input)
        .await
        .unwrap();
    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let empty_maps = ExpressionMaps::default();

    let mut item1: Item = BTreeMap::new();
    item1.insert("pk".to_string(), AttributeValue::S("row1".to_string()));
    item1.insert("val".to_string(), AttributeValue::S("initial1".to_string()));
    ctx.engine
        .put_item(&key_info, item1.clone(), false, None, &empty_maps, None)
        .await
        .unwrap();

    let mut item2: Item = BTreeMap::new();
    item2.insert("pk".to_string(), AttributeValue::S("row2".to_string()));
    item2.insert("val".to_string(), AttributeValue::S("initial2".to_string()));
    ctx.engine
        .put_item(&key_info, item2.clone(), false, None, &empty_maps, None)
        .await
        .unwrap();

    let data_table = ctx.engine.data_table_for(&key_info).await.unwrap();
    let enc_key1 = extenddb_storage_bigtable::data::encoding::row_key::encode_key(
        &item1,
        &key_info.key_schema,
    )
    .unwrap();
    let enc_key2 = extenddb_storage_bigtable::data::encoding::row_key::encode_key(
        &item2,
        &key_info.key_schema,
    )
    .unwrap();

    let coord = extenddb_storage_bigtable::transact::TxnCoordinator::new(
        ctx.engine.client_ref(),
        Duration::from_secs(60),
    );

    // Case A: Active intent on row1 with txn in COMMITTED state
    let txn_id_committed = "txn-test-committed-123";
    let part1 = extenddb_storage_bigtable::transact::ParticipantRow {
        data_table: data_table.clone(),
        row_key: enc_key1.clone(),
    };
    let (_, started_at_committed) = coord
        .open(txn_id_committed, std::slice::from_ref(&part1))
        .await
        .unwrap();
    coord
        .place_intent(txn_id_committed, started_at_committed, &part1)
        .await
        .unwrap();

    let mut committed_item1 = item1.clone();
    committed_item1.insert(
        "val".to_string(),
        AttributeValue::S("committed_update".to_string()),
    );
    let mut_payload = vec![extenddb_storage_bigtable::transact::ParticipantMutation {
        participant: part1.clone(),
        payload: extenddb_storage_bigtable::transact::TxnOpPayload::Put {
            item: committed_item1,
        },
        expected_version: Some(1),
        row_existed: true,
        new_version: Some(2),
    }];
    coord
        .commit(txn_id_committed, started_at_committed, &mut_payload, None)
        .await
        .unwrap();

    // Case B: Active intent on row2 with txn in PENDING state
    let txn_id_pending = "txn-test-pending-456";
    let part2 = extenddb_storage_bigtable::transact::ParticipantRow {
        data_table,
        row_key: enc_key2,
    };
    let (_, started_at_pending) = coord
        .open(txn_id_pending, std::slice::from_ref(&part2))
        .await
        .unwrap();
    coord
        .place_intent(txn_id_pending, started_at_pending, &part2)
        .await
        .unwrap();

    let mut k1: Item = BTreeMap::new();
    k1.insert("pk".to_string(), AttributeValue::S("row1".to_string()));
    let mut k2: Item = BTreeMap::new();
    k2.insert("pk".to_string(), AttributeValue::S("row2".to_string()));

    let op1 = TransactGetOp {
        key_info: &key_info,
        key: &k1,
    };
    let op2 = TransactGetOp {
        key_info: &key_info,
        key: &k2,
    };

    let results = ctx
        .engine
        .transact_get_items(&[op1, op2])
        .await
        .expect("transact_get_items must succeed");

    assert_eq!(results.len(), 2);
    assert_eq!(
        results[0].as_ref().and_then(|it| it.get("val")),
        Some(&AttributeValue::S("committed_update".to_string())),
        "TransactGetItems must serve logged post-image for COMMITTED transaction"
    );
    assert_eq!(
        results[1].as_ref().and_then(|it| it.get("val")),
        Some(&AttributeValue::S("initial2".to_string())),
        "TransactGetItems must serve current d value for PENDING transaction"
    );

    let _ = coord
        .clear_intent_for_incarnation(txn_id_committed, started_at_committed, &part1)
        .await;
    let _ = coord.drop(txn_id_committed).await;
    let _ = coord
        .clear_intent_for_incarnation(txn_id_pending, started_at_pending, &part2)
        .await;
    let _ = coord.drop(txn_id_pending).await;
}

// -----------------------------------------------------------------------------
// Test 7: TTL Index Maintenance & Sweep
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_ttl_index_operations() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let table_name = unique_name("tbl_ttl");
    let input = CreateTableInput {
        table_name: table_name.clone(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "session_id".to_string(),
            key_type: KeyType::Hash,
        }],
        attribute_definitions: vec![AttributeDefinition {
            attribute_name: "session_id".to_string(),
            attribute_type: ScalarAttributeType::S,
        }],
        billing_mode: Some(BillingMode::PayPerRequest),
        deletion_protection_enabled: Some(false),
        ..CreateTableInput::default()
    };

    ctx.engine
        .create_table(&ctx.account_id, input)
        .await
        .unwrap();

    ctx.engine
        .update_ttl(&ctx.account_id, &table_name, "expires_at", true)
        .await
        .expect("update_ttl failed");

    let enabling_desc = ctx
        .engine
        .describe_ttl(&ctx.account_id, &table_name)
        .await
        .expect("describe_ttl enabling failed");
    assert_eq!(
        enabling_desc.time_to_live_status,
        TimeToLiveStatus::Enabling
    );
    assert_eq!(enabling_desc.attribute_name, Some("expires_at".to_string()));

    ctx.engine
        .create_ttl_index(&ctx.account_id, &table_name, "expires_at")
        .await
        .expect("create_ttl_index failed");

    let ttl_desc = ctx
        .engine
        .describe_ttl(&ctx.account_id, &table_name)
        .await
        .expect("describe_ttl failed");
    assert_eq!(ttl_desc.time_to_live_status, TimeToLiveStatus::Enabled);
    assert_eq!(ttl_desc.attribute_name, Some("expires_at".to_string()));

    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let empty_maps = ExpressionMaps::default();

    let mut expired_item: Item = BTreeMap::new();
    expired_item.insert(
        "session_id".to_string(),
        AttributeValue::S("sess#expired".to_string()),
    );
    expired_item.insert(
        "expires_at".to_string(),
        AttributeValue::N("1000".to_string()),
    );
    expired_item.insert(
        "data".to_string(),
        AttributeValue::S("temp_token".to_string()),
    );
    ctx.engine
        .put_item(&key_info, expired_item, false, None, &empty_maps, None)
        .await
        .unwrap();

    let mut valid_item: Item = BTreeMap::new();
    valid_item.insert(
        "session_id".to_string(),
        AttributeValue::S("sess#active".to_string()),
    );
    valid_item.insert(
        "expires_at".to_string(),
        AttributeValue::N("9999999999".to_string()),
    );
    valid_item.insert(
        "data".to_string(),
        AttributeValue::S("permanent_token".to_string()),
    );
    ctx.engine
        .put_item(&key_info, valid_item, false, None, &empty_maps, None)
        .await
        .unwrap();

    let mut perm_item: Item = BTreeMap::new();
    perm_item.insert(
        "session_id".to_string(),
        AttributeValue::S("sess#permanent".to_string()),
    );
    perm_item.insert(
        "data".to_string(),
        AttributeValue::S("no_ttl_token".to_string()),
    );
    ctx.engine
        .put_item(&key_info, perm_item, false, None, &empty_maps, None)
        .await
        .unwrap();

    sweep_once(&ctx.engine).await.expect("sweep_once failed");

    let mut exp_key: Item = BTreeMap::new();
    exp_key.insert(
        "session_id".to_string(),
        AttributeValue::S("sess#expired".to_string()),
    );
    assert!(
        ctx.engine
            .get_item(&key_info, &exp_key)
            .await
            .unwrap()
            .is_none(),
        "expired session must be deleted by TTL worker sweep"
    );

    let mut act_key: Item = BTreeMap::new();
    act_key.insert(
        "session_id".to_string(),
        AttributeValue::S("sess#active".to_string()),
    );
    assert!(
        ctx.engine
            .get_item(&key_info, &act_key)
            .await
            .unwrap()
            .is_some()
    );

    let mut perm_key: Item = BTreeMap::new();
    perm_key.insert(
        "session_id".to_string(),
        AttributeValue::S("sess#permanent".to_string()),
    );
    assert!(
        ctx.engine
            .get_item(&key_info, &perm_key)
            .await
            .unwrap()
            .is_some()
    );
}

// -----------------------------------------------------------------------------
// Test 8: Deterministic OCC-Derived Cell Timestamps & Concurrent Contention
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_occ_deterministic_cell_timestamps_and_contention() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let table_name = unique_name("tbl_occ_ts");
    let input = CreateTableInput {
        table_name: table_name.clone(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "pk".to_string(),
            key_type: KeyType::Hash,
        }],
        attribute_definitions: vec![AttributeDefinition {
            attribute_name: "pk".to_string(),
            attribute_type: ScalarAttributeType::S,
        }],
        billing_mode: Some(BillingMode::PayPerRequest),
        deletion_protection_enabled: Some(false),
        ..CreateTableInput::default()
    };
    ctx.engine
        .create_table(&ctx.account_id, input)
        .await
        .unwrap();
    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let data_table = ctx.engine.data_table_for(&key_info).await.unwrap();
    let empty_maps = ExpressionMaps::default();

    // 1. Sub-millisecond sequential updates must stamp all cells in a write with
    //    the exact OCC-derived timestamp `m:v * 1000` (millisecond-aligned) and
    //    strictly advance timestamps across rapid writes.
    let mut item: Item = BTreeMap::new();
    item.insert("pk".to_string(), AttributeValue::S("k_ts".to_string()));
    item.insert("a".to_string(), AttributeValue::S("v1".to_string()));
    item.insert("b".to_string(), AttributeValue::N("0".to_string()));
    ctx.engine
        .put_item(&key_info, item.clone(), false, None, &empty_maps, None)
        .await
        .unwrap();

    let mut key: Item = BTreeMap::new();
    key.insert("pk".to_string(), AttributeValue::S("k_ts".to_string()));
    let encoded_rk =
        extenddb_storage_bigtable::data::encoding::row_key::encode_key(&key, &key_info.key_schema)
            .unwrap();

    let read_cell_timestamps = || {
        let client = ctx.client.clone();
        let full_table = client.full_table_name(&data_table);
        let rk = encoded_rk.clone();
        async move {
            let mut data = client.data();
            let resp = data
                .read_rows(ReadRowsRequest {
                    table_name: full_table,
                    rows_limit: 1,
                    rows: Some(RowSet {
                        row_keys: vec![rk],
                        row_ranges: vec![],
                    }),
                    ..ReadRowsRequest::default()
                })
                .await
                .unwrap();
            let (_, cells) = resp.into_iter().next().expect("row present");
            let mut version_val = None;
            let mut cell_ts = Vec::new();
            for c in cells {
                if c.family_name == "m" && c.qualifier == b"v" && version_val.is_none() {
                    version_val =
                        extenddb_storage_bigtable::data::item_ops::decode_version(&c.value);
                    cell_ts.push(c.timestamp_micros);
                } else if c.family_name == "d" {
                    cell_ts.push(c.timestamp_micros);
                }
            }
            (version_val.expect("m:v present"), cell_ts)
        }
    };

    let (v1, ts_list_1) = read_cell_timestamps().await;
    let expected_ts1 = (v1 * 1_000) as i64;
    assert_eq!(expected_ts1 % 1_000, 0);
    for ts in &ts_list_1 {
        assert_eq!(
            *ts, expected_ts1,
            "every cell of write 1 must share timestamp m:v * 1000"
        );
    }

    // Immediate back-to-back update without sleeping
    let mut upd_maps = ExpressionMaps::default();
    upd_maps
        .values
        .insert("one".to_string(), AttributeValue::N("1".to_string()));
    upd_maps
        .values
        .insert("v2".to_string(), AttributeValue::S("v2".to_string()));
    let upd_actions = parse_upd("SET a = :v2, b = b + :one");
    ctx.engine
        .update_item(
            &key_info,
            &key,
            &upd_actions,
            false,
            false,
            None,
            &upd_maps,
            None,
        )
        .await
        .unwrap();

    let (v2, ts_list_2) = read_cell_timestamps().await;
    assert!(v2 > v1, "OCC version must strictly advance: {v2} > {v1}");
    let expected_ts2 = (v2 * 1_000) as i64;
    for ts in &ts_list_2 {
        assert_eq!(
            *ts, expected_ts2,
            "every cell of write 2 must share timestamp m:v * 1000"
        );
    }

    // 1b. DeleteItem must clear family `d` (so GetItem & Scan omit the row) while
    //     preserving a strictly higher `m:v` tombstone version, and rapid re-insert
    //     must strictly advance `m:v` again without timestamp regression.
    ctx.engine
        .delete_item(&key_info, &key, false, None, &empty_maps, None)
        .await
        .expect("delete k_ts");
    assert!(
        ctx.engine
            .get_item(&key_info, &key)
            .await
            .unwrap()
            .is_none()
    );
    let (scan_after_del, _) = ctx
        .engine
        .scan(&key_info, None, None, None, None, None)
        .await
        .unwrap();
    assert!(
        scan_after_del.is_empty(),
        "version-only tombstone must never surface in Scan"
    );
    let (v_del, ts_list_del) = read_cell_timestamps().await;
    assert!(
        v_del > v2,
        "tombstone OCC version must advance across DeleteItem: {v_del} > {v2}"
    );
    assert_eq!(
        ts_list_del,
        vec![(v_del * 1_000) as i64],
        "tombstone row must have m:v cell only (zero d:* cells) at v_del * 1000"
    );

    // Re-insert `k_ts` with `b = 1` so step 2's 10 concurrent +1 increments start from 1.
    let mut reinsert_item: Item = BTreeMap::new();
    reinsert_item.insert("pk".to_string(), AttributeValue::S("k_ts".to_string()));
    reinsert_item.insert("a".to_string(), AttributeValue::S("v2".to_string()));
    reinsert_item.insert("b".to_string(), AttributeValue::N("1".to_string()));
    ctx.engine
        .put_item(&key_info, reinsert_item, false, None, &empty_maps, None)
        .await
        .expect("re-put k_ts");
    let (v_reput, ts_list_reput) = read_cell_timestamps().await;
    assert!(
        v_reput > v_del,
        "re-inserted OCC version must advance beyond tombstone: {v_reput} > {v_del}"
    );
    for ts in &ts_list_reput {
        assert_eq!(*ts, (v_reput * 1_000) as i64);
    }

    // 2. Concurrent arithmetic UpdateItem contention: 10 tasks increment b by 1.
    let mut handles = Vec::new();
    for _ in 0..10 {
        let eng = ctx.engine.clone();
        let ki = key_info.clone();
        let k = key.clone();
        handles.push(tokio::spawn(async move {
            let mut m = ExpressionMaps::default();
            m.values
                .insert("one".to_string(), AttributeValue::N("1".to_string()));
            let act = parse_upd("SET b = b + :one");
            eng.update_item(&ki, &k, &act, false, false, None, &m, None)
                .await
        }));
    }
    for h in handles {
        h.await
            .unwrap()
            .expect("concurrent UpdateItem must serialize via OCC retry");
    }
    let final_item = ctx
        .engine
        .get_item(&key_info, &key)
        .await
        .unwrap()
        .expect("final item");
    assert_eq!(
        final_item.get("b"),
        Some(&AttributeValue::N("11".to_string())),
        "1 initial + 10 concurrent increments must equal 11 with zero lost updates"
    );

    // 3. Concurrent conditional PutItem (`attribute_not_exists(pk)`): exactly 1 wins,
    //    all 7 losers fail with `StorageError::ConditionFailed`.
    let mut race_handles = Vec::new();
    for i in 0..8 {
        let eng = ctx.engine.clone();
        let ki = key_info.clone();
        race_handles.push(tokio::spawn(async move {
            let mut it = BTreeMap::new();
            it.insert("pk".to_string(), AttributeValue::S("race_pk".to_string()));
            it.insert("winner".to_string(), AttributeValue::S(format!("task-{i}")));
            let cond = parse_cond("attribute_not_exists(pk)");
            let maps = ExpressionMaps::default();
            eng.put_item(&ki, it, false, Some(&cond), &maps, None).await
        }));
    }
    let mut wins = 0;
    let mut cond_failures = 0;
    for h in race_handles {
        match h.await.unwrap() {
            Ok(_) => wins += 1,
            Err(StorageError::ConditionFailed(_)) => cond_failures += 1,
            Err(other) => panic!("unexpected error in conditional race: {other:?}"),
        }
    }
    assert_eq!(wins, 1, "exactly one conditional PutItem must succeed");
    assert_eq!(
        cond_failures, 7,
        "all 7 losing conditional PutItems must return ConditionFailed"
    );
}

async fn read_all_stream_records(
    engine: &BigtableEngine,
    account_id: &str,
    stream_arn: &str,
    sdesc: &extenddb_core::types::StreamDescription,
) -> Vec<extenddb_core::types::StreamRecord> {
    let mut all = Vec::new();
    for s in &sdesc.shards {
        let (recs, _) = engine
            .get_stream_records(account_id, stream_arn, &s.shard_id, None, 100)
            .await
            .expect("get_stream_records across shard");
        all.extend(recs);
    }
    all.sort_by(|a, b| a.dynamodb.sequence_number.cmp(&b.dynamodb.sequence_number));
    all
}

// -----------------------------------------------------------------------------
// Test 9: Fenced Single-Item Streams & Mid-Flight Crash Recovery
// -----------------------------------------------------------------------------
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_fenced_single_item_streams_and_crash_recovery() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let table_name = unique_name("tbl_fenced_stream");
    let input = CreateTableInput {
        table_name: table_name.clone(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "pk".to_string(),
            key_type: KeyType::Hash,
        }],
        attribute_definitions: vec![AttributeDefinition {
            attribute_name: "pk".to_string(),
            attribute_type: ScalarAttributeType::S,
        }],
        billing_mode: Some(BillingMode::PayPerRequest),
        stream_specification: Some(StreamSpecification {
            stream_enabled: true,
            stream_view_type: Some(StreamViewType::NewAndOldImages),
        }),
        deletion_protection_enabled: Some(false),
        ..CreateTableInput::default()
    };

    let desc = ctx
        .engine
        .create_table(&ctx.account_id, input)
        .await
        .expect("create stream table");
    let stream_arn = desc.latest_stream_arn.clone().expect("stream ARN");
    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let empty_maps = ExpressionMaps::default();

    let sdesc = ctx
        .engine
        .describe_stream(
            &ctx.account_id,
            &DescribeStreamInput {
                stream_arn: stream_arn.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .expect("describe_stream");
    assert_eq!(
        sdesc.shards.len(),
        extenddb_storage::stream_lineage::SHARDS_PER_STREAM as usize,
        "stream must provision SHARDS_PER_STREAM (4) open shards"
    );
    for sh in &sdesc.shards {
        ctx.engine
            .validate_shard(&ctx.account_id, &stream_arn, &sh.shard_id)
            .await
            .expect("validate_shard");
    }
    let s1_shard_id = ctx
        .engine
        .assign_shard(&ctx.account_id, &table_name, "s1")
        .await
        .expect("assign_shard s1");
    let crash_shard_id = ctx
        .engine
        .assign_shard(&ctx.account_id, &table_name, "s_crash")
        .await
        .expect("assign_shard s_crash");

    // Cross-account stream read must fail with TableNotFound ("Stream does not exist")
    assert!(matches!(
        ctx.engine
            .get_stream_records("999999999999", &stream_arn, &s1_shard_id, None, 10)
            .await,
        Err(StorageError::TableNotFound(_))
    ));

    // 1. Single-item PutItem -> Modify UpdateItem -> DeleteItem with StreamCapture
    let capture = StreamCapture {
        view_type: StreamViewType::NewAndOldImages,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };
    let mut item: Item = BTreeMap::new();
    item.insert("pk".to_string(), AttributeValue::S("s1".to_string()));
    item.insert("val".to_string(), AttributeValue::S("v1".to_string()));
    ctx.engine
        .put_item(&key_info, item, false, None, &empty_maps, Some(&capture))
        .await
        .unwrap();

    let mut k1: Item = BTreeMap::new();
    k1.insert("pk".to_string(), AttributeValue::S("s1".to_string()));
    let mut upd_maps = ExpressionMaps::default();
    upd_maps
        .values
        .insert("v2".to_string(), AttributeValue::S("v2".to_string()));
    let upd_act = parse_upd("SET val = :v2");
    ctx.engine
        .update_item(
            &key_info,
            &k1,
            &upd_act,
            false,
            false,
            None,
            &upd_maps,
            Some(&capture),
        )
        .await
        .unwrap();

    ctx.engine
        .delete_item(&key_info, &k1, false, None, &empty_maps, Some(&capture))
        .await
        .unwrap();

    // 1b. ImportTable bulk-import suppression contract (`stream: None`):
    //     writing with `stream: None` on a stream-enabled table must persist the item
    //     WITHOUT emitting any stream event on ANY shard.
    let mut bulk_item: Item = BTreeMap::new();
    bulk_item.insert("pk".to_string(), AttributeValue::S("s_bulk".to_string()));
    bulk_item.insert("val".to_string(), AttributeValue::S("imported".to_string()));
    ctx.engine
        .put_item(&key_info, bulk_item, false, None, &empty_maps, None)
        .await
        .expect("bulk import put_item with stream: None");
    let mut bulk_key: Item = BTreeMap::new();
    bulk_key.insert("pk".to_string(), AttributeValue::S("s_bulk".to_string()));
    assert!(
        ctx.engine
            .get_item(&key_info, &bulk_key)
            .await
            .unwrap()
            .is_some()
    );

    let all_before_crash =
        read_all_stream_records(&ctx.engine, &ctx.account_id, &stream_arn, &sdesc).await;
    assert_eq!(
        all_before_crash.len(),
        3,
        "only the 3 StreamCapture writes (not stream: None bulk import) may emit records across all 4 shards"
    );

    let (records, s1_next_seq) = ctx
        .engine
        .get_stream_records(&ctx.account_id, &stream_arn, &s1_shard_id, None, 10)
        .await
        .expect("get_stream_records on s1 assigned shard");
    assert_eq!(records.len(), 3);
    assert_eq!(records[0].event_name, StreamEventName::Insert);
    assert_eq!(records[1].event_name, StreamEventName::Modify);
    assert_eq!(records[2].event_name, StreamEventName::Remove);
    for r in &records {
        assert_eq!(
            r.dynamodb.sequence_number.len(),
            ctx.engine.sequence_number_width()
        );
        assert!(r.dynamodb.sequence_number.parse::<u128>().is_ok());
    }
    assert!(records[0].dynamodb.sequence_number < records[1].dynamodb.sequence_number);
    assert!(records[1].dynamodb.sequence_number < records[2].dynamodb.sequence_number);

    let (_, crash_before_seq) = ctx
        .engine
        .get_stream_records(&ctx.account_id, &stream_arn, &crash_shard_id, None, 10)
        .await
        .expect("get_stream_records before crash");
    let crash_start_seq = if crash_shard_id == s1_shard_id {
        s1_next_seq
    } else {
        crash_before_seq
    };

    // 2. Simulated crash right after coordinator `COMMITTED` before base-row or
    //    stream-record Phase 2 apply:
    let mut crashed_item: Item = BTreeMap::new();
    crashed_item.insert("pk".to_string(), AttributeValue::S("s_crash".to_string()));
    crashed_item.insert(
        "val".to_string(),
        AttributeValue::S("recovered_post_image".to_string()),
    );
    let txn_id = ctx
        .engine
        .debug_fenced_put_commit_only(&key_info, crashed_item.clone(), Some(&capture))
        .await
        .expect("debug_fenced_put_commit_only");

    let mut crash_key: Item = BTreeMap::new();
    crash_key.insert("pk".to_string(), AttributeValue::S("s_crash".to_string()));

    // Before sweeper runs, raw Bigtable family `d` does NOT yet have the item,
    // while BOTH `GetItem` (#40) and `TransactGetItems` serve the committed
    // post-image via read-through-log!
    let data_table = ctx.engine.data_table_for(&key_info).await.unwrap();
    let crash_rk = extenddb_storage_bigtable::data::encoding::row_key::encode_key(
        &crash_key,
        &key_info.key_schema,
    )
    .unwrap();
    let raw_before_sweep = extenddb_storage_bigtable::data::item_ops::ItemOps::new(
        ctx.engine.client_ref(),
        &data_table,
        60,
    )
    .get_row_snapshot_by_raw_key(&crash_rk)
    .await
    .unwrap();
    assert!(
        raw_before_sweep.item.is_none(),
        "raw Bigtable family d before roll-forward is still unapplied"
    );
    let tget = ctx
        .engine
        .transact_get_items(&[TransactGetOp {
            key_info: &key_info,
            key: &crash_key,
        }])
        .await
        .unwrap();
    assert_eq!(
        tget[0].as_ref().and_then(|i| i.get("val")),
        Some(&AttributeValue::S("recovered_post_image".to_string())),
        "TransactGetItems must serve committed post-image from coordinator log"
    );

    // Snapshot coordinator state before sweep so we can also test idempotent re-execution
    let coord = extenddb_storage_bigtable::transact::TxnCoordinator::new(
        ctx.engine.client_ref(),
        Duration::from_secs(60),
    );
    let saved_state = coord
        .get_state(&txn_id)
        .await
        .unwrap()
        .expect("committed state in txn log");
    assert_eq!(saved_state.state, "COMMITTED");

    // Run 2PC sweeper recovery
    extenddb_storage_bigtable::sweeper::sweep_with_cutoff_override(&ctx.engine, Some(i64::MAX))
        .await
        .expect("sweeper roll-forward");

    // Both base row AND stream record must now be present!
    let recovered_base = ctx
        .engine
        .get_item(&key_info, &crash_key)
        .await
        .unwrap()
        .expect("sweeper must apply base row");
    assert_eq!(
        recovered_base.get("val"),
        Some(&AttributeValue::S("recovered_post_image".to_string()))
    );

    let (post_sweep_records, _) = ctx
        .engine
        .get_stream_records(
            &ctx.account_id,
            &stream_arn,
            &crash_shard_id,
            crash_start_seq.as_deref(),
            10,
        )
        .await
        .expect("get_stream_records after recovery");
    assert_eq!(
        post_sweep_records.len(),
        1,
        "sweeper must emit the committed stream record on s_crash's assigned shard"
    );
    assert_eq!(post_sweep_records[0].event_name, StreamEventName::Insert);

    // Re-running roll_forward with the saved state must be 100% idempotent (no duplicate stream record)
    ctx.engine
        .roll_forward(&txn_id, &saved_state)
        .await
        .expect("idempotent second roll_forward");
    let (after_replay_records, _) = ctx
        .engine
        .get_stream_records(
            &ctx.account_id,
            &stream_arn,
            &crash_shard_id,
            crash_start_seq.as_deref(),
            10,
        )
        .await
        .unwrap();
    assert_eq!(
        after_replay_records.len(),
        1,
        "idempotent roll_forward must not duplicate stream records"
    );

    let total_after_recovery =
        read_all_stream_records(&ctx.engine, &ctx.account_id, &stream_arn, &sdesc).await;
    assert_eq!(total_after_recovery.len(), 4);

    // 3. Simulated crash BEFORE coordinator `COMMITTED` (`PENDING` + active intent):
    //    sweeper must roll back cleanly, clear intent, drop coordinator row, and emit
    //    ZERO phantom stream records or base-row writes.
    let mut aborted_item: Item = BTreeMap::new();
    aborted_item.insert(
        "pk".to_string(),
        AttributeValue::S("s_precommit_crash".to_string()),
    );
    aborted_item.insert(
        "val".to_string(),
        AttributeValue::S("never_committed".to_string()),
    );
    let aborted_txn_id = ctx
        .engine
        .debug_fenced_put_open_intent_only(&key_info, &aborted_item)
        .await
        .expect("debug_fenced_put_open_intent_only");
    assert_eq!(
        coord
            .get_state(&aborted_txn_id)
            .await
            .unwrap()
            .expect("pending state")
            .state,
        "PENDING"
    );

    extenddb_storage_bigtable::sweeper::sweep_with_cutoff_override(&ctx.engine, Some(i64::MAX))
        .await
        .expect("sweeper rollback pre-commit crash");

    assert!(
        coord.get_state(&aborted_txn_id).await.unwrap().is_none(),
        "sweeper must drop PENDING coordinator row on rollback"
    );
    let mut aborted_key: Item = BTreeMap::new();
    aborted_key.insert(
        "pk".to_string(),
        AttributeValue::S("s_precommit_crash".to_string()),
    );
    assert!(
        ctx.engine
            .get_item(&key_info, &aborted_key)
            .await
            .unwrap()
            .is_none(),
        "pre-commit crash must never materialize base row"
    );
    let total_after_rollback =
        read_all_stream_records(&ctx.engine, &ctx.account_id, &stream_arn, &sdesc).await;
    assert_eq!(
        total_after_rollback.len(),
        4,
        "pre-commit crash must emit zero phantom stream records across all shards"
    );
    // Subsequent normal PutItem on `s_precommit_crash` must succeed (intent cleared).
    ctx.engine
        .put_item(
            &key_info,
            aborted_item,
            false,
            None,
            &empty_maps,
            Some(&capture),
        )
        .await
        .expect("subsequent PutItem after intent rollback must succeed");

    // 4. Verify `GetItem` (#40) immediately resolves a `COMMITTED` intent via
    //    `read_row_resolving_committed_intents` without waiting for the sweeper!
    let mut get_resolve_item: Item = BTreeMap::new();
    get_resolve_item.insert("pk".to_string(), AttributeValue::S("s_get_resolve".into()));
    get_resolve_item.insert("val".to_string(), AttributeValue::S("via_get_item".into()));
    ctx.engine
        .debug_fenced_put_commit_only(&key_info, get_resolve_item, Some(&capture))
        .await
        .expect("debug_fenced_put_commit_only for get_item");
    let mut get_resolve_key: Item = BTreeMap::new();
    get_resolve_key.insert("pk".to_string(), AttributeValue::S("s_get_resolve".into()));
    assert_eq!(
        ctx.engine
            .get_item(&key_info, &get_resolve_key)
            .await
            .unwrap()
            .as_ref()
            .and_then(|i| i.get("val")),
        Some(&AttributeValue::S("via_get_item".into())),
        "GetItem must resolve COMMITTED coordinator intent via read_row_resolving_committed_intents (#40)"
    );
}

// -----------------------------------------------------------------------------
// Test 10: TTL Sweeper Fenced Stream Emission, Decimal/Zero/Negative TTL & Metrics
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_ttl_sweeper_fenced_stream_emission_and_stale_index_guard() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let table_name = unique_name("tbl_ttl_stream");
    let input = CreateTableInput {
        table_name: table_name.clone(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "pk".to_string(),
            key_type: KeyType::Hash,
        }],
        attribute_definitions: vec![AttributeDefinition {
            attribute_name: "pk".to_string(),
            attribute_type: ScalarAttributeType::S,
        }],
        billing_mode: Some(BillingMode::PayPerRequest),
        stream_specification: Some(StreamSpecification {
            stream_enabled: true,
            stream_view_type: Some(StreamViewType::NewAndOldImages),
        }),
        deletion_protection_enabled: Some(false),
        ..CreateTableInput::default()
    };

    let desc = ctx
        .engine
        .create_table(&ctx.account_id, input)
        .await
        .unwrap();
    let stream_arn = desc.latest_stream_arn.unwrap();
    ctx.engine
        .update_ttl(&ctx.account_id, &table_name, "expires_at", true)
        .await
        .unwrap();
    ctx.engine
        .create_ttl_index(&ctx.account_id, &table_name, "expires_at")
        .await
        .unwrap();

    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let empty_maps = ExpressionMaps::default();
    let capture = StreamCapture {
        view_type: StreamViewType::NewAndOldImages,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };

    // 1. Insert genuinely expired integer, fractional, and scientific TTL items,
    //    plus zero (`"0"`) and negative (`"-42"`) TTL items (which DynamoDB never expires).
    for (pk, exp_val) in [
        ("sess#expired", "1000"),
        ("sess#fractional", "1000.75"),
        ("sess#scientific", "1.5e3"),
        ("sess#zero_never_exp", "0"),
        ("sess#neg_never_exp", "-42"),
    ] {
        let mut it: Item = BTreeMap::new();
        it.insert("pk".to_string(), AttributeValue::S(pk.to_string()));
        it.insert(
            "expires_at".to_string(),
            AttributeValue::N(exp_val.to_string()),
        );
        ctx.engine
            .put_item(&key_info, it, false, None, &empty_maps, Some(&capture))
            .await
            .unwrap();
    }

    // 2. Insert extended item (`sess#extended`, expires_at = 9999999999) AND
    //    inject a stale orphan TTL index entry (`expiry = 900`) pointing at it,
    //    plus a stale orphan TTL index entry pointing at `"sess#zero_never_exp"`.
    let mut extended: Item = BTreeMap::new();
    extended.insert(
        "pk".to_string(),
        AttributeValue::S("sess#extended".to_string()),
    );
    extended.insert(
        "expires_at".to_string(),
        AttributeValue::N("9999999999".to_string()),
    );
    ctx.engine
        .put_item(
            &key_info,
            extended.clone(),
            false,
            None,
            &empty_maps,
            Some(&capture),
        )
        .await
        .unwrap();

    for pk_for_stale in ["sess#extended", "sess#zero_never_exp"] {
        let mut k = Item::new();
        k.insert(
            "pk".to_string(),
            AttributeValue::S(pk_for_stale.to_string()),
        );
        let base_rk = extenddb_storage_bigtable::data::encoding::row_key::encode_key(
            &k,
            &key_info.key_schema,
        )
        .unwrap();
        let stale_ttl_key = extenddb_storage_bigtable::data::encoding::ttl_key::encode_ttl_key(
            &ctx.account_id,
            &table_name,
            Some(&key_info.table_id),
            &base_rk,
            900,
        );
        ctx.client
            .data()
            .mutate_row(MutateRowRequest {
                table_name: ctx.client.full_table_name(
                    extenddb_storage_bigtable::data::encoding::ttl_key::TTL_INDEX_TABLE,
                ),
                row_key: stale_ttl_key,
                mutations: vec![Mutation {
                    mutation: Some(mutation::Mutation::SetCell(mutation::SetCell {
                        family_name: "d".to_string(),
                        column_qualifier: vec![],
                        timestamp_micros:
                            extenddb_storage_bigtable::data::item_ops::now_millis_micros(),
                        value: vec![],
                    })),
                }],
                ..MutateRowRequest::default()
            })
            .await
            .unwrap();
    }

    // 3. Sweep expired items with live `MetricsCollector`
    let metrics = extenddb_core::metrics::MetricsCollector::new();
    extenddb_storage_bigtable::ttl_worker::sweep_once_with_metrics(&ctx.engine, Some(&metrics))
        .await
        .expect("TTL sweep_once_with_metrics");

    for deleted_pk in ["sess#expired", "sess#fractional", "sess#scientific"] {
        let mut k_exp: Item = BTreeMap::new();
        k_exp.insert("pk".to_string(), AttributeValue::S(deleted_pk.to_string()));
        assert!(
            ctx.engine
                .get_item(&key_info, &k_exp)
                .await
                .unwrap()
                .is_none(),
            "TTL sweeper must evict {deleted_pk}"
        );
    }

    for surviving_pk in ["sess#extended", "sess#zero_never_exp", "sess#neg_never_exp"] {
        let mut k_surv: Item = BTreeMap::new();
        k_surv.insert(
            "pk".to_string(),
            AttributeValue::S(surviving_pk.to_string()),
        );
        assert!(
            ctx.engine
                .get_item(&key_info, &k_surv)
                .await
                .unwrap()
                .is_some(),
            "TTL sweeper must NOT delete {surviving_pk}"
        );
    }

    let ttl_snaps = metrics.query(&extenddb_core::metrics::MetricsQuery {
        account_id: Some(ctx.account_id.clone()),
        table_name: Some(table_name.clone()),
        metric: Some(extenddb_core::metrics::MetricName::TimeToLiveDeletedItemCount),
        window: Some(extenddb_core::metrics::TimeWindow::AllTime),
        ..extenddb_core::metrics::MetricsQuery::default()
    });
    assert_eq!(ttl_snaps.len(), 1);
    assert_eq!(
        ttl_snaps[0].count, 3,
        "MetricsCollector must record 3 TimeToLiveDeletedItemCount points"
    );

    // 4. Stream across the 4 shards must contain 6 INSERTs and 3 REMOVEs with
    //    `dynamodb.amazonaws.com` Service UserIdentity!
    let sdesc = ctx
        .engine
        .describe_stream(
            &ctx.account_id,
            &DescribeStreamInput {
                stream_arn: stream_arn.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        sdesc.shards.len(),
        extenddb_storage::stream_lineage::SHARDS_PER_STREAM as usize
    );
    let records = read_all_stream_records(&ctx.engine, &ctx.account_id, &stream_arn, &sdesc).await;

    assert_eq!(records.len(), 9);
    let removes: Vec<_> = records
        .iter()
        .filter(|r| r.event_name == StreamEventName::Remove)
        .collect();
    assert_eq!(removes.len(), 3);
    let mut removed_pks: BTreeSet<String> = BTreeSet::new();
    for rem in &removes {
        if let Some(AttributeValue::S(pk)) = rem.dynamodb.keys.get("pk") {
            removed_pks.insert(pk.clone());
        }
        let uid = rem
            .user_identity
            .as_ref()
            .expect("TTL REMOVE record must carry Service UserIdentity");
        assert_eq!(uid.principal_id, "dynamodb.amazonaws.com");
        assert_eq!(uid.identity_type, "Service");
    }
    assert_eq!(
        removed_pks,
        BTreeSet::from([
            "sess#expired".to_string(),
            "sess#fractional".to_string(),
            "sess#scientific".to_string(),
        ])
    );
}

// -----------------------------------------------------------------------------
// Test 11: Catalog IAM Leftovers, Metrics, Key Ring Conformance & STS Credentials
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_catalog_iam_secrets_metrics_conformance() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let unkeyed_store =
        extenddb_storage_bigtable::BigtableCatalogStore::new(ctx.client.clone(), None);
    let loaded_keys = extenddb_storage::server_components::load_secret_keys(
        &unkeyed_store,
        extenddb_storage::server_components::KeySource::CatalogKey,
    )
    .await
    .expect("load catalog secret keys");
    let secret_keys = loaded_keys
        .clone()
        .expect("fresh catalog must hold catalog key");
    let store = extenddb_storage_bigtable::BigtableCatalogStore::new(
        ctx.client.clone(),
        loaded_keys.clone(),
    );

    // 1. IAM leftovers conformance (#693, #694) across users, groups, roles, policies,
    //    boundaries, accounts, and failed-login rate-limit prefix isolation.
    extenddb_storage::iam_leftovers_conformance::run(&store, "888877776666").await;

    // 2. MetricsStore conformance (#728): multi-account isolation, accumulation, and pruning.
    extenddb_storage::metrics_conformance::run(
        &store,
        extenddb_storage::metrics_conformance::Expectations {
            accumulates: true,
            prunes: true,
        },
    )
    .await;

    // 3. Verify BigtableCredentialStore lookup for AKIA* (active + inactive) and ASIA*
    //    (live + expired) before key_conformance transitions the catalog onto a KEK ring.
    use extenddb_auth::CredentialStore;
    use extenddb_storage::management_store::ManagementStore;

    let cred_acct = "777766665555";
    store
        .create_account(cred_acct, "cred-test-acct")
        .await
        .expect("create cred account");
    store
        .create_user(cred_acct, "alice", None)
        .await
        .expect("create user alice");
    let created_key = store
        .create_access_key(cred_acct, "alice")
        .await
        .expect("create AKIA key");
    let akia_id = created_key.access_key_id;
    let akia_secret = created_key.secret_access_key;

    let cred_store =
        extenddb_storage_bigtable::BigtableCredentialStore::new(ctx.client.clone(), loaded_keys);
    let looked_up = cred_store
        .lookup_credential(&akia_id)
        .await
        .expect("lookup active AKIA")
        .expect("AKIA present");
    assert_eq!(looked_up.secret_key, akia_secret);
    assert_eq!(looked_up.account_id, cred_acct);
    assert_eq!(looked_up.principal_name, "alice");
    assert!(!looked_up.is_session);
    assert!(looked_up.is_active);

    let cat = extenddb_storage_bigtable::catalog::Catalog::new(&ctx.client);
    let ak_rk = extenddb_storage_bigtable::catalog::keys::access_key(&akia_id);
    let mut ak_doc = cat
        .get(&ak_rk)
        .await
        .expect("read AKIA catalog row")
        .expect("AKIA catalog row present");
    ak_doc["is_active"] = serde_json::Value::Bool(false);
    cat.put(&ak_rk, &ak_doc)
        .await
        .expect("deactivate AKIA catalog row");

    let inactive = cred_store
        .lookup_credential(&akia_id)
        .await
        .expect("lookup inactive AKIA")
        .expect("inactive AKIA still returned for S-5 rejection");
    assert!(!inactive.is_active);

    let trust = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": format!("arn:aws:iam::{cred_acct}:root")},
            "Action": "sts:AssumeRole"
        }]
    });
    store
        .create_role(cred_acct, "AppRole", &trust)
        .await
        .expect("create role");

    let live_asia_id = "ASIATESTLIVE0001";
    let exp_asia_id = "ASIATESTEXPD0002";
    let future_unix = time::OffsetDateTime::now_utc().unix_timestamp() + 1800;
    let future_exp = time::OffsetDateTime::from_unix_timestamp(future_unix).unwrap();
    let live_aad = extenddb_storage::secret_keys::SecretRow::session(
        live_asia_id,
        cred_acct,
        "AppRole",
        "sess-live",
        future_unix,
    );
    let live_cipher = secret_keys
        .encrypt(&live_aad, "live-session-secret-key")
        .expect("encrypt live ASIA session");
    store
        .store_session(
            "tok-live-session",
            live_asia_id,
            &live_cipher,
            cred_acct,
            "AppRole",
            "sess-live",
            &None,
            &None,
            future_exp,
        )
        .await
        .expect("store live ASIA session");
    let live_sess = cred_store
        .lookup_credential(live_asia_id)
        .await
        .expect("lookup live ASIA")
        .expect("live ASIA present");
    assert_eq!(live_sess.secret_key, "live-session-secret-key");
    assert!(live_sess.is_session);
    assert_eq!(live_sess.principal_name, "AppRole");
    assert_eq!(live_sess.session_name.as_deref(), Some("sess-live"));
    assert_eq!(live_sess.session_token.as_deref(), Some("tok-live-session"));

    let past_unix = time::OffsetDateTime::now_utc().unix_timestamp() - 300;
    let past_exp = time::OffsetDateTime::from_unix_timestamp(past_unix).unwrap();
    let exp_aad = extenddb_storage::secret_keys::SecretRow::session(
        exp_asia_id,
        cred_acct,
        "AppRole",
        "sess-expired",
        past_unix,
    );
    let exp_cipher = secret_keys
        .encrypt(&exp_aad, "expired-session-secret-key")
        .expect("encrypt expired ASIA session");
    store
        .store_session(
            "tok-expired-session",
            exp_asia_id,
            &exp_cipher,
            cred_acct,
            "AppRole",
            "sess-expired",
            &None,
            &None,
            past_exp,
        )
        .await
        .expect("store expired ASIA session");
    let Err(expired_err) = cred_store.lookup_credential(exp_asia_id).await else {
        panic!("expired ASIA must fail with ExpiredTokenException");
    };
    assert!(
        matches!(
            expired_err,
            extenddb_core::error::DynamoDbError::ExpiredTokenException(_)
        ),
        "expected ExpiredTokenException, got {expired_err:?}"
    );
    {
        use extenddb_storage::authorization_store::AuthorizationStore;
        let oversized_asia = format!("ASIA{}", "X".repeat(4_100));
        assert!(
            cred_store
                .lookup_credential(&oversized_asia)
                .await
                .expect("oversized ASIA returns Ok(None) rather than gRPC InvalidArgument")
                .is_none()
        );
        assert!(
            store
                .fetch_session_data(live_asia_id)
                .await
                .expect("fetch live session data")
                .is_some()
        );
        assert!(
            store
                .fetch_session_data(exp_asia_id)
                .await
                .expect("fetch expired session data")
                .is_some(),
            "fetch_session_data returns an expired session's row without re-checking expiry"
        );
        assert!(
            store
                .fetch_session_data("")
                .await
                .expect("fetch empty access_key_id")
                .is_none()
        );
        assert!(
            store
                .fetch_session_data(&oversized_asia)
                .await
                .expect("fetch oversized access_key_id")
                .is_none()
        );
    }

    store
        .delete_account(cred_acct)
        .await
        .expect("delete cred account and all dependent users/roles/keys/sessions");
    assert!(
        cred_store
            .lookup_credential(&akia_id)
            .await
            .expect("lookup deleted AKIA")
            .is_none()
    );
    assert!(
        cred_store
            .lookup_credential(live_asia_id)
            .await
            .expect("lookup deleted ASIA")
            .is_none()
    );
    {
        use extenddb_storage::authorization_store::AuthorizationStore;
        assert!(
            store
                .fetch_session_data(live_asia_id)
                .await
                .expect("fetch deleted live session data")
                .is_none()
        );
        assert!(
            store
                .fetch_session_data(exp_asia_id)
                .await
                .expect("fetch deleted expired session data")
                .is_none()
        );
    }

    // 4. Full encryption-key command conformance (switch, rotate, rewrap, reset, CAS).
    extenddb_storage::key_conformance::run(
        &store,
        &store,
        extenddb_storage::key_conformance::Expectations {
            write_timestamps: false,
            data_connection: false,
        },
    )
    .await;
}

// -----------------------------------------------------------------------------
// Test 12: Stream Disable / Re-enable Lineage & Cross-Stream Shard Isolation
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_stream_disable_reenable_lineage() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let table_name = unique_name("tbl_stream_lineage");
    let create_desc = ctx
        .engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: table_name.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".to_string(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".to_string(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                stream_specification: Some(StreamSpecification {
                    stream_enabled: true,
                    stream_view_type: Some(StreamViewType::NewImage),
                }),
                ..CreateTableInput::default()
            },
        )
        .await
        .expect("create stream table");

    let arn_1 = create_desc.latest_stream_arn.clone().expect("stream 1 ARN");
    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();

    let cap_new_image = StreamCapture {
        view_type: StreamViewType::NewImage,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };
    let mut item1 = Item::new();
    item1.insert("pk".to_string(), AttributeValue::S("k1".to_string()));
    ctx.engine
        .put_item(
            &key_info,
            item1,
            false,
            None,
            &ExpressionMaps::default(),
            Some(&cap_new_image),
        )
        .await
        .unwrap();

    let sdesc_1_open = ctx
        .engine
        .describe_stream(
            &ctx.account_id,
            &DescribeStreamInput {
                stream_arn: arn_1.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        sdesc_1_open.stream_status,
        extenddb_core::types::StreamStatus::Enabled
    );
    assert_eq!(
        sdesc_1_open.shards.len(),
        extenddb_storage::stream_lineage::SHARDS_PER_STREAM as usize
    );
    let shard_1 = sdesc_1_open.shards[0].shard_id.clone();
    for sh in &sdesc_1_open.shards {
        assert!(
            sh.sequence_number_range.ending_sequence_number.is_none(),
            "open stream shard must not have EndingSequenceNumber"
        );
    }

    let disable_input: extenddb_core::types::UpdateTableInput =
        serde_json::from_value(serde_json::json!({
            "TableName": table_name,
            "StreamSpecification": {
                "StreamEnabled": false
            }
        }))
        .expect("deserialize disable UpdateTableInput");
    let disabled_desc = ctx
        .engine
        .update_table(&ctx.account_id, disable_input)
        .await
        .expect("disable stream 1");
    assert_eq!(
        disabled_desc.latest_stream_arn.as_deref(),
        Some(arn_1.as_str())
    );

    let sdesc_1_closed = ctx
        .engine
        .describe_stream(
            &ctx.account_id,
            &DescribeStreamInput {
                stream_arn: arn_1.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        sdesc_1_closed.stream_status,
        extenddb_core::types::StreamStatus::Disabled
    );
    assert_eq!(
        sdesc_1_closed.shards.len(),
        extenddb_storage::stream_lineage::SHARDS_PER_STREAM as usize
    );
    for sh in &sdesc_1_closed.shards {
        assert!(
            sh.sequence_number_range.ending_sequence_number.is_some(),
            "every disabled stream shard must have EndingSequenceNumber"
        );
    }

    let key_info_disabled = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let mut item2 = Item::new();
    item2.insert("pk".to_string(), AttributeValue::S("k2".to_string()));
    ctx.engine
        .put_item(
            &key_info_disabled,
            item2,
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .unwrap();

    let reenable_input: extenddb_core::types::UpdateTableInput =
        serde_json::from_value(serde_json::json!({
            "TableName": table_name,
            "StreamSpecification": {
                "StreamEnabled": true,
                "StreamViewType": "KEYS_ONLY"
            }
        }))
        .expect("deserialize reenable UpdateTableInput");
    let reenabled_desc = ctx
        .engine
        .update_table(&ctx.account_id, reenable_input)
        .await
        .expect("re-enable stream 2");
    let arn_2 = reenabled_desc
        .latest_stream_arn
        .clone()
        .expect("stream 2 ARN");
    assert_ne!(arn_1, arn_2, "re-enabled stream must receive a fresh ARN");

    let key_info_reenabled = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let cap_keys_only = StreamCapture {
        view_type: StreamViewType::KeysOnly,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };
    let mut item3 = Item::new();
    item3.insert("pk".to_string(), AttributeValue::S("k3".to_string()));
    ctx.engine
        .put_item(
            &key_info_reenabled,
            item3,
            false,
            None,
            &ExpressionMaps::default(),
            Some(&cap_keys_only),
        )
        .await
        .unwrap();

    let (listed, _) = ctx
        .engine
        .list_streams(&ctx.account_id, Some(&table_name), 10, None)
        .await
        .unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].stream_arn, arn_2);
    assert_eq!(listed[1].stream_arn, arn_1);

    let recs_1 =
        read_all_stream_records(&ctx.engine, &ctx.account_id, &arn_1, &sdesc_1_closed).await;
    assert_eq!(recs_1.len(), 1);
    assert_eq!(
        recs_1[0].dynamodb.keys.get("pk"),
        Some(&AttributeValue::S("k1".to_string()))
    );

    let sdesc_2 = ctx
        .engine
        .describe_stream(
            &ctx.account_id,
            &DescribeStreamInput {
                stream_arn: arn_2.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        sdesc_2.stream_status,
        extenddb_core::types::StreamStatus::Enabled
    );
    assert_eq!(sdesc_2.stream_view_type, StreamViewType::KeysOnly);
    assert_eq!(
        sdesc_2.shards.len(),
        extenddb_storage::stream_lineage::SHARDS_PER_STREAM as usize
    );

    let recs_2 = read_all_stream_records(&ctx.engine, &ctx.account_id, &arn_2, &sdesc_2).await;
    assert_eq!(recs_2.len(), 1);
    assert_eq!(
        recs_2[0].dynamodb.keys.get("pk"),
        Some(&AttributeValue::S("k3".to_string()))
    );
    assert!(recs_2[0].dynamodb.new_image.is_none());

    let val_err = ctx
        .engine
        .validate_shard(&ctx.account_id, &arn_2, &shard_1)
        .await
        .expect_err("old shard must not validate under newer stream ARN");
    assert!(
        val_err
            .to_string()
            .contains(extenddb_storage::util::SHARD_DOES_NOT_EXIST),
        "expected SHARD_DOES_NOT_EXIST, got {val_err}"
    );
    let get_err = ctx
        .engine
        .get_stream_records(&ctx.account_id, &arn_2, &shard_1, None, 10)
        .await
        .expect_err("old shard must not read records under newer stream ARN");
    assert!(
        get_err
            .to_string()
            .contains(extenddb_storage::util::STREAM_DOES_NOT_EXIST),
        "expected STREAM_DOES_NOT_EXIST, got {get_err}"
    );
}

// -----------------------------------------------------------------------------
// Test 13: Split Catalog vs. Data Instance Isolation (`data_instance_id != instance_id`)
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_split_catalog_and_data_instance_isolation() {
    let suffix = &Uuid::new_v4().to_string().replace('-', "")[..8];
    let mut config = BigtableStorageConfig {
        project_id: format!("split-proj-{suffix}"),
        instance_id: format!("cat-inst-{suffix}"),
        data_instance_id: Some(format!("data-inst-{suffix}")),
        ..BigtableStorageConfig::default()
    };
    let Some((host, _)) = resolve_reachable_emulator_host(&config).await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    config.emulator_host = Some(host);

    let bootstrapper = BigtableBootstrapper::new(config.clone());
    bootstrapper
        .create_catalog_db()
        .await
        .expect("split create_catalog_db");
    bootstrapper
        .create_data_db()
        .await
        .expect("split create_data_db");

    let target = bootstrapper.init_target();
    let lock = BigtableCatalogMigrations
        .lock(&target, Duration::from_secs(10))
        .await
        .expect("lock split migrations");
    BigtableCatalogMigrations
        .run(&lock, env!("CARGO_PKG_VERSION"), RunKind::Create)
        .await
        .expect("run split baseline migrations");
    BigtableCatalogMigrations.release(lock).await;

    let catalog_client = Arc::new(BigtableClient::connect(&config).await.expect("cat client"));
    let mut data_cfg = config.clone();
    data_cfg.instance_id = config.data_instance_id.clone().unwrap();
    let data_client = Arc::new(
        BigtableClient::connect(&data_cfg)
            .await
            .expect("data client"),
    );

    // Verify `data_instance_id` does NOT contain `__extenddb_catalog__`, proving
    // workers that mistakenly query `Catalog` on `data_client` would fail!
    let mut data_admin = AdminClient::connect(&data_client).await.unwrap();
    let data_tables_initial = data_admin.list_tables().await.unwrap();
    assert!(
        !data_tables_initial
            .iter()
            .any(|t| t.ends_with("__extenddb_catalog__")),
        "data_instance_id must not contain __extenddb_catalog__"
    );
    assert!(
        data_tables_initial
            .iter()
            .any(|t| t.ends_with("__extenddb_data_ledger__")),
        "M0001DataBaseline must provision __extenddb_data_ledger__ on data_instance_id"
    );
    assert!(
        data_tables_initial
            .iter()
            .any(|t| t.ends_with("__extenddb_txn_log__")),
        "M0001DataBaseline must provision __extenddb_txn_log__ on data_instance_id"
    );
    assert!(
        data_tables_initial
            .iter()
            .any(|t| t.ends_with("__extenddb_ttl_index__")),
        "M0001DataBaseline must provision __extenddb_ttl_index__ on data_instance_id"
    );

    let engine = Arc::new(BigtableEngine::new(
        catalog_client.clone(),
        data_client.clone(),
        config.intent_timeout_secs,
    ));
    let account_id = "123456789012";
    let table_name = unique_name("tbl_split_inst");

    let desc = engine
        .create_table(
            account_id,
            CreateTableInput {
                table_name: table_name.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".to_string(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".to_string(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "gsi_pk".to_string(),
                        attribute_type: ScalarAttributeType::S,
                    },
                ],
                global_secondary_indexes: Some(vec![GsiInput {
                    index_name: "GsiIdx".to_string(),
                    key_schema: vec![KeySchemaElement {
                        attribute_name: "gsi_pk".to_string(),
                        key_type: KeyType::Hash,
                    }],
                    projection: Projection {
                        projection_type: ProjectionType::All,
                        non_key_attributes: None,
                    },
                    provisioned_throughput: None,
                    warm_throughput: None,
                }]),
                billing_mode: Some(BillingMode::PayPerRequest),
                stream_specification: Some(StreamSpecification {
                    stream_enabled: true,
                    stream_view_type: Some(StreamViewType::NewAndOldImages),
                }),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .expect("create split-instance table");
    let stream_arn = desc.latest_stream_arn.unwrap();
    engine
        .update_ttl(account_id, &table_name, "ttl_ts", true)
        .await
        .expect("enable split TTL");

    let key_info = engine
        .table_key_info(account_id, &table_name)
        .await
        .unwrap();
    let capture = StreamCapture {
        view_type: StreamViewType::NewAndOldImages,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };
    let empty_maps = ExpressionMaps::default();

    let mut exp_item = Item::new();
    exp_item.insert("pk".to_string(), AttributeValue::S("exp1".to_string()));
    exp_item.insert("gsi_pk".to_string(), AttributeValue::S("g1".to_string()));
    exp_item.insert("ttl_ts".to_string(), AttributeValue::N("1000".to_string()));
    engine
        .put_item(
            &key_info,
            exp_item,
            false,
            None,
            &empty_maps,
            Some(&capture),
        )
        .await
        .expect("split put expired");

    let mut live_item = Item::new();
    live_item.insert("pk".to_string(), AttributeValue::S("live1".to_string()));
    live_item.insert("gsi_pk".to_string(), AttributeValue::S("g1".to_string()));
    live_item.insert(
        "ttl_ts".to_string(),
        AttributeValue::N("9999999999".to_string()),
    );
    engine
        .put_item(
            &key_info,
            live_item,
            false,
            None,
            &empty_maps,
            Some(&capture),
        )
        .await
        .expect("split put live");

    // All three background workers must acquire leases & metadata on `catalog_client`
    // while sweeping data/GSI/TTL/txn-log tables on `data_client`!
    extenddb_storage_bigtable::sweeper::sweep_once(&engine)
        .await
        .expect("split sweeper::sweep_once");
    extenddb_storage_bigtable::ttl_worker::sweep_once(&engine)
        .await
        .expect("split ttl_worker::sweep_once");
    extenddb_storage_bigtable::gsi_worker::sweep_once(&engine)
        .await
        .expect("split gsi_worker::sweep_once");

    let mut exp_key = Item::new();
    exp_key.insert("pk".to_string(), AttributeValue::S("exp1".to_string()));
    assert!(
        engine
            .get_item(&key_info, &exp_key)
            .await
            .unwrap()
            .is_none(),
        "split TTL sweep must delete expired item on data_instance_id"
    );

    let sdesc = engine
        .describe_stream(
            account_id,
            &DescribeStreamInput {
                stream_arn: stream_arn.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .unwrap();
    let stream_recs = read_all_stream_records(&engine, account_id, &stream_arn, &sdesc).await;
    assert_eq!(
        stream_recs.len(),
        3,
        "2 INSERTs + 1 TTL REMOVE must be persisted across the 4 shards in catalog_client stream ledger"
    );

    bootstrapper
        .drop_databases(
            config
                .data_instance_id
                .as_deref()
                .unwrap_or(&config.instance_id),
        )
        .await
        .expect("split drop_databases");
    let remaining_cat = AdminClient::connect(&catalog_client)
        .await
        .unwrap()
        .list_tables()
        .await
        .unwrap();
    let remaining_data = AdminClient::connect(&data_client)
        .await
        .unwrap()
        .list_tables()
        .await
        .unwrap();
    assert!(remaining_cat.is_empty(), "catalog_instance tables dropped");
    assert!(remaining_data.is_empty(), "data_instance tables dropped");
}

// -----------------------------------------------------------------------------
// Test 14: Reused Token Tombstone Safety, Post-Lease ABA Fencing, GSI TOCTOU & GC Workers
// -----------------------------------------------------------------------------
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_aba_fencing_reused_token_gsi_toctou_and_cleanup_workers() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let table_name = unique_name("tbl_aba_hardening");
    let create_desc = ctx
        .engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: table_name.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".to_string(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".to_string(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "gpk".to_string(),
                        attribute_type: ScalarAttributeType::S,
                    },
                ],
                global_secondary_indexes: Some(vec![GsiInput {
                    index_name: "by_gpk".to_string(),
                    key_schema: vec![KeySchemaElement {
                        attribute_name: "gpk".to_string(),
                        key_type: KeyType::Hash,
                    }],
                    projection: Projection {
                        projection_type: ProjectionType::All,
                        non_key_attributes: None,
                    },
                    provisioned_throughput: None,
                    warm_throughput: None,
                }]),
                billing_mode: Some(BillingMode::PayPerRequest),
                stream_specification: Some(StreamSpecification {
                    stream_enabled: true,
                    stream_view_type: Some(StreamViewType::NewAndOldImages),
                }),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .expect("create table for ABA fencing hardening test");

    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let empty_maps = ExpressionMaps::default();
    let capture = StreamCapture {
        view_type: StreamViewType::NewAndOldImages,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };

    // 1. Reused ClientRequestToken after Phase 1 ConditionFailed (`DeleteFromRow` tombstone safety):
    //    First call fails ConditionCheck -> `coord.drop(txn_id)` emits `DeleteFromRow`.
    //    Immediate retry with the SAME token (same `derive_txn_id`) must stamp cells strictly
    //    above the `DeleteFromRow` tombstone and commit cleanly!
    let retry_token_str = format!("tok-retry-ccf-{}", Uuid::new_v4());
    let mut guard_key = Item::new();
    guard_key.insert("pk".to_string(), AttributeValue::S("guard_row".into()));
    let must_exist = parse_cond("attribute_exists(pk)");

    let mut tok_item = Item::new();
    tok_item.insert("pk".to_string(), AttributeValue::S("tok_row".into()));
    tok_item.insert("gpk".to_string(), AttributeValue::S("g_tok".into()));

    let fail_ops = vec![
        TransactWriteOp::Put {
            key_info: &key_info,
            item: &tok_item,
            condition: None,
            maps: &empty_maps,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: Some(capture.clone()),
        },
        TransactWriteOp::ConditionCheck {
            key_info: &key_info,
            key: &guard_key,
            condition: &must_exist,
            maps: &empty_maps,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
        },
    ];
    let first_attempt = ctx
        .engine
        .transact_write_items(
            &fail_ops,
            Some(IdempotencyKey {
                account_id: &ctx.account_id,
                token: &retry_token_str,
                fingerprint: "fp-retry-1",
            }),
        )
        .await;
    assert!(
        matches!(first_attempt, Err(StorageError::TransactionCanceled(_))),
        "first attempt with missing guard_row must return TransactionCanceled"
    );

    // Seed guard_row and immediately retry with the SAME ClientRequestToken!
    let mut guard_item = Item::new();
    guard_item.insert("pk".to_string(), AttributeValue::S("guard_row".into()));
    ctx.engine
        .put_item(&key_info, guard_item, false, None, &empty_maps, None)
        .await
        .unwrap();

    ctx.engine
        .transact_write_items(
            &fail_ops,
            Some(IdempotencyKey {
                account_id: &ctx.account_id,
                token: &retry_token_str,
                fingerprint: "fp-retry-1",
            }),
        )
        .await
        .expect("reused ClientRequestToken after Phase 1 rollback must commit cleanly");

    let mut tok_key = Item::new();
    tok_key.insert("pk".to_string(), AttributeValue::S("tok_row".into()));
    assert!(
        ctx.engine
            .get_item(&key_info, &tok_key)
            .await
            .unwrap()
            .is_some(),
        "retried transaction must materialize tok_row"
    );
    assert!(matches!(
        ctx.engine
            .transact_write_items(
                &fail_ops,
                Some(IdempotencyKey {
                    account_id: &ctx.account_id,
                    token: &retry_token_str,
                    fingerprint: "fp-retry-1",
                }),
            )
            .await,
        Err(StorageError::IdempotentReplay)
    ));

    // 2. Post-lease-expiry ABA fencing on BOTH base row AND GSI shadow row:
    let data_table = ctx.engine.data_table_for(&key_info).await.unwrap();
    let shadow_table = lookup_gsi_shadow_table(
        &ctx.client,
        &ctx.account_id,
        &table_name,
        &data_table,
        "by_gpk",
    )
    .await;
    let base_ops = extenddb_storage_bigtable::data::item_ops::ItemOps::new(
        ctx.engine.client_ref(),
        &data_table,
        60,
    );
    let coord = extenddb_storage_bigtable::transact::TxnCoordinator::new(
        ctx.engine.client_ref(),
        Duration::from_secs(60),
    );

    let mut item_v1 = Item::new();
    item_v1.insert("pk".to_string(), AttributeValue::S("aba_k1".into()));
    item_v1.insert("gpk".to_string(), AttributeValue::S("g1".into()));
    item_v1.insert("val".to_string(), AttributeValue::S("v1_initial".into()));
    ctx.engine
        .put_item(
            &key_info,
            item_v1.clone(),
            false,
            None,
            &empty_maps,
            Some(&capture),
        )
        .await
        .unwrap();

    let mut aba_key = Item::new();
    aba_key.insert("pk".to_string(), AttributeValue::S("aba_k1".into()));
    let (_, Some(v1)) = base_ops
        .get_with_version(&key_info, &aba_key)
        .await
        .unwrap()
    else {
        panic!("expected v1 version on aba_k1");
    };
    let aba_rk = extenddb_storage_bigtable::data::encoding::row_key::encode_key(
        &aba_key,
        &key_info.key_schema,
    )
    .unwrap();
    let aba_part = extenddb_storage_bigtable::transact::ParticipantRow {
        data_table: data_table.clone(),
        row_key: aba_rk.clone(),
    };

    // Concurrent winner advances row (and `by_gpk` shadow row) to v2 (`v2 > v1`)
    let mut item_v2 = item_v1.clone();
    item_v2.insert("val".to_string(), AttributeValue::S("v2_winner".into()));
    ctx.engine
        .put_item(
            &key_info,
            item_v2.clone(),
            false,
            None,
            &empty_maps,
            Some(&capture),
        )
        .await
        .unwrap();
    let (_, Some(v2)) = base_ops
        .get_with_version(&key_info, &aba_key)
        .await
        .unwrap()
    else {
        panic!("expected v2 version on aba_k1");
    };
    assert!(v2 > v1);

    // 2a. Also verify `(None, false)` missing-row ABA guard rejects when `v2` exists!
    let stale_insert_txn = format!("aba-insert-stale-{}", Uuid::new_v4());
    let (_, started_ins) = coord
        .open(&stale_insert_txn, std::slice::from_ref(&aba_part))
        .await
        .unwrap();
    assert!(
        coord
            .place_intent(&stale_insert_txn, started_ins, &aba_part)
            .await
            .unwrap()
    );
    let stale_payload = extenddb_storage_bigtable::transact::TxnOpPayload::Put {
        item: {
            let mut s = item_v1.clone();
            s.insert("val".to_string(), AttributeValue::S("stale_loser".into()));
            s
        },
    };
    let ins_applied = coord
        .apply_fenced_mutation(
            &stale_insert_txn,
            Some(started_ins),
            &aba_part,
            &stale_payload,
            None,
            false,
            v1 + 1,
        )
        .await
        .unwrap();
    assert!(
        !ins_applied,
        "(None, false) ABA guard must reject when row already exists"
    );
    let _ = coord
        .clear_intent_for_incarnation(&stale_insert_txn, started_ins, &aba_part)
        .await;
    let _ = coord
        .cleaned(&stale_insert_txn, started_ins, Some(started_ins))
        .await;
    let _ = coord.drop(&stale_insert_txn).await;

    // 2b. Verify `(Some(v1), true)` stale coordinator cannot clobber `v2` on base OR GSI shadow!
    let stale_txn = format!("aba-stale-{}", Uuid::new_v4());
    let (_, started_stale) = coord
        .open(&stale_txn, std::slice::from_ref(&aba_part))
        .await
        .unwrap();
    assert!(
        coord
            .place_intent(&stale_txn, started_stale, &aba_part)
            .await
            .unwrap()
    );
    let gsi_desc = &create_desc.global_secondary_indexes.as_ref().unwrap()[0];
    let shadow_rk = extenddb_storage_bigtable::gsi::shadow_row_key_for_item(
        &item_v1,
        &gsi_desc.key_schema,
        &key_info.key_schema,
    )
    .unwrap()
    .unwrap();
    let stale_muts = vec![
        extenddb_storage_bigtable::transact::ParticipantMutation {
            participant: aba_part.clone(),
            payload: stale_payload.clone(),
            expected_version: Some(v1),
            row_existed: true,
            new_version: Some(v1 + 1),
        },
        extenddb_storage_bigtable::transact::ParticipantMutation {
            participant: extenddb_storage_bigtable::transact::ParticipantRow {
                data_table: shadow_table.clone(),
                row_key: shadow_rk.clone(),
            },
            payload: extenddb_storage_bigtable::transact::TxnOpPayload::Delete,
            expected_version: None,
            row_existed: false,
            new_version: Some(v1 + 1),
        },
    ];
    coord
        .commit(&stale_txn, started_stale, &stale_muts, Some(&[]))
        .await
        .unwrap();

    let applied = coord
        .apply_fenced_mutation(
            &stale_txn,
            Some(started_stale),
            &aba_part,
            &stale_payload,
            Some(v1),
            true,
            v1 + 1,
        )
        .await
        .unwrap();
    assert!(
        !applied,
        "expected_version guard must reject stale ABA apply when m:v advanced to v2"
    );

    let stale_state = coord.get_state(&stale_txn).await.unwrap().unwrap();
    ctx.engine
        .roll_forward(&stale_txn, &stale_state)
        .await
        .unwrap();

    let survived = ctx
        .engine
        .get_item(&key_info, &aba_key)
        .await
        .unwrap()
        .expect("v2_winner must survive");
    assert_eq!(
        survived.get("val"),
        Some(&AttributeValue::S("v2_winner".into()))
    );
    let mut gsi_maps = ExpressionMaps::default();
    gsi_maps
        .values
        .insert("g".into(), AttributeValue::S("g1".into()));
    let gsi_kc = parse_kc("gpk = :g");
    let (gsi_items, _) = ctx
        .engine
        .query(
            &key_info,
            &gsi_kc,
            &gsi_maps,
            true,
            None,
            None,
            Some("by_gpk"),
        )
        .await
        .unwrap();
    assert_eq!(
        gsi_items.len(),
        1,
        "GSI shadow row of v2_winner must NOT be deleted by superseded roll_forward"
    );
    assert_eq!(
        gsi_items[0].get("val"),
        Some(&AttributeValue::S("v2_winner".into()))
    );

    // 3. GSI Build Worker (`CREATING`-only) Repair & OCC Version Stamping:
    //    Delete the GSI shadow row directly on `shadow_table`. While `by_gpk` is
    //    `ACTIVE`, `gsi_worker::sweep_once` skips it (#25); once marked `CREATING`,
    //    `gsi_worker::sweep_once` repairs the shadow row stamped at `(v2 * 1_000) as i64`
    //    and promotes `by_gpk` back to `ACTIVE`.
    ctx.client
        .data()
        .mutate_row(MutateRowRequest {
            table_name: ctx.client.full_table_name(&shadow_table),
            row_key: shadow_rk.clone(),
            mutations: vec![Mutation {
                mutation: Some(mutation::Mutation::DeleteFromRow(
                    mutation::DeleteFromRow {},
                )),
            }],
            ..MutateRowRequest::default()
        })
        .await
        .unwrap();
    extenddb_storage_bigtable::gsi_worker::sweep_once(&ctx.engine)
        .await
        .expect("gsi_worker skips ACTIVE index");
    let (missing_gsi, _) = ctx
        .engine
        .query(
            &key_info,
            &gsi_kc,
            &gsi_maps,
            true,
            None,
            None,
            Some("by_gpk"),
        )
        .await
        .unwrap();
    assert!(
        missing_gsi.is_empty(),
        "gsi_worker must not scan ACTIVE indexes (#25)"
    );

    let cat_for_gsi =
        extenddb_storage_bigtable::catalog::Catalog::new(ctx.engine.catalog_client_ref());
    let tbl_rk_aba =
        extenddb_storage_bigtable::catalog::keys::table_meta(&ctx.account_id, &table_name);
    let mut raw_aba_tbl = cat_for_gsi.get(&tbl_rk_aba).await.unwrap().unwrap();
    let mut raw_aba_desc: extenddb_core::types::TableDescription =
        serde_json::from_value(raw_aba_tbl["description"].clone()).unwrap();
    raw_aba_desc.global_secondary_indexes.as_mut().unwrap()[0].index_status =
        "CREATING".to_string();
    raw_aba_tbl["description"] = serde_json::to_value(&raw_aba_desc).unwrap();
    cat_for_gsi.put(&tbl_rk_aba, &raw_aba_tbl).await.unwrap();

    extenddb_storage_bigtable::gsi_worker::sweep_once(&ctx.engine)
        .await
        .expect("gsi_worker repair sweep on CREATING index");

    let (repaired_gsi, _) = ctx
        .engine
        .query(
            &key_info,
            &gsi_kc,
            &gsi_maps,
            true,
            None,
            None,
            Some("by_gpk"),
        )
        .await
        .unwrap();
    assert_eq!(repaired_gsi.len(), 1);
    assert_eq!(
        repaired_gsi[0].get("val"),
        Some(&AttributeValue::S("v2_winner".into()))
    );
    let shadow_rows = ctx
        .client
        .data()
        .read_rows(ReadRowsRequest {
            table_name: ctx.client.full_table_name(&shadow_table),
            rows_limit: 1,
            rows: Some(RowSet {
                row_keys: vec![shadow_rk],
                row_ranges: vec![],
            }),
            ..ReadRowsRequest::default()
        })
        .await
        .unwrap();
    let (_, shadow_cells) = shadow_rows.into_iter().next().expect("repaired shadow row");
    for c in shadow_cells {
        assert_eq!(
            c.timestamp_micros,
            (v2 * 1_000) as i64,
            "repaired GSI shadow cells must be stamped at base row OCC timestamp v2 * 1_000"
        );
    }

    // 4. Runtime Background Cleanup Helpers (`cleanup_expired_idempotency_tokens`,
    //    `cleanup_expired_stream_records`):
    let deleted_tokens = ctx
        .engine
        .cleanup_expired_idempotency_tokens(-60)
        .await
        .expect("cleanup_expired_idempotency_tokens");
    assert!(
        deleted_tokens >= 1,
        "expired idempotency token must be pruned"
    );
    let deleted_streams = ctx
        .engine
        .cleanup_expired_stream_records(-1)
        .await
        .expect("cleanup_expired_stream_records");
    assert!(
        deleted_streams >= 1,
        "expired stream records must be pruned"
    );
}

// =============================================================================
// Concurrency, Recovery, Stream Ordering & Index Edge-Case Suite
// =============================================================================

fn s_item(pairs: &[(&str, &str)]) -> Item {
    let mut it = BTreeMap::new();
    for (k, v) in pairs {
        it.insert((*k).to_string(), AttributeValue::S((*v).to_string()));
    }
    it
}

// -----------------------------------------------------------------------------
// Test 15: 2PC CAS Commit vs Sweeper Race & Post-COMMITTED Intent Lease Protection
// -----------------------------------------------------------------------------
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_2pc_cas_sweeper_race_and_expired_committed_intent() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let table_name = unique_name("tbl_2pc_sweeper_race");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: table_name.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".to_string(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".to_string(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                stream_specification: Some(StreamSpecification {
                    stream_enabled: true,
                    stream_view_type: Some(StreamViewType::NewAndOldImages),
                }),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .expect("create table");
    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let data_table = ctx.engine.data_table_for(&key_info).await.unwrap();
    let empty_maps = ExpressionMaps::default();

    // --- Part A: Sweeper CAS-aborts PENDING -> ABORTED before clearing intents, and
    //             late `commit()` / `try_commit_full()` both before and after row drop
    //             MUST fail CAS without creating a zombie COMMITTED row!
    let coord = extenddb_storage_bigtable::transact::TxnCoordinator::new(
        ctx.engine.client_ref(),
        Duration::from_secs(1),
    );
    let item_a = s_item(&[("pk", "r_abort_a"), ("v", "partial_bad")]);
    let item_b = s_item(&[("pk", "r_abort_b"), ("v", "partial_bad")]);
    let part_a = extenddb_storage_bigtable::transact::ParticipantRow {
        data_table: data_table.clone(),
        row_key: extenddb_storage_bigtable::data::encoding::row_key::encode_key(
            &item_a,
            &key_info.key_schema,
        )
        .unwrap(),
    };
    let part_b = extenddb_storage_bigtable::transact::ParticipantRow {
        data_table: data_table.clone(),
        row_key: extenddb_storage_bigtable::data::encoding::row_key::encode_key(
            &item_b,
            &key_info.key_schema,
        )
        .unwrap(),
    };
    let slow_txn = extenddb_storage_bigtable::transact::TxnCoordinator::new_txn_id();
    let (created, started_at) = coord
        .open(&slow_txn, &[part_a.clone(), part_b.clone()])
        .await
        .unwrap();
    assert!(created);
    assert!(
        coord
            .place_intent(&slow_txn, started_at, &part_a)
            .await
            .unwrap()
    );
    assert!(
        coord
            .place_intent(&slow_txn, started_at, &part_b)
            .await
            .unwrap()
    );

    assert!(
        coord
            .try_abort_pending(&slow_txn, started_at, started_at)
            .await
            .expect("try_abort_pending")
    );
    let muts = vec![
        extenddb_storage_bigtable::transact::ParticipantMutation {
            participant: part_a.clone(),
            payload: extenddb_storage_bigtable::transact::TxnOpPayload::Put {
                item: item_a.clone(),
            },
            expected_version: None,
            row_existed: false,
            new_version: Some(100),
        },
        extenddb_storage_bigtable::transact::ParticipantMutation {
            participant: part_b.clone(),
            payload: extenddb_storage_bigtable::transact::TxnOpPayload::Put {
                item: item_b.clone(),
            },
            expected_version: None,
            row_existed: false,
            new_version: Some(100),
        },
    ];
    let late_commit_on_aborted = coord.commit(&slow_txn, started_at, &muts, None).await;
    assert!(
        matches!(
            late_commit_on_aborted,
            Err(StorageError::TransactionConflict(_))
        ),
        "commit() MUST fail CAS when coordinator was transitioned to ABORTED"
    );

    extenddb_storage_bigtable::sweeper::sweep_with_cutoff_override(&ctx.engine, Some(i64::MAX))
        .await
        .expect("sweeper cleans ABORTED");
    assert!(coord.get_state(&slow_txn).await.unwrap().is_none());
    let late_commit_after_drop = coord
        .try_commit_full(&slow_txn, started_at, &muts, None, None)
        .await
        .unwrap();
    assert!(
        late_commit_after_drop.is_none(),
        "try_commit_full after sweeper drop must return None"
    );
    assert!(
        coord.get_state(&slow_txn).await.unwrap().is_none(),
        "failed commit must NOT resurrect a zombie COMMITTED coordinator row"
    );

    // --- Part B: Incarnation fencing on deterministic IDs (`started_at_micros` mismatch) ---
    let det_tid = format!("det-incarnation-{}", Uuid::new_v4().simple());
    let (_, inc1_start) = coord
        .open(&det_tid, std::slice::from_ref(&part_a))
        .await
        .unwrap();
    assert!(
        coord
            .try_abort_pending(&det_tid, inc1_start, inc1_start)
            .await
            .unwrap()
    );
    coord
        .drop_matching_start(&det_tid, inc1_start)
        .await
        .unwrap();
    let (inc2_created, inc2_start) = coord
        .open(&det_tid, std::slice::from_ref(&part_a))
        .await
        .unwrap();
    assert!(inc2_created);
    assert!(inc2_start > inc1_start);
    assert!(
        coord
            .try_commit_full(&det_tid, inc1_start, &muts[..1], None, None)
            .await
            .unwrap()
            .is_none(),
        "stale incarnation started_at_micros must NOT commit a newer PENDING incarnation"
    );
    coord
        .drop_matching_start(&det_tid, inc1_start)
        .await
        .unwrap();
    assert_eq!(
        coord
            .get_state(&det_tid)
            .await
            .unwrap()
            .and_then(|s| s.started_at),
        Some(inc2_start),
        "drop_matching_start with stale started_at must NOT delete newer incarnation"
    );
    let _ = coord
        .try_abort_pending(&det_tid, inc2_start, inc2_start)
        .await;
    coord
        .drop_matching_start(&det_tid, inc2_start)
        .await
        .unwrap();

    // --- Part C: 16-round concurrent race between try_commit_full + roll_forward vs sweeper ---
    for round in 0..16u32 {
        let ka = s_item(&[("pk", &format!("race_a_{round}"))]);
        let kb = s_item(&[("pk", &format!("race_b_{round}"))]);
        let mut ia = ka.clone();
        ia.insert("val".into(), AttributeValue::S("committed".into()));
        let mut ib = kb.clone();
        ib.insert("val".into(), AttributeValue::S("committed".into()));

        let pa = extenddb_storage_bigtable::transact::ParticipantRow {
            data_table: data_table.clone(),
            row_key: extenddb_storage_bigtable::data::encoding::row_key::encode_key(
                &ka,
                &key_info.key_schema,
            )
            .unwrap(),
        };
        let pb = extenddb_storage_bigtable::transact::ParticipantRow {
            data_table: data_table.clone(),
            row_key: extenddb_storage_bigtable::data::encoding::row_key::encode_key(
                &kb,
                &key_info.key_schema,
            )
            .unwrap(),
        };
        let tid = extenddb_storage_bigtable::transact::TxnCoordinator::new_txn_id();
        let (_, st_ts) = coord.open(&tid, &[pa.clone(), pb.clone()]).await.unwrap();
        assert!(coord.place_intent(&tid, st_ts, &pa).await.unwrap());
        assert!(coord.place_intent(&tid, st_ts, &pb).await.unwrap());

        let race_ver = extenddb_storage_bigtable::data::item_ops::next_occ_version(None);
        let rmuts = vec![
            extenddb_storage_bigtable::transact::ParticipantMutation {
                participant: pa.clone(),
                payload: extenddb_storage_bigtable::transact::TxnOpPayload::Put { item: ia },
                expected_version: None,
                row_existed: false,
                new_version: Some(race_ver),
            },
            extenddb_storage_bigtable::transact::ParticipantMutation {
                participant: pb.clone(),
                payload: extenddb_storage_bigtable::transact::TxnOpPayload::Put { item: ib },
                expected_version: None,
                row_existed: false,
                new_version: Some(race_ver),
            },
        ];

        let eng_w = ctx.engine.clone();
        let eng_s = ctx.engine.clone();
        let tid_w = tid.clone();
        let parts_w = vec![pa, pb];
        let writer_fut = async move {
            let c = extenddb_storage_bigtable::transact::TxnCoordinator::new(
                eng_w.client_ref(),
                Duration::from_secs(1),
            );
            if let Some(cts) = c
                .try_commit_full(&tid_w, st_ts, &rmuts, None, None)
                .await
                .unwrap()
            {
                let state = extenddb_storage_bigtable::transact::TxnState {
                    state: "COMMITTED".into(),
                    state_ts_micros: cts,
                    started_at: Some(st_ts),
                    open_nonce: None,
                    participants: Some(parts_w),
                    mutations: Some(rmuts),
                    stream_records: None,
                    ttl_mutations: None,
                    token_meta: None,
                    base_guard: None,
                };
                eng_w.roll_forward(&tid_w, &state).await.unwrap();
                true
            } else {
                false
            }
        };
        let sweeper_fut = async move {
            extenddb_storage_bigtable::sweeper::sweep_with_cutoff_override(&eng_s, Some(i64::MAX))
                .await
                .unwrap();
        };
        let (committed, _) = tokio::join!(writer_fut, sweeper_fut);
        extenddb_storage_bigtable::sweeper::sweep_with_cutoff_override(&ctx.engine, Some(i64::MAX))
            .await
            .unwrap();

        let got_a = ctx.engine.get_item(&key_info, &ka).await.unwrap();
        let got_b = ctx.engine.get_item(&key_info, &kb).await.unwrap();
        assert_eq!(
            got_a.is_some(),
            committed,
            "round {round}: row A state must match coordinator commit outcome"
        );
        assert_eq!(
            got_a.is_some(),
            got_b.is_some(),
            "round {round}: all-or-nothing 2PC atomicity violated (A={got_a:?}, B={got_b:?})"
        );
    }

    // --- Part D: Post-COMMITTED intent older than `intent_timeout_secs = 1` MUST NOT
    //             regress `TransactGetItems` or allow conditional `attribute_not_exists(pk)` bypass!
    let short_lease_engine = BigtableEngine::new(ctx.client.clone(), ctx.client.clone(), 1);
    let capture = StreamCapture {
        view_type: StreamViewType::NewAndOldImages,
        user_identity: None,
        region: Arc::from(ctx.engine.region()),
    };
    let committed_key = s_item(&[("pk", "expired_committed_pk")]);
    let mut committed_item = committed_key.clone();
    committed_item.insert("val".into(), AttributeValue::S("must_not_regress".into()));
    let _stale_committed_tid = short_lease_engine
        .debug_fenced_put_commit_only(&key_info, committed_item, Some(&capture))
        .await
        .expect("commit-only put");

    tokio::time::sleep(Duration::from_millis(1250)).await;

    let tget = short_lease_engine
        .transact_get_items(&[TransactGetOp {
            key_info: &key_info,
            key: &committed_key,
        }])
        .await
        .expect("transact_get_items after intent timeout");
    assert_eq!(
        tget[0].as_ref().and_then(|i| i.get("val")),
        Some(&AttributeValue::S("must_not_regress".into())),
        "TransactGetItems must NOT ignore COMMITTED intent after wall-clock lease expiry"
    );

    let cond_not_exists = parse_cond("attribute_not_exists(pk)");
    let mut intruder = committed_key.clone();
    intruder.insert("val".into(), AttributeValue::S("intruder_clobber".into()));
    let cond_res = short_lease_engine
        .put_item(
            &key_info,
            intruder,
            false,
            Some(&cond_not_exists),
            &empty_maps,
            None,
        )
        .await;
    match cond_res {
        Err(StorageError::ConditionFailed(Some(prior))) => {
            assert_eq!(
                prior.get("val"),
                Some(&AttributeValue::S("must_not_regress".into()))
            );
        }
        other => panic!("expected ConditionFailed(Some(committed)), got {other:?}"),
    }
    let after_roll = short_lease_engine
        .get_item(&key_info, &committed_key)
        .await
        .unwrap()
        .expect("committed item rolled forward");
    assert_eq!(
        after_roll.get("val"),
        Some(&AttributeValue::S("must_not_regress".into()))
    );
}

// -----------------------------------------------------------------------------
// Test 16: `TransactGetItems` Key Validation, Dedup, Double-Read Multi-Row
//          Snapshot Validation & Zero HTTP 500s
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_transact_get_items_double_read_snapshot_validation_and_zero_500s() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let table_name = unique_name("tbl_tget_snap");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: table_name.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".to_string(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".to_string(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let empty_maps = ExpressionMaps::default();

    // Upfront key validation: wrong scalar type must return TransactionCanceled(ValidationError)
    let mut bad_key = Item::new();
    bad_key.insert("pk".to_string(), AttributeValue::N("123".into()));
    match ctx
        .engine
        .transact_get_items(&[TransactGetOp {
            key_info: &key_info,
            key: &bad_key,
        }])
        .await
    {
        Err(StorageError::TransactionCanceled(reasons)) => {
            assert_eq!(reasons.len(), 1);
            assert_eq!(reasons[0].code, "ValidationError");
        }
        other => panic!("expected TransactionCanceled(ValidationError), got {other:?}"),
    }

    // Conservation-of-mass accounts: bal(acct_a) + bal(acct_b) == 1000 across all commits
    for (pk, bal) in [("acct_a", "500"), ("acct_b", "500")] {
        let mut it = s_item(&[("pk", pk)]);
        it.insert("bal".into(), AttributeValue::N(bal.into()));
        ctx.engine
            .put_item(&key_info, it, false, None, &empty_maps, None)
            .await
            .unwrap();
    }

    // Duplicate keys in a single TransactGetItems preserve positional output order
    let ka_dup = s_item(&[("pk", "acct_a")]);
    let kb_dup = s_item(&[("pk", "acct_b")]);
    let dup_snap = ctx
        .engine
        .transact_get_items(&[
            TransactGetOp {
                key_info: &key_info,
                key: &ka_dup,
            },
            TransactGetOp {
                key_info: &key_info,
                key: &kb_dup,
            },
            TransactGetOp {
                key_info: &key_info,
                key: &ka_dup,
            },
        ])
        .await
        .unwrap();
    assert_eq!(dup_snap.len(), 3);
    assert_eq!(dup_snap[0], dup_snap[2]);

    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut writer_handles = Vec::new();
    for w in 0..3u32 {
        let eng = ctx.engine.clone();
        let ki = key_info.clone();
        let done_w = done.clone();
        writer_handles.push(tokio::spawn(async move {
            let ka = s_item(&[("pk", "acct_a")]);
            let kb = s_item(&[("pk", "acct_b")]);
            let act_inc = parse_upd("SET bal = bal + :d");
            let act_dec = parse_upd("SET bal = bal - :d");
            for step in 0..15u32 {
                let delta = ((w + step) % 7 + 1).to_string();
                let mut maps = ExpressionMaps::default();
                maps.values.insert("d".into(), AttributeValue::N(delta));
                let (a_acts, b_acts) = if step % 2 == 0 {
                    (&act_inc, &act_dec)
                } else {
                    (&act_dec, &act_inc)
                };
                let ops = [
                    TransactWriteOp::Update {
                        key_info: &ki,
                        key: &ka,
                        actions: a_acts,
                        condition: None,
                        maps: &maps,
                        return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                        stream: None,
                    },
                    TransactWriteOp::Update {
                        key_info: &ki,
                        key: &kb,
                        actions: b_acts,
                        condition: None,
                        maps: &maps,
                        return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                        stream: None,
                    },
                ];
                match eng.transact_write_items(&ops, None).await {
                    Ok(()) | Err(StorageError::TransactionCanceled(_)) => {}
                    Err(other) => panic!("unexpected writer error: {other:?}"),
                }
            }
            done_w.store(true, std::sync::atomic::Ordering::Release);
        }));
    }

    let mut reader_handles = Vec::new();
    for _ in 0..4u32 {
        let eng = ctx.engine.clone();
        let ki = key_info.clone();
        let done_r = done.clone();
        reader_handles.push(tokio::spawn(async move {
            let ka = s_item(&[("pk", "acct_a")]);
            let kb = s_item(&[("pk", "acct_b")]);
            let mut verified = 0usize;
            let mut reads = 0usize;
            while !done_r.load(std::sync::atomic::Ordering::Acquire) || reads < 20 {
                let ops = [
                    TransactGetOp {
                        key_info: &ki,
                        key: &ka,
                    },
                    TransactGetOp {
                        key_info: &ki,
                        key: &kb,
                    },
                ];
                match eng.transact_get_items(&ops).await {
                    Ok(snap) => {
                        let ba: i64 = match snap[0].as_ref().unwrap().get("bal").unwrap() {
                            AttributeValue::N(n) => n.parse().unwrap(),
                            other => panic!("unexpected bal: {other:?}"),
                        };
                        let bb: i64 = match snap[1].as_ref().unwrap().get("bal").unwrap() {
                            AttributeValue::N(n) => n.parse().unwrap(),
                            other => panic!("unexpected bal: {other:?}"),
                        };
                        assert_eq!(
                            ba + bb,
                            1000,
                            "torn TransactGetItems snapshot observed (acct_a={ba}, acct_b={bb})"
                        );
                        verified += 1;
                    }
                    Err(StorageError::TransactionCanceled(_)) => {}
                    Err(other) => {
                        panic!("unexpected TransactGetItems error (HTTP 500): {other:?}")
                    }
                }
                reads += 1;
            }
            verified
        }));
    }

    for h in writer_handles {
        h.await.unwrap();
    }
    done.store(true, std::sync::atomic::Ordering::Release);
    let mut total_verified = 0usize;
    for h in reader_handles {
        total_verified += h.await.unwrap();
    }
    assert!(total_verified > 0);
}

// -----------------------------------------------------------------------------
// Test 17: Contiguous Per-Shard Stream Slots, Concurrent Multi-Caller Dedup,
//          Phantom Guard & Live Tailing Contention
// -----------------------------------------------------------------------------
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_streams_contiguous_slots_concurrent_dedup_phantom_and_contention() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let table_name = unique_name("tbl_stream_slots");
    let desc = ctx
        .engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: table_name.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".to_string(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".to_string(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                stream_specification: Some(StreamSpecification {
                    stream_enabled: true,
                    stream_view_type: Some(StreamViewType::NewAndOldImages),
                }),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    let stream_arn = desc.latest_stream_arn.clone().unwrap();
    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let capture = StreamCapture {
        view_type: StreamViewType::NewAndOldImages,
        user_identity: None,
        region: Arc::from(ctx.engine.region()),
    };
    let empty_maps = ExpressionMaps::default();

    // Find two distinct keys mapping onto the EXACT same stream shard (`SHARDS_PER_STREAM = 4`)
    let target_shard = ctx
        .engine
        .assign_shard(&ctx.account_id, &table_name, "shard_probe_0")
        .await
        .unwrap();
    let mut second_pk = String::new();
    for i in 1..200u32 {
        let cand = format!("shard_probe_{i}");
        if ctx
            .engine
            .assign_shard(&ctx.account_id, &table_name, &cand)
            .await
            .unwrap()
            == target_shard
        {
            second_pk = cand;
            break;
        }
    }
    assert!(!second_pk.is_empty(), "must find second key on same shard");

    // --- Part A: Out-of-order Phase 2 persistence on same shard must NEVER skip earlier commit ---
    let txn1_id = ctx
        .engine
        .debug_fenced_put_commit_only(
            &key_info,
            s_item(&[("pk", "shard_probe_0"), ("v", "first_commit")]),
            Some(&capture),
        )
        .await
        .unwrap();

    ctx.engine
        .put_item(
            &key_info,
            s_item(&[("pk", &second_pk), ("v", "second_commit")]),
            false,
            None,
            &empty_maps,
            Some(&capture),
        )
        .await
        .unwrap();

    let (batch1, after_seq) = ctx
        .engine
        .get_stream_records(&ctx.account_id, &stream_arn, &target_shard, None, 10)
        .await
        .unwrap();
    assert_eq!(batch1.len(), 1);
    assert_eq!(
        batch1[0].dynamodb.keys.get("pk"),
        Some(&AttributeValue::S(second_pk.clone()))
    );
    let cursor1 = after_seq.expect("cursor after second_commit");

    let coord = extenddb_storage_bigtable::transact::TxnCoordinator::new(
        ctx.engine.client_ref(),
        Duration::from_secs(60),
    );
    let txn1_state = coord.get_state(&txn1_id).await.unwrap().unwrap();
    ctx.engine
        .roll_forward(&txn1_id, &txn1_state)
        .await
        .unwrap();

    let (batch2, cursor2) = ctx
        .engine
        .get_stream_records(
            &ctx.account_id,
            &stream_arn,
            &target_shard,
            Some(&cursor1),
            10,
        )
        .await
        .unwrap();
    assert_eq!(
        batch2.len(),
        1,
        "delayed Phase 2 stream record on same shard must NOT be skipped after consumer cursor advances"
    );
    assert_eq!(
        batch2[0].dynamodb.keys.get("pk"),
        Some(&AttributeValue::S("shard_probe_0".into()))
    );
    assert!(batch2[0].dynamodb.sequence_number > cursor1);
    let cursor2 = cursor2.expect("cursor after recovered first_commit");

    // --- Part B: 12 concurrent callers racing `streams::write_record_ordered`
    //     on SEPARATE client connections with the SAME `event_id` MUST emit AT MOST ONCE!
    let shared_dedup_rec = extenddb_storage_bigtable::streams::build_record(
        desc.stream_specification.as_ref(),
        Some(&capture),
        &key_info.key_schema,
        None,
        Some(&s_item(&[("pk", "shard_probe_0"), ("v", "dedup_once")])),
        extenddb_storage_bigtable::streams::UNASSIGNED_SEQUENCE_NUMBER,
        ctx.engine.region(),
    )
    .unwrap();
    let expected_event_id = shared_dedup_rec.event_id.clone();
    let mut dedup_handles = Vec::new();
    for _ in 0..12usize {
        let cat_client = ctx.client.clone();
        let sh = target_shard.clone();
        let rec = shared_dedup_rec.clone();
        dedup_handles.push(tokio::spawn(async move {
            let cat = extenddb_storage_bigtable::catalog::Catalog::new(&cat_client);
            extenddb_storage_bigtable::streams::write_record_ordered(
                &cat,
                &sh,
                &rec,
                Some("dedup-op-0"),
            )
            .await
        }));
    }
    for h in dedup_handles {
        h.await
            .unwrap()
            .expect("concurrent write_record_ordered dedup");
    }
    let (dedup_batch, cursor3) = ctx
        .engine
        .get_stream_records(
            &ctx.account_id,
            &stream_arn,
            &target_shard,
            Some(&cursor2),
            20,
        )
        .await
        .unwrap();
    assert_eq!(
        dedup_batch.len(),
        1,
        "concurrent write_record_ordered with identical event_id/dedup_key must emit exactly 1 stream slot"
    );
    assert_eq!(dedup_batch[0].event_id, expected_event_id);
    let cursor3 = cursor3.expect("cursor after dedup_once");

    // --- Part C: Superseded `roll_forward` must emit ZERO phantom stream records ---
    let data_table = ctx.engine.data_table_for(&key_info).await.unwrap();
    let sup_key = s_item(&[("pk", "shard_probe_0")]);
    let sup_part = extenddb_storage_bigtable::transact::ParticipantRow {
        data_table,
        row_key: extenddb_storage_bigtable::data::encoding::row_key::encode_key(
            &sup_key,
            &key_info.key_schema,
        )
        .unwrap(),
    };
    let phantom_rec = extenddb_storage_bigtable::streams::build_record(
        desc.stream_specification.as_ref(),
        Some(&capture),
        &key_info.key_schema,
        None,
        Some(&s_item(&[("pk", "shard_probe_0"), ("v", "phantom")])),
        extenddb_storage_bigtable::streams::UNASSIGNED_SEQUENCE_NUMBER,
        ctx.engine.region(),
    )
    .unwrap();
    let superseded_state = extenddb_storage_bigtable::transact::TxnState {
        state: "COMMITTED".into(),
        state_ts_micros: 1_000_000,
        started_at: Some(900_000),
        open_nonce: None,
        participants: Some(vec![sup_part.clone()]),
        mutations: Some(vec![
            extenddb_storage_bigtable::transact::ParticipantMutation {
                participant: sup_part.clone(),
                payload: extenddb_storage_bigtable::transact::TxnOpPayload::Put {
                    item: s_item(&[("pk", "shard_probe_0"), ("v", "phantom")]),
                },
                expected_version: None,
                row_existed: false,
                new_version: Some(1), // strictly older than live OCC version!
            },
        ]),
        stream_records: Some(vec![extenddb_storage_bigtable::transact::TxnStreamRecord {
            stream_arn: stream_arn.clone(),
            shard_id: target_shard.clone(),
            record: phantom_rec,
            participant: Some(sup_part),
            dedup_key: Some("txn-superseded-phantom:0".into()),
            created_at_ms: None,
        }]),
        ttl_mutations: None,
        token_meta: None,
        base_guard: None,
    };
    ctx.engine
        .roll_forward("txn-superseded-phantom", &superseded_state)
        .await
        .unwrap();
    let (phantom_check, _) = ctx
        .engine
        .get_stream_records(
            &ctx.account_id,
            &stream_arn,
            &target_shard,
            Some(&cursor3),
            10,
        )
        .await
        .unwrap();
    assert!(
        phantom_check.is_empty(),
        "superseded roll_forward must emit ZERO phantom stream records"
    );

    // --- Part D: 36-way concurrent single-item UpdateItem ADD on stream-enabled table
    //     WITH a live tailing consumer polling `get_stream_records` concurrently!
    let hot_key = s_item(&[("pk", "hot_stream_counter")]);
    let hot_shard = ctx
        .engine
        .assign_shard(&ctx.account_id, &table_name, "hot_stream_counter")
        .await
        .unwrap();
    let (_, pre_hot_cursor) = ctx
        .engine
        .get_stream_records(&ctx.account_id, &stream_arn, &hot_shard, None, 100)
        .await
        .unwrap();

    let writers_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let tail_eng = ctx.engine.clone();
    let tail_acct = ctx.account_id.clone();
    let tail_arn = stream_arn.clone();
    let tail_shard = hot_shard.clone();
    let tail_done = writers_done.clone();
    let tail_handle = tokio::spawn(async move {
        let mut cursor = pre_hot_cursor;
        let mut tailed = Vec::new();
        loop {
            let done_now = tail_done.load(std::sync::atomic::Ordering::Acquire);
            let (recs, next_cur) = tail_eng
                .get_stream_records(&tail_acct, &tail_arn, &tail_shard, cursor.as_deref(), 5)
                .await
                .unwrap();
            if !recs.is_empty() {
                cursor = next_cur;
                tailed.extend(recs);
            } else if done_now {
                break;
            } else {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        tailed
    });

    let mut handles = Vec::with_capacity(36);
    for _ in 0..36usize {
        let eng = ctx.engine.clone();
        let ki = key_info.clone();
        let hk = hot_key.clone();
        let cap = capture.clone();
        handles.push(tokio::spawn(async move {
            let acts = parse_upd("SET cnt = if_not_exists(cnt, :z) + :one");
            let mut maps = ExpressionMaps::default();
            maps.values.insert("z".into(), AttributeValue::N("0".into()));
            maps.values
                .insert("one".into(), AttributeValue::N("1".into()));
            eng.update_item(&ki, &hk, &acts, false, true, None, &maps, Some(&cap))
                .await
                .expect("unconditional single-item stream UpdateItem must not abort with TransactionConflict")
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    writers_done.store(true, std::sync::atomic::Ordering::Release);
    let tailed_hot_recs: Vec<_> = tail_handle
        .await
        .unwrap()
        .into_iter()
        .filter(|r| {
            r.dynamodb.keys.get("pk") == Some(&AttributeValue::S("hot_stream_counter".into()))
        })
        .collect();
    assert_eq!(
        tailed_hot_recs.len(),
        36,
        "live tailing consumer must observe all 36 stream events without skipping any sequence number"
    );
    for pair in tailed_hot_recs.windows(2) {
        assert!(
            pair[0].dynamodb.sequence_number < pair[1].dynamodb.sequence_number,
            "tailed sequence numbers must be strictly increasing"
        );
    }

    let final_hot = ctx
        .engine
        .get_item(&key_info, &hot_key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        final_hot.get("cnt"),
        Some(&AttributeValue::N("36".into())),
        "all 36 concurrent stream-enabled UpdateItem increments must apply with zero lost updates"
    );

    let disable_stream_in: extenddb_core::types::UpdateTableInput =
        serde_json::from_value(serde_json::json!({
            "TableName": table_name,
            "StreamSpecification": {
                "StreamEnabled": false
            }
        }))
        .unwrap();
    let disabled_desc = ctx
        .engine
        .update_table(&ctx.account_id, disable_stream_in)
        .await
        .expect("disable stream via UpdateTable");
    assert_eq!(
        disabled_desc
            .stream_specification
            .as_ref()
            .map(|s| s.stream_enabled),
        Some(false)
    );
}

// -----------------------------------------------------------------------------
// Test 18: `roll_forward` TTL Index Maintenance, `1000->future->1000` ABA,
//          Same-Second Fractional Restamping & Millisecond-Aligned Bounds
// -----------------------------------------------------------------------------
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_ttl_roll_forward_aba_same_second_fractional_and_millis_bounds() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let table_name = unique_name("tbl_ttl_roll_forward");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: table_name.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".to_string(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".to_string(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                stream_specification: Some(StreamSpecification {
                    stream_enabled: true,
                    stream_view_type: Some(StreamViewType::NewAndOldImages),
                }),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    ctx.engine
        .update_ttl(&ctx.account_id, &table_name, "ttl", true)
        .await
        .unwrap();
    ctx.engine
        .create_ttl_index(&ctx.account_id, &table_name, "ttl")
        .await
        .unwrap();
    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let capture = StreamCapture {
        view_type: StreamViewType::NewAndOldImages,
        user_identity: None,
        region: Arc::from(ctx.engine.region()),
    };
    let empty_maps = ExpressionMaps::default();

    // --- Part A: Crash right after `COMMITTED` on a TTL item (`ttl = 1000`),
    //             recover via `sweeper`, then run `ttl_worker::sweep_once`:
    //             `roll_forward` MUST populate `__extenddb_ttl_index__` so `ttl_worker` evicts it!
    let mut crashed_ttl_item = s_item(&[("pk", "ttl_crash_rec")]);
    crashed_ttl_item.insert("ttl".into(), AttributeValue::N("1000".into()));
    let _tid = ctx
        .engine
        .debug_fenced_put_commit_only(&key_info, crashed_ttl_item, Some(&capture))
        .await
        .unwrap();

    extenddb_storage_bigtable::sweeper::sweep_with_cutoff_override(&ctx.engine, Some(i64::MAX))
        .await
        .expect("sweeper roll-forward TTL item");
    let crash_key = s_item(&[("pk", "ttl_crash_rec")]);
    assert!(
        ctx.engine
            .get_item(&key_info, &crash_key)
            .await
            .unwrap()
            .is_some()
    );

    sweep_once(&ctx.engine).await.unwrap();
    assert!(
        ctx.engine
            .get_item(&key_info, &crash_key)
            .await
            .unwrap()
            .is_none(),
        "roll_forward must populate __extenddb_ttl_index__ so expired item is swept"
    );

    // --- Part B: `1000 -> 9999999999 -> 1000 -> 1000.5` ABA + same-second fractional restamping +
    //     millisecond-aligned (`% 1_000 == 0`) TTL index timestamps!
    let aba_key = s_item(&[("pk", "ttl_aba_item")]);
    for exp in ["1000", "9999999999", "1000", "1000.5"] {
        let mut it = aba_key.clone();
        it.insert("ttl".into(), AttributeValue::N(exp.into()));
        ctx.engine
            .put_item(&key_info, it, false, None, &empty_maps, None)
            .await
            .unwrap();
    }
    let data_table = ctx.engine.data_table_for(&key_info).await.unwrap();
    let base_ops = extenddb_storage_bigtable::data::item_ops::ItemOps::new(
        ctx.engine.client_ref(),
        &data_table,
        60,
    );
    let (_, Some(latest_ver)) = base_ops
        .get_with_version(&key_info, &aba_key)
        .await
        .unwrap()
    else {
        panic!("expected m:v on ttl_aba_item");
    };
    let enc_aba = extenddb_storage_bigtable::data::encoding::row_key::encode_key(
        &aba_key,
        &key_info.key_schema,
    )
    .unwrap();
    let aba_ttl_rk = extenddb_storage_bigtable::data::encoding::ttl_key::encode_ttl_key(
        &ctx.account_id,
        &table_name,
        Some(&key_info.table_id),
        &enc_aba,
        1000,
    );
    let ttl_rows = ctx
        .client
        .data()
        .read_rows(ReadRowsRequest {
            table_name: ctx.client.full_table_name(
                extenddb_storage_bigtable::data::encoding::ttl_key::TTL_INDEX_TABLE,
            ),
            rows_limit: 1,
            rows: Some(RowSet {
                row_keys: vec![aba_ttl_rk],
                row_ranges: vec![],
            }),
            ..ReadRowsRequest::default()
        })
        .await
        .unwrap();
    let (_, ttl_cells) = ttl_rows.into_iter().next().expect("ttl index row for 1000");
    assert!(!ttl_cells.is_empty());
    for c in &ttl_cells {
        assert_eq!(
            c.timestamp_micros % 1_000,
            0,
            "TTL index cell timestamp must be millisecond-aligned"
        );
    }
    assert_eq!(
        ttl_cells[0].timestamp_micros,
        (latest_ver * 1_000) as i64,
        "same-second fractional update (1000 -> 1000.5) must restamp TTL index cell to latest OCC version"
    );

    sweep_once(&ctx.engine).await.unwrap();
    assert!(
        ctx.engine
            .get_item(&key_info, &aba_key)
            .await
            .unwrap()
            .is_none(),
        "1000 -> future -> 1000 -> 1000.5 ABA item must be evicted by ttl_worker"
    );

    // Stale-900 index entry when live item has expired ttl = 1000 (!= 900):
    let mismatch_key = s_item(&[("pk", "ttl_mismatch_expired")]);
    let mut mismatch_item = mismatch_key.clone();
    mismatch_item.insert("ttl".into(), AttributeValue::N("1000".into()));
    ctx.engine
        .put_item(&key_info, mismatch_item, false, None, &empty_maps, None)
        .await
        .unwrap();
    let enc_mk = extenddb_storage_bigtable::data::encoding::row_key::encode_key(
        &mismatch_key,
        &key_info.key_schema,
    )
    .unwrap();
    let k1000 = extenddb_storage_bigtable::data::encoding::ttl_key::encode_ttl_key(
        &ctx.account_id,
        &table_name,
        Some(&key_info.table_id),
        &enc_mk,
        1000,
    );
    let k900 = extenddb_storage_bigtable::data::encoding::ttl_key::encode_ttl_key(
        &ctx.account_id,
        &table_name,
        Some(&key_info.table_id),
        &enc_mk,
        900,
    );
    ctx.client
        .data()
        .mutate_row(MutateRowRequest {
            table_name: ctx.client.full_table_name(
                extenddb_storage_bigtable::data::encoding::ttl_key::TTL_INDEX_TABLE,
            ),
            row_key: k1000,
            mutations: vec![Mutation {
                mutation: Some(mutation::Mutation::DeleteFromRow(
                    mutation::DeleteFromRow {},
                )),
            }],
            ..MutateRowRequest::default()
        })
        .await
        .unwrap();
    ctx.client
        .data()
        .mutate_row(MutateRowRequest {
            table_name: ctx.client.full_table_name(
                extenddb_storage_bigtable::data::encoding::ttl_key::TTL_INDEX_TABLE,
            ),
            row_key: k900,
            mutations: vec![Mutation {
                mutation: Some(mutation::Mutation::SetCell(mutation::SetCell {
                    family_name: "d".into(),
                    column_qualifier: Vec::new(),
                    timestamp_micros: 1_000_000,
                    value: Vec::new(),
                })),
            }],
            ..MutateRowRequest::default()
        })
        .await
        .unwrap();
    sweep_once(&ctx.engine).await.unwrap();
    assert!(
        ctx.engine
            .get_item(&key_info, &mismatch_key)
            .await
            .unwrap()
            .is_none(),
        "ttl_worker scanning expiry=900 must still evict live item with expired ttl=1000"
    );
}

// -----------------------------------------------------------------------------
// Test 19: `ClientRequestToken` 4 Vectors, Empty-Ops Replay, Reused-Token
//          `clear_intent_up_to`, Sorted Locking & CCF
// -----------------------------------------------------------------------------
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_idempotency_four_vectors_sorted_locking_and_ccf() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let table_name = unique_name("tbl_idem_locking");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: table_name.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".to_string(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".to_string(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let empty_maps = ExpressionMaps::default();

    // --- Part A: 8 simultaneous concurrent calls with identical ClientRequestToken ---
    let simul_key = s_item(&[("pk", "idem_simul_counter")]);
    let mut simul_handles = Vec::new();
    for _ in 0..8usize {
        let eng = ctx.engine.clone();
        let ki = key_info.clone();
        let acct = ctx.account_id.clone();
        let sk = simul_key.clone();
        simul_handles.push(tokio::spawn(async move {
            let acts = parse_upd("SET cnt = if_not_exists(cnt, :z) + :ten");
            let mut maps = ExpressionMaps::default();
            maps.values
                .insert("z".into(), AttributeValue::N("0".into()));
            maps.values
                .insert("ten".into(), AttributeValue::N("10".into()));
            let ops = [TransactWriteOp::Update {
                key_info: &ki,
                key: &sk,
                actions: &acts,
                condition: None,
                maps: &maps,
                return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                stream: None,
            }];
            let ikey = IdempotencyKey {
                account_id: &acct,
                token: "tok-simul-8way",
                fingerprint: "fp-simul-8way",
            };
            eng.transact_write_items(&ops, Some(ikey)).await
        }));
    }
    let mut ok_count = 0usize;
    let mut replay_count = 0usize;
    for h in simul_handles {
        match h.await.unwrap() {
            Ok(()) => ok_count += 1,
            Err(StorageError::IdempotentReplay) => replay_count += 1,
            other => panic!("unexpected concurrent token result: {other:?}"),
        }
    }
    assert_eq!(ok_count, 1, "exactly one leader must return Ok(())");
    assert_eq!(
        replay_count, 7,
        "all 7 followers must return Err(IdempotentReplay)"
    );
    let simul_item = ctx
        .engine
        .get_item(&key_info, &simul_key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        simul_item.get("cnt"),
        Some(&AttributeValue::N("10".into())),
        "concurrent token transaction must execute AT MOST ONCE"
    );

    // --- Part B: Crashed COMMITTED token txn before `idem:` exists:
    //                mismatched payload (including empty `&[]` ops!) returns IdempotentMismatch;
    //                matching payload returns IdempotentReplay (never Ok)!
    use sha2::{Digest, Sha256};
    let tok_b = "tok-crash-b";
    let derived_tid_b = {
        let mut hasher = Sha256::new();
        hasher.update(ctx.account_id.as_bytes());
        hasher.update(b":");
        hasher.update(tok_b.as_bytes());
        format!("{:x}", hasher.finalize())
    };
    let data_table = ctx.engine.data_table_for(&key_info).await.unwrap();
    let coord = extenddb_storage_bigtable::transact::TxnCoordinator::new(
        ctx.engine.client_ref(),
        Duration::from_secs(60),
    );
    let item_b = s_item(&[("pk", "idem_b_pk"), ("v", "from_b")]);
    let part_b = extenddb_storage_bigtable::transact::ParticipantRow {
        data_table: data_table.clone(),
        row_key: extenddb_storage_bigtable::data::encoding::row_key::encode_key(
            &item_b,
            &key_info.key_schema,
        )
        .unwrap(),
    };
    let tmeta_b = extenddb_storage_bigtable::transact::TxnTokenMeta {
        account_id: ctx.account_id.clone(),
        token: tok_b.to_string(),
        fingerprint: "fp-b-good".to_string(),
    };
    let (_, st_b) = coord
        .open_with_token(
            &derived_tid_b,
            std::slice::from_ref(&part_b),
            Some(&tmeta_b),
        )
        .await
        .unwrap();
    assert!(
        coord
            .place_intent(&derived_tid_b, st_b, &part_b)
            .await
            .unwrap()
    );
    let ver_b = extenddb_storage_bigtable::data::item_ops::next_occ_version(None);
    coord
        .try_commit_full(
            &derived_tid_b,
            st_b,
            &[extenddb_storage_bigtable::transact::ParticipantMutation {
                participant: part_b.clone(),
                payload: extenddb_storage_bigtable::transact::TxnOpPayload::Put {
                    item: item_b.clone(),
                },
                expected_version: None,
                row_existed: false,
                new_version: Some(ver_b),
            }],
            None,
            None,
        )
        .await
        .unwrap()
        .unwrap();

    // Empty-ops call with wrong fingerprint MUST still hit the COMMITTED coordinator row!
    let empty_mismatch_res = ctx
        .engine
        .transact_write_items(
            &[],
            Some(IdempotencyKey {
                account_id: &ctx.account_id,
                token: tok_b,
                fingerprint: "fp-b-empty-wrong",
            }),
        )
        .await;
    assert!(
        matches!(empty_mismatch_res, Err(StorageError::IdempotentMismatch)),
        "empty-ops mismatched payload against COMMITTED token txn must return IdempotentMismatch"
    );

    let replay_res = ctx
        .engine
        .transact_write_items(
            &[TransactWriteOp::Put {
                key_info: &key_info,
                item: &item_b,
                condition: None,
                maps: &empty_maps,
                return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                stream: None,
            }],
            Some(IdempotencyKey {
                account_id: &ctx.account_id,
                token: tok_b,
                fingerprint: "fp-b-good",
            }),
        )
        .await;
    assert!(
        matches!(replay_res, Err(StorageError::IdempotentReplay)),
        "matching replay must return IdempotentReplay, got {replay_res:?}"
    );

    // Verify `clear_intent_up_to` protects a newer reused-token intent timestamp from stale cleanup:
    assert!(
        coord
            .place_intent(&derived_tid_b, st_b, &part_b)
            .await
            .unwrap()
    );
    let snap_b = extenddb_storage_bigtable::data::item_ops::ItemOps::new(
        ctx.engine.client_ref(),
        &data_table,
        60,
    )
    .get_row_snapshot_by_raw_key(&part_b.row_key)
    .await
    .unwrap();
    let (_, newer_intent_ts) = snap_b
        .intents
        .iter()
        .find(|(t, _)| t == &derived_tid_b)
        .cloned()
        .expect("placed intent");
    coord
        .clear_intent_up_to(
            &derived_tid_b,
            &part_b,
            newer_intent_ts.saturating_sub(1_000),
        )
        .await
        .unwrap();
    let snap_after_stale_clear = extenddb_storage_bigtable::data::item_ops::ItemOps::new(
        ctx.engine.client_ref(),
        &data_table,
        60,
    )
    .get_row_snapshot_by_raw_key(&part_b.row_key)
    .await
    .unwrap();
    assert!(
        snap_after_stale_clear
            .intents
            .iter()
            .any(|(t, _)| t == &derived_tid_b),
        "clear_intent_up_to with older bound must NOT strip a newer reused-token intent"
    );
    coord
        .clear_intent_for_incarnation(&derived_tid_b, st_b, &part_b)
        .await
        .unwrap();

    // --- Part C & D: Sweeper persists `idem:` before dropping recovered token txn,
    //                      and expired (>600s) `applied_at` allows fresh execution!
    let tok_c = "tok-sweep-c";
    let derived_tid_c = {
        let mut hasher = Sha256::new();
        hasher.update(ctx.account_id.as_bytes());
        hasher.update(b":");
        hasher.update(tok_c.as_bytes());
        format!("{:x}", hasher.finalize())
    };
    let item_c = s_item(&[("pk", "idem_c_pk"), ("v", "from_sweep")]);
    let part_c = extenddb_storage_bigtable::transact::ParticipantRow {
        data_table,
        row_key: extenddb_storage_bigtable::data::encoding::row_key::encode_key(
            &item_c,
            &key_info.key_schema,
        )
        .unwrap(),
    };
    let tmeta_c = extenddb_storage_bigtable::transact::TxnTokenMeta {
        account_id: ctx.account_id.clone(),
        token: tok_c.to_string(),
        fingerprint: "fp-c-good".to_string(),
    };
    let (_, st_c) = coord
        .open_with_token(
            &derived_tid_c,
            std::slice::from_ref(&part_c),
            Some(&tmeta_c),
        )
        .await
        .unwrap();
    assert!(
        coord
            .place_intent(&derived_tid_c, st_c, &part_c)
            .await
            .unwrap()
    );
    let ver_c = extenddb_storage_bigtable::data::item_ops::next_occ_version(None);
    coord
        .try_commit_full(
            &derived_tid_c,
            st_c,
            &[extenddb_storage_bigtable::transact::ParticipantMutation {
                participant: part_c,
                payload: extenddb_storage_bigtable::transact::TxnOpPayload::Put {
                    item: item_c.clone(),
                },
                expected_version: None,
                row_existed: false,
                new_version: Some(ver_c),
            }],
            None,
            None,
        )
        .await
        .unwrap()
        .unwrap();

    extenddb_storage_bigtable::sweeper::sweep_with_cutoff_override(&ctx.engine, Some(i64::MAX))
        .await
        .expect("sweeper recovers token txn c");

    assert!(matches!(
        ctx.engine
            .transact_write_items(
                &[TransactWriteOp::Put {
                    key_info: &key_info,
                    item: &item_c,
                    condition: None,
                    maps: &empty_maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                    stream: None,
                }],
                Some(IdempotencyKey {
                    account_id: &ctx.account_id,
                    token: tok_c,
                    fingerprint: "fp-c-good",
                }),
            )
            .await,
        Err(StorageError::IdempotentReplay)
    ));

    let cat = extenddb_storage_bigtable::catalog::Catalog::new(ctx.engine.catalog_client_ref());
    let expired_idem_key =
        extenddb_storage_bigtable::catalog::keys::idempotency(&ctx.account_id, tok_c);
    cat.put(
        &expired_idem_key,
        &serde_json::json!({
            "fingerprint": "fp-c-good",
            "txn_id": derived_tid_c,
            "applied_at": time::OffsetDateTime::now_utc().unix_timestamp() - 605,
        }),
    )
    .await
    .unwrap();

    ctx.engine
        .transact_write_items(
            &[TransactWriteOp::Put {
                key_info: &key_info,
                item: &s_item(&[("pk", "idem_c_pk"), ("v", "reused_after_10m")]),
                condition: None,
                maps: &empty_maps,
                return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                stream: None,
            }],
            Some(IdempotencyKey {
                account_id: &ctx.account_id,
                token: tok_c,
                fingerprint: "fp-c-brand-new",
            }),
        )
        .await
        .expect("expired >10m idempotency record must allow token reuse");

    // --- Part E: Sorted [k1, k2] vs [k2, k1] locking & ReturnValuesOnConditionCheckFailure ---
    let k1 = s_item(&[("pk", "lock_k1")]);
    let k2 = s_item(&[("pk", "lock_k2")]);
    let mut lock_handles = Vec::new();
    for i in 0..10usize {
        let eng = ctx.engine.clone();
        let ki = key_info.clone();
        let (first, second) = if i % 2 == 0 {
            (k1.clone(), k2.clone())
        } else {
            (k2.clone(), k1.clone())
        };
        lock_handles.push(tokio::spawn(async move {
            let acts = parse_upd("SET c = if_not_exists(c, :z) + :one");
            let mut maps = ExpressionMaps::default();
            maps.values
                .insert("z".into(), AttributeValue::N("0".into()));
            maps.values
                .insert("one".into(), AttributeValue::N("1".into()));
            let ops = [
                TransactWriteOp::Update {
                    key_info: &ki,
                    key: &first,
                    actions: &acts,
                    condition: None,
                    maps: &maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                    stream: None,
                },
                TransactWriteOp::Update {
                    key_info: &ki,
                    key: &second,
                    actions: &acts,
                    condition: None,
                    maps: &maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                    stream: None,
                },
            ];
            eng.transact_write_items(&ops, None).await
        }));
    }
    let mut committed_pairs = 0i64;
    for h in lock_handles {
        match h.await.unwrap() {
            Ok(()) => committed_pairs += 1,
            Err(StorageError::TransactionCanceled(_)) => {}
            Err(other) => {
                panic!("2PC conflict must return TransactionCanceled, got {other:?}")
            }
        }
    }
    assert!(committed_pairs >= 1);
    let r1 = ctx.engine.get_item(&key_info, &k1).await.unwrap().unwrap();
    let r2 = ctx.engine.get_item(&key_info, &k2).await.unwrap().unwrap();
    assert_eq!(
        r1.get("c"),
        Some(&AttributeValue::N(committed_pairs.to_string()))
    );
    assert_eq!(
        r2.get("c"),
        Some(&AttributeValue::N(committed_pairs.to_string()))
    );

    let cond_fail = parse_cond("attribute_not_exists(pk)");
    for (rv_ccf, expect_some) in [
        (ReturnValuesOnConditionCheckFailure::None, false),
        (ReturnValuesOnConditionCheckFailure::AllOld, true),
    ] {
        let ops = [TransactWriteOp::Put {
            key_info: &key_info,
            item: &s_item(&[("pk", "lock_k1"), ("x", "nope")]),
            condition: Some(&cond_fail),
            maps: &empty_maps,
            return_values_on_ccf: rv_ccf,
            stream: None,
        }];
        match ctx.engine.transact_write_items(&ops, None).await {
            Err(StorageError::TransactionCanceled(reasons)) => {
                assert_eq!(
                    reasons[0].item.is_some(),
                    expect_some,
                    "ReturnValuesOnConditionCheckFailure={rv_ccf:?} item presence mismatch"
                );
            }
            other => panic!("expected TransactionCanceled, got {other:?}"),
        }
    }
}

// -----------------------------------------------------------------------------
// Test 20: GSI Version Guard, CREATING Read Refusal, Full `UpdateTable` GSI
//          Lifecycle, LSI `Scan` Sparse/Sort/Deleted-ESK/LEK & CAS RMW
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_gsi_version_guard_creating_refusal_update_table_lsi_scan_and_cas() {
    use extenddb_core::types::{
        CreateGsiAction, DeleteGsiAction, GlobalSecondaryIndexUpdate, LsiInput, Tag,
        UpdateGsiAction, UpdateTableInput, WarmThroughput,
    };
    use extenddb_storage::management_store::{MetricsFilter, MetricsRow, MetricsStore};
    use extenddb_storage_bigtable::catalog_store::BigtableCatalogStore;

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let table_name = unique_name("tbl_gsi_lsi_cas");
    let initial_desc = ctx
        .engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: table_name.clone(),
                key_schema: vec![
                    KeySchemaElement {
                        attribute_name: "pk".to_string(),
                        key_type: KeyType::Hash,
                    },
                    KeySchemaElement {
                        attribute_name: "sk".to_string(),
                        key_type: KeyType::Range,
                    },
                ],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".to_string(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "sk".to_string(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "score".to_string(),
                        attribute_type: ScalarAttributeType::N,
                    },
                ],
                local_secondary_indexes: Some(vec![LsiInput {
                    index_name: "by_score".to_string(),
                    key_schema: vec![
                        KeySchemaElement {
                            attribute_name: "pk".to_string(),
                            key_type: KeyType::Hash,
                        },
                        KeySchemaElement {
                            attribute_name: "score".to_string(),
                            key_type: KeyType::Range,
                        },
                    ],
                    projection: Projection {
                        projection_type: ProjectionType::All,
                        non_key_attributes: None,
                    },
                }]),
                billing_mode: Some(BillingMode::PayPerRequest),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .expect("create composite + LSI table");

    let base_ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let empty_maps = ExpressionMaps::default();

    // Insert 6 sparse rows WITHOUT `score` sorting BEFORE `"a"`..`"z"` in base `sk` order:
    for i in 0..6u32 {
        let mut it = s_item(&[("pk", "p1"), ("sk", &format!("00_sparse_{i}"))]);
        if i < 2 {
            it.insert("dept".into(), AttributeValue::S("eng".into()));
        }
        ctx.engine
            .put_item(&base_ki, it, false, None, &empty_maps, None)
            .await
            .unwrap();
    }
    // Insert 4 LSI-indexed rows whose `score` order INVERTS base `sk` order + ties on score=20:
    for (sk, score, dept) in [
        ("z", "10", "eng"),
        ("m2", "20", "eng"),
        ("m1", "20", "sales"),
        ("a", "30", "sales"),
    ] {
        let mut it = s_item(&[("pk", "p1"), ("sk", sk), ("dept", dept)]);
        it.insert("score".into(), AttributeValue::N(score.into()));
        ctx.engine
            .put_item(&base_ki, it, false, None, &empty_maps, None)
            .await
            .unwrap();
    }

    // --- Part A: LSI `Scan` with `limit = 2` when `key_info.key_schema` is overwritten
    //             by `extenddb-engine` to `lsi.key_schema`:
    let mut engine_lsi_ki = base_ki.clone();
    engine_lsi_ki.key_schema = base_ki.local_secondary_indexes[0].key_schema.clone();

    let (page1, lek1) = ctx
        .engine
        .scan(&engine_lsi_ki, Some(2), None, None, None, Some("by_score"))
        .await
        .unwrap();
    assert_eq!(
        page1.len(),
        2,
        "LSI Scan with Limit=2 must skip sparse rows BEFORE applying Limit"
    );
    assert_eq!(page1[0].get("sk"), Some(&AttributeValue::S("z".into())));
    assert_eq!(page1[1].get("sk"), Some(&AttributeValue::S("m1".into())));
    let lek1 = lek1.expect("LSI Scan page 1 must emit LastEvaluatedKey");
    assert!(
        lek1.contains_key("pk") && lek1.contains_key("sk") && lek1.contains_key("score"),
        "LSI Scan LastEvaluatedKey must include (pk, base_sk, lsi_sk), got {lek1:?}"
    );

    // Delete the `lek1` item ("m1") BEFORE calling page 2 to verify deleted-ESK resumption,
    // then re-insert it for subsequent GSI backfill assertions!
    let m1_base_key = s_item(&[("pk", "p1"), ("sk", "m1")]);
    ctx.engine
        .delete_item(&base_ki, &m1_base_key, false, None, &empty_maps, None)
        .await
        .unwrap();

    let (page2, lek2) = ctx
        .engine
        .scan(
            &engine_lsi_ki,
            Some(2),
            Some(&lek1),
            None,
            None,
            Some("by_score"),
        )
        .await
        .unwrap();
    assert_eq!(page2.len(), 2);
    assert_eq!(page2[0].get("sk"), Some(&AttributeValue::S("m2".into())));
    assert_eq!(page2[1].get("sk"), Some(&AttributeValue::S("a".into())));
    assert!(
        lek2.is_none(),
        "exact exhaustion after remaining LSI items must emit lek=None"
    );

    // Re-insert m1
    let mut m1_item = s_item(&[("pk", "p1"), ("sk", "m1"), ("dept", "sales")]);
    m1_item.insert("score".into(), AttributeValue::N("20".into()));
    ctx.engine
        .put_item(&base_ki, m1_item, false, None, &empty_maps, None)
        .await
        .unwrap();

    // --- Part B: `UpdateTable` GSI Create + backfill + TableClass + WarmThroughput ---
    let upd_desc = ctx
        .engine
        .update_table(
            &ctx.account_id,
            UpdateTableInput {
                table_name: table_name.clone(),
                billing_mode: None,
                table_throughput_mode: None,
                provisioned_throughput: None,
                deletion_protection_enabled: None,
                global_secondary_index_updates: Some(vec![GlobalSecondaryIndexUpdate {
                    create: Some(CreateGsiAction {
                        index_name: "by_dept".to_string(),
                        key_schema: vec![KeySchemaElement {
                            attribute_name: "dept".to_string(),
                            key_type: KeyType::Hash,
                        }],
                        projection: Projection {
                            projection_type: ProjectionType::All,
                            non_key_attributes: None,
                        },
                        provisioned_throughput: None,
                        warm_throughput: Some(WarmThroughput {
                            read_units_per_second: Some(15_000),
                            write_units_per_second: Some(5_000),
                        }),
                    }),
                    update: None,
                    delete: None,
                }]),
                attribute_definitions: Some(vec![AttributeDefinition {
                    attribute_name: "dept".to_string(),
                    attribute_type: ScalarAttributeType::S,
                }]),
                stream_specification: None,
                table_class: Some("STANDARD_INFREQUENT_ACCESS".to_string()),
                on_demand_throughput: None,
                vector_index_updates: None,
                warm_throughput: Some(WarmThroughput {
                    read_units_per_second: Some(20_000),
                    write_units_per_second: Some(8_000),
                }),
                sse_specification: None,
            },
        )
        .await
        .expect("UpdateTable GSI Create must succeed");

    assert_eq!(
        upd_desc.table_class_summary,
        Some(serde_json::json!({ "TableClass": "STANDARD_INFREQUENT_ACCESS" }))
    );
    assert_eq!(
        upd_desc
            .warm_throughput_record
            .as_ref()
            .and_then(|r| r.read_units_per_second),
        Some(20_000)
    );
    let gsis = upd_desc
        .global_secondary_indexes
        .as_ref()
        .expect("created GSI");
    assert_eq!(gsis.len(), 1);
    assert_eq!(gsis[0].index_name, "by_dept");
    assert_eq!(gsis[0].index_status, "ACTIVE");

    // Verify paginated GSI Query when `key_info.key_schema` is overwritten by `extenddb-engine`:
    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let mut engine_gsi_ki = key_info.clone();
    engine_gsi_ki.key_schema = gsis[0].key_schema.clone();
    let mut qmaps = ExpressionMaps::default();
    qmaps
        .values
        .insert("d".into(), AttributeValue::S("eng".into()));
    let kc = parse_kc("dept = :d");
    let (gsi_p1, gsi_lek1) = ctx
        .engine
        .query(
            &engine_gsi_ki,
            &kc,
            &qmaps,
            true,
            Some(2),
            None,
            Some("by_dept"),
        )
        .await
        .unwrap();
    assert_eq!(gsi_p1.len(), 2);
    let gsi_lek1 = gsi_lek1.expect("GSI LEK");
    assert!(
        gsi_lek1.contains_key("pk") && gsi_lek1.contains_key("sk") && gsi_lek1.contains_key("dept"),
        "GSI LastEvaluatedKey must include (pk, sk, dept): got {gsi_lek1:?}"
    );
    let (gsi_p2, gsi_lek2) = ctx
        .engine
        .query(
            &engine_gsi_ki,
            &kc,
            &qmaps,
            true,
            Some(5),
            Some(&gsi_lek1),
            Some("by_dept"),
        )
        .await
        .unwrap();
    assert_eq!(gsi_p2.len(), 2, "all 4 eng items must be backfilled");
    assert!(gsi_lek2.is_none());

    // While a GSI has `index_status == "CREATING"` in catalog,
    // `index_info`, `query`, and `scan` MUST reject reads with `IndexNotFound` until
    // reconciliation promotes it `"CREATING" -> "ACTIVE"`!
    let cat = extenddb_storage_bigtable::catalog::Catalog::new(ctx.engine.catalog_client_ref());
    let tbl_rk = extenddb_storage_bigtable::catalog::keys::table_meta(&ctx.account_id, &table_name);
    let mut raw_tbl = cat.get(&tbl_rk).await.unwrap().unwrap();
    let mut raw_desc: extenddb_core::types::TableDescription =
        serde_json::from_value(raw_tbl["description"].clone()).unwrap();
    raw_desc.global_secondary_indexes.as_mut().unwrap()[0].index_status = "CREATING".to_string();
    raw_tbl["description"] = serde_json::to_value(&raw_desc).unwrap();
    cat.put(&tbl_rk, &raw_tbl).await.unwrap();
    let fresh_eng = Arc::new(BigtableEngine::new(
        ctx.client.clone(),
        ctx.client.clone(),
        60,
    ));
    let fresh_ki = fresh_eng
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    assert!(matches!(
        fresh_eng
            .index_info(&ctx.account_id, &table_name, "by_dept")
            .await,
        Err(StorageError::IndexNotFound(_))
    ));
    assert!(matches!(
        fresh_eng
            .query(&fresh_ki, &kc, &qmaps, true, None, None, Some("by_dept"))
            .await,
        Err(StorageError::IndexNotFound(_))
    ));
    assert!(matches!(
        fresh_eng
            .scan(&fresh_ki, None, None, None, None, Some("by_dept"))
            .await,
        Err(StorageError::IndexNotFound(_))
    ));

    // Reconciler promotes `"CREATING" -> "ACTIVE"` via CAS once backfill completes cleanly!
    extenddb_storage_bigtable::gsi_worker::sweep_once(&fresh_eng)
        .await
        .expect("gsi_worker::sweep_once promotes CREATING -> ACTIVE");
    let promoted_ki = fresh_eng
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let (after_prom, _) = fresh_eng
        .query(&promoted_ki, &kc, &qmaps, true, None, None, Some("by_dept"))
        .await
        .expect("GSI query succeeds once promoted ACTIVE");
    assert_eq!(after_prom.len(), 4);

    // --- Part C: Delayed older version (`v1 < v2`) Put/Delete and orphan guard on GSI shadow ---
    let data_table = fresh_eng.data_table_for(&promoted_ki).await.unwrap();
    let shadow_table = lookup_gsi_shadow_table(
        fresh_eng.catalog_client_ref(),
        &ctx.account_id,
        &table_name,
        &data_table,
        "by_dept",
    )
    .await;
    let shadow_ops = extenddb_storage_bigtable::data::item_ops::ItemOps::new(
        fresh_eng.client_ref(),
        &shadow_table,
        60,
    );
    let target_shadow_item = &after_prom[0];
    let shadow_rk = extenddb_storage_bigtable::gsi::shadow_row_key_for_item(
        target_shadow_item,
        &gsis[0].key_schema,
        &promoted_ki.key_schema,
    )
    .unwrap()
    .unwrap();
    let mut stale_shadow_item = target_shadow_item.clone();
    stale_shadow_item.insert("corrupted".into(), AttributeValue::S("stale_v1".into()));
    assert!(
        !shadow_ops
            .put_shadow_versioned(&shadow_rk, &stale_shadow_item, 1)
            .await
            .unwrap(),
        "delayed older version Put on GSI shadow must be rejected"
    );
    assert!(
        !shadow_ops
            .delete_shadow_versioned(&shadow_rk, 1)
            .await
            .unwrap(),
        "delayed older version Delete on GSI shadow must be rejected"
    );

    // Seed an unversioned orphaned shadow row whose base row ("p_ghost", "sk_ghost") never existed,
    // verify `gsi_worker::sweep_once` cleans it via `delete_shadow_orphan_if_unchanged` (leaving a
    // monotonic `m:v` tombstone), and verify a delayed `put_shadow_versioned(..., 1)` is rejected!
    let ghost_item = s_item(&[("pk", "p_ghost"), ("sk", "sk_ghost"), ("dept", "eng")]);
    let ghost_shadow_rk = extenddb_storage_bigtable::gsi::shadow_row_key_for_item(
        &ghost_item,
        &gsis[0].key_schema,
        &promoted_ki.key_schema,
    )
    .unwrap()
    .unwrap();
    assert!(
        shadow_ops
            .put_shadow_versioned(&ghost_shadow_rk, &ghost_item, 5)
            .await
            .unwrap()
    );
    let mut raw_tbl_orphan = cat.get(&tbl_rk).await.unwrap().unwrap();
    let mut raw_desc_orphan: extenddb_core::types::TableDescription =
        serde_json::from_value(raw_tbl_orphan["description"].clone()).unwrap();
    raw_desc_orphan.global_secondary_indexes.as_mut().unwrap()[0].index_status =
        "CREATING".to_string();
    raw_tbl_orphan["description"] = serde_json::to_value(&raw_desc_orphan).unwrap();
    cat.put(&tbl_rk, &raw_tbl_orphan).await.unwrap();
    extenddb_storage_bigtable::gsi_worker::sweep_once(&fresh_eng)
        .await
        .expect("gsi_worker::sweep_once cleans orphaned shadow row during CREATING build");
    assert!(
        !shadow_ops
            .put_shadow_versioned(&ghost_shadow_rk, &ghost_item, 1)
            .await
            .unwrap(),
        "orphan cleanup must retain monotonic m:v tombstone rejecting delayed v1 Put"
    );
    let (post_orphan_eng, _) = fresh_eng
        .query(&promoted_ki, &kc, &qmaps, true, None, None, Some("by_dept"))
        .await
        .unwrap();
    assert_eq!(post_orphan_eng.len(), 4);

    // Update GSI WarmThroughput & Delete GSI via UpdateTable
    let upd_wt_desc = fresh_eng
        .update_table(
            &ctx.account_id,
            UpdateTableInput {
                table_name: table_name.clone(),
                billing_mode: None,
                table_throughput_mode: None,
                provisioned_throughput: None,
                deletion_protection_enabled: None,
                global_secondary_index_updates: Some(vec![GlobalSecondaryIndexUpdate {
                    create: None,
                    update: Some(UpdateGsiAction {
                        index_name: "by_dept".to_string(),
                        warm_throughput: Some(WarmThroughput {
                            read_units_per_second: Some(25_000),
                            write_units_per_second: None,
                        }),
                        provisioned_throughput: None,
                        on_demand_throughput: None,
                    }),
                    delete: None,
                }]),
                attribute_definitions: None,
                stream_specification: None,
                table_class: None,
                on_demand_throughput: None,
                vector_index_updates: None,
                warm_throughput: None,
                sse_specification: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        upd_wt_desc.global_secondary_indexes.as_ref().unwrap()[0]
            .warm_throughput_record
            .as_ref()
            .and_then(|r| r.read_units_per_second),
        Some(25_000)
    );

    let del_desc = fresh_eng
        .update_table(
            &ctx.account_id,
            UpdateTableInput {
                table_name: table_name.clone(),
                billing_mode: None,
                table_throughput_mode: None,
                provisioned_throughput: None,
                deletion_protection_enabled: None,
                global_secondary_index_updates: Some(vec![GlobalSecondaryIndexUpdate {
                    create: None,
                    update: None,
                    delete: Some(DeleteGsiAction {
                        index_name: "by_dept".to_string(),
                    }),
                }]),
                attribute_definitions: None,
                stream_specification: None,
                table_class: None,
                on_demand_throughput: None,
                vector_index_updates: None,
                warm_throughput: None,
                sse_specification: None,
            },
        )
        .await
        .unwrap();
    assert!(del_desc.global_secondary_indexes.is_none());
    assert!(
        !del_desc
            .attribute_definitions
            .iter()
            .any(|a| a.attribute_name == "dept"),
        "deleting GSI must prune orphaned dept AttributeDefinition"
    );

    // --- Part D: Concurrent CAS `MetricsStore::insert_metrics` (20-way) & `tag_resource` (16-way) ---
    let cat_store = Arc::new(BigtableCatalogStore::new(ctx.client.clone(), None));
    let bucket_ts = time::OffsetDateTime::from_unix_timestamp(1_750_000_020).unwrap();
    let mut m_handles = Vec::new();
    for _ in 0..20usize {
        let cs = cat_store.clone();
        let acct = ctx.account_id.clone();
        let tbl = table_name.clone();
        m_handles.push(tokio::spawn(async move {
            cs.insert_metrics(&[MetricsRow {
                bucket: bucket_ts,
                account_id: Some(acct),
                metric: "SuccessfulRequestLatency".into(),
                table_name: Some(tbl),
                index_name: None,
                operation: Some("PutItem".into()),
                sum: 1.5,
                count: 1,
                min: 1.5,
                max: 1.5,
            }])
            .await
            .unwrap();
        }));
    }
    for h in m_handles {
        h.await.unwrap();
    }
    let queried_metrics = cat_store
        .query_metrics(
            time::OffsetDateTime::from_unix_timestamp(1_750_000_019).unwrap(),
            time::OffsetDateTime::from_unix_timestamp(1_750_000_021).unwrap(),
            &MetricsFilter {
                account_id: Some(ctx.account_id.clone()),
                table_name: Some(table_name.clone()),
                metric: Some("SuccessfulRequestLatency".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(queried_metrics.len(), 1);
    assert_eq!(
        queried_metrics[0].count, 20,
        "concurrent MetricsStore::insert_metrics must accumulate all 20 increments via CAS"
    );
    assert!((queried_metrics[0].sum - 30.0).abs() < 1e-6);

    let mut t_handles = Vec::new();
    for i in 0..16usize {
        let eng = fresh_eng.clone();
        let arn = initial_desc.table_arn.clone();
        t_handles.push(tokio::spawn(async move {
            eng.tag_resource(
                &arn,
                &[Tag {
                    key: format!("k_{i}"),
                    value: format!("v_{i}"),
                }],
            )
            .await
            .unwrap();
        }));
    }
    for h in t_handles {
        h.await.unwrap();
    }
    let tags = fresh_eng.list_tags(&initial_desc.table_arn).await.unwrap();
    assert_eq!(
        tags.len(),
        16,
        "concurrent tag_resource calls must preserve all 16 tags via CAS"
    );
}

// -----------------------------------------------------------------------------
// Test 21: Multi-Attribute GSI Keys, Base SK Prefix Bounds, LSI Projections,
//          TWI Key-Fault Precedence, Update Item-Size Limits & DDL Defaults
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_conformance_multipart_gsi_base_sk_bounds_lsi_projection_billing_size_and_txn_precedence()
 {
    use extenddb_core::types::{
        CreateGsiAction, GlobalSecondaryIndexUpdate, LsiInput, ProvisionedThroughput,
        UpdateTableInput, WarmThroughput,
    };
    use extenddb_storage::management_store::{ManagementStore, OpError, SettingsStore};
    use extenddb_storage::secret_keys::{CATALOG_KEY_SETTING, SecretKeys};
    use extenddb_storage_bigtable::BigtableCatalogStore;

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    // 1. SettingsStore exposes `catalog_version`, IAM access keys use `AKIAEXTENDDB`
    //    / `extenddb` prefixes, and deleting an account with tables returns the
    //    reference HasDependents message.
    let cat_store = BigtableCatalogStore::new(ctx.client.clone(), None);
    let cat_ver = cat_store
        .get_setting("catalog_version")
        .await
        .expect("get catalog_version");
    assert_eq!(cat_ver, Some(MigrationId::LATEST.number().to_string()));
    let all_settings = cat_store.list_settings().await.expect("list_settings");
    assert!(all_settings.iter().any(|(k, v)| {
        k == "catalog_version" && v == &MigrationId::LATEST.number().to_string()
    }));

    let enc_b64 = cat_store
        .get_setting(CATALOG_KEY_SETTING)
        .await
        .unwrap()
        .expect("encryption_key");
    let secret_keys = Arc::new(SecretKeys::catalog_key(&enc_b64).unwrap());
    let mgmt = BigtableCatalogStore::new(ctx.client.clone(), Some(secret_keys));
    mgmt.create_account(&ctx.account_id, "conf-acct")
        .await
        .unwrap();
    mgmt.create_user(&ctx.account_id, "ak_user", Some("hash"))
        .await
        .unwrap();
    let ak = mgmt
        .create_access_key(&ctx.account_id, "ak_user")
        .await
        .unwrap();
    assert!(
        ak.access_key_id.starts_with("AKIAEXTENDDB") && ak.access_key_id.len() == 20,
        "expected 20-char AKIAEXTENDDB key, got {}",
        ak.access_key_id
    );
    assert!(
        ak.secret_access_key.starts_with("extenddb") && ak.secret_access_key.len() == 40,
        "expected 40-char extenddb secret key, got len={}",
        ak.secret_access_key.len()
    );

    // 2. CreateTable with billing_mode=None defaults to PROVISIONED (omits
    //    BillingModeSummary) and honors `control_plane_delay_seconds`.
    cat_store
        .set_setting("control_plane_delay_seconds", "10.0")
        .await
        .unwrap();
    let table_name = unique_name("tbl_multipart_conf");
    let created_desc = ctx
        .engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: table_name.clone(),
                key_schema: vec![
                    KeySchemaElement {
                        attribute_name: "pk".into(),
                        key_type: KeyType::Hash,
                    },
                    KeySchemaElement {
                        attribute_name: "sk".into(),
                        key_type: KeyType::Range,
                    },
                ],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "sk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "lsi_sk".into(),
                        attribute_type: ScalarAttributeType::N,
                    },
                    AttributeDefinition {
                        attribute_name: "h1".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "h2".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "r1".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "r2".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                ],
                provisioned_throughput: Some(ProvisionedThroughput {
                    read_capacity_units: 5,
                    write_capacity_units: 5,
                }),
                warm_throughput: Some(WarmThroughput {
                    read_units_per_second: Some(12_000),
                    write_units_per_second: Some(4_000),
                }),
                local_secondary_indexes: Some(vec![LsiInput {
                    index_name: "lsi_keys_only".into(),
                    key_schema: vec![
                        KeySchemaElement {
                            attribute_name: "pk".into(),
                            key_type: KeyType::Hash,
                        },
                        KeySchemaElement {
                            attribute_name: "lsi_sk".into(),
                            key_type: KeyType::Range,
                        },
                    ],
                    projection: Projection {
                        projection_type: ProjectionType::KeysOnly,
                        non_key_attributes: None,
                    },
                }]),
                global_secondary_indexes: Some(vec![GsiInput {
                    index_name: "multi_gsi".into(),
                    key_schema: vec![
                        KeySchemaElement {
                            attribute_name: "h1".into(),
                            key_type: KeyType::Hash,
                        },
                        KeySchemaElement {
                            attribute_name: "h2".into(),
                            key_type: KeyType::Hash,
                        },
                        KeySchemaElement {
                            attribute_name: "r1".into(),
                            key_type: KeyType::Range,
                        },
                        KeySchemaElement {
                            attribute_name: "r2".into(),
                            key_type: KeyType::Range,
                        },
                    ],
                    projection: Projection {
                        projection_type: ProjectionType::All,
                        non_key_attributes: None,
                    },
                    provisioned_throughput: Some(ProvisionedThroughput {
                        read_capacity_units: 5,
                        write_capacity_units: 5,
                    }),
                    warm_throughput: None,
                }]),
                billing_mode: None,
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .expect("create multi-attribute GSI + KEYS_ONLY LSI table");
    assert!(
        created_desc.billing_mode_summary.is_none(),
        "default PROVISIONED table must omit BillingModeSummary"
    );
    assert!(
        created_desc
            .warm_throughput_record
            .as_ref()
            .expect("warm throughput record")
            .updating_until
            > extenddb_core::types::epoch_seconds_now(),
        "WarmThroughput must remain UPDATING during control_plane_delay_seconds window"
    );

    let del_acct_err = mgmt
        .delete_account(&ctx.account_id)
        .await
        .expect_err("delete_account with active table must fail");
    assert!(matches!(
        del_acct_err,
        OpError::HasDependents(ref m)
            if m == "Cannot delete account with existing tables. Delete all tables first."
    ));

    // 3. Conflicting AttributeDefinition redeclaration on UpdateTable keeps stored type.
    let redecl_desc = ctx
        .engine
        .update_table(
            &ctx.account_id,
            UpdateTableInput {
                table_name: table_name.clone(),
                billing_mode: Some(BillingMode::PayPerRequest),
                table_throughput_mode: None,
                provisioned_throughput: None,
                deletion_protection_enabled: None,
                global_secondary_index_updates: Some(vec![GlobalSecondaryIndexUpdate {
                    create: Some(CreateGsiAction {
                        index_name: "extra_gsi".into(),
                        key_schema: vec![KeySchemaElement {
                            attribute_name: "extra_attr".into(),
                            key_type: KeyType::Hash,
                        }],
                        projection: Projection {
                            projection_type: ProjectionType::All,
                            non_key_attributes: None,
                        },
                        provisioned_throughput: None,
                        warm_throughput: None,
                    }),
                    update: None,
                    delete: None,
                }]),
                attribute_definitions: Some(vec![
                    AttributeDefinition {
                        attribute_name: "pk".into(),
                        attribute_type: ScalarAttributeType::N,
                    },
                    AttributeDefinition {
                        attribute_name: "extra_attr".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                ]),
                stream_specification: None,
                table_class: None,
                on_demand_throughput: None,
                vector_index_updates: None,
                warm_throughput: None,
                sse_specification: None,
            },
        )
        .await
        .expect("conflicting AttributeDefinition redeclaration must succeed");
    assert_eq!(
        redecl_desc
            .attribute_definitions
            .iter()
            .find(|a| a.attribute_name == "pk")
            .map(|a| a.attribute_type),
        Some(ScalarAttributeType::S)
    );
    let gsis = redecl_desc
        .global_secondary_indexes
        .as_ref()
        .expect("GSIs on PAY_PER_REQUEST table");
    assert_eq!(gsis.len(), 2);
    for g in gsis {
        let pt = g
            .provisioned_throughput
            .as_ref()
            .expect("PAY_PER_REQUEST GSI must still include zeroed ProvisionedThroughput");
        assert_eq!(pt.read_capacity_units, 0);
        assert_eq!(pt.write_capacity_units, 0);
    }

    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let empty_maps = ExpressionMaps::default();

    // 4. Base-table SK prefix isolation ("@", "A", "A\0", "AB", "B") + multi-attribute GSI + LSI.
    for (sk, r1, r2, lsi_n) in [
        ("@", "F", "live", "40"),
        ("A", "T", "live", "30"),
        ("A\x00", "T", "draft", "10"),
        ("AB", "F", "live", "20"),
        ("B", "T", "zzz", "50"),
    ] {
        let mut it = s_item(&[
            ("pk", "p1"),
            ("sk", sk),
            ("h1", "tenantA"),
            ("h2", "us"),
            ("r1", r1),
            ("r2", r2),
            ("secret_payload", "should_not_project_in_lsi"),
        ]);
        it.insert("lsi_sk".into(), AttributeValue::N(lsi_n.into()));
        ctx.engine
            .put_item(&key_info, it, false, None, &empty_maps, None)
            .await
            .unwrap();
    }
    ctx.engine
        .put_item(
            &key_info,
            s_item(&[
                ("pk", "p1"),
                ("sk", "s_sparse"),
                ("h1", "tenantA"),
                ("h2", "us"),
                ("r1", "T"),
            ]),
            false,
            None,
            &empty_maps,
            None,
        )
        .await
        .unwrap();

    let query_base_sks = |expr: &str, forward: bool| {
        let engine = ctx.engine.clone();
        let ki = key_info.clone();
        let expr = expr.to_owned();
        async move {
            let kc = parse_kc(&expr);
            let mut m = ExpressionMaps::default();
            m.values.insert("p".into(), AttributeValue::S("p1".into()));
            m.values.insert("v".into(), AttributeValue::S("A".into()));
            m.values.insert("lo".into(), AttributeValue::S("@".into()));
            let (items, _) = engine
                .query(&ki, &kc, &m, forward, None, None, None)
                .await
                .unwrap();
            items
                .into_iter()
                .map(|it| match it.get("sk") {
                    Some(AttributeValue::S(s)) => s.clone(),
                    other => panic!("unexpected sk {other:?}"),
                })
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(query_base_sks("pk = :p AND sk = :v", true).await, vec!["A"]);
    assert_eq!(
        query_base_sks("pk = :p AND sk <= :v", true).await,
        vec!["@", "A"]
    );
    assert_eq!(
        query_base_sks("pk = :p AND sk BETWEEN :lo AND :v", true).await,
        vec!["@", "A"]
    );
    assert_eq!(
        query_base_sks("pk = :p AND sk > :v", true).await,
        vec!["A\x00", "AB", "B", "s_sparse"]
    );
    assert_eq!(
        query_base_sks("pk = :p AND begins_with(sk, :v)", false).await,
        vec!["AB", "A\x00", "A"]
    );

    // Overlong (> 4096-byte) SK operand in KeyConditionExpression must clamp cleanly on cbtemulator.
    let overlong_kc = parse_kc("pk = :p AND sk < :overlong");
    let mut overlong_maps = ExpressionMaps::default();
    overlong_maps
        .values
        .insert("p".into(), AttributeValue::S("p1".into()));
    overlong_maps
        .values
        .insert("overlong".into(), AttributeValue::S("z".repeat(5000)));
    let (overlong_items, _) = ctx
        .engine
        .query(
            &key_info,
            &overlong_kc,
            &overlong_maps,
            true,
            None,
            None,
            None,
        )
        .await
        .expect("overlong SK bound must clamp cleanly without Bigtable 4KB error");
    assert_eq!(overlong_items.len(), 6);

    // The engine refuses a start key from another partition before storage runs
    // (`validate_query_start_key_bounds`), so storage has no check of its own.
    // It reads the start key only to narrow the range: a key before the
    // partition leaves the range as it is, a key after it leaves nothing, and
    // no row of another partition is returned either way.
    let earlier_partition_esk = s_item(&[("pk", "p0"), ("sk", "A")]);
    let (after_earlier, _) = ctx
        .engine
        .query(
            &key_info,
            &overlong_kc,
            &overlong_maps,
            true,
            None,
            Some(&earlier_partition_esk),
            None,
        )
        .await
        .expect("a start key before the partition narrows nothing");
    assert_eq!(after_earlier.len(), 6);
    assert!(
        after_earlier
            .iter()
            .all(|it| it.get("pk") == Some(&AttributeValue::S("p1".into())))
    );
    let later_partition_esk = s_item(&[("pk", "p2"), ("sk", "A")]);
    let (after_later, _) = ctx
        .engine
        .query(
            &key_info,
            &overlong_kc,
            &overlong_maps,
            true,
            None,
            Some(&later_partition_esk),
            None,
        )
        .await
        .expect("a start key after the partition leaves an empty range");
    assert!(after_later.is_empty());

    // Multi-HASH + multi-RANGE GSI query with aliased free-order clauses (without pre-resolving).
    let kc = parse_kc("#h2 = :h2 AND r1 = :r1 AND #h1 = :h1 AND r2 < :r2");
    let mut qmaps = ExpressionMaps::default();
    qmaps.names.insert("h1".into(), "h1".into());
    qmaps.names.insert("h2".into(), "h2".into());
    qmaps
        .values
        .insert("h1".into(), AttributeValue::S("tenantA".into()));
    qmaps
        .values
        .insert("h2".into(), AttributeValue::S("us".into()));
    qmaps
        .values
        .insert("r1".into(), AttributeValue::S("T".into()));
    qmaps
        .values
        .insert("r2".into(), AttributeValue::S("live".into()));
    let (gsi_items, _) = ctx
        .engine
        .query(&key_info, &kc, &qmaps, true, None, None, Some("multi_gsi"))
        .await
        .unwrap();
    assert_eq!(gsi_items.len(), 1);
    assert_eq!(
        gsi_items[0].get("sk"),
        Some(&AttributeValue::S("A\x00".into()))
    );

    // Invalid ExclusiveStartKey missing GSI key attributes or carrying extraneous attrs on GSI Query & Scan must fail Validation.
    let bad_gsi_esk = s_item(&[("pk", "p1"), ("sk", "A")]);
    let bad_esk_err = ctx
        .engine
        .query(
            &key_info,
            &kc,
            &qmaps,
            true,
            None,
            Some(&bad_gsi_esk),
            Some("multi_gsi"),
        )
        .await;
    assert!(matches!(bad_esk_err, Err(StorageError::Validation(_))));
    let mut extra_gsi_esk = s_item(&[
        ("pk", "p1"),
        ("sk", "A"),
        ("h1", "tenantA"),
        ("h2", "us"),
        ("r1", "T"),
        ("r2", "live"),
        ("unexpected", "attr"),
    ]);
    let bad_scan_esk_err = ctx
        .engine
        .scan(
            &key_info,
            None,
            Some(&extra_gsi_esk),
            None,
            None,
            Some("multi_gsi"),
        )
        .await;
    assert!(matches!(bad_scan_esk_err, Err(StorageError::Validation(_))));
    extra_gsi_esk.remove("unexpected");
    let (_, _) = ctx
        .engine
        .scan(
            &key_info,
            None,
            Some(&extra_gsi_esk),
            None,
            None,
            Some("multi_gsi"),
        )
        .await
        .expect("valid GSI ExclusiveStartKey on Scan must succeed");

    // 5. KEYS_ONLY LSI projection on paginated Query and Scan strips non-key attributes.
    let lsi_kc = parse_kc("pk = :p");
    let mut lsi_maps = ExpressionMaps::default();
    lsi_maps
        .values
        .insert("p".into(), AttributeValue::S("p1".into()));
    let (lsi_page1, lsi_lek1) = ctx
        .engine
        .query(
            &key_info,
            &lsi_kc,
            &lsi_maps,
            true,
            Some(2),
            None,
            Some("lsi_keys_only"),
        )
        .await
        .unwrap();
    assert_eq!(lsi_page1.len(), 2);
    assert!(lsi_lek1.is_some());
    let (lsi_page2, _) = ctx
        .engine
        .query(
            &key_info,
            &lsi_kc,
            &lsi_maps,
            true,
            Some(10),
            lsi_lek1.as_ref(),
            Some("lsi_keys_only"),
        )
        .await
        .unwrap();
    assert_eq!(lsi_page2.len(), 3);
    for it in lsi_page1.iter().chain(lsi_page2.iter()) {
        assert!(!it.contains_key("secret_payload"));
    }
    let (lsi_s_items, _) = ctx
        .engine
        .scan(&key_info, None, None, None, None, Some("lsi_keys_only"))
        .await
        .unwrap();
    assert_eq!(lsi_s_items.len(), 5);
    for it in &lsi_s_items {
        assert!(!it.contains_key("secret_payload"));
    }

    // 6. TransactWriteItems key-fault precedence & empty index key handling.
    let cond_never = parse_cond("attribute_not_exists(pk)");
    let valid_k0 = s_item(&[("pk", "p1"), ("sk", "A")]);
    let mut bad_k1 = Item::new();
    bad_k1.insert("pk".into(), AttributeValue::N("999".into()));
    bad_k1.insert("sk".into(), AttributeValue::S("AB".into()));
    let prec_res = ctx
        .engine
        .transact_write_items(
            &[
                TransactWriteOp::ConditionCheck {
                    key_info: &key_info,
                    key: &valid_k0,
                    condition: &cond_never,
                    maps: &empty_maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                },
                TransactWriteOp::Delete {
                    key_info: &key_info,
                    key: &bad_k1,
                    condition: None,
                    maps: &empty_maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                    stream: None,
                },
            ],
            None,
        )
        .await;
    match prec_res {
        Err(StorageError::TransactionCanceled(reasons)) => {
            assert_eq!(reasons.len(), 2);
            assert_eq!(reasons[0].code, "None");
            assert_eq!(reasons[1].code, "ValidationError");
        }
        other => panic!("expected TransactionCanceled with ValidationError, got {other:?}"),
    }

    let empty_idx_item = s_item(&[("pk", "p1"), ("sk", "s_empty"), ("h1", "")]);
    let empty_only_err = ctx
        .engine
        .transact_write_items(
            &[TransactWriteOp::Put {
                key_info: &key_info,
                item: &empty_idx_item,
                condition: None,
                maps: &empty_maps,
                return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                stream: None,
            }],
            None,
        )
        .await;
    assert!(matches!(empty_only_err, Err(StorageError::Validation(_))));

    // 7. max_item_size_bytes enforced on both UpdateItem and TransactWriteItems Update.
    let capped_engine = BigtableEngine::with_options(
        ctx.client.clone(),
        ctx.client.clone(),
        60,
        "us-east-1".into(),
        128,
    );
    let big_acts = parse_upd("SET big = :b");
    let mut big_maps = ExpressionMaps::default();
    big_maps
        .values
        .insert("b".into(), AttributeValue::S("x".repeat(256)));
    let upd_size_err = capped_engine
        .update_item(
            &key_info, &valid_k0, &big_acts, false, false, None, &big_maps, None,
        )
        .await;
    assert!(matches!(upd_size_err, Err(StorageError::Validation(_))));
    let twi_size_err = capped_engine
        .transact_write_items(
            &[TransactWriteOp::Update {
                key_info: &key_info,
                key: &valid_k0,
                actions: &big_acts,
                condition: None,
                maps: &big_maps,
                return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                stream: None,
            }],
            None,
        )
        .await;
    match twi_size_err {
        Err(StorageError::TransactionCanceled(reasons)) => {
            assert_eq!(reasons[0].code, "ValidationError");
        }
        other => panic!("expected TransactionCanceled ValidationError, got {other:?}"),
    }
}

#[test]
fn test_required_flag_parsing() {
    assert!(!is_required_flag_enabled(None));
    assert!(!is_required_flag_enabled(Some("")));
    assert!(!is_required_flag_enabled(Some("   ")));
    assert!(!is_required_flag_enabled(Some("0")));
    assert!(!is_required_flag_enabled(Some(" 0 ")));
    assert!(is_required_flag_enabled(Some("1")));
    assert!(is_required_flag_enabled(Some("true")));
    assert!(is_required_flag_enabled(Some("required")));
}

// -----------------------------------------------------------------------------
// Test 22: Exact Five-Item Base Sort-Key Range Bounds (`[a, ab, b, ba, c]`, #4)
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_exact_five_item_sort_key_bounds() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let table_name = unique_name("tbl_five_sk");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: table_name.clone(),
                key_schema: vec![
                    KeySchemaElement {
                        attribute_name: "pk".into(),
                        key_type: KeyType::Hash,
                    },
                    KeySchemaElement {
                        attribute_name: "sk".into(),
                        key_type: KeyType::Range,
                    },
                ],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "sk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                ],
                billing_mode: Some(BillingMode::PayPerRequest),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let empty_maps = ExpressionMaps::default();

    for sk in ["a", "ab", "b", "ba", "c"] {
        ctx.engine
            .put_item(
                &key_info,
                s_item(&[("pk", "p"), ("sk", sk)]),
                false,
                None,
                &empty_maps,
                None,
            )
            .await
            .unwrap();
    }
    ctx.engine
        .put_item(
            &key_info,
            s_item(&[("pk", "other_p"), ("sk", "ab")]),
            false,
            None,
            &empty_maps,
            None,
        )
        .await
        .unwrap();

    let run_q = |expr: &str, forward: bool| {
        let eng = ctx.engine.clone();
        let ki = key_info.clone();
        let expr = expr.to_owned();
        async move {
            let kc = parse_kc(&expr);
            let mut m = ExpressionMaps::default();
            m.values.insert("p".into(), AttributeValue::S("p".into()));
            m.values.insert("a".into(), AttributeValue::S("a".into()));
            m.values.insert("b".into(), AttributeValue::S("b".into()));
            let (items, lek) = eng
                .query(&ki, &kc, &m, forward, None, None, None)
                .await
                .unwrap();
            assert!(lek.is_none());
            items
                .into_iter()
                .map(|it| match it.get("sk") {
                    Some(AttributeValue::S(s)) => s.clone(),
                    other => panic!("expected S sk, got {other:?}"),
                })
                .collect::<Vec<_>>()
        }
    };

    assert_eq!(run_q("pk = :p AND sk = :a", true).await, vec!["a"]);
    assert_eq!(run_q("pk = :p AND sk = :a", false).await, vec!["a"]);
    assert_eq!(
        run_q("pk = :p AND sk <= :b", true).await,
        vec!["a", "ab", "b"]
    );
    assert_eq!(
        run_q("pk = :p AND sk <= :b", false).await,
        vec!["b", "ab", "a"]
    );
    assert_eq!(run_q("pk = :p AND sk < :b", true).await, vec!["a", "ab"]);
    assert_eq!(run_q("pk = :p AND sk > :b", true).await, vec!["ba", "c"]);
    assert_eq!(run_q("pk = :p AND sk > :b", false).await, vec!["c", "ba"]);
    assert_eq!(
        run_q("pk = :p AND sk >= :b", true).await,
        vec!["b", "ba", "c"]
    );
    assert_eq!(
        run_q("pk = :p AND sk BETWEEN :a AND :b", true).await,
        vec!["a", "ab", "b"]
    );
    assert_eq!(
        run_q("pk = :p AND sk BETWEEN :a AND :b", false).await,
        vec!["b", "ab", "a"]
    );
    assert_eq!(
        run_q("pk = :p AND begins_with(sk, :a)", true).await,
        vec!["a", "ab"]
    );
    assert_eq!(
        run_q("pk = :p AND begins_with(sk, :b)", true).await,
        vec!["b", "ba"]
    );
}

// -----------------------------------------------------------------------------
// Test 23: Digest-Bounded Large GSI Keys, Pre-Commit Validation & Same-Schema GSI (#5, #6)
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_gsi_large_keys_digest_and_same_key_schema_index_query() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    // Part A (#5): 2,048-byte pk + 1,024-byte sk + 2,048-byte gsi_pk + 1,024-byte gsi_sk
    let big_tbl = unique_name("tbl_big_gsi");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: big_tbl.clone(),
                key_schema: vec![
                    KeySchemaElement {
                        attribute_name: "pk".into(),
                        key_type: KeyType::Hash,
                    },
                    KeySchemaElement {
                        attribute_name: "sk".into(),
                        key_type: KeyType::Range,
                    },
                ],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "sk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "gpk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "gsk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                ],
                global_secondary_indexes: Some(vec![GsiInput {
                    index_name: "BigKeyGsi".into(),
                    key_schema: vec![
                        KeySchemaElement {
                            attribute_name: "gpk".into(),
                            key_type: KeyType::Hash,
                        },
                        KeySchemaElement {
                            attribute_name: "gsk".into(),
                            key_type: KeyType::Range,
                        },
                    ],
                    projection: Projection {
                        projection_type: ProjectionType::All,
                        non_key_attributes: None,
                    },
                    provisioned_throughput: None,
                    warm_throughput: None,
                }]),
                billing_mode: Some(BillingMode::PayPerRequest),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    let big_ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &big_tbl)
        .await
        .unwrap();
    let empty_maps = ExpressionMaps::default();

    let pk_2048 = "p".repeat(2048);
    let sk_1024 = "s".repeat(1024);
    let gpk_2048 = "g".repeat(2048);
    let gsk_1024 = "r".repeat(1024);
    let big_item = s_item(&[
        ("pk", &pk_2048),
        ("sk", &sk_1024),
        ("gpk", &gpk_2048),
        ("gsk", &gsk_1024),
        ("payload", "ok"),
    ]);
    ctx.engine
        .put_item(&big_ki, big_item, false, None, &empty_maps, None)
        .await
        .expect("max-length 6,144-byte combined keys must fit in digest-bounded GSI shadow key");

    let gsi_kc = parse_kc("gpk = :g AND gsk = :r");
    let mut gsi_maps = ExpressionMaps::default();
    gsi_maps
        .values
        .insert("g".into(), AttributeValue::S(gpk_2048.clone()));
    gsi_maps
        .values
        .insert("r".into(), AttributeValue::S(gsk_1024.clone()));
    let (found, _) = ctx
        .engine
        .query(
            &big_ki,
            &gsi_kc,
            &gsi_maps,
            true,
            None,
            None,
            Some("BigKeyGsi"),
        )
        .await
        .expect("query BigKeyGsi");
    assert_eq!(found.len(), 1);
    assert_eq!(
        found[0].get("pk"),
        Some(&AttributeValue::S(pk_2048.clone()))
    );

    let base_key = s_item(&[("pk", &pk_2048), ("sk", &sk_1024)]);
    ctx.engine
        .delete_item(&big_ki, &base_key, false, None, &empty_maps, None)
        .await
        .expect("delete max-length GSI item");
    let (after_del, _) = ctx
        .engine
        .query(
            &big_ki,
            &gsi_kc,
            &gsi_maps,
            true,
            None,
            None,
            Some("BigKeyGsi"),
        )
        .await
        .unwrap();
    assert!(after_del.is_empty());

    // Pre-commit shadow key validation (#5): 4x 1,024-byte NUL-escaped RANGE keys exceed 4,096 bytes
    // and must fail BEFORE base-table `put_cas` commits anything!
    let multi_r_tbl = unique_name("tbl_4range_precheck");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: multi_r_tbl.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".into(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "gh".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "r1".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "r2".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "r3".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "r4".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                ],
                global_secondary_indexes: Some(vec![GsiInput {
                    index_name: "FourRangeGsi".into(),
                    key_schema: vec![
                        KeySchemaElement {
                            attribute_name: "gh".into(),
                            key_type: KeyType::Hash,
                        },
                        KeySchemaElement {
                            attribute_name: "r1".into(),
                            key_type: KeyType::Range,
                        },
                        KeySchemaElement {
                            attribute_name: "r2".into(),
                            key_type: KeyType::Range,
                        },
                        KeySchemaElement {
                            attribute_name: "r3".into(),
                            key_type: KeyType::Range,
                        },
                        KeySchemaElement {
                            attribute_name: "r4".into(),
                            key_type: KeyType::Range,
                        },
                    ],
                    projection: Projection {
                        projection_type: ProjectionType::All,
                        non_key_attributes: None,
                    },
                    provisioned_throughput: None,
                    warm_throughput: None,
                }]),
                billing_mode: Some(BillingMode::PayPerRequest),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    let mr_ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &multi_r_tbl)
        .await
        .unwrap();
    let nul_1024 = "\0".repeat(1024);
    let overlong_shadow_item = s_item(&[
        ("pk", "must_not_store"),
        ("gh", "h"),
        ("r1", &nul_1024),
        ("r2", &nul_1024),
        ("r3", &nul_1024),
        ("r4", &nul_1024),
    ]);
    let pre_err = ctx
        .engine
        .put_item(&mr_ki, overlong_shadow_item, false, None, &empty_maps, None)
        .await;
    assert!(matches!(pre_err, Err(StorageError::Validation(_))));
    assert!(
        ctx.engine
            .get_item(&mr_ki, &s_item(&[("pk", "must_not_store")]))
            .await
            .unwrap()
            .is_none(),
        "shadow key validation failure must happen BEFORE base-table put_cas (#5)"
    );

    // Part B (#6): GSI whose key schema (pk S, sk N) equals the base table's key schema!
    let mirror_tbl = unique_name("tbl_mirror_gsi");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: mirror_tbl.clone(),
                key_schema: vec![
                    KeySchemaElement {
                        attribute_name: "pk".into(),
                        key_type: KeyType::Hash,
                    },
                    KeySchemaElement {
                        attribute_name: "sk".into(),
                        key_type: KeyType::Range,
                    },
                ],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "sk".into(),
                        attribute_type: ScalarAttributeType::N,
                    },
                ],
                global_secondary_indexes: Some(vec![GsiInput {
                    index_name: "MirrorIdx".into(),
                    key_schema: vec![
                        KeySchemaElement {
                            attribute_name: "pk".into(),
                            key_type: KeyType::Hash,
                        },
                        KeySchemaElement {
                            attribute_name: "sk".into(),
                            key_type: KeyType::Range,
                        },
                    ],
                    projection: Projection {
                        projection_type: ProjectionType::All,
                        non_key_attributes: None,
                    },
                    provisioned_throughput: None,
                    warm_throughput: None,
                }]),
                billing_mode: Some(BillingMode::PayPerRequest),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    let mirror_ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &mirror_tbl)
        .await
        .unwrap();
    for sk_n in ["5", "10"] {
        let mut it = s_item(&[("pk", "a")]);
        it.insert("sk".into(), AttributeValue::N(sk_n.into()));
        ctx.engine
            .put_item(&mirror_ki, it, false, None, &empty_maps, None)
            .await
            .unwrap();
    }
    let mirror_kc = parse_kc("pk = :p AND sk = :s");
    let mut mirror_maps = ExpressionMaps::default();
    mirror_maps
        .values
        .insert("p".into(), AttributeValue::S("a".into()));
    mirror_maps
        .values
        .insert("s".into(), AttributeValue::N("5".into()));
    let (mirror_res, _) = ctx
        .engine
        .query(
            &mirror_ki,
            &mirror_kc,
            &mirror_maps,
            true,
            None,
            None,
            Some("MirrorIdx"),
        )
        .await
        .expect("query GSI with identical key schema as base table (#6)");
    assert_eq!(mirror_res.len(), 1);
    assert_eq!(
        mirror_res[0].get("sk"),
        Some(&AttributeValue::N("5".into()))
    );
}

// -----------------------------------------------------------------------------
// Test 24: TTL Pre-Enable Backfill (`ENABLING -> ENABLED`), Due Entries Deleted
//          While DISABLED and Kept While ENABLING (#8)
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_ttl_backfill_preexisting_items_and_due_entries_while_disabled_or_enabling() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let table_name = unique_name("tbl_ttl_backfill");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: table_name.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".into(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".into(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    let key_info = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let empty_maps = ExpressionMaps::default();

    // 1. Write expired & future items BEFORE UpdateTimeToLive(Enabled=true)!
    let mut pre_exp = s_item(&[("pk", "written_before_ttl_enable")]);
    pre_exp.insert("exp".into(), AttributeValue::N("1000".into()));
    ctx.engine
        .put_item(&key_info, pre_exp, false, None, &empty_maps, None)
        .await
        .unwrap();
    let mut pre_live = s_item(&[("pk", "future_before_ttl_enable")]);
    pre_live.insert("exp".into(), AttributeValue::N("9999999999".into()));
    ctx.engine
        .put_item(&key_info, pre_live, false, None, &empty_maps, None)
        .await
        .unwrap();

    ctx.engine
        .update_ttl(&ctx.account_id, &table_name, "exp", true)
        .await
        .unwrap();
    assert_eq!(
        ctx.engine
            .describe_ttl(&ctx.account_id, &table_name)
            .await
            .unwrap()
            .time_to_live_status,
        TimeToLiveStatus::Enabling,
        "describe_ttl must report ENABLING until backfill finishes"
    );

    ctx.engine
        .create_ttl_index(&ctx.account_id, &table_name, "exp")
        .await
        .expect("backfill pre-existing TTL items");
    assert_eq!(
        ctx.engine
            .describe_ttl(&ctx.account_id, &table_name)
            .await
            .unwrap()
            .time_to_live_status,
        TimeToLiveStatus::Enabled
    );

    sweep_once(&ctx.engine).await.unwrap();
    assert!(
        ctx.engine
            .get_item(&key_info, &s_item(&[("pk", "written_before_ttl_enable")]))
            .await
            .unwrap()
            .is_none(),
        "item written before TTL was enabled must be indexed by create_ttl_index and deleted (#8)"
    );
    assert!(
        ctx.engine
            .get_item(&key_info, &s_item(&[("pk", "future_before_ttl_enable")]))
            .await
            .unwrap()
            .is_some()
    );

    // 2. Disable TTL and seed an item plus a due index entry. A TTL pass deletes
    //    the entry (a later enable indexes every item with a TTL value again, so
    //    the entry is not needed) and leaves the item alone.
    ctx.engine
        .update_ttl(&ctx.account_id, &table_name, "exp", false)
        .await
        .unwrap();
    ctx.engine
        .drop_ttl_index(&ctx.account_id, &table_name, "exp")
        .await
        .unwrap();

    let off_key = s_item(&[("pk", "due_while_ttl_off")]);
    let mut off_exp = off_key.clone();
    off_exp.insert("exp".into(), AttributeValue::N("1000".into()));
    ctx.engine
        .put_item(&key_info, off_exp, false, None, &empty_maps, None)
        .await
        .unwrap();
    let enc_off = extenddb_storage_bigtable::data::encoding::row_key::encode_key(
        &off_key,
        &key_info.key_schema,
    )
    .unwrap();
    let off_ttl_rk = extenddb_storage_bigtable::data::encoding::ttl_key::encode_ttl_key(
        &ctx.account_id,
        &table_name,
        Some(&key_info.table_id),
        &enc_off,
        1000,
    );
    let ttl_index_table = ctx
        .client
        .full_table_name(extenddb_storage_bigtable::data::encoding::ttl_key::TTL_INDEX_TABLE);
    let plant_due_entry = || async {
        ctx.client
            .data()
            .mutate_row(MutateRowRequest {
                table_name: ttl_index_table.clone(),
                row_key: off_ttl_rk.clone(),
                mutations: vec![Mutation {
                    mutation: Some(mutation::Mutation::SetCell(mutation::SetCell {
                        family_name: "d".into(),
                        column_qualifier: Vec::new(),
                        timestamp_micros:
                            extenddb_storage_bigtable::data::item_ops::now_millis_micros(),
                        value: Vec::new(),
                    })),
                }],
                ..MutateRowRequest::default()
            })
            .await
            .unwrap();
    };
    let due_entry_rows = || async {
        ctx.client
            .data()
            .read_rows(ReadRowsRequest {
                table_name: ttl_index_table.clone(),
                rows_limit: 1,
                rows: Some(RowSet {
                    row_keys: vec![off_ttl_rk.clone()],
                    row_ranges: vec![],
                }),
                ..ReadRowsRequest::default()
            })
            .await
            .unwrap()
            .len()
    };

    plant_due_entry().await;
    sweep_once(&ctx.engine).await.unwrap();
    assert_eq!(
        due_entry_rows().await,
        0,
        "the worker deletes a due index entry of a table whose TTL is DISABLED"
    );
    assert!(
        ctx.engine
            .get_item(&key_info, &off_key)
            .await
            .unwrap()
            .is_some(),
        "an item of a table whose TTL is DISABLED is never expired"
    );

    // 3. While an enable is ENABLING, a due entry is kept. Another holder has the
    //    backfill lease here, so the pass cannot finish the enable itself.
    let cat = extenddb_storage_bigtable::catalog::Catalog::new(ctx.engine.catalog_client_ref());
    let backfill_lock = format!("ttl_backfill:{}", key_info.table_id);
    assert!(
        cat.try_lock(&backfill_lock, "other-holder", Duration::from_secs(120))
            .await
            .unwrap()
    );
    ctx.engine
        .update_ttl(&ctx.account_id, &table_name, "exp", true)
        .await
        .unwrap();
    plant_due_entry().await;
    sweep_once(&ctx.engine).await.unwrap();
    assert_eq!(
        ctx.engine
            .describe_ttl(&ctx.account_id, &table_name)
            .await
            .unwrap()
            .time_to_live_status,
        TimeToLiveStatus::Enabling
    );
    assert_eq!(
        due_entry_rows().await,
        1,
        "the worker keeps a due index entry while TTL is ENABLING"
    );
    assert!(
        ctx.engine
            .get_item(&key_info, &off_key)
            .await
            .unwrap()
            .is_some()
    );

    // 4. Once the lease is free, a pass resumes the backfill, promotes the table
    //    to ENABLED and evicts the item that came due while TTL was off.
    cat.release_lock(&backfill_lock, "other-holder")
        .await
        .unwrap();
    sweep_once(&ctx.engine).await.unwrap();
    assert_eq!(
        ctx.engine
            .describe_ttl(&ctx.account_id, &table_name)
            .await
            .unwrap()
            .time_to_live_status,
        TimeToLiveStatus::Enabled
    );
    assert!(
        ctx.engine
            .get_item(&key_info, &off_key)
            .await
            .unwrap()
            .is_none(),
        "re-enabled TTL must evict item that came due while TTL was off (#8)"
    );
}

// -----------------------------------------------------------------------------
// Test 25: Deleted-Table Roll-Forward (#10), Post-Commit Side-Effect Replay (#7/#9),
//          Closed-Shard Stream Guard (#12) & Version-Only Tombstone GC (#24)
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_deleted_table_roll_forward_side_effects_closed_shard_and_tombstone_gc() {
    use extenddb_core::types::{DeleteTableInput, UpdateTableInput};

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let tbl_a = unique_name("tbl_rf_keep");
    let tbl_b = unique_name("tbl_rf_drop");
    for (name, with_gsi_stream) in [(&tbl_a, true), (&tbl_b, false)] {
        ctx.engine
            .create_table(
                &ctx.account_id,
                CreateTableInput {
                    table_name: name.clone(),
                    key_schema: vec![KeySchemaElement {
                        attribute_name: "pk".into(),
                        key_type: KeyType::Hash,
                    }],
                    attribute_definitions: if with_gsi_stream {
                        vec![
                            AttributeDefinition {
                                attribute_name: "pk".into(),
                                attribute_type: ScalarAttributeType::S,
                            },
                            AttributeDefinition {
                                attribute_name: "gpk".into(),
                                attribute_type: ScalarAttributeType::S,
                            },
                        ]
                    } else {
                        vec![AttributeDefinition {
                            attribute_name: "pk".into(),
                            attribute_type: ScalarAttributeType::S,
                        }]
                    },
                    global_secondary_indexes: with_gsi_stream.then(|| {
                        vec![GsiInput {
                            index_name: "ByGpk".into(),
                            key_schema: vec![KeySchemaElement {
                                attribute_name: "gpk".into(),
                                key_type: KeyType::Hash,
                            }],
                            projection: Projection {
                                projection_type: ProjectionType::All,
                                non_key_attributes: None,
                            },
                            provisioned_throughput: None,
                            warm_throughput: None,
                        }]
                    }),
                    stream_specification: with_gsi_stream.then_some(StreamSpecification {
                        stream_enabled: true,
                        stream_view_type: Some(StreamViewType::NewAndOldImages),
                    }),
                    billing_mode: Some(BillingMode::PayPerRequest),
                    deletion_protection_enabled: Some(false),
                    ..CreateTableInput::default()
                },
            )
            .await
            .unwrap();
    }

    let ki_a = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl_a)
        .await
        .unwrap();
    let ki_b = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl_b)
        .await
        .unwrap();
    let dt_a = ctx.engine.data_table_for(&ki_a).await.unwrap();
    let dt_b = ctx.engine.data_table_for(&ki_b).await.unwrap();
    let empty_maps = ExpressionMaps::default();

    // 1. (#10): Open & commit a 2-table transaction across tbl_a and tbl_b, then
    //    drop tbl_b BEFORE roll_forward: sweeper must succeed, materialize tbl_a,
    //    clear tbl_a's intent, and drop the coordinator row!
    let coord = extenddb_storage_bigtable::transact::TxnCoordinator::new(
        ctx.engine.client_ref(),
        Duration::from_secs(60),
    );
    let item_a = s_item(&[("pk", "survives_a"), ("v", "from_2pc")]);
    let item_b = s_item(&[("pk", "dropped_b"), ("v", "gone")]);
    let part_a = extenddb_storage_bigtable::transact::ParticipantRow {
        data_table: dt_a.clone(),
        row_key: extenddb_storage_bigtable::data::encoding::row_key::encode_key(
            &item_a,
            &ki_a.key_schema,
        )
        .unwrap(),
    };
    let part_b = extenddb_storage_bigtable::transact::ParticipantRow {
        data_table: dt_b.clone(),
        row_key: extenddb_storage_bigtable::data::encoding::row_key::encode_key(
            &item_b,
            &ki_b.key_schema,
        )
        .unwrap(),
    };
    let tid_drop = extenddb_storage_bigtable::transact::TxnCoordinator::new_txn_id();
    let (_, st_drop) = coord
        .open(&tid_drop, &[part_a.clone(), part_b.clone()])
        .await
        .unwrap();
    assert!(
        coord
            .place_intent_once(&tid_drop, st_drop, &part_a)
            .await
            .unwrap()
    );
    assert!(
        coord
            .place_intent_once(&tid_drop, st_drop, &part_b)
            .await
            .unwrap()
    );
    let ver_drop = extenddb_storage_bigtable::data::item_ops::next_occ_version(None);
    coord
        .try_commit_full(
            &tid_drop,
            st_drop,
            &[
                extenddb_storage_bigtable::transact::ParticipantMutation {
                    participant: part_a.clone(),
                    payload: extenddb_storage_bigtable::transact::TxnOpPayload::Put {
                        item: item_a.clone(),
                    },
                    expected_version: None,
                    row_existed: false,
                    new_version: Some(ver_drop),
                },
                extenddb_storage_bigtable::transact::ParticipantMutation {
                    participant: part_b.clone(),
                    payload: extenddb_storage_bigtable::transact::TxnOpPayload::Put {
                        item: item_b.clone(),
                    },
                    expected_version: None,
                    row_existed: false,
                    new_version: Some(ver_drop),
                },
            ],
            None,
            None,
        )
        .await
        .unwrap()
        .unwrap();

    ctx.engine
        .delete_table(
            &ctx.account_id,
            DeleteTableInput {
                table_name: tbl_b.clone(),
            },
        )
        .await
        .expect("delete tbl_b before roll_forward");

    let state_drop = coord.get_state(&tid_drop).await.unwrap().unwrap();
    ctx.engine
        .roll_forward(&tid_drop, &state_drop)
        .await
        .expect("roll_forward must treat NOT_FOUND on deleted tbl_b as completed (#10)");
    assert!(
        coord.get_state(&tid_drop).await.unwrap().is_none(),
        "coordinator row must be dropped after deleted-table roll_forward"
    );
    assert_eq!(
        ctx.engine
            .get_item(&ki_a, &s_item(&[("pk", "survives_a")]))
            .await
            .unwrap()
            .as_ref()
            .and_then(|i| i.get("v")),
        Some(&AttributeValue::S("from_2pc".into()))
    );

    // 2. (#7 & #9): Durable post-commit side-effect recovery (`write_committed_side_effects`)
    let gsi_shadow_tbl =
        lookup_gsi_shadow_table(&ctx.client, &ctx.account_id, &tbl_a, &dt_a, "ByGpk").await;
    let se_item = s_item(&[("pk", "se_row"), ("gpk", "se_grp")]);
    ctx.engine
        .put_item(&ki_a, se_item.clone(), false, None, &empty_maps, None)
        .await
        .unwrap();
    let gsi_schema = vec![KeySchemaElement {
        attribute_name: "gpk".into(),
        key_type: KeyType::Hash,
    }];
    let se_shadow_rk = extenddb_storage_bigtable::gsi::shadow_row_key_for_item(
        &se_item,
        &gsi_schema,
        &ki_a.key_schema,
    )
    .unwrap()
    .unwrap();
    // Simulate a failed shadow write wiped from shadow table, then enqueued via `post-*`:
    ctx.client
        .data()
        .mutate_row(MutateRowRequest {
            table_name: ctx.client.full_table_name(&gsi_shadow_tbl),
            row_key: se_shadow_rk.clone(),
            mutations: vec![Mutation {
                mutation: Some(mutation::Mutation::DeleteFromRow(
                    mutation::DeleteFromRow {},
                )),
            }],
            ..MutateRowRequest::default()
        })
        .await
        .unwrap();
    let post_id = format!("post-{}", Uuid::new_v4().simple());
    let recover_ver = extenddb_storage_bigtable::data::item_ops::next_occ_version(None) + 10;
    coord
        .write_committed_side_effects(
            &post_id,
            &[extenddb_storage_bigtable::transact::ParticipantMutation {
                participant: extenddb_storage_bigtable::transact::ParticipantRow {
                    data_table: gsi_shadow_tbl.clone(),
                    row_key: se_shadow_rk,
                },
                payload: extenddb_storage_bigtable::transact::TxnOpPayload::Put {
                    item: se_item.clone(),
                },
                expected_version: None,
                row_existed: false,
                new_version: Some(recover_ver),
            }],
            &[],
        )
        .await
        .expect("write_committed_side_effects");
    let post_state = coord.get_state(&post_id).await.unwrap().unwrap();
    ctx.engine
        .roll_forward(&post_id, &post_state)
        .await
        .expect("replay committed side-effect record");
    assert!(coord.get_state(&post_id).await.unwrap().is_none());
    let gsi_kc = parse_kc("gpk = :g");
    let mut gsi_maps = ExpressionMaps::default();
    gsi_maps
        .values
        .insert("g".into(), AttributeValue::S("se_grp".into()));
    let (se_found, _) = ctx
        .engine
        .query(&ki_a, &gsi_kc, &gsi_maps, true, None, None, Some("ByGpk"))
        .await
        .unwrap();
    assert_eq!(se_found.len(), 1);

    // 3. (#12): Disabling stream closes shards and `streams::write_record` refuses
    //    to append past `EndingSequenceNumber`!
    let desc_a = ctx
        .engine
        .describe_table(
            &ctx.account_id,
            DescribeTableInput {
                table_name: tbl_a.clone(),
            },
        )
        .await
        .unwrap();
    let stream_arn_a = desc_a.latest_stream_arn.clone().unwrap();
    let disable_in: UpdateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": tbl_a,
        "StreamSpecification": { "StreamEnabled": false }
    }))
    .unwrap();
    ctx.engine
        .update_table(&ctx.account_id, disable_in)
        .await
        .unwrap();
    let closed_sdesc = ctx
        .engine
        .describe_stream(
            &ctx.account_id,
            &DescribeStreamInput {
                stream_arn: stream_arn_a.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .unwrap();
    let closed_shard_id = closed_sdesc.shards[0].shard_id.clone();
    assert!(
        closed_sdesc.shards[0]
            .sequence_number_range
            .ending_sequence_number
            .is_some()
    );
    let before_closed_recs =
        read_all_stream_records(&ctx.engine, &ctx.account_id, &stream_arn_a, &closed_sdesc).await;
    let dummy_cap = StreamCapture {
        view_type: StreamViewType::NewImage,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };
    let late_rec = extenddb_storage_bigtable::streams::build_record(
        Some(&StreamSpecification {
            stream_enabled: true,
            stream_view_type: Some(StreamViewType::NewImage),
        }),
        Some(&dummy_cap),
        &ki_a.key_schema,
        None,
        Some(&s_item(&[("pk", "late_after_close")])),
        extenddb_storage_bigtable::streams::UNASSIGNED_SEQUENCE_NUMBER,
        "us-east-1",
    )
    .unwrap();
    let cat = extenddb_storage_bigtable::catalog::Catalog::new(ctx.engine.catalog_client_ref());
    let written_seq = extenddb_storage_bigtable::streams::write_record_ordered(
        &cat,
        &closed_shard_id,
        &late_rec,
        Some("late-closed-op"),
    )
    .await
    .expect("closed shard write must not error");
    assert!(
        written_seq.is_none(),
        "write_record_ordered must skip closed shards without writing past EndingSequenceNumber (#12)"
    );
    let after_closed_recs =
        read_all_stream_records(&ctx.engine, &ctx.account_id, &stream_arn_a, &closed_sdesc).await;
    assert_eq!(before_closed_recs.len(), after_closed_recs.len());

    // 4. (#24): Version-only `m:v` tombstone row reclamation after grace window!
    let tomb_key = s_item(&[("pk", "tomb_gc_target")]);
    ctx.engine
        .put_item(&ki_a, tomb_key.clone(), false, None, &empty_maps, None)
        .await
        .unwrap();
    ctx.engine
        .delete_item(&ki_a, &tomb_key, false, None, &empty_maps, None)
        .await
        .unwrap();
    let enc_tomb_rk =
        extenddb_storage_bigtable::data::encoding::row_key::encode_key(&tomb_key, &ki_a.key_schema)
            .unwrap();

    // Before grace window expires, `m:v` tombstone row remains:
    let before_gc = ctx
        .client
        .data()
        .read_rows(ReadRowsRequest {
            table_name: ctx.client.full_table_name(&dt_a),
            rows_limit: 1,
            rows: Some(RowSet {
                row_keys: vec![enc_tomb_rk.clone()],
                row_ranges: vec![],
            }),
            ..ReadRowsRequest::default()
        })
        .await
        .unwrap();
    assert_eq!(
        before_gc.len(),
        1,
        "version-only m:v tombstone must exist during grace window"
    );

    // Advance sweeper cutoff past the 5-minute grace window: physical row is reclaimed!
    #[cfg(feature = "test-hooks")]
    {
        extenddb_storage_bigtable::sweeper::sweep_with_cutoff_override(
            &ctx.engine,
            Some(i64::MAX / 2),
        )
        .await
        .expect("sweeper reclaims due version-only tombstones");
        let after_gc = ctx
            .client
            .data()
            .read_rows(ReadRowsRequest {
                table_name: ctx.client.full_table_name(&dt_a),
                rows_limit: 1,
                rows: Some(RowSet {
                    row_keys: vec![enc_tomb_rk],
                    row_ranges: vec![],
                }),
                ..ReadRowsRequest::default()
            })
            .await
            .unwrap();
        assert!(
            after_gc.is_empty(),
            "sweeper must reclaim version-only m:v row after grace window (#24)"
        );
        // Live row (`survives_a`) must remain completely intact!
        assert!(
            ctx.engine
                .get_item(&ki_a, &s_item(&[("pk", "survives_a")]))
                .await
                .unwrap()
                .is_some()
        );
    }
}

// -----------------------------------------------------------------------------
// Test 26: Foreign-Table Safe `drop_databases` (#14, #22), Migration Lock +
//          `ServingRegistration` Fencing (#17, #18), Backup Refusal (#31) &
//          Redacted Fail-Closed Auth (#32)
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_drop_databases_foreign_safety_migrations_fencing_backup_and_auth_redaction() {
    use extenddb_auth::CredentialStore;
    use extenddb_core::backup_format::BackupArn;
    use extenddb_core::types::LsiInput;
    use extenddb_storage::SnapshotEngine;
    use extenddb_storage::backup_catalog::{BackupCatalog, BackupKey};
    use extenddb_storage::hooks::ServingRegistrar;
    use extenddb_storage::management_store::{ManagementStore, SettingsStore};
    use extenddb_storage::migrations::MigrationError;
    use extenddb_storage::secret_keys::{CATALOG_KEY_SETTING, SecretKeys};
    use extenddb_storage_bigtable::migrations::Timing;

    let suffix = &Uuid::new_v4().to_string().replace('-', "")[..8];
    let mut cfg = BigtableStorageConfig {
        project_id: format!("iso-proj-{suffix}"),
        instance_id: format!("iso-inst-{suffix}"),
        ..BigtableStorageConfig::default()
    };
    let Some((host, client)) = resolve_reachable_emulator_host(&cfg).await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    cfg.emulator_host = Some(host);

    // 1. (#17 & #18): Uninitialized catalog refused at `register_and_check` and
    //    `Target::at`; `init_target` + `lock` writes `lock:catalog_migrations` on fresh
    //    catalog; `ServingRegistration` fences concurrent `lock` until released!
    let conn_str = cfg.connection_string();
    let uninit_check = extenddb_storage_bigtable::migrations::register_and_check(
        &conn_str,
        env!("CARGO_PKG_VERSION"),
        Timing::PRODUCTION,
    )
    .await;
    assert!(
        uninit_check.is_err(),
        "serve startup must refuse an uninitialized catalog (#17)"
    );
    let migrate_target = Target::at(conn_str.clone());
    assert!(matches!(
        BigtableCatalogMigrations
            .lock(&migrate_target, Duration::from_secs(2))
            .await,
        Err(MigrationError::Status(CatalogStatus::Uninitialized))
    ));

    let bootstrapper = BigtableBootstrapper::new(cfg.clone());
    let init_target = bootstrapper.init_target();
    let lock = BigtableCatalogMigrations
        .lock(&init_target, Duration::from_secs(5))
        .await
        .expect("lock fresh uninitialized catalog (#18)");
    let second_lock = BigtableCatalogMigrations
        .lock(&init_target, Duration::from_millis(150))
        .await;
    assert!(
        matches!(second_lock, Err(MigrationError::Locked(_))),
        "fresh catalog must hold lock:catalog_migrations row (#18)"
    );
    BigtableCatalogMigrations
        .run(&lock, env!("CARGO_PKG_VERSION"), RunKind::Create)
        .await
        .expect("run baseline migrations");
    BigtableCatalogMigrations.release(lock).await;

    bootstrapper.bootstrap_encryption_key().await.unwrap();
    bootstrapper.bootstrap_default_account().await.unwrap();
    bootstrapper.bootstrap_admin_user(None, None).await.unwrap();

    let serving_reg = extenddb_storage_bigtable::migrations::register_and_check(
        &conn_str,
        env!("CARGO_PKG_VERSION"),
        Timing::PRODUCTION,
    )
    .await
    .expect("register_and_check on current catalog (#17)");
    let fenced_lock = BigtableCatalogMigrations
        .lock(&migrate_target, Duration::from_millis(250))
        .await;
    assert!(
        matches!(fenced_lock, Err(MigrationError::Locked(_))),
        "migration lock must wait/fail while ServingRegistration is live (#18)"
    );
    ServingRegistrar::release(&serving_reg).await;

    let lock_after_dereg = BigtableCatalogMigrations
        .lock(&migrate_target, Duration::from_secs(5))
        .await
        .expect("migration lock succeeds once server deregisters");
    BigtableCatalogMigrations.release(lock_after_dereg).await;

    // 2. (#31 & #32): Backup refusal vs empty-catalog answers & redacted auth failure!
    let unkeyed = extenddb_storage_bigtable::BigtableCatalogStore::new(client.clone(), None);
    let default_acct = unkeyed
        .get_setting("default_account_id")
        .await
        .unwrap()
        .unwrap();
    let engine = BigtableEngine::new(client.clone(), client.clone(), 60);
    let tbl_name = unique_name("tbl_iso");
    engine
        .create_table(
            &default_acct,
            CreateTableInput {
                table_name: tbl_name.clone(),
                key_schema: vec![
                    KeySchemaElement {
                        attribute_name: "pk".into(),
                        key_type: KeyType::Hash,
                    },
                    KeySchemaElement {
                        attribute_name: "sk".into(),
                        key_type: KeyType::Range,
                    },
                ],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "sk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "gpk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "lsk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                ],
                global_secondary_indexes: Some(vec![GsiInput {
                    index_name: "IsoGsi".into(),
                    key_schema: vec![KeySchemaElement {
                        attribute_name: "gpk".into(),
                        key_type: KeyType::Hash,
                    }],
                    projection: Projection {
                        projection_type: ProjectionType::All,
                        non_key_attributes: None,
                    },
                    provisioned_throughput: None,
                    warm_throughput: None,
                }]),
                local_secondary_indexes: Some(vec![LsiInput {
                    index_name: "IsoLsi".into(),
                    key_schema: vec![
                        KeySchemaElement {
                            attribute_name: "pk".into(),
                            key_type: KeyType::Hash,
                        },
                        KeySchemaElement {
                            attribute_name: "lsk".into(),
                            key_type: KeyType::Range,
                        },
                    ],
                    projection: Projection {
                        projection_type: ProjectionType::All,
                        non_key_attributes: None,
                    },
                }]),
                billing_mode: Some(BillingMode::PayPerRequest),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();

    match engine.open_table_snapshot(&default_acct, &tbl_name).await {
        Err(StorageError::Unsupported(msg)) => {
            assert_eq!(msg, "CreateBackup is not supported by this storage backend");
        }
        other => panic!("expected CreateBackup Unsupported (#31), got {other:?}"),
    }
    let missing_arn = BackupArn::parse(&format!(
        "arn:aws:dynamodb:us-east-1:{default_acct}:table/{tbl_name}/backup/01700000000000-11223344"
    ))
    .unwrap();
    let del_missing = engine
        .start_backup_delete(&BackupKey::from_arn(&missing_arn))
        .await;
    assert!(
        matches!(del_missing, Err(StorageError::Validation(ref m)) if m.starts_with("Backup not found:")),
        "DeleteBackup on Bigtable must return Backup not found (#31), got {del_missing:?}"
    );

    let key_b64 = unkeyed
        .get_setting(CATALOG_KEY_SETTING)
        .await
        .unwrap()
        .unwrap();
    let secret_keys = Arc::new(SecretKeys::catalog_key(&key_b64).unwrap());
    let mgmt = extenddb_storage_bigtable::BigtableCatalogStore::new(
        client.clone(),
        Some(secret_keys.clone()),
    );
    mgmt.create_user(&default_acct, "tampered_user", None)
        .await
        .unwrap();
    let issued = mgmt
        .create_access_key(&default_acct, "tampered_user")
        .await
        .unwrap();
    let cat = extenddb_storage_bigtable::catalog::Catalog::new(&client);
    let ak_row_key = extenddb_storage_bigtable::catalog::keys::access_key(&issued.access_key_id);
    let mut ak_doc = cat.get(&ak_row_key).await.unwrap().unwrap();
    ak_doc["secret_key_encrypted_b64"] =
        serde_json::Value::String("dGhpcyBpcyBub3QgdmFsaWQgY2lwaGVydGV4dA==".into());
    cat.put(&ak_row_key, &ak_doc).await.unwrap();

    let cred_store =
        extenddb_storage_bigtable::BigtableCredentialStore::new(client.clone(), Some(secret_keys));
    let Err(auth_err) = cred_store.lookup_credential(&issued.access_key_id).await else {
        panic!("corrupted ciphertext must fail closed (#32)");
    };
    assert_eq!(auth_err.to_string(), "Internal error during authentication");
    assert!(
        !auth_err.to_string().contains(&issued.access_key_id),
        "auth error must not leak access_key_id (#32)"
    );

    // 3. (#14 & #22): Create a non-ExtendDB table `transactions_2024` (matching old `starts_with('t')`!)
    //    and verify `drop_databases` leaves `transactions_2024` and its row intact while deleting
    //    all ExtendDB system, base, GSI (`_g`), and LSI (`_l`) tables!
    let mut admin = AdminClient::connect(&client).await.unwrap();
    admin
        .create_table("transactions_2024", &[("cf", None)])
        .await
        .expect("create foreign table transactions_2024");
    client
        .data()
        .mutate_row(MutateRowRequest {
            table_name: client.full_table_name("transactions_2024"),
            row_key: b"foreign-row-1".to_vec(),
            mutations: vec![Mutation {
                mutation: Some(mutation::Mutation::SetCell(mutation::SetCell {
                    family_name: "cf".into(),
                    column_qualifier: b"q".to_vec(),
                    timestamp_micros: extenddb_storage_bigtable::data::item_ops::now_millis_micros(
                    ),
                    value: b"precious-user-data".to_vec(),
                })),
            }],
            ..MutateRowRequest::default()
        })
        .await
        .unwrap();

    bootstrapper
        .drop_databases(&cfg.instance_id)
        .await
        .expect("drop_databases");

    let remaining = admin.list_tables().await.unwrap();
    assert_eq!(
        remaining,
        vec!["transactions_2024".to_string()],
        "only foreign table transactions_2024 must remain (#14)"
    );
    let foreign_rows = client
        .data()
        .read_rows(ReadRowsRequest {
            table_name: client.full_table_name("transactions_2024"),
            rows_limit: 10,
            ..ReadRowsRequest::default()
        })
        .await
        .unwrap();
    assert_eq!(
        foreign_rows.len(),
        1,
        "foreign table data must be untouched"
    );
}

// -----------------------------------------------------------------------------
// Test 27: Multi-Frame >2 MiB Cell `ReadRowsAssembler` (#37) & >100k-Mutation
//          Chunked Base + `ALL` GSI Round-Trip (#19)
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_multi_frame_large_cell_assembler_and_chunked_100k_mutation_gsi_roundtrip() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    // 1. (#37): Write a 2.5 MiB cell + sibling cells directly on cbtemulator so
    //    `ReadRows` splits the cell across multiple ~1 MiB `ReadRowsResponse` frames,
    //    and verify `ReadRowsAssembler` reassembles the row byte-for-byte.
    let tbl_name = unique_name("tbl_chunked_100k");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: tbl_name.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".into(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "gpk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                ],
                global_secondary_indexes: Some(vec![GsiInput {
                    index_name: "AllProjGsi".into(),
                    key_schema: vec![KeySchemaElement {
                        attribute_name: "gpk".into(),
                        key_type: KeyType::Hash,
                    }],
                    projection: Projection {
                        projection_type: ProjectionType::All,
                        non_key_attributes: None,
                    },
                    provisioned_throughput: None,
                    warm_throughput: None,
                }]),
                billing_mode: Some(BillingMode::PayPerRequest),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl_name)
        .await
        .unwrap();
    let data_table = ctx.engine.data_table_for(&ki).await.unwrap();

    let large_payload: Vec<u8> = (0..5_500_000usize)
        .map(|i| ((i * 31 + 7) % 251) as u8)
        .collect();
    let raw_rk = b"__raw_multiframe_probe__".to_vec();
    let probe_ts = extenddb_storage_bigtable::data::item_ops::now_millis_micros();
    ctx.client
        .data()
        .mutate_row(MutateRowRequest {
            table_name: ctx.client.full_table_name(&data_table),
            row_key: raw_rk.clone(),
            mutations: vec![
                Mutation {
                    mutation: Some(mutation::Mutation::SetCell(mutation::SetCell {
                        family_name: "d".into(),
                        column_qualifier: b"big".to_vec(),
                        timestamp_micros: probe_ts,
                        value: large_payload.clone(),
                    })),
                },
                Mutation {
                    mutation: Some(mutation::Mutation::SetCell(mutation::SetCell {
                        family_name: "m".into(),
                        column_qualifier: b"v".to_vec(),
                        timestamp_micros: probe_ts,
                        value: 1u64.to_be_bytes().to_vec(),
                    })),
                },
            ],
            ..MutateRowRequest::default()
        })
        .await
        .expect("write 2.5 MiB cell");
    let assembled = ctx
        .client
        .data()
        .read_rows(ReadRowsRequest {
            table_name: ctx.client.full_table_name(&data_table),
            rows_limit: 1,
            rows: Some(RowSet {
                row_keys: vec![raw_rk.clone()],
                row_ranges: vec![],
            }),
            ..ReadRowsRequest::default()
        })
        .await
        .expect("read multi-frame 2.5 MiB cell");
    assert_eq!(assembled.len(), 1);
    let big_cell = assembled[0]
        .1
        .iter()
        .find(|c| c.family_name == "d" && c.qualifier == b"big")
        .expect("assembled d:big cell");
    assert_eq!(big_cell.value.len(), large_payload.len());
    assert_eq!(big_cell.value, large_payload);
    ctx.client
        .data()
        .mutate_row(MutateRowRequest {
            table_name: ctx.client.full_table_name(&data_table),
            row_key: raw_rk,
            mutations: vec![Mutation {
                mutation: Some(mutation::Mutation::DeleteFromRow(
                    mutation::DeleteFromRow {},
                )),
            }],
            ..MutateRowRequest::default()
        })
        .await
        .unwrap();

    // 2. (#19): Multi-chunk CAS + overflow `MutateRow` execution across `put_cas`,
    //    `put_shadow_versioned`, `delete_shadow_versioned`, and 2PC `apply_fenced_mutation`
    //    using task-local `with_max_mutations_per_rpc(200, ...)` (avoiding `cbtemulator`'s
    //    quadratic in-memory 100k-column slice shift while exercising 4-6 RPC chunks per write;
    //    `MAX_MUTATIONS_PER_RPC = 90_000` sizing on 165k mutations is verified in unit tests).
    #[cfg(feature = "test-hooks")]
    extenddb_storage_bigtable::data::item_ops::with_max_mutations_per_rpc(200, async {
        let empty_maps = ExpressionMaps::default();
        let mut wide_item = s_item(&[("pk", "wide_chunked"), ("gpk", "g_wide")]);
        for i in 0..650u32 {
            wide_item.insert(format!("a{i:04}"), AttributeValue::Bool(true));
        }
        ctx.engine
            .put_item(&ki, wide_item, false, None, &empty_maps, None)
            .await
            .expect("multi-chunk PutItem + ALL GSI must succeed (#19)");

        let fetched = ctx
            .engine
            .get_item(&ki, &s_item(&[("pk", "wide_chunked")]))
            .await
            .unwrap()
            .expect("chunked base item");
        assert_eq!(fetched.len(), 652);

        let gsi_kc = parse_kc("gpk = :g");
        let mut gsi_maps = ExpressionMaps::default();
        gsi_maps
            .values
            .insert("g".into(), AttributeValue::S("g_wide".into()));
        let (gsi_rows, _) = ctx
            .engine
            .query(
                &ki,
                &gsi_kc,
                &gsi_maps,
                true,
                None,
                None,
                Some("AllProjGsi"),
            )
            .await
            .expect("query multi-chunk ALL GSI shadow row");
        assert_eq!(gsi_rows.len(), 1);
        assert_eq!(gsi_rows[0].len(), 652);

        // Overwrite replacing `a0000..a0399` with `b0000..b0399` (>1,050 shadow mutations -> 6 RPC chunks!)
        let mut wide_item_v2 = s_item(&[("pk", "wide_chunked"), ("gpk", "g_wide")]);
        for i in 400..650u32 {
            wide_item_v2.insert(format!("a{i:04}"), AttributeValue::Bool(true));
        }
        for i in 0..400u32 {
            wide_item_v2.insert(format!("b{i:04}"), AttributeValue::Bool(false));
        }
        ctx.engine
            .transact_write_items(
                &[TransactWriteOp::Put {
                    key_info: &ki,
                    item: &wide_item_v2,
                    condition: None,
                    maps: &empty_maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                    stream: None,
                }],
                None,
            )
            .await
            .expect(
                "2PC TransactWriteItems multi-chunk apply_fenced_mutation + shadow update (#19)",
            );

        let (gsi_rows_v2, _) = ctx
            .engine
            .query(
                &ki,
                &gsi_kc,
                &gsi_maps,
                true,
                None,
                None,
                Some("AllProjGsi"),
            )
            .await
            .unwrap();
        assert_eq!(gsi_rows_v2.len(), 1);
        assert_eq!(gsi_rows_v2[0].len(), 652);
        assert!(!gsi_rows_v2[0].contains_key("a0000"));
        assert_eq!(
            gsi_rows_v2[0].get("b0399"),
            Some(&AttributeValue::Bool(false))
        );

        ctx.engine
            .delete_item(
                &ki,
                &s_item(&[("pk", "wide_chunked")]),
                false,
                None,
                &empty_maps,
                None,
            )
            .await
            .expect("multi-chunk delete_shadow_versioned (#19)");
        assert!(
            ctx.engine
                .get_item(&ki, &s_item(&[("pk", "wide_chunked")]))
                .await
                .unwrap()
                .is_none()
        );
    })
    .await;

    ctx.engine
        .delete_table(
            &ctx.account_id,
            extenddb_core::types::DeleteTableInput {
                table_name: tbl_name,
            },
        )
        .await
        .unwrap();
}

// -----------------------------------------------------------------------------
// Test 28: Ordered LSI Shadow Tables (`<data_table>_l<8hex>`, #22 Option A)
// -----------------------------------------------------------------------------
#[tokio::test]
async fn test_lsi_ordered_shadow_table_lifecycle_and_queries() {
    use extenddb_core::types::{DeleteTableInput, LsiInput};

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let empty_maps = ExpressionMaps::default();

    let tbl = unique_name("tbl_lsi_shadow");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: tbl.clone(),
                key_schema: vec![
                    KeySchemaElement {
                        attribute_name: "pk".into(),
                        key_type: KeyType::Hash,
                    },
                    KeySchemaElement {
                        attribute_name: "sk".into(),
                        key_type: KeyType::Range,
                    },
                ],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "sk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "rank".into(),
                        attribute_type: ScalarAttributeType::N,
                    },
                ],
                local_secondary_indexes: Some(vec![LsiInput {
                    index_name: "by_rank_inc".into(),
                    key_schema: vec![
                        KeySchemaElement {
                            attribute_name: "pk".into(),
                            key_type: KeyType::Hash,
                        },
                        KeySchemaElement {
                            attribute_name: "rank".into(),
                            key_type: KeyType::Range,
                        },
                    ],
                    projection: Projection {
                        projection_type: ProjectionType::Include,
                        non_key_attributes: Some(vec!["label".into()]),
                    },
                }]),
                billing_mode: Some(BillingMode::PayPerRequest),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();

    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl)
        .await
        .unwrap();
    let data_table = ctx.engine.data_table_for(&ki).await.unwrap();
    let lsi_shadow =
        extenddb_storage_bigtable::gsi::lsi_shadow_table_id(&data_table, "by_rank_inc");

    let mut admin = AdminClient::connect(&ctx.client).await.unwrap();
    assert!(
        admin.list_tables().await.unwrap().contains(&lsi_shadow),
        "CreateTable must provision physical LSI shadow table {lsi_shadow}"
    );

    let mut t1 = s_item(&[
        ("pk", "u1"),
        ("sk", "c"),
        ("label", "third"),
        ("extra", "hidden"),
    ]);
    t1.insert("rank".into(), AttributeValue::N("30".into()));
    let mut t2 = s_item(&[
        ("pk", "u1"),
        ("sk", "a"),
        ("label", "first"),
        ("extra", "hidden"),
    ]);
    t2.insert("rank".into(), AttributeValue::N("10".into()));
    let mut t3 = s_item(&[
        ("pk", "u1"),
        ("sk", "b"),
        ("label", "second"),
        ("extra", "hidden"),
    ]);
    t3.insert("rank".into(), AttributeValue::N("20".into()));

    ctx.engine
        .transact_write_items(
            &[
                TransactWriteOp::Put {
                    key_info: &ki,
                    item: &t1,
                    condition: None,
                    maps: &empty_maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                    stream: None,
                },
                TransactWriteOp::Put {
                    key_info: &ki,
                    item: &t2,
                    condition: None,
                    maps: &empty_maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                    stream: None,
                },
            ],
            None,
        )
        .await
        .unwrap();
    ctx.engine
        .put_item(&ki, t3, false, None, &empty_maps, None)
        .await
        .unwrap();

    let mut upd_m = ExpressionMaps::default();
    upd_m
        .values
        .insert("r".into(), AttributeValue::N("5".into()));
    ctx.engine
        .update_item(
            &ki,
            &s_item(&[("pk", "u1"), ("sk", "c")]),
            &parse_upd("SET rank = :r"),
            false,
            false,
            None,
            &upd_m,
            None,
        )
        .await
        .unwrap();

    let mut qm = ExpressionMaps::default();
    qm.values.insert("p".into(), AttributeValue::S("u1".into()));
    let kc = parse_kc("pk = :p");
    let (fwd, _) = ctx
        .engine
        .query(&ki, &kc, &qm, true, None, None, Some("by_rank_inc"))
        .await
        .unwrap();
    let fwd_sks: Vec<&str> = fwd
        .iter()
        .map(|i| match i.get("sk").unwrap() {
            AttributeValue::S(s) => s.as_str(),
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(fwd_sks, vec!["c", "a", "b"]);
    for item in &fwd {
        assert!(item.contains_key("label"));
        assert!(!item.contains_key("extra"));
    }

    let (rev, _) = ctx
        .engine
        .query(&ki, &kc, &qm, false, None, None, Some("by_rank_inc"))
        .await
        .unwrap();
    let rev_sks: Vec<&str> = rev
        .iter()
        .map(|i| match i.get("sk").unwrap() {
            AttributeValue::S(s) => s.as_str(),
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(rev_sks, vec!["b", "a", "c"]);

    let mut par_seen = Vec::new();
    for seg in 0..2i64 {
        let (seg_items, _) = ctx
            .engine
            .scan(&ki, None, None, Some(seg), Some(2), Some("by_rank_inc"))
            .await
            .unwrap();
        par_seen.extend(seg_items);
    }
    assert_eq!(par_seen.len(), 3);

    ctx.engine
        .delete_table(&ctx.account_id, DeleteTableInput { table_name: tbl })
        .await
        .unwrap();
    assert!(
        !admin.list_tables().await.unwrap().contains(&lsi_shadow),
        "DeleteTable must drop physical LSI shadow table {lsi_shadow}"
    );
}

// -----------------------------------------------------------------------------
// Fault-Injecting HTTP/2 Proxy Helper & Concurrency / Recovery Regression Suite
// -----------------------------------------------------------------------------

struct FaultInjectionProxy {
    listen_addr: String,
    shadow_delay_ms: Arc<std::sync::atomic::AtomicUsize>,
    shadow_drop_budget: Arc<std::sync::atomic::AtomicUsize>,
    shadow_pass_before_drop: Arc<std::sync::atomic::AtomicUsize>,
    updated_val_delay_ms: Arc<std::sync::atomic::AtomicUsize>,
    intent_delay_ms: Arc<std::sync::atomic::AtomicUsize>,
    stream_record_delay_ms: Arc<std::sync::atomic::AtomicUsize>,
    ending_seq_delay_ms: Arc<std::sync::atomic::AtomicUsize>,
    /// Number of requests carrying [`GOAWAY_AFTER_APPLY_MARKER`] that the proxy
    /// forwards to the emulator and then answers with an HTTP/2
    /// `GOAWAY(ENHANCE_YOUR_CALM)` instead of the emulator's response.
    goaway_after_apply_budget: Arc<std::sync::atomic::AtomicUsize>,
    /// Like `goaway_after_apply_budget`, for the coordinator commit CAS (a
    /// request to `__extenddb_txn_log__` that writes `COMMITTED` and carries
    /// [`GOAWAY_AFTER_APPLY_MARKER`] in the logged item).
    goaway_after_txn_commit_budget: Arc<std::sync::atomic::AtomicUsize>,
    /// Number of requests sent to `__extenddb_txn_log__`.
    #[cfg_attr(not(feature = "test-hooks"), allow(dead_code))]
    txn_log_requests: Arc<std::sync::atomic::AtomicUsize>,
    /// One-shot delay of a catalog request for a `table_meta:` row, applied
    /// after `table_meta_pass_before_delay` such requests have passed.
    #[cfg_attr(not(feature = "test-hooks"), allow(dead_code))]
    table_meta_delay_ms: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg_attr(not(feature = "test-hooks"), allow(dead_code))]
    table_meta_pass_before_delay: Arc<std::sync::atomic::AtomicUsize>,
    /// Number of catalog requests referencing `table_meta:`.
    table_meta_requests: Arc<std::sync::atomic::AtomicUsize>,
    /// Number of catalog requests referencing `stream_record:`.
    stream_record_requests: Arc<std::sync::atomic::AtomicUsize>,
    /// One-shot delay of a catalog request referencing `stream_dedup:`.
    stream_dedup_delay_ms: Arc<std::sync::atomic::AtomicUsize>,
    /// Notified right when `stream_dedup_delay_ms` intercepts a request.
    stream_dedup_hit: Arc<tokio::sync::Notify>,
    /// One-shot gate on a `delete_ttl_index_entry_up_to` request carrying
    /// [`TTL_DELETE_HOOK_MARKER`]: notifies `ttl_delete_hook_hit`, waits for
    /// `ttl_delete_hook_release`, then forwards normally.
    ttl_delete_hook_pause_budget: Arc<std::sync::atomic::AtomicUsize>,
    /// One-shot gate on a `delete_ttl_index_entry_up_to` request carrying
    /// [`TTL_DELETE_HOOK_MARKER`]: notifies `ttl_delete_hook_hit`, waits for
    /// `ttl_delete_hook_release`, forwards to emulator, then sends GOAWAY.
    ttl_delete_hook_goaway_budget: Arc<std::sync::atomic::AtomicUsize>,
    /// Number of subsequent `delete_ttl_index_entry_up_to` retries carrying
    /// [`TTL_DELETE_HOOK_MARKER`] to drop immediately before forwarding.
    ttl_delete_hook_drop_budget: Arc<std::sync::atomic::AtomicUsize>,
    /// Notified when a `ttl_delete_hook_*` gate intercepts the delete.
    ttl_delete_hook_hit: Arc<tokio::sync::Notify>,
    /// Released by the test once concurrent table recreation or TTL backfill finishes.
    ttl_delete_hook_release: Arc<tokio::sync::Notify>,
    /// When true, firing `goaway_after_txn_commit_budget` also sets
    /// `txn_log_drop_all` so subsequent commit retries and abort probes fail.
    #[cfg_attr(not(feature = "test-hooks"), allow(dead_code))]
    txn_log_drop_after_commit_goaway: Arc<std::sync::atomic::AtomicBool>,
    /// While true, every request touching `__extenddb_txn_log__` is dropped.
    #[cfg_attr(not(feature = "test-hooks"), allow(dead_code))]
    txn_log_drop_all: Arc<std::sync::atomic::AtomicBool>,
    /// One-shot gate on a catalog `UpdateTable` stream-enable CAS carrying
    /// [`STREAM_CAS_GOAWAY_MARKER`]: forwards the CAS to the emulator, notifies
    /// `stream_cas_hit`, waits for `stream_cas_release`, then sends GOAWAY.
    stream_cas_goaway_budget: Arc<std::sync::atomic::AtomicUsize>,
    stream_cas_hit: Arc<tokio::sync::Notify>,
    stream_cas_release: Arc<tokio::sync::Notify>,
}

/// Attribute value that arms `goaway_after_apply_budget` for the write carrying it.
const GOAWAY_AFTER_APPLY_MARKER: &[u8] = b"goaway-after-apply";

/// Substring in a table name that arms `ttl_delete_hook_*` on TTL index deletes.
const TTL_DELETE_HOOK_MARKER: &[u8] = b"ttldelhook";

/// Substring in a table name that arms `stream_cas_goaway_budget` on stream-enable CAS.
const STREAM_CAS_GOAWAY_MARKER: &[u8] = b"streamcasgoaway";

/// HTTP/2 `GOAWAY` frame with last stream id 0 and error code
/// `ENHANCE_YOUR_CALM` (0xb): every open stream of the connection fails with
/// that reason, which tonic reports as `RESOURCE_EXHAUSTED`.
const HTTP2_GOAWAY_ENHANCE_YOUR_CALM: [u8; 17] = [
    0x00, 0x00, 0x08, // payload length
    0x07, // type GOAWAY
    0x00, // flags
    0x00, 0x00, 0x00, 0x00, // stream 0
    0x00, 0x00, 0x00, 0x00, // last stream id 0
    0x00, 0x00, 0x00, 0x0b, // ENHANCE_YOUR_CALM
];

impl FaultInjectionProxy {
    async fn start(upstream_addr: String) -> Self {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{TcpListener, TcpStream};

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fault injection proxy");
        let listen_addr = listener.local_addr().expect("local_addr").to_string();
        let shadow_delay_ms = Arc::new(AtomicUsize::new(0));
        let shadow_drop_budget = Arc::new(AtomicUsize::new(0));
        let shadow_pass_before_drop = Arc::new(AtomicUsize::new(0));
        let updated_val_delay_ms = Arc::new(AtomicUsize::new(0));
        let intent_delay_ms = Arc::new(AtomicUsize::new(0));
        let stream_record_delay_ms = Arc::new(AtomicUsize::new(0));
        let ending_seq_delay_ms = Arc::new(AtomicUsize::new(0));
        let goaway_after_apply_budget = Arc::new(AtomicUsize::new(0));
        let goaway_after_txn_commit_budget = Arc::new(AtomicUsize::new(0));
        let txn_log_requests = Arc::new(AtomicUsize::new(0));
        let table_meta_delay_ms = Arc::new(AtomicUsize::new(0));
        let table_meta_pass_before_delay = Arc::new(AtomicUsize::new(0));
        let table_meta_requests = Arc::new(AtomicUsize::new(0));
        let stream_record_requests = Arc::new(AtomicUsize::new(0));
        let stream_dedup_delay_ms = Arc::new(AtomicUsize::new(0));
        let stream_dedup_hit = Arc::new(tokio::sync::Notify::new());
        let ttl_delete_hook_pause_budget = Arc::new(AtomicUsize::new(0));
        let ttl_delete_hook_goaway_budget = Arc::new(AtomicUsize::new(0));
        let ttl_delete_hook_drop_budget = Arc::new(AtomicUsize::new(0));
        let ttl_delete_hook_hit = Arc::new(tokio::sync::Notify::new());
        let ttl_delete_hook_release = Arc::new(tokio::sync::Notify::new());
        let txn_log_drop_after_commit_goaway = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let txn_log_drop_all = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stream_cas_goaway_budget = Arc::new(AtomicUsize::new(0));
        let stream_cas_hit = Arc::new(tokio::sync::Notify::new());
        let stream_cas_release = Arc::new(tokio::sync::Notify::new());

        let sd = shadow_delay_ms.clone();
        let sdrop = shadow_drop_budget.clone();
        let spass = shadow_pass_before_drop.clone();
        let uvd = updated_val_delay_ms.clone();
        let idel = intent_delay_ms.clone();
        let srdel = stream_record_delay_ms.clone();
        let esdel = ending_seq_delay_ms.clone();
        let goaway_budget = goaway_after_apply_budget.clone();
        let goaway_commit_budget = goaway_after_txn_commit_budget.clone();
        let txn_log_count = txn_log_requests.clone();
        let tm_delay = table_meta_delay_ms.clone();
        let tm_pass = table_meta_pass_before_delay.clone();
        let tm_count = table_meta_requests.clone();
        let sr_count = stream_record_requests.clone();
        let sdedup_delay = stream_dedup_delay_ms.clone();
        let sdedup_hit = stream_dedup_hit.clone();
        let ttl_del_pause = ttl_delete_hook_pause_budget.clone();
        let ttl_del_goaway = ttl_delete_hook_goaway_budget.clone();
        let ttl_del_drop = ttl_delete_hook_drop_budget.clone();
        let ttl_del_hit = ttl_delete_hook_hit.clone();
        let ttl_del_rel = ttl_delete_hook_release.clone();
        let tl_drop_after = txn_log_drop_after_commit_goaway.clone();
        let tl_drop_all = txn_log_drop_all.clone();
        let scas_budget = stream_cas_goaway_budget.clone();
        let scas_hit = stream_cas_hit.clone();
        let scas_rel = stream_cas_release.clone();

        tokio::spawn(async move {
            while let Ok((client_sock, _)) = listener.accept().await {
                let upstream = upstream_addr.clone();
                let sd = sd.clone();
                let sdrop = sdrop.clone();
                let spass = spass.clone();
                let uvd = uvd.clone();
                let idel = idel.clone();
                let srdel = srdel.clone();
                let esdel = esdel.clone();
                let goaway_budget = goaway_budget.clone();
                let goaway_commit_budget = goaway_commit_budget.clone();
                let txn_log_count = txn_log_count.clone();
                let tm_delay = tm_delay.clone();
                let tm_pass = tm_pass.clone();
                let tm_count = tm_count.clone();
                let sr_count = sr_count.clone();
                let sdedup_delay = sdedup_delay.clone();
                let sdedup_hit = sdedup_hit.clone();
                let ttl_del_pause = ttl_del_pause.clone();
                let ttl_del_goaway = ttl_del_goaway.clone();
                let ttl_del_drop = ttl_del_drop.clone();
                let ttl_del_hit = ttl_del_hit.clone();
                let ttl_del_rel = ttl_del_rel.clone();
                let tl_drop_after = tl_drop_after.clone();
                let tl_drop_all = tl_drop_all.clone();
                let scas_budget = scas_budget.clone();
                let scas_hit = scas_hit.clone();
                let scas_rel = scas_rel.clone();
                // Per-connection switches for the GOAWAY-after-apply fault.
                let discard_responses = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let send_goaway = Arc::new(tokio::sync::Notify::new());
                let discard_c2s = discard_responses.clone();
                let send_goaway_c2s = send_goaway.clone();

                tokio::spawn(async move {
                    let Ok(server_sock) = TcpStream::connect(&upstream).await else {
                        return;
                    };
                    let _ = client_sock.set_nodelay(true);
                    let _ = server_sock.set_nodelay(true);
                    let (mut cr, mut cw) = client_sock.into_split();
                    let (mut sr, mut sw) = server_sock.into_split();

                    let c2s = tokio::spawn(async move {
                        let mut buf = vec![0u8; 65_536];
                        while let Ok(n) = cr.read(&mut buf).await {
                            if n == 0 {
                                break;
                            }
                            let chunk = &buf[..n];
                            let contains = |pat: &[u8]| chunk.windows(pat.len()).any(|w| w == pat);

                            let hits_shadow = contains(b"_g") && !contains(b"__extenddb_");
                            if contains(b"updated") && !hits_shadow {
                                let d = uvd.swap(0, Ordering::SeqCst);
                                if d > 0 {
                                    tokio::time::sleep(Duration::from_millis(d as u64)).await;
                                }
                            }
                            if contains(b"intent:sgl-") {
                                let d = idel.swap(0, Ordering::SeqCst);
                                if d > 0 {
                                    tokio::time::sleep(Duration::from_millis(d as u64)).await;
                                }
                            }
                            if contains(b"stream_record:") && contains(b"NEW_AND_OLD_IMAGES") {
                                let d = srdel.swap(0, Ordering::SeqCst);
                                if d > 0 {
                                    tokio::time::sleep(Duration::from_millis(d as u64)).await;
                                }
                            }
                            if contains(b"\"ending_sequence_number\":\"1") {
                                let d = esdel.swap(0, Ordering::SeqCst);
                                if d > 0 {
                                    tokio::time::sleep(Duration::from_millis(d as u64)).await;
                                }
                            }
                            if hits_shadow {
                                let d = sd.swap(0, Ordering::SeqCst);
                                if d > 0 {
                                    tokio::time::sleep(Duration::from_millis(d as u64)).await;
                                }
                                let pass_left = spass.load(Ordering::SeqCst);
                                if pass_left > 0 {
                                    spass.fetch_sub(1, Ordering::SeqCst);
                                } else {
                                    let drop_left = sdrop.load(Ordering::SeqCst);
                                    if drop_left > 0 {
                                        sdrop.fetch_sub(1, Ordering::SeqCst);
                                        break;
                                    }
                                }
                            }

                            if contains(b"__extenddb_txn_log__") {
                                txn_log_count.fetch_add(1, Ordering::SeqCst);
                                if tl_drop_all.load(Ordering::SeqCst) {
                                    break;
                                }
                            }
                            if contains(b"__extenddb_catalog__") && contains(b"stream_dedup:") {
                                let d = sdedup_delay.swap(0, Ordering::SeqCst);
                                if d > 0 {
                                    sdedup_hit.notify_waiters();
                                    tokio::time::sleep(Duration::from_millis(d as u64)).await;
                                }
                            }
                            if contains(b"__extenddb_catalog__") && contains(b"stream_record:") {
                                sr_count.fetch_add(1, Ordering::SeqCst);
                            }
                            if contains(b"__extenddb_catalog__") && contains(b"table_meta:") {
                                tm_count.fetch_add(1, Ordering::SeqCst);
                                let passed_first = tm_pass
                                    .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                                        left.checked_sub(1)
                                    })
                                    .is_ok();
                                if !passed_first {
                                    let d = tm_delay.swap(0, Ordering::SeqCst);
                                    if d > 0 {
                                        tokio::time::sleep(Duration::from_millis(d as u64)).await;
                                    }
                                }
                            }
                            let take_one = |budget: &AtomicUsize| {
                                budget
                                    .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                                        left.checked_sub(1)
                                    })
                                    .is_ok()
                            };
                            let mut goaway_after_apply = if contains(GOAWAY_AFTER_APPLY_MARKER) {
                                if contains(b"__extenddb_txn_log__") {
                                    let fired =
                                        contains(b"COMMITTED") && take_one(&goaway_commit_budget);
                                    if fired && tl_drop_after.swap(false, Ordering::SeqCst) {
                                        tl_drop_all.store(true, Ordering::SeqCst);
                                    }
                                    fired
                                } else {
                                    !contains(b"__extenddb_") && take_one(&goaway_budget)
                                }
                            } else {
                                false
                            };
                            if contains(b"__extenddb_ttl_index__")
                                && contains(TTL_DELETE_HOOK_MARKER)
                                && !contains(b"tv1:")
                            {
                                if take_one(&ttl_del_pause) {
                                    ttl_del_hit.notify_waiters();
                                    ttl_del_rel.notified().await;
                                } else if take_one(&ttl_del_goaway) {
                                    ttl_del_hit.notify_waiters();
                                    ttl_del_rel.notified().await;
                                    goaway_after_apply = true;
                                } else if take_one(&ttl_del_drop) {
                                    break;
                                }
                            }
                            let stream_cas_goaway = contains(b"__extenddb_catalog__")
                                && contains(STREAM_CAS_GOAWAY_MARKER)
                                && contains(b"LatestStreamLabel")
                                && contains(b"NEW_IMAGE")
                                && take_one(&scas_budget);
                            if stream_cas_goaway {
                                goaway_after_apply = true;
                            }
                            if goaway_after_apply {
                                // Hide the emulator's answer from the client from now on.
                                discard_c2s.store(true, Ordering::SeqCst);
                            }

                            if sw.write_all(chunk).await.is_err() {
                                break;
                            }

                            if stream_cas_goaway {
                                // Wait for the emulator to apply the stream-enable CAS,
                                // notify the test to disable L1 and enable L2 > L1,
                                // then close the connection with GOAWAY.
                                tokio::time::sleep(Duration::from_millis(50)).await;
                                scas_hit.notify_waiters();
                                scas_rel.notified().await;
                                send_goaway_c2s.notify_one();
                            } else if goaway_after_apply {
                                // Give the emulator time to apply the mutation, then
                                // close the client's connection the way an HTTP/2
                                // peer does when it asks the sender to slow down.
                                tokio::time::sleep(Duration::from_millis(300)).await;
                                send_goaway_c2s.notify_one();
                            }
                        }
                    });

                    let s2c = tokio::spawn(async move {
                        let mut buf = vec![0u8; 65_536];
                        loop {
                            tokio::select! {
                                () = send_goaway.notified() => {
                                    let _ = cw.write_all(&HTTP2_GOAWAY_ENHANCE_YOUR_CALM).await;
                                    let _ = cw.shutdown().await;
                                    break;
                                }
                                read = sr.read(&mut buf) => {
                                    let Ok(n) = read else { break };
                                    if n == 0 {
                                        break;
                                    }
                                    if discard_responses.load(Ordering::SeqCst) {
                                        continue;
                                    }
                                    if cw.write_all(&buf[..n]).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                    });

                    tokio::select! {
                        _ = c2s => {},
                        _ = s2c => {},
                    }
                });
            }
        });

        Self {
            listen_addr,
            shadow_delay_ms,
            shadow_drop_budget,
            shadow_pass_before_drop,
            updated_val_delay_ms,
            intent_delay_ms,
            stream_record_delay_ms,
            ending_seq_delay_ms,
            goaway_after_apply_budget,
            goaway_after_txn_commit_budget,
            txn_log_requests,
            table_meta_delay_ms,
            table_meta_pass_before_delay,
            table_meta_requests,
            stream_record_requests,
            stream_dedup_delay_ms,
            stream_dedup_hit,
            ttl_delete_hook_pause_budget,
            ttl_delete_hook_goaway_budget,
            ttl_delete_hook_drop_budget,
            ttl_delete_hook_hit,
            ttl_delete_hook_release,
            txn_log_drop_after_commit_goaway,
            txn_log_drop_all,
            stream_cas_goaway_budget,
            stream_cas_hit,
            stream_cas_release,
        }
    }
}

async fn setup_fault_proxy_context(
    intent_timeout_secs: u64,
) -> Option<(
    Arc<BigtableClient>,
    Arc<BigtableEngine>,
    Arc<BigtableEngine>,
    FaultInjectionProxy,
    String,
)> {
    let suffix = &Uuid::new_v4().to_string().replace('-', "")[..8];
    let project_id = format!("flt-proj-{suffix}");
    let instance_id = format!("flt-inst-{suffix}");

    let probe_cfg = BigtableStorageConfig {
        project_id: project_id.clone(),
        instance_id: instance_id.clone(),
        pool_size: 1,
        intent_timeout_secs,
        ..BigtableStorageConfig::default()
    };
    let (emulator_host, clean_client) = resolve_reachable_emulator_host(&probe_cfg).await?;

    let mut clean_cfg = probe_cfg;
    clean_cfg.emulator_host = Some(emulator_host.clone());

    let bootstrapper = BigtableBootstrapper::new(clean_cfg);
    bootstrapper.create_catalog_db().await.unwrap();
    bootstrapper.create_data_db().await.unwrap();
    let target = bootstrapper.init_target();
    let lock = BigtableCatalogMigrations
        .lock(&target, Duration::from_secs(10))
        .await
        .unwrap();
    BigtableCatalogMigrations
        .run(&lock, env!("CARGO_PKG_VERSION"), RunKind::Create)
        .await
        .unwrap();
    BigtableCatalogMigrations.release(lock).await;

    let engine_clean = Arc::new(BigtableEngine::new(
        clean_client.clone(),
        clean_client.clone(),
        intent_timeout_secs,
    ));

    let proxy = FaultInjectionProxy::start(emulator_host).await;
    let proxy_cfg = BigtableStorageConfig {
        project_id,
        instance_id,
        emulator_host: Some(proxy.listen_addr.clone()),
        pool_size: 1,
        intent_timeout_secs,
        ..BigtableStorageConfig::default()
    };
    let proxy_client = Arc::new(BigtableClient::connect(&proxy_cfg).await.unwrap());
    let engine_proxy = Arc::new(BigtableEngine::new(
        proxy_client.clone(),
        proxy_client,
        intent_timeout_secs,
    ));

    Some((
        clean_client,
        engine_clean,
        engine_proxy,
        proxy,
        "123456789012".to_string(),
    ))
}

fn single_hash_table_with_all_gsi(name: &str) -> CreateTableInput {
    CreateTableInput {
        table_name: name.to_string(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "pk".into(),
            key_type: KeyType::Hash,
        }],
        attribute_definitions: vec![
            AttributeDefinition {
                attribute_name: "pk".into(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: "gsi_pk".into(),
                attribute_type: ScalarAttributeType::S,
            },
        ],
        billing_mode: Some(BillingMode::PayPerRequest),
        deletion_protection_enabled: Some(false),
        global_secondary_indexes: Some(vec![GsiInput {
            index_name: "gsi_idx".into(),
            key_schema: vec![KeySchemaElement {
                attribute_name: "gsi_pk".into(),
                key_type: KeyType::Hash,
            }],
            projection: Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            },
            provisioned_throughput: None,
            warm_throughput: None,
        }]),
        ..CreateTableInput::default()
    }
}

#[tokio::test]
async fn test_admin_create_table_idempotency_and_missing_family_reconciliation() {
    use extenddb_storage_bigtable::data::admin::gc_max_versions;

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let mut admin = AdminClient::connect(&ctx.client).await.unwrap();
    let table_id = unique_name("t_admin_reconcile");

    admin
        .create_table(&table_id, &[("d", None), ("m", Some(gc_max_versions(1)))])
        .await
        .expect("fresh create_table succeeds");

    // Re-running create_table when all families already exist must succeed without error.
    admin
        .create_table(&table_id, &[("d", None), ("m", Some(gc_max_versions(1)))])
        .await
        .expect("idempotent create_table on existing table succeeds");

    // Re-running create_table with additional families on an existing table reconciles only missing families.
    admin
        .create_table(
            &table_id,
            &[
                ("d", None),
                ("m", Some(gc_max_versions(1))),
                ("t", Some(gc_max_versions(1))),
                ("x", Some(gc_max_versions(1))),
            ],
        )
        .await
        .expect("create_table reconciles missing column families on existing table");

    ctx.client
        .data()
        .mutate_row(MutateRowRequest {
            table_name: ctx.client.full_table_name(&table_id),
            row_key: b"probe".to_vec(),
            mutations: vec![Mutation {
                mutation: Some(mutation::Mutation::SetCell(mutation::SetCell {
                    family_name: "x".into(),
                    column_qualifier: b"q".to_vec(),
                    timestamp_micros: extenddb_storage_bigtable::data::item_ops::now_millis_micros(
                    ),
                    value: b"ok".to_vec(),
                })),
            }],
            ..MutateRowRequest::default()
        })
        .await
        .expect("write to newly reconciled column family succeeds");

    admin.delete_table(&table_id).await.unwrap();
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_chunked_mutation_fencing_prevents_torn_reads_and_delete_zombies() {
    use extenddb_storage_bigtable::data::encoding::{cell, row_key};
    use extenddb_storage_bigtable::data::item_ops::{
        ItemOps, now_millis_micros, with_max_mutations_per_rpc,
    };
    use extenddb_storage_bigtable::sweeper;
    use std::sync::atomic::{AtomicBool, Ordering};

    let Some((clean_client, engine1, engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let engine2 = Arc::new(BigtableEngine::new(
        clean_client.clone(),
        clean_client.clone(),
        2,
    ));
    let tbl = unique_name("tbl_chunked_fencing");
    let desc = engine1
        .create_table(&acct, single_hash_table_with_all_gsi(&tbl))
        .await
        .unwrap();
    let ki = engine1.table_key_info(&acct, &tbl).await.unwrap();
    let dt = format!("t{}", &desc.table_id.replace('-', "")[..16]);
    let shadow_tbl = lookup_gsi_shadow_table(&clean_client, &acct, &tbl, &dt, "gsi_idx").await;
    let maps = ExpressionMaps::default();

    let mk_wide = |pk: &str, gsi: &str, tag: &str| -> Item {
        let mut it = BTreeMap::new();
        it.insert("pk".to_owned(), AttributeValue::S(pk.to_owned()));
        it.insert("gsi_pk".to_owned(), AttributeValue::S(gsi.to_owned()));
        for idx in 0..36 {
            it.insert(
                format!("z_attr_{idx:02}"),
                AttributeValue::S(format!("{tag}_{idx:02}")),
            );
        }
        it
    };

    let verify_generation_coherence = |it: &Item| -> Result<(), String> {
        if it.len() != 38 {
            return Err(format!("expected 38 attributes, got {}", it.len()));
        }
        let Some(AttributeValue::S(first_val)) = it.get("z_attr_00") else {
            return Err("missing z_attr_00".to_string());
        };
        let Some((prefix, _)) = first_val.rsplit_once('_') else {
            return Err(format!("unexpected z_attr_00 value {first_val}"));
        };
        for idx in 1..36 {
            let attr = format!("z_attr_{idx:02}");
            let expected = format!("{prefix}_{idx:02}");
            match it.get(&attr) {
                Some(AttributeValue::S(actual)) if actual == &expected => {}
                other => {
                    return Err(format!(
                        "inconsistent generation across chunks at {attr}: expected {expected}, got {other:?}"
                    ));
                }
            }
        }
        Ok(())
    };

    // Part 0a: Fresh absent-row `(None, false)` multi-chunk `TransactWriteItems` + `ALL`-GSI shadow (`limit = 4`).
    let fresh_txn_item = mk_wide("k_absent_txn", "g_absent_txn", "init0");
    with_max_mutations_per_rpc(4, async {
        engine1
            .transact_write_items(
                &[TransactWriteOp::Put {
                    key_info: &ki,
                    item: &fresh_txn_item,
                    condition: None,
                    maps: &maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                    stream: None,
                }],
                None,
            )
            .await
    })
    .await
    .expect("absent-row multi-chunk TransactWriteItems must succeed");
    let got_fresh_txn = engine1
        .get_item(&ki, &s_item(&[("pk", "k_absent_txn")]))
        .await
        .unwrap()
        .expect("k_absent_txn must exist");
    verify_generation_coherence(&got_fresh_txn).unwrap();

    // Part 0b: Unversioned existing row `(None, true)` (raw `d:` cells without `m:v`) multi-chunk `TransactWriteItems`.
    let unversioned_rk =
        row_key::encode_key(&s_item(&[("pk", "k_unversioned")]), &ki.key_schema).unwrap();
    clean_client
        .data()
        .mutate_row(MutateRowRequest {
            table_name: clean_client.full_table_name(&dt),
            row_key: unversioned_rk,
            mutations: vec![Mutation {
                mutation: Some(mutation::Mutation::SetCell(mutation::SetCell {
                    family_name: "d".into(),
                    column_qualifier: b"pk".to_vec(),
                    timestamp_micros: now_millis_micros(),
                    value: cell::encode(&AttributeValue::S("k_unversioned".into())).unwrap(),
                })),
            }],
            ..MutateRowRequest::default()
        })
        .await
        .unwrap();
    let unversioned_next = mk_wide("k_unversioned", "g_unversioned", "unv1");
    with_max_mutations_per_rpc(4, async {
        engine1
            .transact_write_items(
                &[TransactWriteOp::Put {
                    key_info: &ki,
                    item: &unversioned_next,
                    condition: None,
                    maps: &maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                    stream: None,
                }],
                None,
            )
            .await
    })
    .await
    .expect("unversioned-row multi-chunk TransactWriteItems must succeed");
    let got_unversioned = engine1
        .get_item(&ki, &s_item(&[("pk", "k_unversioned")]))
        .await
        .unwrap()
        .expect("k_unversioned must exist");
    verify_generation_coherence(&got_unversioned).unwrap();

    // Part 0c: Multi-chunk `UpdateItem` growing a small row above `max_mutations_per_rpc`.
    engine1
        .put_item(
            &ki,
            s_item(&[("pk", "k_upd_grow"), ("gsi_pk", "g_upd_grow")]),
            false,
            None,
            &maps,
            None,
        )
        .await
        .unwrap();
    let mut set_clauses = Vec::new();
    let mut upd_maps = ExpressionMaps::default();
    for idx in 0..36 {
        set_clauses.push(format!("z_attr_{idx:02} = :v{idx:02}"));
        upd_maps.values.insert(
            format!("v{idx:02}"),
            AttributeValue::S(format!("updg_{idx:02}")),
        );
    }
    let upd_actions = parse_upd(&format!("SET {}", set_clauses.join(", ")));
    let (_, upd_new) = with_max_mutations_per_rpc(
        4,
        engine1.update_item(
            &ki,
            &s_item(&[("pk", "k_upd_grow")]),
            &upd_actions,
            false,
            true,
            None,
            &upd_maps,
            None,
        ),
    )
    .await
    .expect("multi-chunk UpdateItem must succeed");
    verify_generation_coherence(&upd_new.unwrap()).unwrap();

    // Part 0d: Stalled mid-chunk shadow write (`limit = 4`) immediately superseded by `delete_item` without lockout.
    let _ = engine_proxy
        .get_item(&ki, &s_item(&[("pk", "k_mid_shd")]))
        .await
        .unwrap();
    proxy.shadow_pass_before_drop.store(2, Ordering::SeqCst);
    proxy.shadow_drop_budget.store(8, Ordering::SeqCst);
    with_max_mutations_per_rpc(
        4,
        engine_proxy.put_item(
            &ki,
            mk_wide("k_mid_shd", "g_mid_shd", "stall0"),
            false,
            None,
            &maps,
            None,
        ),
    )
    .await
    .expect("put_item with mid-chunk shadow fault delegates to sweeper without error");
    proxy.shadow_drop_budget.store(0, Ordering::SeqCst);

    engine1
        .delete_item(
            &ki,
            &s_item(&[("pk", "k_mid_shd")]),
            false,
            None,
            &maps,
            None,
        )
        .await
        .expect("delete_item must immediately supersede stalled multi-chunk shadow row");
    sweeper::sweep_once(&engine1).await.unwrap();
    let kc = parse_kc("gsi_pk = :v");
    let mut qm_mid = ExpressionMaps::default();
    qm_mid
        .values
        .insert("v".into(), AttributeValue::S("g_mid_shd".into()));
    let (mid_rows, _) = engine1
        .query(&ki, &kc, &qm_mid, true, None, None, Some("gsi_idx"))
        .await
        .unwrap();
    assert!(
        mid_rows.is_empty(),
        "superseded mid-chunk shadow row must be cleanly retired: {mid_rows:?}"
    );

    // Part 1: Multi-chunk `PutItem` (`limit = 4`) vs concurrent `GetItem` and `TransactGetItems`.
    engine1
        .put_item(&ki, mk_wide("k1", "g0", "gen0"), false, None, &maps, None)
        .await
        .unwrap();

    let done = Arc::new(AtomicBool::new(false));
    let done_w = done.clone();
    let eng_w = engine1.clone();
    let ki_w = ki.clone();
    let writer = tokio::spawn(async move {
        let m = ExpressionMaps::default();
        for g in 1..=60 {
            let it = mk_wide("k1", "g0", &format!("gen{g}"));
            with_max_mutations_per_rpc(4, eng_w.put_item(&ki_w, it, false, None, &m, None))
                .await
                .unwrap();
            if done_w.load(Ordering::Relaxed) {
                break;
            }
        }
    });

    let key_k1 = s_item(&[("pk", "k1")]);
    let mut torn_get: Option<String> = None;
    let mut torn_tget: Option<String> = None;
    for _ in 0..350 {
        if torn_get.is_none()
            && let Some(it) = engine2.get_item(&ki, &key_k1).await.unwrap()
            && let Err(reason) = verify_generation_coherence(&it)
        {
            torn_get = Some(reason);
        }
        if torn_tget.is_none() {
            let tget = engine2
                .transact_get_items(&[TransactGetOp {
                    key_info: &ki,
                    key: &key_k1,
                }])
                .await
                .unwrap();
            if let Some(Some(it)) = tget.into_iter().next()
                && let Err(reason) = verify_generation_coherence(&it)
            {
                torn_tget = Some(reason);
            }
        }
        if torn_get.is_some() || torn_tget.is_some() {
            break;
        }
    }
    done.store(true, Ordering::Relaxed);
    writer.await.unwrap();

    assert!(
        torn_get.is_none(),
        "GetItem observed torn multi-chunk write: {torn_get:?}"
    );
    assert!(
        torn_tget.is_none(),
        "TransactGetItems observed torn multi-chunk write: {torn_tget:?}"
    );

    // Part 2: Concurrent multi-chunk `PutItem` (`limit = 6`) vs `DeleteItem` + base/GSI consistency.
    let mut zombie_base: Option<(u64, usize, bool)> = None;
    let mut gsi_mismatch: Option<(u64, bool, usize)> = None;
    for round in 0..50u64 {
        let pk = format!("k_del_{round}");
        let gsi_val = format!("g_del_{round}");
        let it = mk_wide(&pk, &gsi_val, "v1");
        let eng_put = engine1.clone();
        let ki_put = ki.clone();
        let put_task = tokio::spawn(async move {
            let m = ExpressionMaps::default();
            with_max_mutations_per_rpc(6, eng_put.put_item(&ki_put, it, false, None, &m, None))
                .await
        });
        tokio::time::sleep(Duration::from_micros(80 + (round % 15) * 60)).await;
        let del_key = s_item(&[("pk", &pk)]);
        let del_res = engine2
            .delete_item(&ki, &del_key, true, None, &maps, None)
            .await;
        let put_res = put_task.await.unwrap();
        let del_old = del_res.expect("concurrent DeleteItem must not fail");
        put_res.expect("concurrent multi-chunk PutItem must not fail");
        if let Some(old_item) = &del_old {
            assert_eq!(old_item.len(), 38);
            assert!(old_item.contains_key("pk"));
        }
        let final_base = engine1.get_item(&ki, &del_key).await.unwrap();
        if let Some(final_item) = &final_base
            && (final_item.len() != 38 || !final_item.contains_key("pk") || del_old.is_some())
        {
            zombie_base = Some((round, final_item.len(), final_item.contains_key("pk")));
            break;
        }
        let mut qmaps = ExpressionMaps::default();
        qmaps.values.insert("v".into(), AttributeValue::S(gsi_val));
        let (gsi_rows, _) = engine1
            .query(&ki, &kc, &qmaps, true, None, None, Some("gsi_idx"))
            .await
            .unwrap();
        let expected_gsi_len = usize::from(final_base.is_some());
        if gsi_rows.len() != expected_gsi_len || gsi_rows.first().is_some_and(|r| r.len() != 38) {
            gsi_mismatch = Some((round, final_base.is_some(), gsi_rows.len()));
            break;
        }
    }

    assert!(
        zombie_base.is_none(),
        "Concurrent multi-chunk PutItem and DeleteItem produced zombie/partial row: {zombie_base:?}"
    );
    assert!(
        gsi_mismatch.is_none(),
        "Concurrent multi-chunk PutItem and DeleteItem left GSI out of sync with base: {gsi_mismatch:?}"
    );

    // Part 3: Direct `ItemOps::put_cas` refuses unlogged multi-chunk base writes,
    // while `BigtableEngine::put_item` routes them through coordinator-logged 2PC.
    let ops = ItemOps::new(&clean_client, &dt, 2);
    let direct_item = mk_wide("k_direct", "g_direct", "direct1");
    let direct_res =
        with_max_mutations_per_rpc(5, ops.put_cas(&ki, &direct_item, None, false)).await;
    assert!(
        matches!(direct_res, Err(StorageError::Internal(_))),
        "direct ItemOps::put_cas must refuse unlogged multi-chunk staging: {direct_res:?}"
    );
    with_max_mutations_per_rpc(
        5,
        engine1.put_item(
            &ki,
            direct_item.clone(),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        ),
    )
    .await
    .unwrap();
    let got_direct = engine1
        .get_item(&ki, &s_item(&[("pk", "k_direct")]))
        .await
        .unwrap()
        .unwrap();
    verify_generation_coherence(&got_direct).unwrap();
    let (scanned_direct, _) = engine1
        .scan(&ki, None, None, None, None, None)
        .await
        .unwrap();
    let scanned_row = scanned_direct
        .iter()
        .find(|it| it.get("pk") == Some(&AttributeValue::S("k_direct".into())))
        .expect("multi-chunk row must be visible via Scan");
    verify_generation_coherence(scanned_row).unwrap();

    let shadow_ops = ItemOps::new(&clean_client, &shadow_tbl, 2);
    let shadow_rk = row_key::encode_key(&s_item(&[("pk", "shd_probe")]), &ki.key_schema).unwrap();
    assert!(
        with_max_mutations_per_rpc(
            5,
            shadow_ops.put_shadow_versioned(&shadow_rk, &direct_item, 100),
        )
        .await
        .unwrap()
    );
    assert!(
        shadow_ops
            .delete_shadow_versioned(&shadow_rk, 200)
            .await
            .unwrap()
    );
    assert!(
        !with_max_mutations_per_rpc(
            5,
            shadow_ops.put_shadow_versioned(&shadow_rk, &direct_item, 150),
        )
        .await
        .unwrap(),
        "stale multi-chunk shadow put must be rejected when m:v is already higher"
    );
    assert!(
        with_max_mutations_per_rpc(
            5,
            shadow_ops.put_shadow_versioned(&shadow_rk, &direct_item, 250),
        )
        .await
        .unwrap(),
        "newer multi-chunk shadow put after delete must succeed cleanly"
    );
}

#[tokio::test]
async fn test_delayed_inline_shadow_write_does_not_resurrect_deleted_gsi_entry() {
    use extenddb_storage_bigtable::{gsi_worker, sweeper};
    use std::sync::atomic::Ordering;

    let Some((_client, engine_clean, engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_delayed_shadow");
    engine_clean
        .create_table(&acct, single_hash_table_with_all_gsi(&tbl))
        .await
        .unwrap();
    let ki = engine_clean.table_key_info(&acct, &tbl).await.unwrap();
    let maps = ExpressionMaps::default();

    let _ = engine_proxy
        .get_item(&ki, &s_item(&[("pk", "u1")]))
        .await
        .unwrap();
    proxy.shadow_delay_ms.store(2400, Ordering::SeqCst);

    let ep = engine_proxy.clone();
    let ki_w1 = ki.clone();
    let w1 = tokio::spawn(async move {
        ep.put_item(
            &ki_w1,
            s_item(&[("pk", "u1"), ("gsi_pk", "stale_val")]),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .unwrap()
    });

    tokio::time::sleep(Duration::from_millis(120)).await;
    engine_clean
        .delete_item(&ki, &s_item(&[("pk", "u1")]), false, None, &maps, None)
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(2100)).await;
    sweeper::sweep_once(&engine_clean).await.unwrap();
    w1.await.unwrap();
    sweeper::sweep_once(&engine_clean).await.unwrap();
    gsi_worker::sweep_once(&engine_clean).await.unwrap();

    let base_after = engine_clean
        .get_item(&ki, &s_item(&[("pk", "u1")]))
        .await
        .unwrap();
    let kc = parse_kc("gsi_pk = :v");
    let mut qmaps = ExpressionMaps::default();
    qmaps
        .values
        .insert("v".into(), AttributeValue::S("stale_val".into()));
    let (gsi_rows, _) = engine_clean
        .query(&ki, &kc, &qmaps, true, None, None, Some("gsi_idx"))
        .await
        .unwrap();

    assert!(base_after.is_none());
    assert!(
        gsi_rows.is_empty(),
        "Delayed inline GSI write must not resurrect deleted item in GSI: {gsi_rows:?}"
    );
}

/// A `CheckAndMutateRow` whose connection closes with
/// `GOAWAY(ENHANCE_YOUR_CALM)` after Bigtable applied it must not be retried:
/// tonic reports the close as `RESOURCE_EXHAUSTED`, the retry would see its own
/// first attempt as a foreign write, and the OCC loop would apply the update a
/// second time.
#[tokio::test]
async fn test_goaway_after_applied_cas_is_not_retried_or_applied_twice() {
    use std::sync::atomic::Ordering;

    let Some((_client, engine_clean, engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_goaway_cas");
    engine_clean
        .create_table(
            &acct,
            CreateTableInput {
                table_name: tbl.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".into(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".into(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    let ki = engine_clean.table_key_info(&acct, &tbl).await.unwrap();
    let marker = String::from_utf8(GOAWAY_AFTER_APPLY_MARKER.to_vec()).unwrap();

    // --- UpdateItem `ADD n :one` ---------------------------------------------
    let counter_key = s_item(&[("pk", "counter")]);
    let mut seed = s_item(&[("pk", "counter"), ("tag", marker.as_str())]);
    seed.insert("n".into(), AttributeValue::N("0".into()));
    engine_clean
        .put_item(&ki, seed, false, None, &ExpressionMaps::default(), None)
        .await
        .unwrap();
    // Open the proxy connection and warm the metadata cache before arming.
    let _ = engine_proxy.get_item(&ki, &counter_key).await.unwrap();

    let add_one = parse_upd("ADD n :one");
    let mut add_maps = ExpressionMaps::default();
    add_maps
        .values
        .insert("one".into(), AttributeValue::N("1".into()));

    proxy.goaway_after_apply_budget.store(1, Ordering::SeqCst);
    let res = engine_proxy
        .update_item(
            &ki,
            &counter_key,
            &add_one,
            false,
            true,
            None,
            &add_maps,
            None,
        )
        .await;
    assert_eq!(
        proxy.goaway_after_apply_budget.load(Ordering::SeqCst),
        0,
        "the fault must have fired on the UpdateItem CAS"
    );
    assert!(
        matches!(res, Err(StorageError::Transient(_))),
        "a CAS whose outcome is unknown must surface as a retryable error, got {res:?}"
    );
    let after = engine_clean
        .get_item(&ki, &counter_key)
        .await
        .unwrap()
        .expect("counter item");
    assert_eq!(
        after.get("n"),
        Some(&AttributeValue::N("1".into())),
        "the one UpdateItem request must have been applied exactly once"
    );

    // A later request over the replaced connection works and adds exactly 1.
    let (_, new_img) = engine_proxy
        .update_item(
            &ki,
            &counter_key,
            &add_one,
            false,
            true,
            None,
            &add_maps,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        new_img.as_ref().and_then(|i| i.get("n")),
        Some(&AttributeValue::N("2".into()))
    );

    // --- PutItem with `attribute_not_exists(pk)` -----------------------------
    let fresh_key = s_item(&[("pk", "fresh")]);
    let not_exists = parse_cond("attribute_not_exists(pk)");
    proxy.goaway_after_apply_budget.store(1, Ordering::SeqCst);
    let put_res = engine_proxy
        .put_item(
            &ki,
            s_item(&[("pk", "fresh"), ("tag", marker.as_str())]),
            false,
            Some(&not_exists),
            &ExpressionMaps::default(),
            None,
        )
        .await;
    assert_eq!(proxy.goaway_after_apply_budget.load(Ordering::SeqCst), 0);
    assert!(
        matches!(put_res, Err(StorageError::Transient(_))),
        "the conditional put stored the item, so it must not answer ConditionFailed: {put_res:?}"
    );
    assert!(
        engine_clean
            .get_item(&ki, &fresh_key)
            .await
            .unwrap()
            .is_some(),
        "the first attempt of the conditional put was applied"
    );
}

#[tokio::test]
async fn test_sweeper_deferred_side_effect_recovery_skips_deleted_base_and_cleans_multihop_gsi() {
    use extenddb_storage_bigtable::{gsi_worker, sweeper};
    use std::sync::atomic::Ordering;

    let Some((_client, engine_clean, engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_deferred_recovery");
    engine_clean
        .create_table(&acct, single_hash_table_with_all_gsi(&tbl))
        .await
        .unwrap();
    let ki = engine_clean.table_key_info(&acct, &tbl).await.unwrap();
    let maps = ExpressionMaps::default();
    let kc = parse_kc("gsi_pk = :v");

    // 1. Seed `initial_val`, update to `deleted_val` with dropped shadow RPCs, then delete `u1`.
    //    Even when sweeper initially hits transient shadow failures past the tombstone grace window,
    //    neither `initial_val` nor `deleted_val` may survive once recovery settles.
    engine_clean
        .put_item(
            &ki,
            s_item(&[("pk", "u1"), ("gsi_pk", "initial_val")]),
            false,
            None,
            &maps,
            None,
        )
        .await
        .unwrap();

    proxy.shadow_drop_budget.store(12, Ordering::SeqCst);
    engine_proxy
        .put_item(
            &ki,
            s_item(&[("pk", "u1"), ("gsi_pk", "deleted_val")]),
            false,
            None,
            &maps,
            None,
        )
        .await
        .unwrap();
    proxy.shadow_drop_budget.store(0, Ordering::SeqCst);

    engine_clean
        .delete_item(&ki, &s_item(&[("pk", "u1")]), false, None, &maps, None)
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(2100)).await;
    proxy.shadow_drop_budget.store(12, Ordering::SeqCst);
    sweeper::sweep_once(&engine_proxy).await.unwrap();
    proxy.shadow_drop_budget.store(0, Ordering::SeqCst);

    sweeper::sweep_once(&engine_clean).await.unwrap();
    gsi_worker::sweep_once(&engine_clean).await.unwrap();

    let base_after = engine_clean
        .get_item(&ki, &s_item(&[("pk", "u1")]))
        .await
        .unwrap();
    assert!(base_after.is_none());

    for check_val in ["initial_val", "deleted_val"] {
        let mut qmaps = ExpressionMaps::default();
        qmaps
            .values
            .insert("v".into(), AttributeValue::S(check_val.into()));
        let (gsi_rows, _) = engine_clean
            .query(&ki, &kc, &qmaps, true, None, None, Some("gsi_idx"))
            .await
            .unwrap();
        assert!(
            gsi_rows.is_empty(),
            "Deferred post-commit recovery must not leave '{check_val}' in GSI: {gsi_rows:?}"
        );
    }

    // 2. Multi-hop GSI update (`hop_a -> hop_b [deferred] -> hop_c`) must still delete `hop_a`
    //    while skipping superseded `Put("hop_b")`.
    engine_clean
        .put_item(
            &ki,
            s_item(&[("pk", "u_hop"), ("gsi_pk", "hop_a")]),
            false,
            None,
            &maps,
            None,
        )
        .await
        .unwrap();

    proxy.shadow_drop_budget.store(12, Ordering::SeqCst);
    engine_proxy
        .put_item(
            &ki,
            s_item(&[("pk", "u_hop"), ("gsi_pk", "hop_b")]),
            false,
            None,
            &maps,
            None,
        )
        .await
        .unwrap();
    proxy.shadow_drop_budget.store(0, Ordering::SeqCst);

    engine_clean
        .put_item(
            &ki,
            s_item(&[("pk", "u_hop"), ("gsi_pk", "hop_c")]),
            false,
            None,
            &maps,
            None,
        )
        .await
        .unwrap();

    sweeper::sweep_once(&engine_clean).await.unwrap();
    gsi_worker::sweep_once(&engine_clean).await.unwrap();

    for (val, expected_count) in [("hop_a", 0usize), ("hop_b", 0usize), ("hop_c", 1usize)] {
        let mut hm = ExpressionMaps::default();
        hm.values
            .insert("v".into(), AttributeValue::S(val.to_string()));
        let (rows, _) = engine_clean
            .query(&ki, &kc, &hm, true, None, None, Some("gsi_idx"))
            .await
            .unwrap();
        assert_eq!(
            rows.len(),
            expected_count,
            "unexpected GSI row count for {val}: {rows:?}"
        );
    }
}

#[tokio::test]
async fn test_ahead_of_clock_tombstone_reclamation_preserves_subsequent_gsi_inserts() {
    use extenddb_storage_bigtable::data::encoding::row_key;
    use extenddb_storage_bigtable::data::item_ops::{ItemOps, now_millis};
    use extenddb_storage_bigtable::transact::{
        ParticipantMutation, ParticipantRow, TxnCoordinator, TxnOpPayload,
    };
    use extenddb_storage_bigtable::{gsi_worker, sweeper};
    use std::sync::atomic::Ordering;

    let Some((client, engine_clean, engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_ahead_tombstone");
    let desc = engine_clean
        .create_table(&acct, single_hash_table_with_all_gsi(&tbl))
        .await
        .unwrap();
    let ki = engine_clean.table_key_info(&acct, &tbl).await.unwrap();
    let dt = format!("t{}", &desc.table_id.replace('-', "")[..16]);
    let maps = ExpressionMaps::default();

    let item_va = s_item(&[("pk", "k_hot"), ("gsi_pk", "vA")]);
    let rk = row_key::encode_key(&item_va, &ki.key_schema).unwrap();

    // Seed row at an OCC version ahead of wall clock (e.g., sub-ms hot-key burst or peer clock skew).
    let v_ahead = now_millis() + 6_000;
    let coord = TxnCoordinator::new(&client, Duration::from_secs(2));
    let part = ParticipantRow {
        data_table: dt.clone(),
        row_key: rk.clone(),
    };
    let (_, started_at) = coord
        .open_with_token("txn-ahead-seed", std::slice::from_ref(&part), None)
        .await
        .unwrap();
    assert!(
        coord
            .place_intent_once("txn-ahead-seed", started_at, &part)
            .await
            .unwrap()
    );
    coord
        .try_commit_full(
            "txn-ahead-seed",
            started_at,
            &[ParticipantMutation {
                participant: part,
                payload: TxnOpPayload::Put {
                    item: item_va.clone(),
                },
                expected_version: None,
                row_existed: false,
                new_version: Some(v_ahead),
            }],
            None,
            None,
        )
        .await
        .unwrap()
        .unwrap();

    let key_hot = s_item(&[("pk", "k_hot")]);
    let _ = engine_clean.get_item(&ki, &key_hot).await.unwrap();
    engine_clean
        .put_item(&ki, item_va.clone(), false, None, &maps, None)
        .await
        .unwrap();

    proxy.shadow_drop_budget.store(6, Ordering::SeqCst);
    engine_proxy
        .delete_item(&ki, &key_hot, false, None, &maps, None)
        .await
        .unwrap();
    proxy.shadow_drop_budget.store(0, Ordering::SeqCst);

    // Direct reclamation attempt while wall clock has not caught up to the tombstone version must refuse.
    let ops = ItemOps::new(&client, &dt, 2);
    assert!(
        !ops.reclaim_version_only_row(&rk, v_ahead + 2)
            .await
            .unwrap(),
        "reclaim_version_only_row must refuse while wall clock <= expected_version"
    );

    tokio::time::sleep(Duration::from_millis(1_300)).await;
    sweeper::sweep_once(&engine_clean).await.unwrap();

    tokio::time::sleep(Duration::from_millis(900)).await;
    sweeper::sweep_once(&engine_clean).await.unwrap();

    engine_clean
        .put_item(&ki, item_va, false, None, &maps, None)
        .await
        .unwrap();

    sweeper::sweep_once(&engine_clean).await.unwrap();
    gsi_worker::sweep_once(&engine_clean).await.unwrap();

    let base_after = engine_clean.get_item(&ki, &key_hot).await.unwrap();
    let kc = parse_kc("gsi_pk = :v");
    let mut qmaps = ExpressionMaps::default();
    qmaps
        .values
        .insert("v".into(), AttributeValue::S("vA".into()));
    let (gsi_after, _) = engine_clean
        .query(&ki, &kc, &qmaps, true, None, None, Some("gsi_idx"))
        .await
        .unwrap();

    assert!(base_after.is_some());
    assert_eq!(
        gsi_after.len(),
        1,
        "Re-inserted item after ahead-of-clock delete must retain its live GSI entry: {gsi_after:?}"
    );
}

#[tokio::test]
async fn test_concurrent_put_item_during_stream_disable_never_exceeds_ending_sequence_number() {
    use extenddb_core::types::UpdateTableInput;
    use std::sync::atomic::Ordering;

    let Some((clean_client, engine_clean, engine_writer, proxy_writer, acct)) =
        setup_fault_proxy_context(10).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let emulator_host = clean_client.emulator_host.clone().unwrap();
    let proxy_closer = FaultInjectionProxy::start(emulator_host).await;
    let closer_cfg = BigtableStorageConfig {
        project_id: clean_client.project_id.clone(),
        instance_id: clean_client.instance_id.clone(),
        emulator_host: Some(proxy_closer.listen_addr.clone()),
        pool_size: 1,
        intent_timeout_secs: 10,
        ..BigtableStorageConfig::default()
    };
    let closer_client = Arc::new(BigtableClient::connect(&closer_cfg).await.unwrap());
    let engine_closer = Arc::new(BigtableEngine::new(
        closer_client.clone(),
        closer_client,
        10,
    ));

    let tbl = unique_name("tbl_stream_seal");
    let desc = engine_clean
        .create_table(
            &acct,
            CreateTableInput {
                table_name: tbl.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".into(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".into(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                deletion_protection_enabled: Some(false),
                stream_specification: Some(StreamSpecification {
                    stream_enabled: true,
                    stream_view_type: Some(StreamViewType::NewAndOldImages),
                }),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    let stream_arn = desc.latest_stream_arn.clone().unwrap();
    let ki = engine_clean.table_key_info(&acct, &tbl).await.unwrap();
    let maps = ExpressionMaps::default();
    let capture = StreamCapture {
        view_type: StreamViewType::NewAndOldImages,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };

    let target_shard = engine_clean
        .assign_shard(&acct, &tbl, "k_race")
        .await
        .unwrap();

    engine_clean
        .put_item(
            &ki,
            s_item(&[("pk", "k_race"), ("v", "seed")]),
            false,
            None,
            &maps,
            Some(&capture),
        )
        .await
        .unwrap();

    let _ = engine_writer
        .get_item(&ki, &s_item(&[("pk", "k_race")]))
        .await
        .unwrap();

    proxy_writer.intent_delay_ms.store(120, Ordering::SeqCst);
    proxy_writer
        .stream_record_delay_ms
        .store(320, Ordering::SeqCst);
    proxy_closer
        .ending_seq_delay_ms
        .store(180, Ordering::SeqCst);

    let ew = engine_writer.clone();
    let ki_w = ki.clone();
    let cap_w = StreamCapture {
        view_type: StreamViewType::NewAndOldImages,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };
    let w_task = tokio::spawn(async move {
        ew.put_item(
            &ki_w,
            s_item(&[("pk", "k_race"), ("v", "after_seal")]),
            false,
            None,
            &ExpressionMaps::default(),
            Some(&cap_w),
        )
        .await
        .unwrap()
    });

    tokio::time::sleep(Duration::from_millis(40)).await;
    let disable_in: UpdateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": tbl,
        "StreamSpecification": {
            "StreamEnabled": false
        }
    }))
    .unwrap();
    engine_closer
        .update_table(&acct, disable_in)
        .await
        .expect("update_table Disable streams");

    w_task.await.unwrap();

    let sdesc = engine_clean
        .describe_stream(
            &acct,
            &DescribeStreamInput {
                stream_arn: stream_arn.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .unwrap();
    let shard_desc = sdesc
        .shards
        .iter()
        .find(|s| s.shard_id == target_shard)
        .unwrap();
    let ending_seq = shard_desc
        .sequence_number_range
        .ending_sequence_number
        .clone()
        .expect("shard is closed with EndingSequenceNumber");

    let (recs, _) = engine_clean
        .get_stream_records(&acct, &stream_arn, &target_shard, None, 100)
        .await
        .unwrap();
    assert!(!recs.is_empty());
    let last_seq = recs.last().unwrap().dynamodb.sequence_number.clone();
    assert!(
        last_seq <= ending_seq,
        "Stream records must never exceed closed shard EndingSequenceNumber ({last_seq} > {ending_seq})"
    );

    // Defense-in-depth check: even if an unexposed record slot exists past `ending_seq`,
    // `get_stream_records` clamps at `ending_seq`.
    let post_seal_seq = extenddb_storage_bigtable::streams::slot_sequence_number(&target_shard, 99);
    assert!(post_seal_seq > ending_seq);
    let mut synthetic = recs.last().unwrap().clone();
    synthetic.dynamodb.sequence_number = post_seal_seq.clone();
    let cat = extenddb_storage_bigtable::catalog::Catalog::new(&clean_client);
    cat.put(
        &extenddb_storage_bigtable::catalog::keys::stream_record(&target_shard, &post_seal_seq),
        &serde_json::to_value(&synthetic).unwrap(),
    )
    .await
    .unwrap();

    let (clamped_recs, _) = engine_clean
        .get_stream_records(&acct, &stream_arn, &target_shard, None, 100)
        .await
        .unwrap();
    assert!(
        clamped_recs
            .iter()
            .all(|r| r.dynamodb.sequence_number <= ending_seq),
        "get_stream_records must clamp at EndingSequenceNumber"
    );
    let (after_end_recs, next_after) = engine_clean
        .get_stream_records(&acct, &stream_arn, &target_shard, Some(&ending_seq), 100)
        .await
        .unwrap();
    assert!(after_end_recs.is_empty());
    assert!(next_after.is_none());
}

#[tokio::test]
async fn test_slow_write_during_online_gsi_creation_preserves_and_updates_active_gsi_entry() {
    use extenddb_core::types::UpdateTableInput;
    use extenddb_storage_bigtable::{gsi_worker, sweeper};
    use std::sync::atomic::Ordering;

    let Some((_client, engine_clean, engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_online_gsi_drift");
    engine_clean
        .create_table(
            &acct,
            CreateTableInput {
                table_name: tbl.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".into(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".into(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    let ki = engine_clean.table_key_info(&acct, &tbl).await.unwrap();
    let maps = ExpressionMaps::default();

    engine_clean
        .put_item(
            &ki,
            s_item(&[("pk", "k1"), ("gsi_pk", "v1"), ("payload", "initial")]),
            false,
            None,
            &maps,
            None,
        )
        .await
        .unwrap();

    let _ = engine_proxy
        .get_item(&ki, &s_item(&[("pk", "k1")]))
        .await
        .unwrap();

    proxy.updated_val_delay_ms.store(1500, Ordering::SeqCst);
    proxy.shadow_pass_before_drop.store(2, Ordering::SeqCst);
    proxy.shadow_drop_budget.store(6, Ordering::SeqCst);

    let ep = engine_proxy.clone();
    let ki_slow = ki.clone();
    let slow_writer = tokio::spawn(async move {
        ep.put_item(
            &ki_slow,
            s_item(&[("pk", "k1"), ("gsi_pk", "v1"), ("payload", "updated")]),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .unwrap()
    });

    tokio::time::sleep(Duration::from_millis(50)).await;
    let add_gsi: UpdateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": tbl,
        "AttributeDefinitions": [
            { "AttributeName": "pk", "AttributeType": "S" },
            { "AttributeName": "gsi_pk", "AttributeType": "S" }
        ],
        "GlobalSecondaryIndexUpdates": [
            {
                "Create": {
                    "IndexName": "G1",
                    "KeySchema": [{ "AttributeName": "gsi_pk", "KeyType": "HASH" }],
                    "Projection": { "ProjectionType": "ALL" }
                }
            }
        ]
    }))
    .unwrap();
    let updated_desc = engine_clean.update_table(&acct, add_gsi).await.unwrap();
    assert_eq!(
        updated_desc.global_secondary_indexes.as_ref().unwrap()[0].index_status,
        "ACTIVE"
    );

    slow_writer.await.unwrap();
    proxy.shadow_drop_budget.store(0, Ordering::SeqCst);

    sweeper::sweep_once(&engine_clean).await.unwrap();
    gsi_worker::sweep_once(&engine_clean).await.unwrap();

    let live_base = engine_clean
        .get_item(&ki, &s_item(&[("pk", "k1")]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        live_base.get("payload"),
        Some(&AttributeValue::S("updated".to_string()))
    );

    let kc = parse_kc("gsi_pk = :v");
    let mut qmaps = ExpressionMaps::default();
    qmaps
        .values
        .insert("v".into(), AttributeValue::S("v1".into()));
    let fresh_ki = engine_clean.table_key_info(&acct, &tbl).await.unwrap();
    let (gsi_rows, _) = engine_clean
        .query(&fresh_ki, &kc, &qmaps, true, None, None, Some("G1"))
        .await
        .unwrap();

    assert_eq!(
        gsi_rows.len(),
        1,
        "Online GSI entry must remain present and updated after slow-write drift repair: {gsi_rows:?}"
    );
    assert_eq!(
        gsi_rows[0].get("payload"),
        Some(&AttributeValue::S("updated".to_string()))
    );
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_query_and_scan_resolve_deferred_committed_intents_and_lsi_writes() {
    use extenddb_core::types::LsiInput;

    let Some(ctx) = setup_emulator_context().await else {
        return;
    };
    let table_name = unique_name("qs_intent_lsi");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: table_name.clone(),
                key_schema: vec![
                    KeySchemaElement {
                        attribute_name: "pk".into(),
                        key_type: KeyType::Hash,
                    },
                    KeySchemaElement {
                        attribute_name: "sk".into(),
                        key_type: KeyType::Range,
                    },
                ],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "sk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "lsi_sk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                ],
                billing_mode: Some(BillingMode::PayPerRequest),
                local_secondary_indexes: Some(vec![LsiInput {
                    index_name: "L1".into(),
                    key_schema: vec![
                        KeySchemaElement {
                            attribute_name: "pk".into(),
                            key_type: KeyType::Hash,
                        },
                        KeySchemaElement {
                            attribute_name: "lsi_sk".into(),
                            key_type: KeyType::Range,
                        },
                    ],
                    projection: Projection {
                        projection_type: ProjectionType::All,
                        non_key_attributes: None,
                    },
                }]),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();

    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();

    // 1. Commit a fenced write without running post-commit `roll_forward`, and
    // query the LSI FIRST (before any base-table `Query`): `ensure_lsi_read_after_write`
    // must roll forward the `COMMITTED` coordinator entry so `L1` returns the item!
    let mut item1 = BTreeMap::new();
    item1.insert("pk".into(), AttributeValue::S("p1".into()));
    item1.insert("sk".into(), AttributeValue::S("s1".into()));
    item1.insert("lsi_sk".into(), AttributeValue::S("l_first".into()));
    item1.insert("val".into(), AttributeValue::S("lsi_first_visible".into()));
    let _tid1 = ctx
        .engine
        .debug_fenced_put_commit_only(&ki, item1, None)
        .await
        .unwrap();

    let kc = parse_kc("pk = :p");
    let mut maps = ExpressionMaps::default();
    maps.values
        .insert("p".into(), AttributeValue::S("p1".into()));

    let (lsi_rows, _) = ctx
        .engine
        .query(&ki, &kc, &maps, true, None, None, Some("L1"))
        .await
        .unwrap();
    assert_eq!(lsi_rows.len(), 1);
    assert_eq!(
        lsi_rows[0].get("lsi_sk"),
        Some(&AttributeValue::S("l_first".into()))
    );

    // 2. Stage a second deferred `COMMITTED` write and query the base table FIRST:
    // base-table `Query` must resolve `m:intent:<tid>` directly from `__extenddb_txn_log__`.
    let mut item2 = BTreeMap::new();
    item2.insert("pk".into(), AttributeValue::S("p1".into()));
    item2.insert("sk".into(), AttributeValue::S("s2".into()));
    item2.insert("lsi_sk".into(), AttributeValue::S("l_second".into()));
    item2.insert("val".into(), AttributeValue::S("committed_via_log".into()));
    let _tid2 = ctx
        .engine
        .debug_fenced_put_commit_only(&ki, item2, None)
        .await
        .unwrap();

    let (queried, _) = ctx
        .engine
        .query(&ki, &kc, &maps, true, None, None, None)
        .await
        .unwrap();
    assert_eq!(queried.len(), 2);
    assert_eq!(
        queried[1].get("val"),
        Some(&AttributeValue::S("committed_via_log".into()))
    );
}

#[tokio::test]
async fn test_query_and_scan_resolve_committed_2pc_intents_and_skip_tombstones() {
    use extenddb_storage_bigtable::data::encoding::row_key;
    use extenddb_storage_bigtable::data::item_ops::{ItemOps, next_occ_version};
    use extenddb_storage_bigtable::transact::{
        ParticipantMutation, ParticipantRow, TxnCoordinator, TxnOpPayload,
    };

    let Some(ctx) = setup_emulator_context().await else {
        return;
    };
    let tbl = unique_name("tbl_qs_intent_res");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: tbl.clone(),
                key_schema: vec![
                    KeySchemaElement {
                        attribute_name: "pk".into(),
                        key_type: KeyType::Hash,
                    },
                    KeySchemaElement {
                        attribute_name: "sk".into(),
                        key_type: KeyType::Range,
                    },
                ],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "sk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                ],
                billing_mode: Some(BillingMode::PayPerRequest),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl)
        .await
        .unwrap();
    let dt = ctx.engine.data_table_for(&ki).await.unwrap();
    let maps = ExpressionMaps::default();

    // Seed s1..s5, then delete s1 and s2 so they become pure `m:v` tombstones.
    for sk in ["s1", "s2", "s3", "s4", "s5"] {
        let item = BTreeMap::from([
            ("pk".into(), AttributeValue::S("p1".into())),
            ("sk".into(), AttributeValue::S(sk.into())),
            ("v".into(), AttributeValue::S("base".into())),
        ]);
        ctx.engine
            .put_item(&ki, item, false, None, &maps, None)
            .await
            .unwrap();
    }
    for sk in ["s1", "s2"] {
        let key = BTreeMap::from([
            ("pk".into(), AttributeValue::S("p1".into())),
            ("sk".into(), AttributeValue::S(sk.into())),
        ]);
        ctx.engine
            .delete_item(&ki, &key, false, None, &maps, None)
            .await
            .unwrap();
    }

    // Stage a `COMMITTED` 2PC transaction BEFORE `roll_forward`:
    // - `s0` has NO `d:*` cells yet (brand-new Put), only `m:intent:<tid>`
    // - `s3` has `d:*` cells + `m:intent:<tid>` for a committed Delete
    // - `s4` has `d:*` cells + `m:intent:<tid>` for a committed Put
    let mk_key = |sk: &str| {
        BTreeMap::from([
            ("pk".into(), AttributeValue::S("p1".into())),
            ("sk".into(), AttributeValue::S(sk.into())),
        ])
    };
    let p0 = ParticipantRow {
        data_table: dt.clone(),
        row_key: row_key::encode_key(&mk_key("s0"), &ki.key_schema).unwrap(),
    };
    let p3 = ParticipantRow {
        data_table: dt.clone(),
        row_key: row_key::encode_key(&mk_key("s3"), &ki.key_schema).unwrap(),
    };
    let p4 = ParticipantRow {
        data_table: dt.clone(),
        row_key: row_key::encode_key(&mk_key("s4"), &ki.key_schema).unwrap(),
    };

    let coord = TxnCoordinator::new(&ctx.client, Duration::from_secs(60));
    let txn_id = TxnCoordinator::new_txn_id();
    let parts = vec![p0.clone(), p3.clone(), p4.clone()];
    let (opened, started_at) = coord.open(&txn_id, &parts).await.unwrap();
    assert!(opened);
    for p in &parts {
        assert!(
            coord
                .place_intent_once(&txn_id, started_at, p)
                .await
                .unwrap()
        );
    }

    let ops = ItemOps::new(&ctx.client, &dt, 60);
    let snap_s3 = ops.get_row_snapshot_by_raw_key(&p3.row_key).await.unwrap();
    let snap_s4 = ops.get_row_snapshot_by_raw_key(&p4.row_key).await.unwrap();

    let item_s0 = BTreeMap::from([
        ("pk".into(), AttributeValue::S("p1".into())),
        ("sk".into(), AttributeValue::S("s0".into())),
        ("v".into(), AttributeValue::S("new_from_2pc".into())),
    ]);
    let item_s4 = BTreeMap::from([
        ("pk".into(), AttributeValue::S("p1".into())),
        ("sk".into(), AttributeValue::S("s4".into())),
        ("v".into(), AttributeValue::S("committed_2pc".into())),
    ]);
    let committed_muts = vec![
        ParticipantMutation {
            participant: p0,
            payload: TxnOpPayload::Put { item: item_s0 },
            expected_version: None,
            row_existed: false,
            new_version: Some(next_occ_version(None)),
        },
        ParticipantMutation {
            participant: p3,
            payload: TxnOpPayload::Delete,
            expected_version: snap_s3.version,
            row_existed: snap_s3.item.is_some(),
            new_version: Some(next_occ_version(snap_s3.version)),
        },
        ParticipantMutation {
            participant: p4,
            payload: TxnOpPayload::Put { item: item_s4 },
            expected_version: snap_s4.version,
            row_existed: snap_s4.item.is_some(),
            new_version: Some(next_occ_version(snap_s4.version)),
        },
    ];
    let commit_ts = coord
        .try_commit_full(&txn_id, started_at, &committed_muts, None, None)
        .await
        .unwrap();
    assert!(commit_ts.is_some());

    let kc = parse_kc("pk = :p");
    let mut qmaps = ExpressionMaps::default();
    qmaps
        .values
        .insert("p".into(), AttributeValue::S("p1".into()));

    // First verify standalone `QueryScan::new` (without engine cooperative roll-forward)
    // reloads `m:v` and resolves both `s0` (`expected_version = None`), `s3` (`Delete` on
    // `Some(ver)`), and `s4` (`Put` on `Some(ver)`) while skipping `s1`/`s2` tombstones.
    let standalone_qs =
        extenddb_storage_bigtable::data::query_scan::QueryScan::new(&ctx.client, &dt);
    let (standalone_p1, standalone_lek1) = standalone_qs
        .query(&ki, false, &kc, &qmaps, true, Some(2), None)
        .await
        .unwrap();
    assert_eq!(
        standalone_p1.len(),
        2,
        "standalone page1: {standalone_p1:?}"
    );
    assert_eq!(
        standalone_p1[0].get("sk"),
        Some(&AttributeValue::S("s0".into()))
    );
    assert_eq!(
        standalone_p1[1].get("sk"),
        Some(&AttributeValue::S("s4".into()))
    );
    assert_eq!(
        standalone_p1[1].get("v"),
        Some(&AttributeValue::S("committed_2pc".into()))
    );
    assert!(standalone_lek1.is_some());

    let (page1, lek1) = ctx
        .engine
        .query(&ki, &kc, &qmaps, true, Some(2), None, None)
        .await
        .unwrap();
    assert_eq!(page1.len(), 2, "Query Limit=2 page1: {page1:?}");
    assert_eq!(page1[0].get("sk"), Some(&AttributeValue::S("s0".into())));
    assert_eq!(
        page1[0].get("v"),
        Some(&AttributeValue::S("new_from_2pc".into()))
    );
    assert_eq!(page1[1].get("sk"), Some(&AttributeValue::S("s4".into())));
    assert_eq!(
        page1[1].get("v"),
        Some(&AttributeValue::S("committed_2pc".into()))
    );
    assert!(lek1.is_some());

    let (page2, _) = ctx
        .engine
        .query(&ki, &kc, &qmaps, true, Some(2), lek1.as_ref(), None)
        .await
        .unwrap();
    assert_eq!(page2.len(), 1, "Query Limit=2 page2: {page2:?}");
    assert_eq!(page2[0].get("sk"), Some(&AttributeValue::S("s5".into())));

    let (scan_p1, scan_lek1) = ctx
        .engine
        .scan(&ki, Some(2), None, None, None, None)
        .await
        .unwrap();
    assert_eq!(scan_p1.len(), 2, "Scan Limit=2 page1: {scan_p1:?}");
    assert_eq!(scan_p1[0].get("sk"), Some(&AttributeValue::S("s0".into())));
    assert_eq!(scan_p1[1].get("sk"), Some(&AttributeValue::S("s4".into())));
    let (scan_p2, _) = ctx
        .engine
        .scan(&ki, Some(2), scan_lek1.as_ref(), None, None, None)
        .await
        .unwrap();
    assert_eq!(scan_p2.len(), 1);
    assert_eq!(scan_p2[0].get("sk"), Some(&AttributeValue::S("s5".into())));
}

#[tokio::test]
async fn test_catalog_put_shadows_higher_ts_and_expired_lock_cannot_renew() {
    use extenddb_storage_bigtable::catalog::{CATALOG_TABLE, CF, Catalog, QUALIFIER};

    let Some(ctx) = setup_emulator_context().await else {
        return;
    };
    let cat = Catalog::new(&ctx.client);
    let key = format!("setting:skew_probe_{}", Uuid::new_v4().simple());

    // Simulate a peer with a +30s skewed clock having written a `c:j` cell in the future.
    let future_ts_micros =
        (time::OffsetDateTime::now_utc().unix_timestamp() + 30).saturating_mul(1_000_000);
    let mut data = ctx.client.data();
    data.mutate_row(MutateRowRequest {
        table_name: ctx.client.full_table_name(CATALOG_TABLE),
        app_profile_id: ctx.client.app_profile_id.clone().unwrap_or_default(),
        row_key: key.as_bytes().to_vec(),
        mutations: vec![Mutation {
            mutation: Some(mutation::Mutation::SetCell(mutation::SetCell {
                family_name: CF.into(),
                column_qualifier: QUALIFIER.to_vec(),
                timestamp_micros: future_ts_micros,
                value: serde_json::to_vec(&serde_json::json!({"v": "stale_future"})).unwrap(),
            })),
        }],
        ..MutateRowRequest::default()
    })
    .await
    .unwrap();
    assert_eq!(
        cat.get(&key).await.unwrap(),
        Some(serde_json::json!({"v": "stale_future"}))
    );

    // Both `Catalog::put` and `Catalog::put_if_present` must stamp strictly past
    // `future_ts_micros` so the new value is never shadowed.
    cat.put(&key, &serde_json::json!({"v": "fresh_put"}))
        .await
        .unwrap();
    assert_eq!(
        cat.get(&key).await.unwrap(),
        Some(serde_json::json!({"v": "fresh_put"}))
    );

    assert!(
        cat.put_if_present(&key, &serde_json::json!({"v": "fresh_present"}))
            .await
            .unwrap()
    );
    assert_eq!(
        cat.get(&key).await.unwrap(),
        Some(serde_json::json!({"v": "fresh_present"}))
    );

    // Also verify `Catalog::put` overwrites a corrupt non-JSON `c:j` cell at an even higher ts.
    data.mutate_row(MutateRowRequest {
        table_name: ctx.client.full_table_name(CATALOG_TABLE),
        app_profile_id: ctx.client.app_profile_id.clone().unwrap_or_default(),
        row_key: key.as_bytes().to_vec(),
        mutations: vec![Mutation {
            mutation: Some(mutation::Mutation::SetCell(mutation::SetCell {
                family_name: CF.into(),
                column_qualifier: QUALIFIER.to_vec(),
                timestamp_micros: future_ts_micros + 5_000_000,
                value: b"not-valid-json".to_vec(),
            })),
        }],
        ..MutateRowRequest::default()
    })
    .await
    .unwrap();
    cat.put(&key, &serde_json::json!({"v": "recovered_after_corrupt"}))
        .await
        .unwrap();
    assert_eq!(
        cat.get(&key).await.unwrap(),
        Some(serde_json::json!({"v": "recovered_after_corrupt"}))
    );

    // An expired catalog lock must NOT be resurrected by `renew_lock`.
    let lock_name = format!("exp_probe_{}", Uuid::new_v4().simple());
    assert!(
        cat.try_lock(&lock_name, "holder-1", Duration::from_millis(80))
            .await
            .unwrap()
    );
    tokio::time::sleep(Duration::from_millis(140)).await;
    assert!(
        !cat.renew_lock(&lock_name, "holder-1", Duration::from_secs(30))
            .await
            .unwrap(),
        "expired lock cell must not be renewed after its expiry timestamp passes"
    );
}

#[tokio::test]
async fn test_populated_catalog_without_ledger_reports_needs_attention() {
    use extenddb_storage::migrations::CatalogStatus;

    let suffix = &Uuid::new_v4().to_string().replace('-', "")[..8];
    let mut cfg = BigtableStorageConfig {
        project_id: format!("uninit-proj-{suffix}"),
        instance_id: format!("uninit-inst-{suffix}"),
        ..BigtableStorageConfig::default()
    };
    let Some((host, client)) = resolve_reachable_emulator_host(&cfg).await else {
        return;
    };
    cfg.emulator_host = Some(host);

    let bootstrapper = BigtableBootstrapper::new(cfg.clone());
    bootstrapper.create_catalog_db().await.unwrap();
    bootstrapper.create_data_db().await.unwrap();

    // Populate an application row in `__extenddb_catalog__` WITHOUT running migrations.
    let mut data = client.data();
    data.mutate_row(MutateRowRequest {
        table_name: client.full_table_name("__extenddb_catalog__"),
        app_profile_id: String::new(),
        row_key: b"account:123456789012".to_vec(),
        mutations: vec![Mutation {
            mutation: Some(mutation::Mutation::SetCell(mutation::SetCell {
                family_name: "c".into(),
                column_qualifier: vec![],
                timestamp_micros: 1_700_000_000_000,
                value: b"{\"account_id\":\"123456789012\"}".to_vec(),
            })),
        }],
        ..MutateRowRequest::default()
    })
    .await
    .unwrap();

    let conn = cfg.connection_string();
    let status = BigtableCatalogMigrations
        .status(&Target::at(&conn))
        .await
        .unwrap();
    assert!(
        matches!(status, CatalogStatus::NeedsAttention { .. }),
        "populated catalog with raw cell missing ledger/version must report NeedsAttention, got {status:?}"
    );

    // Also verify standard `c:j` JSON application rows and `run` refusal.
    data.mutate_row(MutateRowRequest {
        table_name: client.full_table_name("__extenddb_catalog__"),
        app_profile_id: String::new(),
        row_key: b"table_meta:123456789012:Orders".to_vec(),
        mutations: vec![Mutation {
            mutation: Some(mutation::Mutation::SetCell(mutation::SetCell {
                family_name: "c".into(),
                column_qualifier: b"j".to_vec(),
                timestamp_micros: 1_700_000_000_000,
                value: b"{\"table_name\":\"Orders\"}".to_vec(),
            })),
        }],
        ..MutateRowRequest::default()
    })
    .await
    .unwrap();
    let lock_err = BigtableCatalogMigrations
        .lock(&Target::at(&conn), Duration::from_secs(5))
        .await
        .expect_err("lock on populated uninitialized catalog must fail with NeedsAttention");
    assert!(
        matches!(
            lock_err,
            extenddb_storage::migrations::MigrationError::Status(
                CatalogStatus::NeedsAttention { .. }
            )
        ),
        "expected MigrationError::Status(NeedsAttention), got {lock_err:?}"
    );

    // Also verify `creating = true` (`init`) refuses a foreign/populated uninitialized
    // `__extenddb_catalog__` with `MigrationError::Refused` without writing any lock cell.
    let creating_target = Target {
        location: conn,
        data_store: Some(cfg.instance_id.clone()),
        data_connection: Some(cfg.instance_id.clone()),
        ..Target::default()
    };
    let creating_err = BigtableCatalogMigrations
        .lock(&creating_target, Duration::from_secs(2))
        .await
        .expect_err("creating lock on populated uninitialized catalog must be Refused");
    assert!(
        matches!(
            creating_err,
            extenddb_storage::migrations::MigrationError::Refused(_)
        ),
        "expected MigrationError::Refused, got {creating_err:?}"
    );
    assert!(
        extenddb_storage_bigtable::catalog::Catalog::new(&client)
            .get("lock:catalog_migrations")
            .await
            .unwrap()
            .is_none(),
        "refused init lock must write nothing to foreign catalog table"
    );
}

#[tokio::test]
async fn test_table_id_index_lookup_and_recreated_table_ignores_stale_ttl_entry() {
    use extenddb_core::types::DeleteTableInput;

    let Some(ctx) = setup_emulator_context().await else {
        return;
    };
    let table_name = unique_name("ttl_recreate");
    let make_input = |tname: &str| CreateTableInput {
        table_name: tname.to_owned(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "pk".into(),
            key_type: KeyType::Hash,
        }],
        attribute_definitions: vec![
            AttributeDefinition {
                attribute_name: "pk".into(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: "gpk".into(),
                attribute_type: ScalarAttributeType::S,
            },
        ],
        billing_mode: Some(BillingMode::PayPerRequest),
        global_secondary_indexes: Some(vec![GsiInput {
            index_name: "G1".into(),
            key_schema: vec![KeySchemaElement {
                attribute_name: "gpk".into(),
                key_type: KeyType::Hash,
            }],
            projection: Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            },
            provisioned_throughput: None,
            warm_throughput: None,
        }]),
        ..CreateTableInput::default()
    };

    let desc1 = ctx
        .engine
        .create_table(&ctx.account_id, make_input(&table_name))
        .await
        .unwrap();

    // Cold-engine `index_info_by_table_id` must resolve via `table_id_index:<id>`.
    let fresh_engine = BigtableEngine::new(ctx.client.clone(), ctx.client.clone(), 10);
    let idx_info = fresh_engine
        .index_info_by_table_id(&desc1.table_id, "G1")
        .await
        .unwrap();
    assert_eq!(idx_info.index_name, "G1");

    ctx.engine
        .update_ttl(&ctx.account_id, &table_name, "exp", true)
        .await
        .unwrap();
    ctx.engine
        .create_ttl_index(&ctx.account_id, &table_name, "exp")
        .await
        .unwrap();

    let ki1 = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let past_exp = (time::OffsetDateTime::now_utc().unix_timestamp() - 60).to_string();
    let mut item1 = BTreeMap::new();
    item1.insert("pk".into(), AttributeValue::S("same_pk".into()));
    item1.insert("exp".into(), AttributeValue::N(past_exp.clone()));
    ctx.engine
        .put_item(&ki1, item1, false, None, &ExpressionMaps::default(), None)
        .await
        .unwrap();

    // Delete and recreate the table under the exact same `(account_id, table_name)`
    // with TTL enabled and a live item at `"same_pk"` carrying a past `exp` (or
    // future `exp`): the old table's stale TTL entry must be retired by `table_id`
    // mismatch without touching the new table!
    ctx.engine
        .delete_table(
            &ctx.account_id,
            DeleteTableInput {
                table_name: table_name.clone(),
            },
        )
        .await
        .unwrap();

    let desc2 = ctx
        .engine
        .create_table(&ctx.account_id, make_input(&table_name))
        .await
        .unwrap();
    assert_ne!(desc1.table_id, desc2.table_id);
    ctx.engine
        .update_ttl(&ctx.account_id, &table_name, "exp", true)
        .await
        .unwrap();
    ctx.engine
        .create_ttl_index(&ctx.account_id, &table_name, "exp")
        .await
        .unwrap();

    let ki2 = ctx
        .engine
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .unwrap();
    let future_exp = (time::OffsetDateTime::now_utc().unix_timestamp() + 3_600).to_string();
    let mut item2 = BTreeMap::new();
    item2.insert("pk".into(), AttributeValue::S("same_pk".into()));
    item2.insert("exp".into(), AttributeValue::N(future_exp));
    ctx.engine
        .put_item(&ki2, item2, false, None, &ExpressionMaps::default(), None)
        .await
        .unwrap();

    sweep_once(&ctx.engine).await.unwrap();
    let still_live = ctx
        .engine
        .get_item(
            &ki2,
            &BTreeMap::from([("pk".into(), AttributeValue::S("same_pk".into()))]),
        )
        .await
        .unwrap();
    assert!(
        still_live.is_some(),
        "recreated table's item must remain live when sweeping old table_id's stale TTL entry"
    );
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_sweeper_reclaims_due_tombstones_despite_young_pending_txn_on_other_table() {
    use extenddb_storage_bigtable::sweeper;

    let Some(ctx) = setup_emulator_context().await else {
        return;
    };
    let tbl_a = unique_name("tomb_tbl_a");
    let tbl_b = unique_name("tomb_tbl_b");
    for t in [&tbl_a, &tbl_b] {
        ctx.engine
            .create_table(
                &ctx.account_id,
                CreateTableInput {
                    table_name: t.clone(),
                    key_schema: vec![KeySchemaElement {
                        attribute_name: "pk".into(),
                        key_type: KeyType::Hash,
                    }],
                    attribute_definitions: vec![AttributeDefinition {
                        attribute_name: "pk".into(),
                        attribute_type: ScalarAttributeType::S,
                    }],
                    billing_mode: Some(BillingMode::PayPerRequest),
                    ..CreateTableInput::default()
                },
            )
            .await
            .unwrap();
    }

    let ki_a = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl_a)
        .await
        .unwrap();
    let ki_b = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl_b)
        .await
        .unwrap();
    let key_a = BTreeMap::from([("pk".into(), AttributeValue::S("row_a".into()))]);
    let key_protected = BTreeMap::from([("pk".into(), AttributeValue::S("row_protected".into()))]);
    for k in [&key_a, &key_protected] {
        ctx.engine
            .put_item(
                &ki_a,
                k.clone(),
                false,
                None,
                &ExpressionMaps::default(),
                None,
            )
            .await
            .unwrap();
        ctx.engine
            .delete_item(&ki_a, k, false, None, &ExpressionMaps::default(), None)
            .await
            .unwrap();
    }

    // Open a young `< 60s` `PENDING` transaction on `tbl_b`.
    let item_b = BTreeMap::from([("pk".into(), AttributeValue::S("row_b".into()))]);
    let _pending_tid = ctx
        .engine
        .debug_fenced_put_open_intent_only(&ki_b, &item_b)
        .await
        .unwrap();

    // Stage a young (`start > cutoff`) unrolled `COMMITTED` entry targeting `row_protected`
    // on `tbl_a`: `row_protected`'s tombstone must remain guarded while `row_a` on the SAME
    // table `tbl_a` is reclaimed without starvation.
    let dt_a = ctx.engine.data_table_for(&ki_a).await.unwrap();
    let rk_a =
        extenddb_storage_bigtable::data::encoding::row_key::encode_key(&key_a, &ki_a.key_schema)
            .unwrap();
    let rk_protected = extenddb_storage_bigtable::data::encoding::row_key::encode_key(
        &key_protected,
        &ki_a.key_schema,
    )
    .unwrap();
    let coord = extenddb_storage_bigtable::transact::TxnCoordinator::new(
        &ctx.client,
        Duration::from_secs(60),
    );
    let young_commit_id = extenddb_storage_bigtable::transact::TxnCoordinator::new_txn_id();
    let prot_part = extenddb_storage_bigtable::transact::ParticipantRow {
        data_table: dt_a.clone(),
        row_key: rk_protected.clone(),
    };
    let (opened, started_at) = coord
        .open(&young_commit_id, std::slice::from_ref(&prot_part))
        .await
        .unwrap();
    assert!(opened);
    coord
        .try_commit_full(
            &young_commit_id,
            started_at,
            &[extenddb_storage_bigtable::transact::ParticipantMutation {
                participant: prot_part,
                payload: extenddb_storage_bigtable::transact::TxnOpPayload::Put {
                    item: key_protected.clone(),
                },
                expected_version: None,
                row_existed: false,
                new_version: Some(1),
            }],
            None,
            None,
        )
        .await
        .unwrap();

    sweeper::sweep_once_with_tombstone_cutoff(&ctx.engine, Some(u64::MAX))
        .await
        .unwrap();

    let mut data = ctx.client.data();
    let raw_rows_a = data
        .read_rows(ReadRowsRequest {
            table_name: ctx.client.full_table_name(&dt_a),
            app_profile_id: String::new(),
            rows: Some(RowSet {
                row_keys: vec![rk_a],
                row_ranges: vec![],
            }),
            ..ReadRowsRequest::default()
        })
        .await
        .unwrap();
    assert!(
        raw_rows_a.is_empty(),
        "due pure-tombstone row_a on tbl_a must be reclaimed despite young PENDING/COMMITTED txns on other rows"
    );

    let raw_rows_protected = data
        .read_rows(ReadRowsRequest {
            table_name: ctx.client.full_table_name(&dt_a),
            app_profile_id: String::new(),
            rows: Some(RowSet {
                row_keys: vec![rk_protected],
                row_ranges: vec![],
            }),
            ..ReadRowsRequest::default()
        })
        .await
        .unwrap();
    assert_eq!(
        raw_rows_protected.len(),
        1,
        "tombstone for row with unrolled young COMMITTED mutation must not be prematurely reclaimed"
    );
}

#[tokio::test]
async fn test_leased_secret_paging_and_4kb_ttl_digest_eviction() {
    use extenddb_storage::secret_keys::SecretTable;
    use extenddb_storage_bigtable::catalog::Catalog;

    let Some(ctx) = setup_emulator_context().await else {
        return;
    };

    // 1. Bounded `read_secret_page` (`page_size = 2` over >= 5 keys) via `LockedStores::management()`.
    let conn = ctx.config.connection_string();
    let held = BigtableCatalogMigrations
        .lock(&Target::at(&conn), Duration::from_secs(5))
        .await
        .unwrap();
    let stores = BigtableCatalogMigrations
        .locked_stores(&held, None)
        .await
        .unwrap();
    let mgmt = stores.management();
    let acct_sec = "888899990000";
    mgmt.create_account(acct_sec, "sec_acct").await.unwrap();
    mgmt.create_user(acct_sec, "u_sec", Some("hash"))
        .await
        .unwrap();
    let cat = Catalog::new(&ctx.client);
    let prefix_tag = &Uuid::new_v4().simple().to_string()[..8].to_uppercase();
    for idx in 1..=5 {
        let akid = format!("AKIAEXTENDDB{prefix_tag}{idx:02}");
        cat.put(
            &format!("access_key:{akid}"),
            &serde_json::json!({
                "access_key_id": akid,
                "account_id": acct_sec,
                "user_name": "u_sec",
                "secret_key_encrypted_b64": "AQIDBA==",
                "is_active": true,
                "created_at": "2026-01-01T00:00:00Z",
            }),
        )
        .await
        .unwrap();
    }

    let mut matched = 0usize;
    let mut cursor: Option<String> = None;
    let mut pages = 0usize;
    loop {
        let page = mgmt
            .read_secret_page(SecretTable::AccessKeys, cursor.as_deref(), 2)
            .await
            .unwrap();
        assert!(page.rows.len() <= 2);
        pages += 1;
        for rec in page.rows {
            if rec
                .access_key_id
                .starts_with(&format!("AKIAEXTENDDB{prefix_tag}"))
            {
                matched += 1;
            }
        }
        match page.next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    assert_eq!(matched, 5);
    assert!(pages >= 3);
    drop(stores);
    BigtableCatalogMigrations.release(held).await;

    // 2. Near-4,096-byte composite base row key + 220-char table name: inline TTL
    // row key would exceed 4,096 bytes, exercising `[0x44][SHA-256:32]` + `tv1:` end-to-end.
    let long_tbl = format!(
        "t_{}_{}",
        &Uuid::new_v4().simple().to_string()[..8],
        "x".repeat(210)
    );
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: long_tbl.clone(),
                key_schema: vec![
                    KeySchemaElement {
                        attribute_name: "pk".into(),
                        key_type: KeyType::Hash,
                    },
                    KeySchemaElement {
                        attribute_name: "sk".into(),
                        key_type: KeyType::Range,
                    },
                ],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "sk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                ],
                billing_mode: Some(BillingMode::PayPerRequest),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    ctx.engine
        .update_ttl(&ctx.account_id, &long_tbl, "ttl_exp", true)
        .await
        .unwrap();
    ctx.engine
        .create_ttl_index(&ctx.account_id, &long_tbl, "ttl_exp")
        .await
        .unwrap();

    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &long_tbl)
        .await
        .unwrap();
    // Base composite key = 1 + 4 + 3,900 + 1 + 150 = 4,056 B (`<= 4,096 B`),
    // while `11 + 12 + 221 + 4,056 = 4,300 > 4,096 B` genuinely triggers
    // `[0x44][SHA-256:32]` + `tv1:` digest encoding on `cbtemulator`.
    let big_pk = "p".repeat(3_900);
    let big_sk = "s".repeat(150);
    let past_exp_num = time::OffsetDateTime::now_utc().unix_timestamp() - 120;
    let past_exp = past_exp_num.to_string();
    let big_item = BTreeMap::from([
        ("pk".into(), AttributeValue::S(big_pk.clone())),
        ("sk".into(), AttributeValue::S(big_sk.clone())),
        ("ttl_exp".into(), AttributeValue::N(past_exp)),
    ]);
    let big_key = BTreeMap::from([
        ("pk".into(), AttributeValue::S(big_pk)),
        ("sk".into(), AttributeValue::S(big_sk)),
    ]);
    let raw_base_rk =
        extenddb_storage_bigtable::data::encoding::row_key::encode_key(&big_key, &ki.key_schema)
            .unwrap();
    let expected_ttl_rk = extenddb_storage_bigtable::data::encoding::ttl_key::encode_ttl_key(
        &ctx.account_id,
        &long_tbl,
        Some(&ki.table_id),
        &raw_base_rk,
        past_exp_num,
    );
    assert!(
        expected_ttl_rk.len() < 600,
        "expected digested TTL row key (<600 B), got {} B",
        expected_ttl_rk.len()
    );

    ctx.engine
        .put_item(&ki, big_item, false, None, &ExpressionMaps::default(), None)
        .await
        .unwrap();

    sweep_once(&ctx.engine).await.unwrap();
    assert!(
        ctx.engine.get_item(&ki, &big_key).await.unwrap().is_none(),
        "digested >4KiB TTL index entry must evict expired max-size composite key item"
    );
}

#[tokio::test]
async fn test_stream_at_timestamp_millisecond_precision_fencing_and_paging() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let tbl = unique_name("bt_stream_at_ts");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: tbl.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".into(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".into(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                stream_specification: Some(StreamSpecification {
                    stream_enabled: true,
                    stream_view_type: Some(StreamViewType::NewAndOldImages),
                }),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();

    let desc = ctx
        .engine
        .describe_table(
            &ctx.account_id,
            DescribeTableInput {
                table_name: tbl.clone(),
            },
        )
        .await
        .unwrap();
    let stream_arn = desc.latest_stream_arn.clone().expect("latest_stream_arn");
    let stream_desc = ctx
        .engine
        .describe_stream(
            &ctx.account_id,
            &DescribeStreamInput {
                stream_arn: stream_arn.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .unwrap();
    assert!(stream_desc.shards.len() >= 2);
    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl)
        .await
        .unwrap();
    let shard_id = ctx
        .engine
        .assign_shard(&ctx.account_id, &tbl, "k")
        .await
        .unwrap();
    let other_shard_id = stream_desc
        .shards
        .iter()
        .map(|s| s.shard_id.clone())
        .find(|sid| sid != &shard_id)
        .expect("a second shard in the same stream");

    // Non-existent shard and empty open shards all resolve to `None`.
    assert_eq!(
        ctx.engine
            .first_sequence_number_at_or_after("shardId-missing-0000000000000000", 0)
            .await
            .unwrap(),
        None
    );
    for sh in &stream_desc.shards {
        assert_eq!(
            ctx.engine
                .first_sequence_number_at_or_after(&sh.shard_id, 0)
                .await
                .unwrap(),
            None
        );
    }

    // 1. Live single-item `PutItem` and 2PC `TransactWriteItems` both capture
    //    millisecond `created_at_ms` from the same clock read as
    //    `ApproximateCreationDateTime` and support exact ms seeks.
    let capture = StreamCapture {
        view_type: StreamViewType::NewAndOldImages,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };
    let (_, before_live_ms) = extenddb_storage_bigtable::streams::current_stream_clock();
    ctx.engine
        .put_item(
            &ki,
            s_item(&[("pk", "k"), ("v", "first")]),
            false,
            None,
            &ExpressionMaps::default(),
            Some(&capture),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(40)).await;
    let (_, between_1_2_ms) = extenddb_storage_bigtable::streams::current_stream_clock();
    tokio::time::sleep(Duration::from_millis(40)).await;
    ctx.engine
        .put_item(
            &ki,
            s_item(&[("pk", "k"), ("v", "second")]),
            false,
            None,
            &ExpressionMaps::default(),
            Some(&capture),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(40)).await;
    let (_, between_2_3_ms) = extenddb_storage_bigtable::streams::current_stream_clock();
    tokio::time::sleep(Duration::from_millis(40)).await;

    let txn_item = s_item(&[("pk", "k"), ("v", "third")]);
    let empty_maps = ExpressionMaps::default();
    ctx.engine
        .transact_write_items(
            &[TransactWriteOp::Put {
                key_info: &ki,
                item: &txn_item,
                condition: None,
                maps: &empty_maps,
                return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                stream: Some(capture.clone()),
            }],
            None,
        )
        .await
        .unwrap();
    let (_, after_live_ms) = extenddb_storage_bigtable::streams::current_stream_clock();

    let (live_recs, _) = ctx
        .engine
        .get_stream_records(&ctx.account_id, &stream_arn, &shard_id, None, 100)
        .await
        .unwrap();
    assert_eq!(live_recs.len(), 3);
    let seq1 = live_recs[0].dynamodb.sequence_number.clone();
    let seq2 = live_recs[1].dynamodb.sequence_number.clone();
    let seq3 = live_recs[2].dynamodb.sequence_number.clone();

    let cat = extenddb_storage_bigtable::catalog::Catalog::new(ctx.client.as_ref());
    let mut rec_ms = Vec::with_capacity(3);
    for rec in &live_recs {
        let raw = cat
            .get(&extenddb_storage_bigtable::catalog::keys::stream_record(
                &shard_id,
                &rec.dynamodb.sequence_number,
            ))
            .await
            .unwrap()
            .expect("raw stream record row");
        let (decoded, ms) = extenddb_storage_bigtable::streams::decode_stored_record(raw)
            .expect("decode stored stream record");
        assert_eq!(
            ms.div_euclid(1_000),
            decoded.dynamodb.approximate_creation_date_time,
            "created_at_ms and ApproximateCreationDateTime must share one clock read"
        );
        rec_ms.push(ms);
    }
    assert!(rec_ms[0] >= before_live_ms && rec_ms[0] <= between_1_2_ms);
    assert!(rec_ms[1] >= between_1_2_ms && rec_ms[1] <= between_2_3_ms);
    assert!(rec_ms[2] >= between_2_3_ms && rec_ms[2] <= after_live_ms);

    // Plant a record on a different shard at slot 1 inside the timestamp range
    // to prove `first_sequence_number_at_or_after` stays isolated to `shard_id`.
    let mut other_rec = live_recs[0].clone();
    other_rec.event_id = format!("evt-other-{}", Uuid::new_v4().simple());
    extenddb_storage_bigtable::streams::write_record_ordered_at(
        &cat,
        &other_shard_id,
        &other_rec,
        Some(rec_ms[0] + 2),
        None,
    )
    .await
    .unwrap()
    .expect("other shard record");

    // Exact millisecond boundaries (at-or-after, +1 ms skips, past newest -> None).
    for (at_ms, want) in [
        (0i64, Some(seq1.as_str())),
        (rec_ms[0] - 10_000, Some(seq1.as_str())),
        (rec_ms[0], Some(seq1.as_str())),
        (rec_ms[0] + 1, Some(seq2.as_str())),
        (between_1_2_ms, Some(seq2.as_str())),
        (rec_ms[1], Some(seq2.as_str())),
        (rec_ms[1] + 1, Some(seq3.as_str())),
        (between_2_3_ms, Some(seq3.as_str())),
        (rec_ms[2], Some(seq3.as_str())),
        (rec_ms[2] + 1, None),
        (after_live_ms + 1, None),
    ] {
        assert_eq!(
            ctx.engine
                .first_sequence_number_at_or_after(&shard_id, at_ms)
                .await
                .unwrap()
                .as_deref(),
            want,
            "at_ms={at_ms}"
        );
    }

    // Engine `resolve_at_timestamp` protocol: `n - 1` inclusive seek reads from
    // `seq2`, and post-tip fallback (`tip` captured before seek) observes a
    // subsequent write.
    let width = ctx.engine.sequence_number_width();
    let after_for_seq2 = format!("{:0>width$}", seq2.parse::<u128>().unwrap() - 1);
    let (from_seq2, _) = ctx
        .engine
        .get_stream_records(
            &ctx.account_id,
            &stream_arn,
            &shard_id,
            Some(&after_for_seq2),
            100,
        )
        .await
        .unwrap();
    let from_seq2_seqs: Vec<String> = from_seq2
        .into_iter()
        .map(|r| r.dynamodb.sequence_number)
        .collect();
    assert_eq!(from_seq2_seqs, vec![seq2.clone(), seq3.clone()]);

    let tip = ctx
        .engine
        .latest_sequence_number(&shard_id)
        .await
        .unwrap()
        .expect("tip after 3 writes");
    assert_eq!(tip, seq3);
    ctx.engine
        .put_item(
            &ki,
            s_item(&[("pk", "k"), ("v", "fourth")]),
            false,
            None,
            &ExpressionMaps::default(),
            Some(&capture),
        )
        .await
        .unwrap();
    let (after_tip, _) = ctx
        .engine
        .get_stream_records(&ctx.account_id, &stream_arn, &shard_id, Some(&tip), 100)
        .await
        .unwrap();
    assert_eq!(after_tip.len(), 1);
    assert_eq!(
        after_tip[0]
            .dynamodb
            .new_image
            .as_ref()
            .and_then(|img| img.get("v")),
        Some(&AttributeValue::S("fourth".into()))
    );

    // 2. Same-second fractional separation, out-of-order / clamped timestamps,
    //    legacy row fallback without `created_at_ms`, and multi-page scanning.
    let base_sec = live_recs[2].dynamodb.approximate_creation_date_time + 100;
    let base_ms = base_sec * 1_000;
    let make_rec = |tag: &str, approx_sec: i64| {
        let mut r = live_recs[0].clone();
        r.event_id = format!("evt-{tag}-{}", Uuid::new_v4().simple());
        r.dynamodb.approximate_creation_date_time = approx_sec;
        r
    };
    let seq5 = extenddb_storage_bigtable::streams::write_record_ordered_at(
        &cat,
        &shard_id,
        &make_rec("s5", base_sec),
        Some(base_ms + 50),
        None,
    )
    .await
    .unwrap()
    .expect("slot 5");
    // Slot 6 has a later timestamp than slot 7 to simulate a backward clock step.
    let seq6 = extenddb_storage_bigtable::streams::write_record_ordered_at(
        &cat,
        &shard_id,
        &make_rec("s6", base_sec),
        Some(base_ms + 700),
        None,
    )
    .await
    .unwrap()
    .expect("slot 6");
    let seq7 = extenddb_storage_bigtable::streams::write_record_ordered_at(
        &cat,
        &shard_id,
        &make_rec("s7", base_sec),
        Some(base_ms + 300),
        None,
    )
    .await
    .unwrap()
    .expect("slot 7");
    assert!(seq7 > seq6, "slot 7 sequence must follow slot 6");

    // Slot 8: legacy row without `created_at_ms` falls back to whole seconds * 1_000.
    let seq8 = extenddb_storage_bigtable::streams::slot_sequence_number(&shard_id, 8);
    let mut legacy_rec = make_rec("s8", base_sec + 5);
    legacy_rec.dynamodb.sequence_number.clone_from(&seq8);
    cat.put(
        &extenddb_storage_bigtable::catalog::keys::stream_record(&shard_id, &seq8),
        &serde_json::to_value(&legacy_rec).unwrap(),
    )
    .await
    .unwrap();
    // The planted row sits above the shard's cursor, so it is not part of the
    // stream yet. The tail probe of `latest_sequence_number` moves the cursor
    // over it, as a writer would after claiming the slot.
    assert_eq!(
        extenddb_storage_bigtable::streams::first_sequence_number_at_or_after_paged(
            &cat,
            &shard_id,
            base_ms + 701,
            2,
        )
        .await
        .unwrap(),
        None,
        "a record above the cursor of an open shard is not returned"
    );
    assert_eq!(
        ctx.engine
            .latest_sequence_number(&shard_id)
            .await
            .unwrap()
            .as_deref(),
        Some(seq8.as_str())
    );

    // Paged seek (`page_size = 2`) exercises cursor advancement across multiple pages.
    assert_eq!(
        extenddb_storage_bigtable::streams::first_sequence_number_at_or_after_paged(
            &cat, &shard_id, base_ms, 2,
        )
        .await
        .unwrap()
        .as_deref(),
        Some(seq5.as_str())
    );
    assert_eq!(
        extenddb_storage_bigtable::streams::first_sequence_number_at_or_after_paged(
            &cat,
            &shard_id,
            base_ms + 51,
            2,
        )
        .await
        .unwrap()
        .as_deref(),
        Some(seq6.as_str())
    );
    assert_eq!(
        extenddb_storage_bigtable::streams::first_sequence_number_at_or_after_paged(
            &cat,
            &shard_id,
            base_ms + 300,
            2,
        )
        .await
        .unwrap()
        .as_deref(),
        Some(seq6.as_str()),
        "seek under backward clock step must return MIN(sequence_number) with created_at_ms >= at_ms"
    );
    assert_eq!(
        extenddb_storage_bigtable::streams::first_sequence_number_at_or_after_paged(
            &cat,
            &shard_id,
            base_ms + 701,
            2,
        )
        .await
        .unwrap()
        .as_deref(),
        Some(seq8.as_str())
    );
    assert_eq!(
        extenddb_storage_bigtable::streams::first_sequence_number_at_or_after_paged(
            &cat,
            &shard_id,
            (base_sec + 5) * 1_000 + 1,
            2,
        )
        .await
        .unwrap(),
        None
    );

    // 3. Closed-shard fencing: disable the stream, plant an uncleaned row past
    //    `ending_sequence_number`, and confirm both `first_sequence_number_at_or_after`
    //    and `latest_sequence_number` never expose records past `ending_sequence_number`.
    ctx.engine
        .update_table(
            &ctx.account_id,
            extenddb_core::types::UpdateTableInput {
                table_name: tbl.clone(),
                billing_mode: None,
                table_throughput_mode: None,
                provisioned_throughput: None,
                deletion_protection_enabled: None,
                global_secondary_index_updates: None,
                attribute_definitions: None,
                stream_specification: Some(StreamSpecification {
                    stream_enabled: false,
                    stream_view_type: None,
                }),
                table_class: None,
                on_demand_throughput: None,
                vector_index_updates: None,
                warm_throughput: None,
                sse_specification: None,
            },
        )
        .await
        .unwrap();

    let closed_desc = ctx
        .engine
        .describe_stream(
            &ctx.account_id,
            &DescribeStreamInput {
                stream_arn: stream_arn.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .unwrap();
    let ending_seq = closed_desc
        .shards
        .iter()
        .find(|s| s.shard_id == shard_id)
        .and_then(|s| s.sequence_number_range.ending_sequence_number.clone())
        .expect("ending_sequence_number after disable");
    let ending_slot =
        extenddb_storage_bigtable::streams::parse_slot_from_sequence(&ending_seq).expect("slot");
    let post_seal_seq =
        extenddb_storage_bigtable::streams::slot_sequence_number(&shard_id, ending_slot + 1);
    let mut post_seal_rec = make_rec("post-seal", base_sec + 500);
    post_seal_rec
        .dynamodb
        .sequence_number
        .clone_from(&post_seal_seq);
    let mut post_seal_val = serde_json::to_value(&post_seal_rec).unwrap();
    post_seal_val.as_object_mut().unwrap().insert(
        "created_at_ms".into(),
        serde_json::Value::from((base_sec + 500) * 1_000),
    );
    cat.put(
        &extenddb_storage_bigtable::catalog::keys::stream_record(&shard_id, &post_seal_seq),
        &post_seal_val,
    )
    .await
    .unwrap();

    assert_eq!(
        ctx.engine
            .first_sequence_number_at_or_after(&shard_id, (base_sec + 100) * 1_000)
            .await
            .unwrap(),
        None,
        "first_sequence_number_at_or_after must never expose records past EndingSequenceNumber"
    );
    assert_eq!(
        ctx.engine
            .latest_sequence_number(&shard_id)
            .await
            .unwrap()
            .as_deref(),
        Some(ending_seq.as_str()),
        "latest_sequence_number must never probe past EndingSequenceNumber on a closed shard"
    );

    // 4. Millisecond retention pruning: re-enable the stream to obtain a fresh
    //    open shard while keeping `shard_id` closed, plant an expired (>24h)
    //    record and a retained (<24h) record on the open shard plus an expired
    //    post-seal orphan row on closed `shard_id`, sweep via
    //    `cleanup_expired_stream_records(24)`, and confirm expired rows are
    //    deleted while the retained row survives and closed-shard
    //    `ShardMeta.last_sequence_number` never advances past `ending_seq`.
    ctx.engine
        .update_table(
            &ctx.account_id,
            extenddb_core::types::UpdateTableInput {
                table_name: tbl.clone(),
                billing_mode: None,
                table_throughput_mode: None,
                provisioned_throughput: None,
                deletion_protection_enabled: None,
                global_secondary_index_updates: None,
                attribute_definitions: None,
                stream_specification: Some(StreamSpecification {
                    stream_enabled: true,
                    stream_view_type: Some(StreamViewType::NewAndOldImages),
                }),
                table_class: None,
                on_demand_throughput: None,
                vector_index_updates: None,
                warm_throughput: None,
                sse_specification: None,
            },
        )
        .await
        .unwrap();
    let open_shard_id = ctx
        .engine
        .assign_shard(&ctx.account_id, &tbl, "retention-k")
        .await
        .unwrap();
    let (now_secs, now_ms) = extenddb_storage_bigtable::streams::current_stream_clock();
    let expired_ms = now_ms - 24 * 3_600_000 - 2_000;
    let retained_ms = now_ms - 24 * 3_600_000 + 5_000;
    let expired_seq = extenddb_storage_bigtable::streams::write_record_ordered_at(
        &cat,
        &open_shard_id,
        &make_rec("expired-24h", expired_ms.div_euclid(1_000)),
        Some(expired_ms),
        None,
    )
    .await
    .unwrap()
    .expect("expired record slot");
    let retained_seq = extenddb_storage_bigtable::streams::write_record_ordered_at(
        &cat,
        &open_shard_id,
        &make_rec("retained-24h", retained_ms.div_euclid(1_000)),
        Some(retained_ms),
        None,
    )
    .await
    .unwrap()
    .expect("retained record slot");

    let expired_post_seal_seq =
        extenddb_storage_bigtable::streams::slot_sequence_number(&shard_id, ending_slot + 2);
    let mut expired_post_seal_rec = make_rec("expired-post-seal", now_secs - 25 * 3_600);
    expired_post_seal_rec
        .dynamodb
        .sequence_number
        .clone_from(&expired_post_seal_seq);
    let mut expired_post_seal_val = serde_json::to_value(&expired_post_seal_rec).unwrap();
    expired_post_seal_val.as_object_mut().unwrap().insert(
        "created_at_ms".to_owned(),
        serde_json::Value::from(expired_ms),
    );
    let expired_post_seal_rk =
        extenddb_storage_bigtable::catalog::keys::stream_record(&shard_id, &expired_post_seal_seq);
    cat.put(&expired_post_seal_rk, &expired_post_seal_val)
        .await
        .unwrap();

    let pruned = ctx
        .engine
        .cleanup_expired_stream_records(24)
        .await
        .expect("cleanup_expired_stream_records(24)");
    assert!(
        pruned >= 2,
        "expected expired record and expired post-seal orphan to be pruned, got {pruned}"
    );
    assert!(
        cat.get(&extenddb_storage_bigtable::catalog::keys::stream_record(
            &open_shard_id,
            &expired_seq,
        ))
        .await
        .unwrap()
        .is_none(),
        "expired record (>24h) must be removed by millisecond retention cleanup"
    );
    assert!(
        cat.get(&extenddb_storage_bigtable::catalog::keys::stream_record(
            &open_shard_id,
            &retained_seq,
        ))
        .await
        .unwrap()
        .is_some(),
        "record within 24h retention must not be removed"
    );
    assert!(
        cat.get(&expired_post_seal_rk).await.unwrap().is_none(),
        "expired post-seal orphan row must be deleted by retention cleanup"
    );
    let closed_meta: extenddb_storage_bigtable::streams::ShardMeta = serde_json::from_value(
        cat.get(&extenddb_storage_bigtable::catalog::keys::stream_shard(
            &shard_id,
        ))
        .await
        .unwrap()
        .expect("closed shard meta"),
    )
    .unwrap();
    assert!(
        closed_meta
            .last_sequence_number
            .as_deref()
            .is_none_or(|last| last <= ending_seq.as_str()),
        "retention pruning an expired post-seal orphan must not advance ShardMeta.last_sequence_number past EndingSequenceNumber"
    );
    assert_eq!(
        ctx.engine
            .latest_sequence_number(&shard_id)
            .await
            .unwrap()
            .as_deref(),
        Some(ending_seq.as_str()),
        "latest_sequence_number must stay clamped at EndingSequenceNumber after pruning"
    );
}

#[tokio::test]
async fn test_query_begins_with_max_unicode_scalar_base_gsi_and_lsi() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let tbl = unique_name("bt_bw_max");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: tbl.clone(),
                key_schema: vec![
                    KeySchemaElement {
                        attribute_name: "pk".into(),
                        key_type: KeyType::Hash,
                    },
                    KeySchemaElement {
                        attribute_name: "sk".into(),
                        key_type: KeyType::Range,
                    },
                ],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "sk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "gpk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "gsk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "lsk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                ],
                local_secondary_indexes: Some(vec![extenddb_core::types::LsiInput {
                    index_name: "lsi-max".into(),
                    key_schema: vec![
                        KeySchemaElement {
                            attribute_name: "pk".into(),
                            key_type: KeyType::Hash,
                        },
                        KeySchemaElement {
                            attribute_name: "lsk".into(),
                            key_type: KeyType::Range,
                        },
                    ],
                    projection: Projection {
                        projection_type: ProjectionType::All,
                        non_key_attributes: None,
                    },
                }]),
                global_secondary_indexes: Some(vec![GsiInput {
                    index_name: "gsi-max".into(),
                    key_schema: vec![
                        KeySchemaElement {
                            attribute_name: "gpk".into(),
                            key_type: KeyType::Hash,
                        },
                        KeySchemaElement {
                            attribute_name: "gsk".into(),
                            key_type: KeyType::Range,
                        },
                    ],
                    projection: Projection {
                        projection_type: ProjectionType::All,
                        non_key_attributes: None,
                    },
                    provisioned_throughput: None,
                    warm_throughput: None,
                }]),
                billing_mode: Some(BillingMode::PayPerRequest),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();

    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl)
        .await
        .unwrap();
    let max_ch = "\u{10FFFF}";
    let keys: Vec<String> = vec![
        "a".into(),
        "ab".into(),
        "a\u{D7FF}".into(),
        "a\u{E000}".into(),
        "a\u{FFFF}".into(),
        "a\u{10000}".into(),
        format!("a{max_ch}"),
        format!("a{max_ch}b"),
        format!("a{max_ch}{max_ch}"),
        "b".into(),
        "z".into(),
        max_ch.into(),
        format!("{max_ch}x"),
        format!("{max_ch}{max_ch}"),
    ];
    for sk in &keys {
        ctx.engine
            .put_item(
                &ki,
                s_item(&[
                    ("pk", "p"),
                    ("sk", sk),
                    ("gpk", "gp"),
                    ("gsk", sk),
                    ("lsk", sk),
                ]),
                false,
                None,
                &ExpressionMaps::default(),
                None,
            )
            .await
            .unwrap();
    }

    let prefixes: Vec<String> = vec![
        "a".into(),
        format!("a{max_ch}"),
        format!("a{max_ch}{max_ch}"),
        max_ch.into(),
        format!("{max_ch}{max_ch}"),
        "a\u{D7FF}".into(),
        "a\u{FFFF}".into(),
    ];
    let kc_base =
        parse_key_condition(&tokenize("pk = :p AND begins_with(sk, :s)").unwrap()).unwrap();
    let kc_gsi =
        parse_key_condition(&tokenize("gpk = :p AND begins_with(gsk, :s)").unwrap()).unwrap();
    let kc_lsi =
        parse_key_condition(&tokenize("pk = :p AND begins_with(lsk, :s)").unwrap()).unwrap();

    for prefix in &prefixes {
        let want: Vec<String> = keys
            .iter()
            .filter(|k| k.starts_with(prefix.as_str()))
            .cloned()
            .collect();
        for forward in [true, false] {
            let expected: Vec<String> = if forward {
                want.clone()
            } else {
                let mut rev = want.clone();
                rev.reverse();
                rev
            };

            for (label, index_name, pk_val, sk_attr, kc) in [
                ("base", None, "p", "sk", &kc_base),
                ("gsi", Some("gsi-max"), "gp", "gsk", &kc_gsi),
                ("lsi", Some("lsi-max"), "p", "lsk", &kc_lsi),
            ] {
                let mut got = Vec::new();
                let mut esk = None;
                loop {
                    let mut maps = ExpressionMaps::default();
                    maps.values
                        .insert("p".into(), AttributeValue::S(pk_val.into()));
                    maps.values
                        .insert("s".into(), AttributeValue::S(prefix.clone()));
                    let (items, lek) = ctx
                        .engine
                        .query(&ki, kc, &maps, forward, Some(1), esk.as_ref(), index_name)
                        .await
                        .unwrap();
                    for it in items {
                        if let Some(AttributeValue::S(s)) = it.get(sk_attr) {
                            got.push(s.clone());
                        }
                    }
                    esk = lek;
                    if esk.is_none() {
                        break;
                    }
                }
                assert_eq!(
                    got,
                    expected,
                    "{label} begins_with forward={forward} prefix={}",
                    prefix.escape_unicode()
                );
            }
        }
    }

    // BETWEEN ranges whose bounds sit next to U+10FFFF (base table, GSI, and LSI).
    let kc_between_base =
        parse_key_condition(&tokenize("pk = :p AND sk BETWEEN :l AND :u").unwrap()).unwrap();
    let kc_between_gsi =
        parse_key_condition(&tokenize("gpk = :p AND gsk BETWEEN :l AND :u").unwrap()).unwrap();
    let kc_between_lsi =
        parse_key_condition(&tokenize("pk = :p AND lsk BETWEEN :l AND :u").unwrap()).unwrap();
    for (low, high) in [
        ("a".to_owned(), format!("a{max_ch}")),
        (format!("a{max_ch}"), "b".to_owned()),
    ] {
        let want: Vec<String> = keys
            .iter()
            .filter(|k| k.as_bytes() >= low.as_bytes() && k.as_bytes() <= high.as_bytes())
            .cloned()
            .collect();

        for (label, index_name, pk_val, sk_attr, kc) in [
            ("base", None, "p", "sk", &kc_between_base),
            ("gsi", Some("gsi-max"), "gp", "gsk", &kc_between_gsi),
            ("lsi", Some("lsi-max"), "p", "lsk", &kc_between_lsi),
        ] {
            let mut maps = ExpressionMaps::default();
            maps.values
                .insert("p".into(), AttributeValue::S(pk_val.into()));
            maps.values
                .insert("l".into(), AttributeValue::S(low.clone()));
            maps.values
                .insert("u".into(), AttributeValue::S(high.clone()));
            let (items, _) = ctx
                .engine
                .query(&ki, kc, &maps, true, None, None, index_name)
                .await
                .unwrap();
            let got: Vec<String> = items
                .into_iter()
                .filter_map(|it| match it.get(sk_attr) {
                    Some(AttributeValue::S(s)) => Some(s.clone()),
                    _ => None,
                })
                .collect();
            assert_eq!(got, want, "{label} BETWEEN [{low:?}, {high:?}]");
        }
    }
}

#[tokio::test]
async fn test_session_data_by_access_key_bootstrap_env_special_tokens_and_stream_refusal() {
    use extenddb_storage::bootstrapper::{Bootstrapper, write_bootstrap_rows};
    use extenddb_storage::migrations::{CatalogMigrations, RunKind, run_with_status};
    use extenddb_storage::server_components::{KeySource, load_secret_keys};

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    // 1. Role session data conformance (#1523): same-name sessions of one role
    //    read their own policy, tags, and issue time by access key ID (including
    //    expired sessions), and unknown access keys return None.
    let unkeyed_store =
        extenddb_storage_bigtable::BigtableCatalogStore::new(ctx.client.clone(), None);
    let loaded_keys = load_secret_keys(&unkeyed_store, KeySource::CatalogKey)
        .await
        .expect("load catalog secret keys");
    let store =
        extenddb_storage_bigtable::BigtableCatalogStore::new(ctx.client.clone(), loaded_keys);
    extenddb_storage::session_data_conformance::run(
        &store,
        "888877776667",
        extenddb_storage::session_data_conformance::Expectations::default(),
    )
    .await;

    // 2. Bootstrapper admin variables (#1349): `write_bootstrap_rows` passes an
    //    empty `EXTENDDB_ADMIN_USER` or `EXTENDDB_ADMIN_PASSWORD` as unset,
    //    treats a supplied password (with or without `EXTENDDB_ADMIN_USER`) as
    //    environment-sourced (`generated_password: None, from_env: true`), and
    //    re-runs idempotently.
    let admin_cases = [
        (Some(""), Some(""), "admin", false),
        (None, Some("Supplied-pw-1"), "admin", true),
        (Some("ops"), None, "ops", false),
        (Some("ops"), Some("Supplied-pw-1"), "ops", true),
    ];
    for (row_idx, (env_user, env_pass, expected_name, expected_from_env)) in
        admin_cases.into_iter().enumerate()
    {
        let suffix = &Uuid::new_v4().to_string().replace('-', "")[..8];
        let cfg = BigtableStorageConfig {
            project_id: format!("adm-proj-{suffix}"),
            instance_id: format!("adm-inst-{suffix}"),
            emulator_host: ctx.config.emulator_host.clone(),
            ..BigtableStorageConfig::default()
        };
        let bootstrapper = BigtableBootstrapper::new(cfg);
        let migrations = BigtableCatalogMigrations;
        let target = bootstrapper.init_target();
        let lock = migrations
            .lock(&target, Duration::from_secs(10))
            .await
            .expect("lock fresh catalog");
        let status = migrations
            .status_under_lock(&lock, &target)
            .await
            .expect("status under lock");
        run_with_status(
            &migrations,
            &status,
            &lock,
            env!("CARGO_PKG_VERSION"),
            RunKind::Create,
        )
        .await
        .expect("create baseline migrations");
        bootstrapper.hold(&lock);
        let admin_res = write_bootstrap_rows(&bootstrapper, env_user, env_pass).await;
        let rerun_user = if expected_name == "admin" {
            Some("")
        } else {
            Some(expected_name)
        };
        let rerun_res = write_bootstrap_rows(&bootstrapper, rerun_user, Some("")).await;
        migrations.release(lock).await;

        let admin = admin_res.expect("write_bootstrap_rows");
        assert_eq!(
            (
                admin.username.as_str(),
                admin.already_existed,
                admin.from_env,
                admin.generated_password.is_some(),
            ),
            (expected_name, false, expected_from_env, !expected_from_env),
            "row {row_idx}"
        );
        let rerun = rerun_res.expect("idempotent write_bootstrap_rows");
        assert_eq!(
            (
                rerun.username.as_str(),
                rerun.already_existed,
                rerun.from_env,
                rerun.generated_password.is_none(),
            ),
            (expected_name, true, expected_from_env, true),
            "rerun {row_idx}"
        );
    }

    // 3. `ClientRequestToken` special characters and `stored_token` forms (#1375):
    //    tokens carrying NUL, backslashes, control characters, and astral UTF-8
    //    apply once, replay cleanly, reject payload mismatches, keep `x\0y`
    //    distinct from `x\\0y`, and survive non-expired idempotency cleanup scans.
    let tok_tbl = unique_name("idem_special_tokens");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: tok_tbl.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".to_owned(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".to_owned(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .expect("create token table");
    let tok_ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &tok_tbl)
        .await
        .expect("table_key_info");
    let maps = ExpressionMaps::default();
    let special_tokens = [
        "plain-token-1",
        "\\0",
        "😀😀\\0after-astral",
        "\\\\\\\\",
        "abc\x01\t\\0def",
        "raw-\0-direct",
    ];
    for (idx, tok) in special_tokens.into_iter().enumerate() {
        let mut item = Item::new();
        item.insert("pk".into(), AttributeValue::S(format!("k-{idx}")));
        item.insert("v".into(), AttributeValue::N("1".into()));
        let ops = [TransactWriteOp::Put {
            key_info: &tok_ki,
            item: &item,
            condition: None,
            maps: &maps,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        }];
        ctx.engine
            .transact_write_items(
                &ops,
                Some(IdempotencyKey {
                    account_id: &ctx.account_id,
                    token: tok,
                    fingerprint: "fp-v1",
                }),
            )
            .await
            .unwrap_or_else(|e| panic!("initial apply for token {tok:?}: {e:?}"));
        let replay = ctx
            .engine
            .transact_write_items(
                &ops,
                Some(IdempotencyKey {
                    account_id: &ctx.account_id,
                    token: tok,
                    fingerprint: "fp-v1",
                }),
            )
            .await;
        assert!(
            matches!(replay, Err(StorageError::IdempotentReplay)),
            "expected IdempotentReplay for {tok:?}, got {replay:?}"
        );
        let mismatch = ctx
            .engine
            .transact_write_items(
                &ops,
                Some(IdempotencyKey {
                    account_id: &ctx.account_id,
                    token: tok,
                    fingerprint: "fp-v2",
                }),
            )
            .await;
        assert!(
            matches!(mismatch, Err(StorageError::IdempotentMismatch)),
            "expected IdempotentMismatch for {tok:?}, got {mismatch:?}"
        );
    }

    // `stored_token("x\0y")` == `"x\\0y"` vs `stored_token("x\\0y")` == `"x\\\\0y"` must never collide.
    for (idx, distinct_tok) in ["x\\0y", "x\\\\0y"].into_iter().enumerate() {
        let mut item = Item::new();
        item.insert("pk".into(), AttributeValue::S(format!("distinct-{idx}")));
        let ops = [TransactWriteOp::Put {
            key_info: &tok_ki,
            item: &item,
            condition: None,
            maps: &maps,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        }];
        ctx.engine
            .transact_write_items(
                &ops,
                Some(IdempotencyKey {
                    account_id: &ctx.account_id,
                    token: distinct_tok,
                    fingerprint: "fp-distinct",
                }),
            )
            .await
            .expect("distinct escaped forms must both execute as separate transactions");
    }

    let cleaned = ctx
        .engine
        .cleanup_expired_idempotency_tokens(600)
        .await
        .expect("cleanup scan over special UTF-8/NUL idempotency keys");
    assert_eq!(cleaned, 0);

    // 4. Stream-state refusal precedes companion edits and writes no other
    //    member (#963): on a table that never had a stream, one whose stream
    //    was disabled, and one whose stream is already enabled, a refused
    //    disable/enable alongside `TableClass`, `OnDemandThroughput`, or
    //    `GlobalSecondaryIndexUpdates` answers the stream-state refusal and
    //    leaves all stored table fields untouched.
    let tbl_never = unique_name("stream_refuse_never");
    let tbl_off = unique_name("stream_refuse_off");
    let tbl_on = unique_name("stream_refuse_on");
    for (name, with_stream) in [(&tbl_never, false), (&tbl_off, true), (&tbl_on, true)] {
        ctx.engine
            .create_table(
                &ctx.account_id,
                CreateTableInput {
                    table_name: name.clone(),
                    key_schema: vec![KeySchemaElement {
                        attribute_name: "pk".to_owned(),
                        key_type: KeyType::Hash,
                    }],
                    attribute_definitions: vec![
                        AttributeDefinition {
                            attribute_name: "pk".to_owned(),
                            attribute_type: ScalarAttributeType::S,
                        },
                        AttributeDefinition {
                            attribute_name: "g".to_owned(),
                            attribute_type: ScalarAttributeType::S,
                        },
                    ],
                    global_secondary_indexes: Some(vec![GsiInput {
                        index_name: "gsi1".to_owned(),
                        key_schema: vec![KeySchemaElement {
                            attribute_name: "g".to_owned(),
                            key_type: KeyType::Hash,
                        }],
                        projection: Projection {
                            projection_type: ProjectionType::KeysOnly,
                            non_key_attributes: None,
                        },
                        provisioned_throughput: None,
                        warm_throughput: None,
                    }]),
                    billing_mode: Some(BillingMode::PayPerRequest),
                    stream_specification: with_stream.then_some(StreamSpecification {
                        stream_enabled: true,
                        stream_view_type: Some(StreamViewType::KeysOnly),
                    }),
                    deletion_protection_enabled: Some(false),
                    ..CreateTableInput::default()
                },
            )
            .await
            .expect("create stream refusal table");
    }
    ctx.engine
        .update_table(
            &ctx.account_id,
            serde_json::from_value(serde_json::json!({
                "TableName": tbl_off,
                "StreamSpecification": {"StreamEnabled": false},
            }))
            .expect("disable input"),
        )
        .await
        .expect("disable stream on tbl_off");

    for name in [&tbl_never, &tbl_off] {
        let companion_input: extenddb_core::types::UpdateTableInput =
            serde_json::from_value(serde_json::json!({
                "TableName": name,
                "StreamSpecification": {"StreamEnabled": false},
                "TableClass": "STANDARD_INFREQUENT_ACCESS",
                "OnDemandThroughput": {"MaxReadRequestUnits": 100, "MaxWriteRequestUnits": 100},
                "GlobalSecondaryIndexUpdates": [{
                    "Update": {
                        "IndexName": "gsi1",
                        "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
                    }
                }],
            }))
            .expect("companion update input");
        match ctx
            .engine
            .update_table(&ctx.account_id, companion_input)
            .await
        {
            Err(StorageError::Validation(msg)) => assert_eq!(
                msg,
                format!("Table has no stream to disable: TableName: {name}")
            ),
            other => panic!("expected Table has no stream to disable for {name}, got {other:?}"),
        }
        let desc = ctx
            .engine
            .describe_table(
                &ctx.account_id,
                DescribeTableInput {
                    table_name: name.clone(),
                },
            )
            .await
            .expect("describe after refused disable");
        assert!(desc.table_class_summary.is_none(), "{name} table_class");
        assert!(desc.on_demand_throughput.is_none(), "{name} on_demand");
    }

    let enable_companion_input: extenddb_core::types::UpdateTableInput =
        serde_json::from_value(serde_json::json!({
            "TableName": tbl_on,
            "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"},
            "TableClass": "STANDARD_INFREQUENT_ACCESS",
            "OnDemandThroughput": {"MaxReadRequestUnits": 100, "MaxWriteRequestUnits": 100},
            "GlobalSecondaryIndexUpdates": [{
                "Update": {
                    "IndexName": "gsi1",
                    "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
                }
            }],
        }))
        .expect("enable companion update input");
    match ctx
        .engine
        .update_table(&ctx.account_id, enable_companion_input)
        .await
    {
        Err(StorageError::Validation(msg)) => assert_eq!(
            msg,
            format!("Table already has an enabled stream: TableName: {tbl_on}")
        ),
        other => panic!("expected Table already has an enabled stream for {tbl_on}, got {other:?}"),
    }
    let desc_on = ctx
        .engine
        .describe_table(
            &ctx.account_id,
            DescribeTableInput {
                table_name: tbl_on.clone(),
            },
        )
        .await
        .expect("describe after refused enable");
    assert!(
        desc_on.table_class_summary.is_none(),
        "{tbl_on} table_class"
    );
    assert!(desc_on.on_demand_throughput.is_none(), "{tbl_on} on_demand");
    assert_eq!(
        desc_on
            .stream_specification
            .as_ref()
            .and_then(|s| s.stream_view_type),
        Some(StreamViewType::KeysOnly)
    );
}

// -----------------------------------------------------------------------------
// Side-effect recovery staged before the base CAS, LSI read-after-write,
// metadata read age, stream enable ownership, build lease, and open-shard reads
// -----------------------------------------------------------------------------

/// Row keys of `__extenddb_txn_log__` under `txn:<prefix>`.
async fn txn_log_row_keys(client: &BigtableClient, prefix: &str) -> Vec<String> {
    use googleapis_tonic_google_bigtable_v2::google::bigtable::v2::RowRange;
    use googleapis_tonic_google_bigtable_v2::google::bigtable::v2::row_range::{EndKey, StartKey};

    let start = format!("txn:{prefix}").into_bytes();
    let mut end = start.clone();
    end.push(0xFF);
    client
        .data()
        .read_rows(ReadRowsRequest {
            table_name: client.full_table_name("__extenddb_txn_log__"),
            rows: Some(RowSet {
                row_keys: vec![],
                row_ranges: vec![RowRange {
                    start_key: Some(StartKey::StartKeyClosed(start)),
                    end_key: Some(EndKey::EndKeyOpen(end)),
                }],
            }),
            ..ReadRowsRequest::default()
        })
        .await
        .expect("read __extenddb_txn_log__")
        .into_iter()
        .map(|(key, _)| String::from_utf8_lossy(&key).into_owned())
        .collect()
}

/// Number of items a `gsi_idx` query returns for `gsi_pk = value`.
async fn gsi_idx_matches(
    engine: &BigtableEngine,
    ki: &extenddb_core::types::TableKeyInfo,
    value: &str,
) -> usize {
    let kc = parse_kc("gsi_pk = :v");
    let mut maps = ExpressionMaps::default();
    maps.values
        .insert("v".into(), AttributeValue::S(value.to_owned()));
    let (rows, _) = engine
        .query(ki, &kc, &maps, true, None, None, Some("gsi_idx"))
        .await
        .expect("query gsi_idx");
    rows.len()
}

/// A single-item write stages its recovery entry before the base-row CAS. A
/// stop after the CAS leaves an entry that the sweeper applies; a stop before
/// the CAS leaves an entry that the sweeper keeps while the write may be in
/// flight and then drops WITHOUT applying its cleanups; and an entry whose
/// write was overwritten applies only its cleanups.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_staged_side_effect_entry_covers_a_stop_at_any_point_of_a_single_item_write() {
    use extenddb_storage_bigtable::sweeper;

    // Staged entries use the fixed `PREWRITTEN_RECORD_GRACE`
    // (`CHECK_AND_MUTATE_MAX_DURATION + 60 s`), so step 2 advances past it via
    // `sweep_with_cutoff_override`.
    let Some((client, engine, _engine_proxy, _proxy, acct)) = setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_staged_sfx");
    engine
        .create_table(&acct, single_hash_table_with_all_gsi(&tbl))
        .await
        .unwrap();
    let ki = engine.table_key_info(&acct, &tbl).await.unwrap();
    let maps = ExpressionMaps::default();
    let put = |gsi_pk: &'static str| {
        let engine = engine.clone();
        let ki = ki.clone();
        async move {
            engine
                .put_item(
                    &ki,
                    s_item(&[("pk", "u1"), ("gsi_pk", gsi_pk)]),
                    false,
                    None,
                    &ExpressionMaps::default(),
                    None,
                )
                .await
        }
    };

    // 0. An ordinary indexed write deletes its entry once its side effects are applied.
    engine
        .put_item(
            &ki,
            s_item(&[("pk", "u0"), ("gsi_pk", "g0")]),
            false,
            None,
            &maps,
            None,
        )
        .await
        .unwrap();
    assert_eq!(gsi_idx_matches(&engine, &ki, "g0").await, 1);
    assert!(
        txn_log_row_keys(&client, "pre-").await.is_empty(),
        "a finished write leaves no staged entry"
    );

    // 1. Stop right after the CAS applied: the base row is written, the index is not.
    engine.debug_stop_next_single_write_after_cas();
    put("g1")
        .await
        .expect("the write committed before the stop");
    assert!(
        engine
            .get_item(&ki, &s_item(&[("pk", "u1")]))
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(gsi_idx_matches(&engine, &ki, "g1").await, 0);
    assert_eq!(
        txn_log_row_keys(&client, "pre-").await.len(),
        1,
        "the entry written before the CAS is still there"
    );
    // The base row holds the staged write, so the sweeper applies the entry at once.
    sweeper::sweep_once(&engine).await.unwrap();
    assert_eq!(gsi_idx_matches(&engine, &ki, "g1").await, 1);
    assert!(txn_log_row_keys(&client, "pre-").await.is_empty());

    // 2. Stop after staging, before the CAS: the write never reaches the row.
    engine.debug_stop_next_single_write_after_staging();
    let stopped = put("g2").await;
    assert!(matches!(stopped, Err(StorageError::Transient(_))));
    assert_eq!(txn_log_row_keys(&client, "pre-").await.len(), 1);
    sweeper::sweep_once(&engine).await.unwrap();
    assert_eq!(
        txn_log_row_keys(&client, "pre-").await.len(),
        1,
        "an unconfirmed entry is left alone while its writer may be in flight"
    );
    assert_eq!(gsi_idx_matches(&engine, &ki, "g1").await, 1);
    assert_eq!(gsi_idx_matches(&engine, &ki, "g2").await, 0);
    let far_future = extenddb_storage_bigtable::data::item_ops::now_millis_micros() + 600_000_000;
    sweeper::sweep_with_cutoff_override(&engine, Some(far_future))
        .await
        .unwrap();
    assert!(
        txn_log_row_keys(&client, "pre-").await.is_empty(),
        "after the grace the entry of a write that never happened is dropped"
    );
    assert_eq!(
        gsi_idx_matches(&engine, &ki, "g1").await,
        1,
        "its cleanups must not run: the image it would have replaced is still live"
    );
    assert_eq!(gsi_idx_matches(&engine, &ki, "g2").await, 0);

    // 3. Stop after the CAS (g1 -> g3), then a later write overwrites the row (g3 -> g4).
    // Once the base row moved past g3's version, the staged entry settles immediately as Superseded.
    engine.debug_stop_next_single_write_after_cas();
    put("g3").await.unwrap();
    put("g4").await.unwrap();
    assert_eq!(gsi_idx_matches(&engine, &ki, "g4").await, 1);
    assert_eq!(
        gsi_idx_matches(&engine, &ki, "g1").await,
        1,
        "only the stopped write knows that the g1 entry has to go"
    );
    sweeper::sweep_once(&engine).await.unwrap();
    assert!(txn_log_row_keys(&client, "pre-").await.is_empty());
    assert_eq!(gsi_idx_matches(&engine, &ki, "g1").await, 0);
    assert_eq!(
        gsi_idx_matches(&engine, &ki, "g3").await,
        0,
        "the overwritten image is not put into the index"
    );
    assert_eq!(gsi_idx_matches(&engine, &ki, "g4").await, 1);

    // 4. Stop after staging on a brand-new row (`snap.version == None`):
    // stays Unsettled during grace, then drops cleanly with zero index writes.
    engine.debug_stop_next_single_write_after_staging();
    let stopped_new = engine
        .put_item(
            &ki,
            s_item(&[("pk", "u_absent"), ("gsi_pk", "g_absent")]),
            false,
            None,
            &maps,
            None,
        )
        .await;
    assert!(matches!(stopped_new, Err(StorageError::Transient(_))));
    assert_eq!(txn_log_row_keys(&client, "pre-").await.len(), 1);
    sweeper::sweep_once(&engine).await.unwrap();
    assert_eq!(
        txn_log_row_keys(&client, "pre-").await.len(),
        1,
        "a staged entry for a brand-new row stays Unsettled while CAS may be in flight"
    );
    sweeper::sweep_with_cutoff_override(&engine, Some(far_future))
        .await
        .unwrap();
    assert!(txn_log_row_keys(&client, "pre-").await.is_empty());
    assert_eq!(gsi_idx_matches(&engine, &ki, "g_absent").await, 0);
}

/// The recovery entry of a write's index side effects is in `__extenddb_txn_log__`
/// before the base CAS. When the CAS is applied and its answer is lost to a
/// transport close, the client gets an error and the entry stays; `sweeper`
/// observes the write on the base row and finishes the index update.
#[tokio::test]
async fn test_side_effect_record_survives_a_lost_cas_answer_and_sweeper_finishes_the_index() {
    use extenddb_storage_bigtable::sweeper;
    use std::sync::atomic::Ordering;

    let Some((clean_client, engine_clean, engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_record_first");
    engine_clean
        .create_table(&acct, single_hash_table_with_all_gsi(&tbl))
        .await
        .unwrap();
    let ki = engine_clean.table_key_info(&acct, &tbl).await.unwrap();
    let maps = ExpressionMaps::default();
    let key = s_item(&[("pk", "u1")]);
    let marker = String::from_utf8(GOAWAY_AFTER_APPLY_MARKER.to_vec()).unwrap();

    engine_clean
        .put_item(
            &ki,
            s_item(&[("pk", "u1"), ("gsi_pk", "before"), ("probe", &marker)]),
            false,
            None,
            &maps,
            None,
        )
        .await
        .unwrap();
    assert!(
        txn_log_row_keys(&clean_client, "pre-").await.is_empty(),
        "a write whose side effects are applied deletes its staged entry"
    );
    assert!(engine_proxy.get_item(&ki, &key).await.unwrap().is_some());

    proxy.goaway_after_apply_budget.store(1, Ordering::SeqCst);
    let lost = engine_proxy
        .put_item(
            &ki,
            s_item(&[("pk", "u1"), ("gsi_pk", "after"), ("probe", &marker)]),
            false,
            None,
            &maps,
            None,
        )
        .await;
    assert_eq!(proxy.goaway_after_apply_budget.load(Ordering::SeqCst), 0);
    assert!(lost.is_err(), "the CAS answer was lost: {lost:?}");

    let base = engine_clean.get_item(&ki, &key).await.unwrap().unwrap();
    assert_eq!(
        base.get("gsi_pk"),
        Some(&AttributeValue::S("after".into())),
        "the emulator applied the base write"
    );
    assert_eq!(
        txn_log_row_keys(&clean_client, "pre-").await.len(),
        1,
        "the staged entry written before the CAS is still in the log"
    );

    sweeper::sweep_once(&engine_clean).await.unwrap();
    assert!(txn_log_row_keys(&clean_client, "pre-").await.is_empty());
    assert_eq!(gsi_idx_matches(&engine_clean, &ki, "before").await, 0);
    assert_eq!(gsi_idx_matches(&engine_clean, &ki, "after").await, 1);
}

/// A write using an aged cached table description whose commit crosses
/// `SCHEMA_STALENESS_BUDGET` (`1.25 s`, counted from catalog-read start)
/// repairs a `CREATING` index before the build's `1.35 s` visibility fence ends.
#[tokio::test]
async fn test_write_on_an_aged_cached_description_repairs_a_creating_index() {
    use extenddb_core::types::{CreateGsiAction, GlobalSecondaryIndexUpdate, UpdateTableInput};
    use std::sync::atomic::Ordering;

    let Some((clean_client, engine_builder, engine_writer, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_aged_meta");
    engine_builder
        .create_table(&acct, hash_only_table(&tbl))
        .await
        .unwrap();
    let ki = engine_writer.table_key_info(&acct, &tbl).await.unwrap();
    let data_table = engine_writer.data_table_for(&ki).await.unwrap();

    // Let the cached description age to ~850 ms (still inside the 1 s cache),
    // then delay the base write by 450 ms so the commit happens past 1.25 s
    // from the read's start.
    tokio::time::sleep(Duration::from_millis(850)).await;

    let builder = engine_builder.clone();
    let acct_for_build = acct.clone();
    let tbl_for_build = tbl.clone();
    let build = tokio::spawn(async move {
        builder
            .update_table(
                &acct_for_build,
                UpdateTableInput {
                    table_name: tbl_for_build,
                    billing_mode: None,
                    table_throughput_mode: None,
                    provisioned_throughput: None,
                    deletion_protection_enabled: None,
                    attribute_definitions: Some(vec![AttributeDefinition {
                        attribute_name: "gsi_pk".into(),
                        attribute_type: ScalarAttributeType::S,
                    }]),
                    global_secondary_index_updates: Some(vec![GlobalSecondaryIndexUpdate {
                        create: Some(CreateGsiAction {
                            index_name: "late_idx".into(),
                            key_schema: vec![KeySchemaElement {
                                attribute_name: "gsi_pk".into(),
                                key_type: KeyType::Hash,
                            }],
                            projection: Projection {
                                projection_type: ProjectionType::All,
                                non_key_attributes: None,
                            },
                            provisioned_throughput: None,
                            warm_throughput: None,
                        }),
                        update: None,
                        delete: None,
                    }]),
                    stream_specification: None,
                    table_class: None,
                    on_demand_throughput: None,
                    vector_index_updates: None,
                    warm_throughput: None,
                    sse_specification: None,
                },
            )
            .await
    });

    // Wait until the catalog shows the index `CREATING`. Its build then waits
    // out the 1.35 s fence before it scans the table.
    let mut creating = false;
    for _ in 0..40 {
        let desc = engine_builder
            .describe_table(
                &acct,
                DescribeTableInput {
                    table_name: tbl.clone(),
                },
            )
            .await
            .unwrap();
        creating = desc
            .global_secondary_indexes
            .unwrap_or_default()
            .iter()
            .any(|g| g.index_name == "late_idx" && g.index_status == "CREATING");
        if creating {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(creating, "the index is CREATING within 400 ms");
    proxy.updated_val_delay_ms.store(450, Ordering::SeqCst);
    engine_writer
        .put_item(
            &ki,
            s_item(&[
                ("pk", "written_on_old_meta"),
                ("gsi_pk", "v"),
                ("delay_tag", "updated"),
            ]),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .unwrap();

    // Read the shadow table well before the build's scan can start.
    let shadow = lookup_gsi_shadow_table(&clean_client, &acct, &tbl, &data_table, "late_idx").await;
    let shadow_rows = clean_client
        .data()
        .read_rows(ReadRowsRequest {
            table_name: clean_client.full_table_name(&shadow),
            ..ReadRowsRequest::default()
        })
        .await
        .expect("read shadow table");
    assert_eq!(
        shadow_rows.len(),
        1,
        "the write repaired the index it did not see, before the build scanned the table"
    );

    let built = build.await.unwrap().expect("UpdateTable");
    let status = built
        .global_secondary_indexes
        .unwrap_or_default()
        .into_iter()
        .find(|g| g.index_name == "late_idx")
        .map(|g| g.index_status);
    assert_eq!(status.as_deref(), Some("ACTIVE"));
}

/// When the TTL index write of an UpdateItem fails after the base row is
/// committed, the update still answers success and is applied exactly once,
/// and the sweeper finishes the TTL index change.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_ttl_index_write_fault_after_commit_answers_success_and_adds_once() {
    use extenddb_storage_bigtable::sweeper;

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_ttl_fault");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: tbl.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".into(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".into(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    ctx.engine
        .update_ttl(&ctx.account_id, &tbl, "expires_at", true)
        .await
        .unwrap();
    ctx.engine
        .create_ttl_index(&ctx.account_id, &tbl, "expires_at")
        .await
        .unwrap();
    // Run the ENABLING backfill so the worker expires items of this table.
    sweep_once(&ctx.engine).await.unwrap();
    assert_eq!(
        ctx.engine
            .describe_ttl(&ctx.account_id, &tbl)
            .await
            .unwrap()
            .time_to_live_status,
        TimeToLiveStatus::Enabled
    );
    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl)
        .await
        .unwrap();
    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let key = s_item(&[("pk", "counter")]);
    let mut seed = key.clone();
    seed.insert("n".into(), AttributeValue::N("0".into()));
    seed.insert(
        "expires_at".into(),
        AttributeValue::N((now_secs + 3_600).to_string()),
    );
    ctx.engine
        .put_item(&ki, seed, false, None, &ExpressionMaps::default(), None)
        .await
        .unwrap();

    // The update moves the expiry into the past and adds 1; its TTL index write fails once.
    let actions = parse_upd("SET expires_at = :past ADD n :one");
    let mut maps = ExpressionMaps::default();
    maps.values
        .insert("one".into(), AttributeValue::N("1".into()));
    maps.values.insert(
        "past".into(),
        AttributeValue::N((now_secs - 100).to_string()),
    );
    ctx.engine.debug_fail_next_ttl_index_write();
    let (_, new_img) = ctx
        .engine
        .update_item(&ki, &key, &actions, false, true, None, &maps, None)
        .await
        .expect("a failed TTL index write after the commit must not fail the update");
    assert_eq!(
        new_img.as_ref().and_then(|i| i.get("n")),
        Some(&AttributeValue::N("1".into()))
    );
    assert_eq!(
        ctx.engine
            .get_item(&ki, &key)
            .await
            .unwrap()
            .expect("item")
            .get("n"),
        Some(&AttributeValue::N("1".into())),
        "the update was applied exactly once"
    );

    // The TTL index does not know the new expiry yet, so a TTL pass keeps the item.
    sweep_once(&ctx.engine).await.unwrap();
    assert!(ctx.engine.get_item(&ki, &key).await.unwrap().is_some());

    // The sweeper applies the recovery entry; the next TTL pass then expires the item.
    sweeper::sweep_once(&ctx.engine).await.unwrap();
    assert!(txn_log_row_keys(&ctx.client, "pre-").await.is_empty());
    sweep_once(&ctx.engine).await.unwrap();
    assert!(
        ctx.engine.get_item(&ki, &key).await.unwrap().is_none(),
        "the recovered TTL index entry lets the worker expire the item"
    );
}

/// A stream record whose shard was closed after the record was prepared is
/// dropped. It is not written into the shard of a newer stream, whose view
/// type the record was not built for.
#[tokio::test]
async fn test_record_for_a_closed_shard_is_dropped_and_not_rehomed_into_a_newer_stream() {
    use extenddb_storage_bigtable::transact::{TxnState, TxnStreamRecord};

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_closed_shard_drop");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: tbl.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".into(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".into(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                stream_specification: Some(StreamSpecification {
                    stream_enabled: true,
                    stream_view_type: Some(StreamViewType::KeysOnly),
                }),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl)
        .await
        .unwrap();
    let describe = |arn: String| {
        let engine = ctx.engine.clone();
        let account_id = ctx.account_id.clone();
        async move {
            engine
                .describe_stream(
                    &account_id,
                    &DescribeStreamInput {
                        stream_arn: arn,
                        limit: None,
                        exclusive_start_shard_id: None,
                    },
                )
                .await
                .unwrap()
        }
    };
    let old_arn = ctx
        .engine
        .describe_table(
            &ctx.account_id,
            DescribeTableInput {
                table_name: tbl.clone(),
            },
        )
        .await
        .unwrap()
        .latest_stream_arn
        .unwrap();
    let old_shards = describe(old_arn.clone()).await;

    for spec in [
        serde_json::json!({ "StreamEnabled": false }),
        serde_json::json!({ "StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES" }),
    ] {
        let input: extenddb_core::types::UpdateTableInput = serde_json::from_value(
            serde_json::json!({ "TableName": tbl, "StreamSpecification": spec }),
        )
        .unwrap();
        ctx.engine
            .update_table(&ctx.account_id, input)
            .await
            .unwrap();
    }
    let new_arn = ctx
        .engine
        .describe_table(
            &ctx.account_id,
            DescribeTableInput {
                table_name: tbl.clone(),
            },
        )
        .await
        .unwrap()
        .latest_stream_arn
        .unwrap();
    assert_ne!(old_arn, new_arn);

    // A KEYS_ONLY record that was prepared for a shard of the old stream.
    let late_item = s_item(&[("pk", "late")]);
    let keys_only_cap = StreamCapture {
        view_type: StreamViewType::KeysOnly,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };
    let record = extenddb_storage_bigtable::streams::build_record(
        Some(&StreamSpecification {
            stream_enabled: true,
            stream_view_type: Some(StreamViewType::KeysOnly),
        }),
        Some(&keys_only_cap),
        &ki.key_schema,
        None,
        Some(&late_item),
        extenddb_storage_bigtable::streams::UNASSIGNED_SEQUENCE_NUMBER,
        "us-east-1",
    )
    .unwrap();
    let now_micros = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros(),
    )
    .unwrap();
    let old_before = read_all_stream_records(
        &ctx.engine,
        &ctx.account_id,
        &old_arn,
        &describe(old_arn.clone()).await,
    )
    .await
    .len();
    for closed in &old_shards.shards {
        let state = TxnState {
            state: "COMMITTED".to_owned(),
            state_ts_micros: now_micros,
            started_at: Some(now_micros),
            open_nonce: None,
            participants: Some(Vec::new()),
            mutations: None,
            stream_records: Some(vec![TxnStreamRecord {
                stream_arn: old_arn.clone(),
                shard_id: closed.shard_id.clone(),
                record: record.clone(),
                participant: None,
                dedup_key: Some(format!("late-closed:{}", closed.shard_id)),
                created_at_ms: None,
            }]),
            ttl_mutations: None,
            token_meta: None,
            base_guard: None,
        };
        ctx.engine
            .roll_forward(&format!("late-closed-{}", Uuid::new_v4().simple()), &state)
            .await
            .expect("a record for a closed shard is dropped without an error");
    }

    let new_records = read_all_stream_records(
        &ctx.engine,
        &ctx.account_id,
        &new_arn,
        &describe(new_arn.clone()).await,
    )
    .await;
    assert!(
        new_records.is_empty(),
        "a NEW_AND_OLD_IMAGES stream must not receive the KEYS_ONLY record: {new_records:?}"
    );
    let old_after = read_all_stream_records(
        &ctx.engine,
        &ctx.account_id,
        &old_arn,
        &describe(old_arn.clone()).await,
    )
    .await
    .len();
    assert_eq!(old_before, old_after, "the closed stream gains no record");
}

fn hash_only_table(name: &str) -> CreateTableInput {
    CreateTableInput {
        table_name: name.to_owned(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "pk".into(),
            key_type: KeyType::Hash,
        }],
        attribute_definitions: vec![AttributeDefinition {
            attribute_name: "pk".into(),
            attribute_type: ScalarAttributeType::S,
        }],
        billing_mode: Some(BillingMode::PayPerRequest),
        deletion_protection_enabled: Some(false),
        ..CreateTableInput::default()
    }
}

fn enable_stream_input(table: &str, view: &str) -> extenddb_core::types::UpdateTableInput {
    serde_json::from_value(serde_json::json!({
        "TableName": table,
        "StreamSpecification": { "StreamEnabled": true, "StreamViewType": view }
    }))
    .unwrap()
}

/// The cleanup of pre-created shard rows reads the table again: rows of the
/// label the table published stay, rows of a label it did not publish go.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_precreated_shard_rows_are_deleted_only_when_their_label_is_not_published() {
    use extenddb_storage_bigtable::catalog::{Catalog, keys};
    use extenddb_storage_bigtable::streams::{ShardMeta, put_shard_if_absent};

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_precreated_rows");
    ctx.engine
        .create_table(&ctx.account_id, hash_only_table(&tbl))
        .await
        .unwrap();
    let desc = ctx
        .engine
        .update_table(&ctx.account_id, enable_stream_input(&tbl, "NEW_IMAGE"))
        .await
        .unwrap();
    let published_label = desc.latest_stream_label.clone().unwrap();
    let arn = desc.latest_stream_arn.clone().unwrap();
    let cat = Catalog::new(ctx.engine.catalog_client_ref());
    let shard_ids = |label: &str| -> Vec<String> {
        (0..extenddb_storage::stream_lineage::SHARDS_PER_STREAM)
            .map(|idx| {
                extenddb_storage::stream_lineage::shard_id(
                    &desc.table_id,
                    label,
                    StreamViewType::NewImage,
                    idx,
                )
                .unwrap()
            })
            .collect()
    };

    // A call that lost the race for this label must not delete the rows of the live stream.
    ctx.engine
        .debug_discard_precreated_stream_shards(
            &ctx.account_id,
            &tbl,
            &published_label,
            StreamViewType::NewImage,
            None,
            true,
        )
        .await
        .unwrap();
    for sid in shard_ids(&published_label) {
        assert!(
            cat.get(&keys::stream_shard(&sid)).await.unwrap().is_some(),
            "shard row {sid} of the published label must stay"
        );
    }
    // The stream still takes records: a captured write succeeds and is readable.
    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl)
        .await
        .unwrap();
    let cap = StreamCapture {
        view_type: StreamViewType::NewImage,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };
    ctx.engine
        .put_item(
            &ki,
            s_item(&[("pk", "after_cleanup")]),
            false,
            None,
            &ExpressionMaps::default(),
            Some(&cap),
        )
        .await
        .expect("a write to the published stream keeps working");
    let sdesc = ctx
        .engine
        .describe_stream(
            &ctx.account_id,
            &DescribeStreamInput {
                stream_arn: arn.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(sdesc.shards.len(), 4);
    assert_eq!(
        read_all_stream_records(&ctx.engine, &ctx.account_id, &arn, &sdesc)
            .await
            .len(),
        1
    );

    // Rows of a label that the table never published are deleted only when
    // they carry the caller's creator token; a row owned by another creator
    // stays untouched.
    let unpublished_label = "2099-01-01T00:00:00.000";
    for sid in shard_ids(unpublished_label) {
        let mut meta = ShardMeta::new_open(desc.table_id.clone(), sid, None);
        meta.creator = Some("owner-a".to_owned());
        assert!(put_shard_if_absent(&cat, &meta).await.unwrap());
    }
    ctx.engine
        .debug_discard_precreated_stream_shards(
            &ctx.account_id,
            &tbl,
            unpublished_label,
            StreamViewType::NewImage,
            Some("owner-b"),
            false,
        )
        .await
        .unwrap();
    for sid in shard_ids(unpublished_label) {
        assert!(
            cat.get(&keys::stream_shard(&sid)).await.unwrap().is_some(),
            "shard row {sid} owned by another creator must stay"
        );
    }
    ctx.engine
        .debug_discard_precreated_stream_shards(
            &ctx.account_id,
            &tbl,
            unpublished_label,
            StreamViewType::NewImage,
            Some("owner-a"),
            false,
        )
        .await
        .unwrap();
    for sid in shard_ids(unpublished_label) {
        assert!(
            cat.get(&keys::stream_shard(&sid)).await.unwrap().is_none(),
            "shard row {sid} of the unpublished label must be deleted"
        );
    }
}

/// Concurrent enables of one table: exactly one publishes its stream, the
/// published stream has its four shard rows, takes records, and no shard row
/// of a label that was not published is left behind.
#[tokio::test]
async fn test_concurrent_stream_enables_leave_one_stream_with_all_of_its_shard_rows() {
    use extenddb_storage_bigtable::catalog::Catalog;
    use extenddb_storage_bigtable::streams::load_table_shards;

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    for round in 0..4 {
        let tbl = unique_name("tbl_enable_race");
        ctx.engine
            .create_table(&ctx.account_id, hash_only_table(&tbl))
            .await
            .unwrap();
        let mut calls = Vec::new();
        for _ in 0..8 {
            let engine = ctx.engine.clone();
            let account_id = ctx.account_id.clone();
            let input = enable_stream_input(&tbl, "NEW_IMAGE");
            calls.push(tokio::spawn(async move {
                engine.update_table(&account_id, input).await
            }));
        }
        let mut enabled = 0;
        for call in calls {
            match call.await.unwrap() {
                Ok(_) => enabled += 1,
                Err(StorageError::Validation(_) | StorageError::Transient(_)) => {}
                Err(other) => panic!("round {round}: unexpected enable error: {other:?}"),
            }
        }
        assert_eq!(
            enabled, 1,
            "round {round}: exactly one enable publishes its stream"
        );

        let desc = ctx
            .engine
            .describe_table(
                &ctx.account_id,
                DescribeTableInput {
                    table_name: tbl.clone(),
                },
            )
            .await
            .unwrap();
        let label = desc.latest_stream_label.clone().unwrap();
        let arn = desc.latest_stream_arn.clone().unwrap();
        let cat = Catalog::new(ctx.engine.catalog_client_ref());
        let shards = load_table_shards(&cat, &desc.table_id).await.unwrap();
        let expected: BTreeSet<String> = (0..extenddb_storage::stream_lineage::SHARDS_PER_STREAM)
            .map(|idx| {
                extenddb_storage::stream_lineage::shard_id(
                    &desc.table_id,
                    &label,
                    StreamViewType::NewImage,
                    idx,
                )
                .unwrap()
            })
            .collect();
        let found: BTreeSet<String> = shards.iter().map(|s| s.shard_id.clone()).collect();
        assert_eq!(
            found, expected,
            "round {round}: the table has exactly the four shard rows of the published label"
        );

        // Every shard of the published stream takes a record.
        let ki = ctx
            .engine
            .table_key_info(&ctx.account_id, &tbl)
            .await
            .unwrap();
        let cap = StreamCapture {
            view_type: StreamViewType::NewImage,
            user_identity: None,
            region: Arc::from("us-east-1"),
        };
        for i in 0..24 {
            ctx.engine
                .put_item(
                    &ki,
                    s_item(&[("pk", &format!("k{i}"))]),
                    false,
                    None,
                    &ExpressionMaps::default(),
                    Some(&cap),
                )
                .await
                .unwrap_or_else(|e| panic!("round {round}: captured write {i} failed: {e:?}"));
        }
        let sdesc = ctx
            .engine
            .describe_stream(
                &ctx.account_id,
                &DescribeStreamInput {
                    stream_arn: arn.clone(),
                    limit: None,
                    exclusive_start_shard_id: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            read_all_stream_records(&ctx.engine, &ctx.account_id, &arn, &sdesc)
                .await
                .len(),
            24
        );
    }
}

/// An enable whose prepared label cannot be published ends its CAS unchanged
/// and starts again: here a disable commits between the enable's first read
/// (which saw an enabled stream and prepared nothing) and its CAS.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_stream_enable_starts_again_when_its_label_was_not_prepared() {
    use extenddb_storage_bigtable::catalog::{Catalog, keys};
    use std::sync::atomic::Ordering;

    let Some((_client, engine_clean, engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_enable_retry");
    let mut create = hash_only_table(&tbl);
    create.stream_specification = Some(StreamSpecification {
        stream_enabled: true,
        stream_view_type: Some(StreamViewType::KeysOnly),
    });
    engine_clean.create_table(&acct, create).await.unwrap();

    // Let the enable's first `table_meta` read pass and hold its second one
    // (the read inside the CAS) while a disable commits.
    proxy
        .table_meta_pass_before_delay
        .store(1, Ordering::SeqCst);
    proxy.table_meta_delay_ms.store(900, Ordering::SeqCst);
    let ep = engine_proxy.clone();
    let acct_e = acct.clone();
    let input = enable_stream_input(&tbl, "NEW_IMAGE");
    let enable = tokio::spawn(async move { ep.update_table(&acct_e, input).await });

    tokio::time::sleep(Duration::from_millis(250)).await;
    let disable: extenddb_core::types::UpdateTableInput = serde_json::from_value(
        serde_json::json!({ "TableName": tbl, "StreamSpecification": { "StreamEnabled": false } }),
    )
    .unwrap();
    engine_clean.update_table(&acct, disable).await.unwrap();

    let desc = enable
        .await
        .unwrap()
        .expect("the enable succeeds after starting again");
    assert_eq!(
        engine_proxy.debug_stream_enable_retries(),
        1,
        "the first CAS ended unchanged because no shard rows existed for a label"
    );
    assert_eq!(
        desc.stream_specification.as_ref().unwrap().stream_view_type,
        Some(StreamViewType::NewImage)
    );
    let label = desc.latest_stream_label.clone().unwrap();
    let cat = Catalog::new(engine_clean.catalog_client_ref());
    for idx in 0..extenddb_storage::stream_lineage::SHARDS_PER_STREAM {
        let sid = extenddb_storage::stream_lineage::shard_id(
            &desc.table_id,
            &label,
            StreamViewType::NewImage,
            idx,
        )
        .unwrap();
        assert!(
            cat.get(&keys::stream_shard(&sid)).await.unwrap().is_some(),
            "shard row {sid} of the published label exists"
        );
    }
    let ki = engine_clean.table_key_info(&acct, &tbl).await.unwrap();
    let cap = StreamCapture {
        view_type: StreamViewType::NewImage,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };
    engine_clean
        .put_item(
            &ki,
            s_item(&[("pk", "after_retry")]),
            false,
            None,
            &ExpressionMaps::default(),
            Some(&cap),
        )
        .await
        .expect("a captured write to the new stream succeeds");
}

/// When another holder has the index build lease, UpdateTable answers with the
/// CREATING description and leaves the build to that holder.
#[tokio::test]
async fn test_update_table_answers_creating_when_the_build_lease_is_held_elsewhere() {
    use extenddb_core::types::{CreateGsiAction, GlobalSecondaryIndexUpdate, UpdateTableInput};
    use extenddb_storage_bigtable::catalog::Catalog;
    use extenddb_storage_bigtable::gsi_worker;

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_build_lease");
    ctx.engine
        .create_table(&ctx.account_id, hash_only_table(&tbl))
        .await
        .unwrap();
    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl)
        .await
        .unwrap();
    for i in 0..3 {
        ctx.engine
            .put_item(
                &ki,
                s_item(&[("pk", &format!("p{i}")), ("gsi_pk", "grp")]),
                false,
                None,
                &ExpressionMaps::default(),
                None,
            )
            .await
            .unwrap();
    }

    // Another holder takes the build lease of the index before UpdateTable asks for it.
    let cat = Catalog::new(ctx.engine.catalog_client_ref());
    let lock_name = gsi_worker::gsi_build_lock_name(&ki.table_id, "gsi_idx");
    assert!(
        cat.try_lock(&lock_name, "other-holder", Duration::from_secs(120))
            .await
            .unwrap()
    );

    let started = std::time::Instant::now();
    let desc = ctx
        .engine
        .update_table(
            &ctx.account_id,
            UpdateTableInput {
                table_name: tbl.clone(),
                billing_mode: None,
                table_throughput_mode: None,
                provisioned_throughput: None,
                deletion_protection_enabled: None,
                global_secondary_index_updates: Some(vec![GlobalSecondaryIndexUpdate {
                    create: Some(CreateGsiAction {
                        index_name: "gsi_idx".to_string(),
                        key_schema: vec![KeySchemaElement {
                            attribute_name: "gsi_pk".to_string(),
                            key_type: KeyType::Hash,
                        }],
                        projection: Projection {
                            projection_type: ProjectionType::All,
                            non_key_attributes: None,
                        },
                        provisioned_throughput: None,
                        warm_throughput: None,
                    }),
                    update: None,
                    delete: None,
                }]),
                attribute_definitions: Some(vec![AttributeDefinition {
                    attribute_name: "gsi_pk".to_string(),
                    attribute_type: ScalarAttributeType::S,
                }]),
                stream_specification: None,
                table_class: None,
                on_demand_throughput: None,
                vector_index_updates: None,
                warm_throughput: None,
                sse_specification: None,
            },
        )
        .await
        .expect("the index is committed as CREATING, so the call answers its description");
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "the call must not wait out the lease: {:?}",
        started.elapsed()
    );
    let status = |d: &extenddb_core::types::TableDescription| {
        d.global_secondary_indexes
            .as_deref()
            .unwrap_or_default()
            .iter()
            .find(|g| g.index_name == "gsi_idx")
            .map(|g| g.index_status.clone())
    };
    assert_eq!(status(&desc).as_deref(), Some("CREATING"));

    // The lease holder (here: the worker, once the lease is free) builds the index.
    cat.release_lock(&lock_name, "other-holder").await.unwrap();
    gsi_worker::sweep_once(&ctx.engine).await.unwrap();
    let built = ctx
        .engine
        .describe_table(
            &ctx.account_id,
            DescribeTableInput {
                table_name: tbl.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(status(&built).as_deref(), Some("ACTIVE"));
    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl)
        .await
        .unwrap();
    assert_eq!(gsi_idx_matches(&ctx.engine, &ki, "grp").await, 3);
}

/// GetRecords and the AT_TIMESTAMP scan return a record of an open shard only
/// once the shard's cursor covers it: a record in a slot that its writer has
/// claimed but not committed is not part of the stream yet.
#[tokio::test]
async fn test_open_shard_reads_stop_at_the_cursor_of_the_shard_row() {
    use extenddb_storage_bigtable::catalog::{Catalog, keys};
    use extenddb_storage_bigtable::streams::{
        ShardMeta, decode_stored_record, first_sequence_number_at_or_after,
        latest_sequence_for_shard, slot_sequence_number,
    };

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_open_shard_cursor");
    let mut create = hash_only_table(&tbl);
    create.stream_specification = Some(StreamSpecification {
        stream_enabled: true,
        stream_view_type: Some(StreamViewType::NewImage),
    });
    ctx.engine
        .create_table(&ctx.account_id, create)
        .await
        .unwrap();
    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl)
        .await
        .unwrap();
    let cap = StreamCapture {
        view_type: StreamViewType::NewImage,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };
    // Two writes to one partition key land in one shard.
    for v in ["a", "b"] {
        ctx.engine
            .put_item(
                &ki,
                s_item(&[("pk", "same"), ("val", v)]),
                false,
                None,
                &ExpressionMaps::default(),
                Some(&cap),
            )
            .await
            .unwrap();
    }
    let arn = ctx
        .engine
        .describe_table(
            &ctx.account_id,
            DescribeTableInput {
                table_name: tbl.clone(),
            },
        )
        .await
        .unwrap()
        .latest_stream_arn
        .unwrap();
    let sdesc = ctx
        .engine
        .describe_stream(
            &ctx.account_id,
            &DescribeStreamInput {
                stream_arn: arn.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .unwrap();
    let mut shard_id = None;
    for s in &sdesc.shards {
        let (recs, _) = ctx
            .engine
            .get_stream_records(&ctx.account_id, &arn, &s.shard_id, None, 100)
            .await
            .unwrap();
        if !recs.is_empty() {
            assert_eq!(recs.len(), 2);
            shard_id = Some(s.shard_id.clone());
        }
    }
    let shard_id = shard_id.expect("the shard that holds both records");

    // Ensure `max_committed_ms + 1` falls in the same minute as
    // `meta.last_checkpoint_minute` (if the last write landed on `:59.999`,
    // wait briefly and write one more record).
    let cat = Catalog::new(ctx.engine.catalog_client_ref());
    let mut committed_count: u64 = 2;
    let (meta, claimed_ms) = loop {
        let meta: ShardMeta = serde_json::from_value(
            cat.get(&keys::stream_shard(&shard_id))
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        let mut max_ms = i64::MIN;
        for slot in 1..=committed_count {
            let seq = slot_sequence_number(&shard_id, slot);
            let stored = cat
                .get(&keys::stream_record(&shard_id, &seq))
                .await
                .unwrap()
                .unwrap();
            let (_, ms) = decode_stored_record(stored).unwrap();
            max_ms = max_ms.max(ms);
        }
        let candidate_ms = max_ms + 1;
        if meta.last_checkpoint_minute == Some(candidate_ms.div_euclid(60_000)) {
            break (meta, candidate_ms);
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
        ctx.engine
            .put_item(
                &ki,
                s_item(&[("pk", "same"), ("val", "boundary")]),
                false,
                None,
                &ExpressionMaps::default(),
                Some(&cap),
            )
            .await
            .unwrap();
        committed_count += 1;
    };

    // A writer claims the next slot with its record and has not advanced the cursor yet.
    assert_eq!(meta.next_seq_num, committed_count + 1);
    let cursor_seq = slot_sequence_number(&shard_id, committed_count);
    assert_eq!(
        meta.readable_upper_sequence().as_deref(),
        Some(cursor_seq.as_str())
    );
    assert_eq!(
        claimed_ms.div_euclid(60_000),
        meta.last_checkpoint_minute.unwrap(),
        "claimed timestamp must stay in `last_checkpoint_minute` so AT_TIMESTAMP exercises readable_upper_sequence()"
    );
    let claimed_seq = slot_sequence_number(&shard_id, committed_count + 1);
    let mut claimed = extenddb_storage_bigtable::streams::build_record(
        Some(&StreamSpecification {
            stream_enabled: true,
            stream_view_type: Some(StreamViewType::NewImage),
        }),
        Some(&cap),
        &ki.key_schema,
        None,
        Some(&s_item(&[("pk", "same"), ("val", "claimed")])),
        &claimed_seq,
        "us-east-1",
    )
    .unwrap();
    claimed.dynamodb.sequence_number.clone_from(&claimed_seq);
    claimed.dynamodb.approximate_creation_date_time = claimed_ms.div_euclid(1_000);
    let mut claimed_body = serde_json::to_value(&claimed).unwrap();
    claimed_body.as_object_mut().unwrap().insert(
        "created_at_ms".to_owned(),
        serde_json::Value::from(claimed_ms),
    );
    assert!(
        cat.put_if_absent(&keys::stream_record(&shard_id, &claimed_seq), &claimed_body)
            .await
            .unwrap()
    );

    let (visible, next_after) = ctx
        .engine
        .get_stream_records(&ctx.account_id, &arn, &shard_id, None, 100)
        .await
        .unwrap();
    assert_eq!(
        visible.len(),
        usize::try_from(committed_count).unwrap(),
        "the claimed slot is above the cursor and must not be returned"
    );
    assert_eq!(next_after.as_deref(), Some(cursor_seq.as_str()));
    let (after_cursor, _) = ctx
        .engine
        .get_stream_records(&ctx.account_id, &arn, &shard_id, Some(&cursor_seq), 100)
        .await
        .unwrap();
    assert!(after_cursor.is_empty());

    // The AT_TIMESTAMP scan queries in the same minute as `last_checkpoint_minute`
    // (bypassing the `minute > last_minute` early return) at `claimed_ms`
    // (strictly after all committed records): cursor clamping via
    // `readable_upper_sequence()` must hide the uncommitted slot and return None.
    assert_eq!(
        first_sequence_number_at_or_after(&cat, &shard_id, claimed_ms)
            .await
            .unwrap(),
        None,
        "AT_TIMESTAMP must stop at readable_upper_sequence() and hide the uncommitted slot"
    );

    // Once the cursor covers the slot (here through the tail probe that a
    // LATEST iterator runs), both GetRecords and AT_TIMESTAMP return it.
    assert_eq!(
        latest_sequence_for_shard(&cat, &shard_id)
            .await
            .unwrap()
            .as_deref(),
        Some(claimed_seq.as_str())
    );
    assert_eq!(
        first_sequence_number_at_or_after(&cat, &shard_id, claimed_ms)
            .await
            .unwrap()
            .as_deref(),
        Some(claimed_seq.as_str()),
        "AT_TIMESTAMP must return the claimed slot once the cursor advances past it"
    );
    let (visible, _) = ctx
        .engine
        .get_stream_records(&ctx.account_id, &arn, &shard_id, None, 100)
        .await
        .unwrap();
    assert_eq!(visible.len(), usize::try_from(committed_count + 1).unwrap());
    assert_eq!(
        visible[usize::try_from(committed_count).unwrap()]
            .dynamodb
            .sequence_number,
        claimed_seq
    );
}

/// An LSI read rolls the transaction log forward only for a table with
/// deferred index work (or on the table's first LSI read after a start); an
/// LSI read of a table without deferred work sends nothing to the log.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_lsi_reads_roll_the_log_forward_only_for_a_table_with_deferred_work() {
    use extenddb_core::types::LsiInput;
    use std::sync::atomic::Ordering;

    let Some((client, engine_clean, engine, proxy, acct)) = setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_lsi_deferred");
    engine_clean
        .create_table(
            &acct,
            CreateTableInput {
                table_name: tbl.clone(),
                key_schema: vec![
                    KeySchemaElement {
                        attribute_name: "pk".into(),
                        key_type: KeyType::Hash,
                    },
                    KeySchemaElement {
                        attribute_name: "sk".into(),
                        key_type: KeyType::Range,
                    },
                ],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "sk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "grp".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                ],
                local_secondary_indexes: Some(vec![LsiInput {
                    index_name: "by_grp".into(),
                    key_schema: vec![
                        KeySchemaElement {
                            attribute_name: "pk".into(),
                            key_type: KeyType::Hash,
                        },
                        KeySchemaElement {
                            attribute_name: "grp".into(),
                            key_type: KeyType::Range,
                        },
                    ],
                    projection: Projection {
                        projection_type: ProjectionType::All,
                        non_key_attributes: None,
                    },
                }]),
                billing_mode: Some(BillingMode::PayPerRequest),
                deletion_protection_enabled: Some(false),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    engine_clean
        .update_ttl(&acct, &tbl, "expires_at", true)
        .await
        .unwrap();
    engine_clean
        .create_ttl_index(&acct, &tbl, "expires_at")
        .await
        .unwrap();
    let ki = engine.table_key_info(&acct, &tbl).await.unwrap();
    let data_table = engine.data_table_for(&ki).await.unwrap();
    let far_future = (std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 3_600)
        .to_string();
    let item = |grp: &str, expires: &str| {
        let mut it = s_item(&[("pk", "p1"), ("sk", "s1"), ("grp", grp)]);
        it.insert("expires_at".into(), AttributeValue::N(expires.to_owned()));
        it
    };
    engine
        .put_item(
            &ki,
            item("g_old", &far_future),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .unwrap();

    let lsi_groups = || {
        let engine = engine.clone();
        let ki = ki.clone();
        async move {
            let kc = parse_kc("pk = :p");
            let mut maps = ExpressionMaps::default();
            maps.values
                .insert("p".into(), AttributeValue::S("p1".into()));
            let (rows, _) = engine
                .query(&ki, &kc, &maps, true, None, None, Some("by_grp"))
                .await
                .expect("LSI query");
            rows.iter()
                .filter_map(|r| match r.get("grp") {
                    Some(AttributeValue::S(g)) => Some(g.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>()
        }
    };

    // The first LSI read after a start settles what an earlier process may have left.
    assert!(engine.debug_lsi_roll_forward_needed(&data_table));
    assert_eq!(lsi_groups().await, vec!["g_old".to_owned()]);
    assert!(!engine.debug_lsi_roll_forward_needed(&data_table));

    // Without deferred work, LSI Query and Scan send nothing to the transaction log.
    proxy.txn_log_requests.store(0, Ordering::SeqCst);
    assert_eq!(lsi_groups().await, vec!["g_old".to_owned()]);
    let (scanned, _) = engine
        .scan(&ki, None, None, None, None, Some("by_grp"))
        .await
        .unwrap();
    assert_eq!(scanned.len(), 1);
    assert_eq!(
        proxy.txn_log_requests.load(Ordering::SeqCst),
        0,
        "an LSI read of a table without deferred work must not read the transaction log"
    );

    // A write whose side effects were not all applied inline marks the table.
    engine.debug_fail_next_ttl_index_write();
    engine
        .put_item(
            &ki,
            item("g_new", &far_future),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .expect("the write commits; its TTL index change is deferred");
    assert!(engine.debug_lsi_roll_forward_needed(&data_table));
    assert_eq!(
        lsi_groups().await,
        vec!["g_new".to_owned()],
        "the LSI read sees the acknowledged write"
    );
    assert!(
        proxy.txn_log_requests.load(Ordering::SeqCst) > 0,
        "the deferred table's entries were rolled forward by the read"
    );
    assert!(!engine.debug_lsi_roll_forward_needed(&data_table));
    assert!(txn_log_row_keys(&client, "pre-").await.is_empty());
}

/// A cached table description is served for 1 s counted from the START of the
/// catalog read that produced it, not from the moment the read returned.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_table_description_age_counts_from_the_start_of_its_catalog_read() {
    use std::sync::atomic::Ordering;

    let Some((_client, engine_clean, engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_meta_age");
    engine_clean
        .create_table(&acct, hash_only_table(&tbl))
        .await
        .unwrap();

    // The catalog read that fills the cache takes 400 ms.
    proxy.table_meta_delay_ms.store(400, Ordering::SeqCst);
    let age_after_slow_read = engine_proxy
        .debug_table_meta_read_age(&acct, &tbl)
        .await
        .unwrap();
    assert!(
        age_after_slow_read >= Duration::from_millis(380),
        "the age includes the duration of the catalog read: {age_after_slow_read:?}"
    );
    let cached_age = engine_proxy
        .debug_table_meta_read_age(&acct, &tbl)
        .await
        .unwrap();
    assert!(
        cached_age >= age_after_slow_read,
        "the same entry is served: {cached_age:?}"
    );

    // 0.7 s later the read started 1.1 s ago (it returned only 0.7 s ago): the
    // entry is no longer served and a fresh read answers.
    tokio::time::sleep(Duration::from_millis(700)).await;
    let age_after_expiry = engine_proxy
        .debug_table_meta_read_age(&acct, &tbl)
        .await
        .unwrap();
    assert!(
        age_after_expiry < Duration::from_millis(300),
        "a description whose read started more than 1 s ago must be read again: {age_after_expiry:?}"
    );
}

/// The commit CAS of a fenced write is applied but every answer is lost. The
/// write is committed, so it is rolled forward and answers success; it is not
/// rolled back while readers could roll it forward.
#[tokio::test]
async fn test_commit_whose_answer_is_lost_is_rolled_forward_and_answers_success() {
    use std::sync::atomic::Ordering;

    let Some((_client, engine_clean, engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_lost_commit");
    let mut create = hash_only_table(&tbl);
    create.stream_specification = Some(StreamSpecification {
        stream_enabled: true,
        stream_view_type: Some(StreamViewType::NewImage),
    });
    engine_clean.create_table(&acct, create).await.unwrap();
    let ki = engine_clean.table_key_info(&acct, &tbl).await.unwrap();
    let key = s_item(&[("pk", "fenced")]);
    let _ = engine_proxy.get_item(&ki, &key).await.unwrap();
    let cap = StreamCapture {
        view_type: StreamViewType::NewImage,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };
    let marker = String::from_utf8(GOAWAY_AFTER_APPLY_MARKER.to_vec()).unwrap();

    // Every attempt of the commit CAS reaches the emulator and loses its answer.
    proxy
        .goaway_after_txn_commit_budget
        .store(6, Ordering::SeqCst);
    let res = engine_proxy
        .put_item(
            &ki,
            s_item(&[("pk", "fenced"), ("tag", marker.as_str())]),
            false,
            None,
            &ExpressionMaps::default(),
            Some(&cap),
        )
        .await;
    assert_eq!(
        proxy.goaway_after_txn_commit_budget.load(Ordering::SeqCst),
        0,
        "all six attempts of the commit CAS lost their answer"
    );
    assert!(
        res.is_ok(),
        "the commit was applied, so the write must answer success: {res:?}"
    );
    assert!(engine_clean.get_item(&ki, &key).await.unwrap().is_some());

    let arn = engine_clean
        .describe_table(
            &acct,
            DescribeTableInput {
                table_name: tbl.clone(),
            },
        )
        .await
        .unwrap()
        .latest_stream_arn
        .unwrap();
    let sdesc = engine_clean
        .describe_stream(
            &acct,
            &DescribeStreamInput {
                stream_arn: arn.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        read_all_stream_records(&engine_clean, &acct, &arn, &sdesc)
            .await
            .len(),
        1,
        "the committed write produced exactly one stream record"
    );
}

/// The commit CAS of a fenced write is applied and its answer is lost. Before
/// the writer learns anything, a reader meets the committed transaction and
/// finishes it. The reader leaves the `CLEANED` coordinator row for the
/// writer, which then answers success and does not run the write again.
#[tokio::test]
async fn test_commit_finished_by_a_reader_before_its_writer_learns_of_it_is_applied_once() {
    use std::sync::atomic::Ordering;

    let Some((_client, engine_clean, engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_reader_finishes");
    let mut create = hash_only_table(&tbl);
    create.stream_specification = Some(StreamSpecification {
        stream_enabled: true,
        stream_view_type: Some(StreamViewType::NewImage),
    });
    engine_clean.create_table(&acct, create).await.unwrap();
    let ki = engine_clean.table_key_info(&acct, &tbl).await.unwrap();
    let key = s_item(&[("pk", "counter")]);
    let marker = String::from_utf8(GOAWAY_AFTER_APPLY_MARKER.to_vec()).unwrap();
    let mut seed = s_item(&[("pk", "counter"), ("tag", marker.as_str())]);
    seed.insert("n".into(), AttributeValue::N("0".into()));
    engine_clean
        .put_item(&ki, seed, false, None, &ExpressionMaps::default(), None)
        .await
        .unwrap();
    // Open the proxy connection and warm the metadata cache before arming.
    let _ = engine_proxy.get_item(&ki, &key).await.unwrap();
    let cap = StreamCapture {
        view_type: StreamViewType::NewImage,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };
    let add_one = parse_upd("ADD n :one");
    let mut add_maps = ExpressionMaps::default();
    add_maps
        .values
        .insert("one".into(), AttributeValue::N("1".into()));

    // The first attempt of the commit CAS reaches the emulator; the proxy
    // holds its answer back for 300 ms and then closes the connection.
    proxy
        .goaway_after_txn_commit_budget
        .store(1, Ordering::SeqCst);
    let writer = engine_proxy.update_item(
        &ki,
        &key,
        &add_one,
        false,
        true,
        None,
        &add_maps,
        Some(&cap),
    );
    let reader = async {
        for _ in 0..1_000 {
            if proxy.goaway_after_txn_commit_budget.load(Ordering::SeqCst) == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        // The commit is applied well before the writer's connection closes.
        // This read meets the committed intent, rolls the transaction forward
        // and returns once it is finished.
        tokio::time::sleep(Duration::from_millis(100)).await;
        engine_clean.get_item(&ki, &key).await
    };
    let (write_res, read_res) = tokio::join!(writer, reader);

    assert_eq!(
        proxy.goaway_after_txn_commit_budget.load(Ordering::SeqCst),
        0,
        "the commit CAS lost its answer"
    );
    assert_eq!(
        read_res.unwrap().expect("counter item").get("n"),
        Some(&AttributeValue::N("1".into())),
        "the reader sees the committed write"
    );
    let (_, new_image) = write_res.expect("the commit was applied, so the write answers success");
    assert_eq!(
        new_image.expect("new image").get("n"),
        Some(&AttributeValue::N("1".into())),
        "the write answers the image it committed"
    );
    assert_eq!(
        engine_clean
            .get_item(&ki, &key)
            .await
            .unwrap()
            .expect("counter item")
            .get("n"),
        Some(&AttributeValue::N("1".into())),
        "the one UpdateItem request was applied exactly once"
    );

    let arn = engine_clean
        .describe_table(
            &acct,
            DescribeTableInput {
                table_name: tbl.clone(),
            },
        )
        .await
        .unwrap()
        .latest_stream_arn
        .unwrap();
    let sdesc = engine_clean
        .describe_stream(
            &acct,
            &DescribeStreamInput {
                stream_arn: arn.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        read_all_stream_records(&engine_clean, &acct, &arn, &sdesc)
            .await
            .len(),
        1,
        "the one committed write produced exactly one stream record"
    );
}

/// A commit CAS is applied and its answer is lost, and by the time the CAS is
/// tried again the transaction was finished and its coordinator row dropped
/// (what the sweeper does for an entry older than the intent timeout). The
/// outcome can no longer be established, so the commit answers a retryable
/// error. It does not answer "not committed", which would let its caller run
/// the write a second time.
#[tokio::test]
async fn test_retried_commit_that_finds_its_coordinator_row_gone_answers_unknown() {
    use extenddb_storage_bigtable::transact::{
        ParticipantMutation, ParticipantRow, TxnCoordinator, TxnOpPayload,
    };
    use std::sync::atomic::Ordering;

    let Some((_client, engine_clean, engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_commit_row_gone");
    engine_clean
        .create_table(&acct, hash_only_table(&tbl))
        .await
        .unwrap();
    let ki = engine_clean.table_key_info(&acct, &tbl).await.unwrap();
    let data_table = engine_clean.data_table_for(&ki).await.unwrap();
    let marker = String::from_utf8(GOAWAY_AFTER_APPLY_MARKER.to_vec()).unwrap();
    let item = s_item(&[("pk", "row_gone"), ("tag", marker.as_str())]);
    let part = ParticipantRow {
        data_table,
        row_key: extenddb_storage_bigtable::data::encoding::row_key::encode_key(
            &item,
            &ki.key_schema,
        )
        .unwrap(),
    };

    let coord_clean = TxnCoordinator::new(engine_clean.client_ref(), Duration::from_secs(2));
    let coord_proxy = TxnCoordinator::new(engine_proxy.client_ref(), Duration::from_secs(2));
    let txn_id = TxnCoordinator::new_txn_id();
    let (_, started_at) = coord_clean
        .open(&txn_id, std::slice::from_ref(&part))
        .await
        .unwrap();
    assert!(
        coord_clean
            .place_intent_once(&txn_id, started_at, &part)
            .await
            .unwrap()
    );
    // Open the proxy connection before arming the fault.
    assert!(coord_proxy.get_state(&txn_id).await.unwrap().is_some());

    let mutations = [ParticipantMutation {
        participant: part.clone(),
        payload: TxnOpPayload::Put { item: item.clone() },
        expected_version: None,
        row_existed: false,
        new_version: Some(extenddb_storage_bigtable::data::item_ops::next_occ_version(
            None,
        )),
    }];
    // The first attempt of the commit CAS reaches the emulator; the proxy
    // holds its answer back for 300 ms and then closes the connection.
    proxy
        .goaway_after_txn_commit_budget
        .store(1, Ordering::SeqCst);
    let commit = coord_proxy.try_commit_full(&txn_id, started_at, &mutations, None, None);
    let finish_and_drop = async {
        for _ in 0..1_000 {
            if let Some(state) = coord_clean.get_state(&txn_id).await.unwrap()
                && state.state == "COMMITTED"
            {
                engine_clean.roll_forward(&txn_id, &state).await.unwrap();
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        coord_clean.get_state(&txn_id).await.unwrap()
    };
    let (commit_res, row_after_finish) = tokio::join!(commit, finish_and_drop);

    assert_eq!(
        proxy.goaway_after_txn_commit_budget.load(Ordering::SeqCst),
        0,
        "the commit CAS lost its answer"
    );
    assert!(
        row_after_finish.is_none(),
        "the transaction was finished and its coordinator row dropped before the retry"
    );
    assert!(
        matches!(commit_res, Err(StorageError::Transient(_))),
        "a retried commit that finds its row gone must answer an unknown outcome, got {commit_res:?}"
    );
    assert_eq!(
        engine_clean
            .get_item(&ki, &s_item(&[("pk", "row_gone")]))
            .await
            .unwrap(),
        Some(item),
        "the committed write is applied"
    );
}

/// One TTL worker pass reads a table's TTL status once, not once per index
/// entry, and deletes the due entries of a table whose TTL is DISABLED.
#[tokio::test]
async fn test_ttl_pass_reads_a_table_once_and_clears_due_entries_of_a_disabled_table() {
    use googleapis_tonic_google_bigtable_v2::google::bigtable::v2::RowRange;
    use googleapis_tonic_google_bigtable_v2::google::bigtable::v2::row_range::{EndKey, StartKey};
    use std::sync::atomic::Ordering;

    let Some((clean_client, engine_clean, engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_ttl_once");
    engine_clean
        .create_table(&acct, hash_only_table(&tbl))
        .await
        .unwrap();
    let ki = engine_clean.table_key_info(&acct, &tbl).await.unwrap();
    engine_clean
        .update_ttl(&acct, &tbl, "exp", true)
        .await
        .unwrap();
    engine_clean
        .create_ttl_index(&acct, &tbl, "exp")
        .await
        .unwrap();

    const ITEMS: usize = 12;
    for i in 0..ITEMS {
        let mut item = s_item(&[("pk", &format!("due-{i}"))]);
        item.insert("exp".into(), AttributeValue::N("1000".into()));
        engine_clean
            .put_item(&ki, item, false, None, &ExpressionMaps::default(), None)
            .await
            .unwrap();
    }
    engine_clean
        .update_ttl(&acct, &tbl, "exp", false)
        .await
        .unwrap();

    let ttl_index = clean_client
        .full_table_name(extenddb_storage_bigtable::data::encoding::ttl_key::TTL_INDEX_TABLE);
    let count_entries = || async {
        clean_client
            .data()
            .read_rows(ReadRowsRequest {
                table_name: ttl_index.clone(),
                rows: Some(RowSet {
                    row_keys: vec![],
                    row_ranges: vec![RowRange {
                        start_key: Some(StartKey::StartKeyClosed(vec![0u8])),
                        end_key: Some(EndKey::EndKeyOpen(vec![
                            extenddb_storage_bigtable::data::encoding::ttl_key::NUM_SHARDS,
                        ])),
                    }],
                }),
                ..ReadRowsRequest::default()
            })
            .await
            .expect("read TTL index")
            .len()
    };
    assert_eq!(count_entries().await, ITEMS);

    proxy.table_meta_requests.store(0, Ordering::SeqCst);
    sweep_once(&engine_proxy).await.unwrap();
    let meta_requests = proxy.table_meta_requests.load(Ordering::SeqCst);
    assert!(
        meta_requests <= 3,
        "a pass over {ITEMS} entries of one table made {meta_requests} table_meta requests"
    );
    assert_eq!(
        count_entries().await,
        0,
        "the due entries of a table whose TTL is DISABLED are deleted immediately"
    );
    for i in 0..ITEMS {
        assert!(
            engine_clean
                .get_item(&ki, &s_item(&[("pk", &format!("due-{i}"))]))
                .await
                .unwrap()
                .is_some(),
            "no item expires while TTL is DISABLED"
        );
    }

    // The next enable indexes every item again, and the items expire.
    engine_clean
        .update_ttl(&acct, &tbl, "exp", true)
        .await
        .unwrap();
    sweep_once(&engine_clean).await.unwrap();
    for i in 0..ITEMS {
        assert!(
            engine_clean
                .get_item(&ki, &s_item(&[("pk", &format!("due-{i}"))]))
                .await
                .unwrap()
                .is_none()
        );
    }
}

/// AT_TIMESTAMP starts at the shard's minute checkpoint even when timestamps
/// are not sorted along the shard; the lookup still returns the first slot
/// whose creation time is at or after the requested timestamp, reads only near
/// the checkpoint, and retention/DeleteTable clean up old checkpoints.
#[tokio::test]
async fn test_at_timestamp_starts_at_the_minute_checkpoint() {
    use extenddb_storage_bigtable::catalog::keys;
    use std::sync::atomic::Ordering;

    let Some((clean_client, engine_clean, _engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_at_ts_ckpt");
    let mut create = hash_only_table(&tbl);
    create.stream_specification = Some(StreamSpecification {
        stream_enabled: true,
        stream_view_type: Some(StreamViewType::KeysOnly),
    });
    engine_clean.create_table(&acct, create).await.unwrap();
    let shard = engine_clean.assign_shard(&acct, &tbl, "k").await.unwrap();

    // Offsets in seconds from a minute boundary (1,800,000,000,000 ms is a
    // multiple of 60,000), in slot order. Late commits put earlier creation
    // times after later ones.
    let base_ms: i64 = 1_800_000_000_000;
    let mut offsets_s: Vec<i64> = vec![10, 50, 70, 40, 130, 125, 65, 200, 190, 250];
    offsets_s.extend((0..40).map(|i| 300 + i * 9));
    offsets_s.extend([640, 610, 700]);

    let cat = extenddb_storage_bigtable::catalog::Catalog::new(clean_client.as_ref());
    let template = extenddb_storage_bigtable::streams::build_record(
        None,
        Some(&StreamCapture {
            view_type: StreamViewType::KeysOnly,
            user_identity: None,
            region: Arc::from("us-east-1"),
        }),
        &[KeySchemaElement {
            attribute_name: "pk".into(),
            key_type: KeyType::Hash,
        }],
        None,
        Some(&s_item(&[("pk", "k")])),
        extenddb_storage_bigtable::streams::UNASSIGNED_SEQUENCE_NUMBER,
        "us-east-1",
    )
    .expect("stream record");
    let mut created_ms = Vec::with_capacity(offsets_s.len());
    for off in &offsets_s {
        let ms = base_ms + off * 1_000;
        let mut record = template.clone();
        record.event_id = Uuid::new_v4().to_string();
        record.dynamodb.approximate_creation_date_time = ms.div_euclid(1_000);
        extenddb_storage_bigtable::streams::write_record_ordered_at(
            &cat,
            &shard,
            &record,
            Some(ms),
            None,
        )
        .await
        .unwrap()
        .expect("appended");
        created_ms.push(ms);
    }

    let seq_of_slot = |slot: usize| {
        extenddb_storage_bigtable::streams::slot_sequence_number(&shard, slot as u64 + 1)
    };
    let expected_for = |at_ms: i64| {
        created_ms
            .iter()
            .position(|ms| *ms >= at_ms)
            .map(seq_of_slot)
    };

    // Every lookup equals a scan of the whole shard.
    let mut at_ms = base_ms - 60_000;
    while at_ms <= base_ms + 760_000 {
        assert_eq!(
            extenddb_storage_bigtable::streams::first_sequence_number_at_or_after(
                &cat, &shard, at_ms
            )
            .await
            .unwrap(),
            expected_for(at_ms),
            "AT_TIMESTAMP at {} s after the base",
            (at_ms - base_ms) / 1_000
        );
        at_ms += 7_000;
    }

    // A lookup near the end of the shard reads only the records near its
    // checkpoint: with one record per page, a scan from the first record
    // would need a request for every record before the answer.
    let proxied_client = Arc::new(
        BigtableClient::connect(&BigtableStorageConfig {
            project_id: clean_client.project_id.clone(),
            instance_id: clean_client.instance_id.clone(),
            emulator_host: Some(proxy.listen_addr.clone()),
            pool_size: 1,
            ..BigtableStorageConfig::default()
        })
        .await
        .unwrap(),
    );
    let proxied_cat = extenddb_storage_bigtable::catalog::Catalog::new(proxied_client.as_ref());
    let late_at_ms = base_ms + 630_000;
    let late_expected = expected_for(late_at_ms);
    let late_slot = created_ms
        .iter()
        .position(|ms| *ms >= late_at_ms)
        .expect("a record at or after the late timestamp");
    assert!(late_slot >= 45, "the answer sits near the end of the shard");
    proxy.stream_record_requests.store(0, Ordering::SeqCst);
    assert_eq!(
        extenddb_storage_bigtable::streams::first_sequence_number_at_or_after_paged(
            &proxied_cat,
            &shard,
            late_at_ms,
            1,
        )
        .await
        .unwrap(),
        late_expected
    );
    let record_requests = proxy.stream_record_requests.load(Ordering::SeqCst);
    assert!(
        record_requests <= 8,
        "the lookup made {record_requests} stream_record requests for an answer in slot {}",
        late_slot + 1
    );

    // Retention cleanup removes checkpoints older than 24h while keeping fresh ones.
    let old_minute = 1_000i64;
    let old_ckpt_key = keys::stream_minute(&shard, old_minute);
    cat.put(&old_ckpt_key, &serde_json::json!({ "slot": 1 }))
        .await
        .unwrap();
    let _ = engine_clean
        .cleanup_expired_stream_records(24)
        .await
        .unwrap();
    assert!(
        cat.get(&old_ckpt_key).await.unwrap().is_none(),
        "retention cleanup removes expired minute checkpoints"
    );

    // DeleteTable removes all surviving minute checkpoints of the table's shards.
    engine_clean
        .delete_table(
            &acct,
            extenddb_core::types::DeleteTableInput {
                table_name: tbl.clone(),
            },
        )
        .await
        .unwrap();
    let surviving = cat
        .scan_prefix(&keys::stream_minute_shard_prefix(&shard))
        .await
        .unwrap();
    assert!(
        surviving.is_empty(),
        "DeleteTable must remove all minute checkpoints of the shard"
    );
}

/// Step 2 of `write_record_ordered_at` must guard by `ending_sequence_number`,
/// return early when the cursor is already past `slot`, re-read `ShardMeta`
/// when `slot > meta.next_seq_num.max(1)`, and call `advance_past_record` only
/// when `slot == active_meta.next_seq_num.max(1)` so a stale `meta` from Step 1
/// never writes a `stream_minute` checkpoint pointing past an earlier qualifying slot.
#[tokio::test]
async fn test_stream_dedup_fast_path_guards_stale_meta_closed_shard_and_past_slot() {
    use extenddb_storage_bigtable::catalog::{Catalog, keys};
    use extenddb_storage_bigtable::streams::{
        ShardMeta, UNASSIGNED_SEQUENCE_NUMBER, build_record, first_sequence_number_at_or_after,
        put_shard, slot_sequence_number, write_record_ordered_at,
    };
    use std::sync::atomic::Ordering;

    let Some((clean_client, engine_clean, _engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_dedup_ckpt");
    let mut create = hash_only_table(&tbl);
    create.stream_specification = Some(StreamSpecification {
        stream_enabled: true,
        stream_view_type: Some(StreamViewType::KeysOnly),
    });
    engine_clean.create_table(&acct, create).await.unwrap();
    let shard = engine_clean.assign_shard(&acct, &tbl, "k").await.unwrap();
    let clean_cat = Catalog::new(clean_client.as_ref());
    let proxied_client = Arc::new(
        BigtableClient::connect(&BigtableStorageConfig {
            project_id: clean_client.project_id.clone(),
            instance_id: clean_client.instance_id.clone(),
            emulator_host: Some(proxy.listen_addr.clone()),
            pool_size: 1,
            ..BigtableStorageConfig::default()
        })
        .await
        .unwrap(),
    );
    let proxied_cat = Catalog::new(proxied_client.as_ref());

    let make_rec = |event_id: &str, ms: i64| {
        let mut rec = build_record(
            None,
            Some(&StreamCapture {
                view_type: StreamViewType::KeysOnly,
                user_identity: None,
                region: Arc::from("us-east-1"),
            }),
            &[KeySchemaElement {
                attribute_name: "pk".into(),
                key_type: KeyType::Hash,
            }],
            None,
            Some(&s_item(&[("pk", "k")])),
            UNASSIGNED_SEQUENCE_NUMBER,
            "us-east-1",
        )
        .unwrap();
        rec.event_id = event_id.to_owned();
        rec.dynamodb.approximate_creation_date_time = ms.div_euclid(1_000);
        rec
    };

    let base_minute: i64 = 30_000_000;
    let minute_ms = |delta: i64| (base_minute + delta) * 60_000;

    // 1. Commit slot 1 at `base_minute + 0` (`next_seq_num = 2`).
    let rec1 = make_rec("evt-1", minute_ms(0));
    let seq1 = write_record_ordered_at(&clean_cat, &shard, &rec1, Some(minute_ms(0)), None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(seq1, slot_sequence_number(&shard, 1));

    // 2. Dedup replay for an already-passed slot (`slot 1 < next_seq_num = 2`)
    //    must return early without writing a checkpoint or mutating `ShardMeta`.
    let rec1_late = make_rec("evt-1", minute_ms(20));
    let replayed =
        write_record_ordered_at(&clean_cat, &shard, &rec1_late, Some(minute_ms(20)), None)
            .await
            .unwrap();
    assert_eq!(replayed.as_deref(), Some(seq1.as_str()));
    assert!(
        clean_cat
            .get(&keys::stream_minute(&shard, base_minute + 20))
            .await
            .unwrap()
            .is_none(),
        "replaying an already-passed slot must not write a new minute checkpoint"
    );

    // 3. Stale-meta race: Writer B reads `ShardMeta` (`next_seq_num = 2`,
    //    `last_checkpoint_minute = base_minute`), pauses before Step 2's
    //    `stream_dedup` read while a peer commits slot 2 at `base_minute + 10`
    //    and claims slot 3 at `base_minute + 5` with `evt-3`'s dedup marker.
    let seq2 = slot_sequence_number(&shard, 2);
    let seq3 = slot_sequence_number(&shard, 3);
    let rec3 = make_rec("evt-3", minute_ms(5));
    proxy.stream_dedup_delay_ms.store(300, Ordering::SeqCst);
    let hit = proxy.stream_dedup_hit.clone();
    let writer_b = write_record_ordered_at(&proxied_cat, &shard, &rec3, Some(minute_ms(5)), None);
    let peer = async {
        hit.notified().await;
        // Peer commits slot 2 at `base_minute + 10`.
        let mut rec2 = make_rec("evt-2", minute_ms(10));
        rec2.dynamodb.sequence_number.clone_from(&seq2);
        let mut body2 = serde_json::to_value(&rec2).unwrap();
        body2
            .as_object_mut()
            .unwrap()
            .insert("created_at_ms".to_owned(), serde_json::json!(minute_ms(10)));
        clean_cat
            .put(&keys::stream_record(&shard, &seq2), &body2)
            .await
            .unwrap();
        clean_cat
            .put(
                &keys::stream_minute(&shard, base_minute + 10),
                &serde_json::json!({ "slot": 2 }),
            )
            .await
            .unwrap();
        let mut meta: ShardMeta = serde_json::from_value(
            clean_cat
                .get(&keys::stream_shard(&shard))
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        meta.next_seq_num = 3;
        meta.last_sequence_number = Some(seq2.clone());
        meta.last_checkpoint_minute = Some(base_minute + 10);
        put_shard(&clean_cat, &meta).await.unwrap();

        // Peer claims slot 3 at `base_minute + 5` and writes `stream_dedup`
        // before advancing `ShardMeta.next_seq_num`.
        let mut rec3_stored = rec3.clone();
        rec3_stored.dynamodb.sequence_number.clone_from(&seq3);
        let mut body3 = serde_json::to_value(&rec3_stored).unwrap();
        body3
            .as_object_mut()
            .unwrap()
            .insert("created_at_ms".to_owned(), serde_json::json!(minute_ms(5)));
        clean_cat
            .put(&keys::stream_record(&shard, &seq3), &body3)
            .await
            .unwrap();
        clean_cat
            .put(
                &keys::stream_dedup(&shard, "evt-3"),
                &serde_json::json!({
                    "sequence_number": seq3,
                    "created_at": minute_ms(5).div_euclid(1_000),
                }),
            )
            .await
            .unwrap();
    };
    let (writer_b_res, ()) = tokio::join!(writer_b, peer);
    assert_eq!(
        proxy.stream_dedup_delay_ms.load(Ordering::SeqCst),
        0,
        "proxy must have intercepted Writer B's stream_dedup read"
    );
    assert_eq!(writer_b_res.unwrap().as_deref(), Some(seq3.as_str()));
    assert!(
        clean_cat
            .get(&keys::stream_minute(&shard, base_minute + 5))
            .await
            .unwrap()
            .is_none(),
        "stale meta must not write a checkpoint at slot 3 that skips slot 2"
    );
    assert_eq!(
        first_sequence_number_at_or_after(&clean_cat, &shard, minute_ms(5))
            .await
            .unwrap()
            .as_deref(),
        Some(seq2.as_str()),
        "AT_TIMESTAMP at base_minute + 5 must return slot 2 (created at +10), not slot 3"
    );
    let meta_after: ShardMeta = serde_json::from_value(
        clean_cat
            .get(&keys::stream_shard(&shard))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(meta_after.next_seq_num, 4);

    // 4. Even if `slot > fresh_meta.next_seq_num.max(1)` after re-read, never
    //    call `advance_past_record` with a `ShardMeta` that has not passed earlier slots.
    let mut regressed = meta_after.clone();
    regressed.next_seq_num = 1;
    regressed.last_checkpoint_minute = None;
    put_shard(&clean_cat, &regressed).await.unwrap();
    assert_eq!(
        write_record_ordered_at(&clean_cat, &shard, &rec3, Some(minute_ms(5)), None)
            .await
            .unwrap()
            .as_deref(),
        Some(seq3.as_str())
    );
    assert!(
        clean_cat
            .get(&keys::stream_minute(&shard, base_minute + 5))
            .await
            .unwrap()
            .is_none(),
        "slot > fresh_meta.next_seq_num must not write a checkpoint skipping earlier slots"
    );
    put_shard(&clean_cat, &meta_after).await.unwrap();

    // 5. Sealed shard strictly below `existing_seq`: Step 2 cleans up the
    //    unexposed record + dedup marker, returns `Ok(None)`, and writes no
    //    `stream_minute` checkpoint.
    let mut sealed_meta = meta_after;
    sealed_meta.ending_sequence_number = Some(seq3);
    put_shard(&clean_cat, &sealed_meta).await.unwrap();
    let seq4 = slot_sequence_number(&shard, 4);
    let mut rec4 = make_rec("evt-4", minute_ms(30));
    rec4.dynamodb.sequence_number.clone_from(&seq4);
    clean_cat
        .put(
            &keys::stream_record(&shard, &seq4),
            &serde_json::to_value(&rec4).unwrap(),
        )
        .await
        .unwrap();
    clean_cat
        .put(
            &keys::stream_dedup(&shard, "evt-4"),
            &serde_json::json!({
                "sequence_number": seq4,
                "created_at": minute_ms(30).div_euclid(1_000),
            }),
        )
        .await
        .unwrap();
    let sealed_res = write_record_ordered_at(&clean_cat, &shard, &rec4, Some(minute_ms(30)), None)
        .await
        .unwrap();
    assert_eq!(sealed_res, None);
    assert!(
        clean_cat
            .get(&keys::stream_record(&shard, &seq4))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        clean_cat
            .get(&keys::stream_dedup(&shard, "evt-4"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        clean_cat
            .get(&keys::stream_minute(&shard, base_minute + 30))
            .await
            .unwrap()
            .is_none(),
        "dedup cleanup on a sealed shard must not leave an orphaned minute checkpoint"
    );
}

/// `first_sequence_number_at_or_after_paged` ignores orphaned `stream_minute`
/// checkpoints past `last_checkpoint_minute` and never sends an inverted
/// `start_key >= end_open` range to Bigtable.
#[tokio::test]
async fn test_at_timestamp_ignores_orphaned_minute_checkpoints_past_last_checkpoint_minute() {
    use extenddb_storage_bigtable::catalog::{Catalog, keys};
    use extenddb_storage_bigtable::streams::{
        UNASSIGNED_SEQUENCE_NUMBER, build_record, first_sequence_number_at_or_after,
        slot_sequence_number, write_record_ordered_at,
    };

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_orphan_ckpt");
    let mut create = hash_only_table(&tbl);
    create.stream_specification = Some(StreamSpecification {
        stream_enabled: true,
        stream_view_type: Some(StreamViewType::KeysOnly),
    });
    ctx.engine
        .create_table(&ctx.account_id, create)
        .await
        .unwrap();
    let shard = ctx
        .engine
        .assign_shard(&ctx.account_id, &tbl, "k")
        .await
        .unwrap();
    let cat = Catalog::new(ctx.engine.catalog_client_ref());

    let base_minute: i64 = 30_000_100;
    let t1 = base_minute * 60_000 + 1_000;
    let t2 = base_minute * 60_000 + 20_000;
    let make_rec = |ms: i64| {
        let mut r = build_record(
            None,
            Some(&StreamCapture {
                view_type: StreamViewType::KeysOnly,
                user_identity: None,
                region: Arc::from("us-east-1"),
            }),
            &[KeySchemaElement {
                attribute_name: "pk".into(),
                key_type: KeyType::Hash,
            }],
            None,
            Some(&s_item(&[("pk", "k")])),
            UNASSIGNED_SEQUENCE_NUMBER,
            "us-east-1",
        )
        .unwrap();
        r.dynamodb.approximate_creation_date_time = ms.div_euclid(1_000);
        r
    };
    let _seq1 = write_record_ordered_at(&cat, &shard, &make_rec(t1), Some(t1), None)
        .await
        .unwrap()
        .unwrap();
    let seq2 = write_record_ordered_at(&cat, &shard, &make_rec(t2), Some(t2), None)
        .await
        .unwrap()
        .unwrap();

    // 1. Remove `base_minute`'s checkpoint and plant an orphaned checkpoint at
    //    `base_minute + 5` pointing to slot 5 (> readable upper sequence = slot 2).
    cat.delete(&keys::stream_minute(&shard, base_minute))
        .await
        .unwrap();
    cat.put(
        &keys::stream_minute(&shard, base_minute + 5),
        &serde_json::json!({ "slot": 5 }),
    )
    .await
    .unwrap();
    assert_eq!(
        first_sequence_number_at_or_after(&cat, &shard, base_minute * 60_000 + 15_000)
            .await
            .unwrap()
            .as_deref(),
        Some(seq2.as_str()),
        "orphaned checkpoint past last_checkpoint_minute must be ignored"
    );

    // 2. Plant a checkpoint AT `base_minute` pointing past `readable_upper_sequence`
    //    (slot 5 > slot 2) to exercise `start_key >= end_open` in `scan_first_at_or_after`.
    cat.put(
        &keys::stream_minute(&shard, base_minute),
        &serde_json::json!({ "slot": 5 }),
    )
    .await
    .unwrap();
    assert_eq!(
        first_sequence_number_at_or_after(&cat, &shard, base_minute * 60_000 + 15_000)
            .await
            .unwrap(),
        None,
        "checkpoint past readable_upper_sequence must return Ok(None), not an inverted-range error"
    );
    assert_eq!(seq2, slot_sequence_number(&shard, 2));
}

/// 1. When a deleted table is recreated with TTL enabled within the 1 s
///    `PassTables` cache window (from either cached `Absent` or cached
///    `Present(T1)`), the TTL worker observes the unseen `entry_table_id` and
///    preserves its due entries instead of deleting them as orphans.
/// 2. When deleting a due entry of a `DISABLED` table fails slowly
///    (`>= SCHEMA_STALENESS_BUDGET`) after Bigtable applied the delete and TTL
///    was re-enabled meanwhile, the worker still re-checks `table_meta` and
///    restores the live item's TTL index entry so the next pass expires it.
#[tokio::test]
async fn test_ttl_pass_observes_recreated_table_within_cache_window_and_repairs_slow_delete_error()
{
    use extenddb_storage_bigtable::data::encoding::row_key::encode_key;
    use extenddb_storage_bigtable::data::encoding::ttl_key::{TTL_INDEX_TABLE, encode_ttl_key};
    use std::sync::atomic::Ordering;

    let Some((clean_client, engine_clean, engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let ks = vec![KeySchemaElement {
        attribute_name: "pk".into(),
        key_type: KeyType::Hash,
    }];
    let find_key_in_shard = |table_name: &str, target_shard: u8| -> String {
        for i in 0..10_000u32 {
            let pk = format!("k-{target_shard}-{i}");
            let rk = encode_key(&s_item(&[("pk", &pk)]), &ks).unwrap();
            let ttl_k = encode_ttl_key(&acct, table_name, None, &rk, 1_000);
            if ttl_k[0] == target_shard {
                return pk;
            }
        }
        panic!("could not find key hashing to shard {target_shard}");
    };
    let ttl_entry_exists = |table_name: &str, table_id: Option<&str>, pk: &str, expiry: i64| {
        let client = clean_client.clone();
        let acct = acct.clone();
        let ks = ks.clone();
        let table_name = table_name.to_owned();
        let table_id = table_id.map(str::to_owned);
        let pk = pk.to_owned();
        async move {
            let rk = encode_key(&s_item(&[("pk", &pk)]), &ks).unwrap();
            let tk = encode_ttl_key(&acct, &table_name, table_id.as_deref(), &rk, expiry);
            !client
                .data()
                .read_rows(ReadRowsRequest {
                    table_name: client.full_table_name(TTL_INDEX_TABLE),
                    rows: Some(RowSet {
                        row_keys: vec![tk],
                        row_ranges: vec![],
                    }),
                    ..ReadRowsRequest::default()
                })
                .await
                .unwrap()
                .is_empty()
        }
    };

    // Part 1a: Deleted table recreated + TTL enabled within < 1 s while
    // `PassTables` holds `Absent` for the deleted incarnation's `table_id`.
    let tbl_recreate = unique_name("tbl_ttldelhook_recreate");
    engine_clean
        .create_table(&acct, hash_only_table(&tbl_recreate))
        .await
        .unwrap();
    let ki1 = engine_clean
        .table_key_info(&acct, &tbl_recreate)
        .await
        .unwrap();
    engine_clean
        .update_ttl(&acct, &tbl_recreate, "exp", true)
        .await
        .unwrap();
    engine_clean
        .create_ttl_index(&acct, &tbl_recreate, "exp")
        .await
        .unwrap();

    let pk_early = find_key_in_shard(&tbl_recreate, 0);
    let pk_late = find_key_in_shard(&tbl_recreate, 15);
    let mut old_item = s_item(&[("pk", &pk_early)]);
    old_item.insert("exp".into(), AttributeValue::N("1000".into()));
    engine_clean
        .put_item(
            &ki1,
            old_item,
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .unwrap();
    engine_clean
        .delete_table(
            &acct,
            extenddb_core::types::DeleteTableInput {
                table_name: tbl_recreate.clone(),
            },
        )
        .await
        .unwrap();

    proxy
        .ttl_delete_hook_pause_budget
        .store(1, Ordering::SeqCst);
    let hit = proxy.ttl_delete_hook_hit.clone();
    let rel = proxy.ttl_delete_hook_release.clone();
    let pass_started = std::time::Instant::now();
    let sweep_fut = sweep_once(&engine_proxy);
    let recreate_fut = async {
        hit.notified().await;
        engine_clean
            .create_table(&acct, hash_only_table(&tbl_recreate))
            .await
            .unwrap();
        let ki2 = engine_clean
            .table_key_info(&acct, &tbl_recreate)
            .await
            .unwrap();
        assert_ne!(ki1.table_id, ki2.table_id);
        engine_clean
            .update_ttl(&acct, &tbl_recreate, "exp", true)
            .await
            .unwrap();
        let mut new_item = s_item(&[("pk", &pk_late)]);
        new_item.insert("exp".into(), AttributeValue::N("1000".into()));
        engine_clean
            .put_item(
                &ki2,
                new_item,
                false,
                None,
                &ExpressionMaps::default(),
                None,
            )
            .await
            .unwrap();
        rel.notify_waiters();
        ki2.table_id
    };
    let (sweep_res, ki2_tid) = tokio::join!(sweep_fut, recreate_fut);
    sweep_res.unwrap();
    assert_eq!(
        proxy.ttl_delete_hook_pause_budget.load(Ordering::SeqCst),
        0,
        "proxy must have intercepted the shard-0 orphan delete"
    );
    assert!(
        pass_started.elapsed() < Duration::from_secs(1),
        "recreation pass must complete inside METADATA_CACHE_TTL (1 s) to exercise the Absent cache"
    );
    assert!(
        !ttl_entry_exists(&tbl_recreate, Some(&ki1.table_id), &pk_early, 1_000).await,
        "deleted T1's shard-0 orphan entry must be removed"
    );
    assert!(
        ttl_entry_exists(&tbl_recreate, Some(&ki2_tid), &pk_late, 1_000).await,
        "recreated table's TTL entry must survive when PassTables previously cached Absent"
    );
    engine_clean
        .delete_table(
            &acct,
            extenddb_core::types::DeleteTableInput {
                table_name: tbl_recreate.clone(),
            },
        )
        .await
        .unwrap();
    sweep_once(&engine_clean).await.unwrap();

    // Part 1b: Existing `DISABLED` table (`Present(T1)`) deleted and recreated
    // as `T2` (`ENABLING`) within < 1 s; shard 15's unseen `T2` entry must
    // trigger a refresh instead of being deleted as a `table_id` mismatch.
    let tbl_present_rec = unique_name("tbl_ttldelhook_present");
    engine_clean
        .create_table(&acct, hash_only_table(&tbl_present_rec))
        .await
        .unwrap();
    let ki_p1 = engine_clean
        .table_key_info(&acct, &tbl_present_rec)
        .await
        .unwrap();
    engine_clean
        .update_ttl(&acct, &tbl_present_rec, "exp", true)
        .await
        .unwrap();
    engine_clean
        .create_ttl_index(&acct, &tbl_present_rec, "exp")
        .await
        .unwrap();
    let pk_p0 = find_key_in_shard(&tbl_present_rec, 0);
    let pk_p15 = find_key_in_shard(&tbl_present_rec, 15);
    let mut item_p0 = s_item(&[("pk", &pk_p0)]);
    item_p0.insert("exp".into(), AttributeValue::N("1000".into()));
    engine_clean
        .put_item(
            &ki_p1,
            item_p0,
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .unwrap();
    engine_clean
        .update_ttl(&acct, &tbl_present_rec, "exp", false)
        .await
        .unwrap();

    proxy
        .ttl_delete_hook_pause_budget
        .store(1, Ordering::SeqCst);
    let hit_p = proxy.ttl_delete_hook_hit.clone();
    let rel_p = proxy.ttl_delete_hook_release.clone();
    let present_started = std::time::Instant::now();
    let sweep_p = sweep_once(&engine_proxy);
    let recreate_p = async {
        hit_p.notified().await;
        engine_clean
            .delete_table(
                &acct,
                extenddb_core::types::DeleteTableInput {
                    table_name: tbl_present_rec.clone(),
                },
            )
            .await
            .unwrap();
        engine_clean
            .create_table(&acct, hash_only_table(&tbl_present_rec))
            .await
            .unwrap();
        let ki_p2 = engine_clean
            .table_key_info(&acct, &tbl_present_rec)
            .await
            .unwrap();
        assert_ne!(ki_p1.table_id, ki_p2.table_id);
        engine_clean
            .update_ttl(&acct, &tbl_present_rec, "exp", true)
            .await
            .unwrap();
        let mut item_p15 = s_item(&[("pk", &pk_p15)]);
        item_p15.insert("exp".into(), AttributeValue::N("1000".into()));
        engine_clean
            .put_item(
                &ki_p2,
                item_p15,
                false,
                None,
                &ExpressionMaps::default(),
                None,
            )
            .await
            .unwrap();
        rel_p.notify_waiters();
        ki_p2.table_id
    };
    let (sweep_p_res, ki_p2_tid) = tokio::join!(sweep_p, recreate_p);
    sweep_p_res.unwrap();
    assert_eq!(
        proxy.ttl_delete_hook_pause_budget.load(Ordering::SeqCst),
        0,
        "proxy must have intercepted disabled T1's shard-0 delete"
    );
    assert!(
        present_started.elapsed() < Duration::from_secs(1),
        "recreation from Present(T1) must complete inside METADATA_CACHE_TTL (1 s)"
    );
    assert!(
        !ttl_entry_exists(&tbl_present_rec, Some(&ki_p1.table_id), &pk_p0, 1_000).await,
        "disabled T1's shard-0 entry must be removed"
    );
    assert!(
        ttl_entry_exists(&tbl_present_rec, Some(&ki_p2_tid), &pk_p15, 1_000).await,
        "recreated T2's ENABLING entry in shard 15 must survive cached Present(T1)"
    );
    engine_clean
        .delete_table(
            &acct,
            extenddb_core::types::DeleteTableInput {
                table_name: tbl_present_rec.clone(),
            },
        )
        .await
        .unwrap();
    sweep_once(&engine_clean).await.unwrap();

    // Part 2: Slow error (>= SCHEMA_STALENESS_BUDGET) on `delete_ttl_index_entry_up_to`
    // where Bigtable applied the delete after TTL was re-enabled and backfilled.
    let tbl_slow = unique_name("tbl_ttldelhook_slow");
    engine_clean
        .create_table(&acct, hash_only_table(&tbl_slow))
        .await
        .unwrap();
    let ki_slow = engine_clean.table_key_info(&acct, &tbl_slow).await.unwrap();
    engine_clean
        .update_ttl(&acct, &tbl_slow, "exp", true)
        .await
        .unwrap();
    engine_clean
        .create_ttl_index(&acct, &tbl_slow, "exp")
        .await
        .unwrap();
    let mut item_slow = s_item(&[("pk", "slow-k")]);
    item_slow.insert("exp".into(), AttributeValue::N("1000".into()));
    engine_clean
        .put_item(
            &ki_slow,
            item_slow,
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .unwrap();
    engine_clean
        .update_ttl(&acct, &tbl_slow, "exp", false)
        .await
        .unwrap();

    // Attempt 1 waits until re-enable + `create_ttl_index` (> 1.35 s > 1.25 s)
    // finishes, then forwards the stale delete to the emulator (wiping the
    // backfilled cell) and fails with GOAWAY; attempts 2..6 drop immediately so
    // `delete_ttl_index_entry_up_to` returns `Err`.
    proxy
        .ttl_delete_hook_goaway_budget
        .store(1, Ordering::SeqCst);
    proxy.ttl_delete_hook_drop_budget.store(5, Ordering::SeqCst);
    let hit2 = proxy.ttl_delete_hook_hit.clone();
    let rel2 = proxy.ttl_delete_hook_release.clone();
    let sweep_slow = sweep_once(&engine_proxy);
    let reenable_fut = async {
        hit2.notified().await;
        engine_clean
            .update_ttl(&acct, &tbl_slow, "exp", true)
            .await
            .unwrap();
        engine_clean
            .create_ttl_index(&acct, &tbl_slow, "exp")
            .await
            .unwrap();
        rel2.notify_waiters();
    };
    let (sweep_slow_res, ()) = tokio::join!(sweep_slow, reenable_fut);
    sweep_slow_res.unwrap();
    assert_eq!(
        proxy.ttl_delete_hook_goaway_budget.load(Ordering::SeqCst),
        0,
        "attempt 1 must have applied the delete and lost its answer"
    );
    assert_eq!(
        proxy.ttl_delete_hook_drop_budget.load(Ordering::SeqCst),
        0,
        "all 5 retries must have been dropped so delete_ttl_index_entry_up_to returned Err"
    );
    assert!(
        ttl_entry_exists(&tbl_slow, Some(&ki_slow.table_id), "slow-k", 1_000).await,
        "slow-error delete repair must have restored the TTL index entry"
    );

    // Next sweep expires the item using the restored TTL index entry.
    sweep_once(&engine_clean).await.unwrap();
    assert!(
        engine_clean
            .get_item(&ki_slow, &s_item(&[("pk", "slow-k")]))
            .await
            .unwrap()
            .is_none(),
        "live item must expire after slow-error delete repair restored its TTL index entry"
    );
}

/// On an unknown-outcome CAS exit (`cas_outcome_unknown = true`), cleaning up
/// pre-created shards must keep `L1`'s closed shard rows when `L1` committed,
/// was disabled, and a newer `L2 > L1` was enabled; while confirmed
/// non-publishing exits (`cas_outcome_unknown = false`) still delete
/// unpublished shards closed by a concurrent winner.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_discard_precreated_shards_preserves_superseded_stream_on_unknown_cas_outcome() {
    use extenddb_storage_bigtable::catalog::{Catalog, keys};
    use extenddb_storage_bigtable::streams::{ShardMeta, close_shards_by_id, put_shard_if_absent};

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_discard_unknown");
    ctx.engine
        .create_table(&ctx.account_id, hash_only_table(&tbl))
        .await
        .unwrap();

    // Enable stream L1, write a record, disable L1 (closing its shards), then
    // enable L2 > L1.
    let d1 = ctx
        .engine
        .update_table(&ctx.account_id, enable_stream_input(&tbl, "NEW_IMAGE"))
        .await
        .unwrap();
    let label1 = d1.latest_stream_label.clone().unwrap();
    let arn1 = d1.latest_stream_arn.clone().unwrap();
    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl)
        .await
        .unwrap();
    ctx.engine
        .put_item(
            &ki,
            s_item(&[("pk", "p1")]),
            false,
            None,
            &ExpressionMaps::default(),
            Some(&StreamCapture {
                view_type: StreamViewType::NewImage,
                user_identity: None,
                region: Arc::from("us-east-1"),
            }),
        )
        .await
        .unwrap();

    let mut disable_in = enable_stream_input(&tbl, "NEW_IMAGE");
    disable_in.stream_specification = Some(StreamSpecification {
        stream_enabled: false,
        stream_view_type: None,
    });
    ctx.engine
        .update_table(&ctx.account_id, disable_in)
        .await
        .unwrap();
    let d2 = ctx
        .engine
        .update_table(&ctx.account_id, enable_stream_input(&tbl, "NEW_IMAGE"))
        .await
        .unwrap();
    let label2 = d2.latest_stream_label.clone().unwrap();
    assert!(label2 > label1);

    let cat = Catalog::new(ctx.engine.catalog_client_ref());
    let sids_of = |label: &str| -> Vec<String> {
        (0..extenddb_storage::stream_lineage::SHARDS_PER_STREAM)
            .map(|idx| {
                extenddb_storage::stream_lineage::shard_id(
                    &d1.table_id,
                    label,
                    StreamViewType::NewImage,
                    idx,
                )
                .unwrap()
            })
            .collect()
    };
    let l1_sids = sids_of(&label1);
    let l1_meta: ShardMeta = serde_json::from_value(
        cat.get(&keys::stream_shard(&l1_sids[0]))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let l1_creator = l1_meta
        .creator
        .clone()
        .expect("UpdateTable stamps creator on L1 shards");

    // 1. Unknown-outcome cleanup for L1 (with L1's own creator token) must keep
    //    L1's closed shards because `latest_stream_label (L2) >= L1`.
    ctx.engine
        .debug_discard_precreated_stream_shards(
            &ctx.account_id,
            &tbl,
            &label1,
            StreamViewType::NewImage,
            Some(&l1_creator),
            true,
        )
        .await
        .unwrap();
    for sid in &l1_sids {
        assert!(
            cat.get(&keys::stream_shard(sid)).await.unwrap().is_some(),
            "L1 closed shard {sid} must survive unknown-outcome cleanup"
        );
    }
    let sdesc1 = ctx
        .engine
        .describe_stream(
            &ctx.account_id,
            &DescribeStreamInput {
                stream_arn: arn1.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(sdesc1.shards.len(), 4);
    assert_eq!(
        read_all_stream_records(&ctx.engine, &ctx.account_id, &arn1, &sdesc1)
            .await
            .len(),
        1
    );

    // 2. Confirmed non-publishing exit (`cas_outcome_unknown = false`) still
    //    deletes unpublished shards (< L2) even after a concurrent winner closed them.
    let unpub_older = "2000-01-01T00:00:00.000";
    assert!(unpub_older < label2.as_str());
    let unpub_sids = sids_of(unpub_older);
    for sid in &unpub_sids {
        let mut meta = ShardMeta::new_open(d1.table_id.clone(), sid.clone(), None);
        meta.creator = Some("loser-call".to_owned());
        assert!(put_shard_if_absent(&cat, &meta).await.unwrap());
    }
    close_shards_by_id(&cat, &unpub_sids).await.unwrap();
    ctx.engine
        .debug_discard_precreated_stream_shards(
            &ctx.account_id,
            &tbl,
            unpub_older,
            StreamViewType::NewImage,
            Some("loser-call"),
            false,
        )
        .await
        .unwrap();
    for sid in &unpub_sids {
        assert!(
            cat.get(&keys::stream_shard(sid)).await.unwrap().is_none(),
            "unpublished closed shard {sid} must be deleted when CAS did not publish"
        );
    }

    // 3. Unknown-outcome cleanup for a future label strictly > L2 still deletes
    //    its shards because `latest_stream_label` never regresses.
    let future_label = "2099-01-01T00:00:00.000";
    let future_sids = sids_of(future_label);
    for sid in &future_sids {
        let mut meta = ShardMeta::new_open(d1.table_id.clone(), sid.clone(), None);
        meta.creator = Some("future-call".to_owned());
        assert!(put_shard_if_absent(&cat, &meta).await.unwrap());
    }
    ctx.engine
        .debug_discard_precreated_stream_shards(
            &ctx.account_id,
            &tbl,
            future_label,
            StreamViewType::NewImage,
            Some("future-call"),
            true,
        )
        .await
        .unwrap();
    for sid in &future_sids {
        assert!(
            cat.get(&keys::stream_shard(sid)).await.unwrap().is_none(),
            "future unpublished shard {sid} (> L2) must be deleted even on unknown CAS outcome"
        );
    }
}

/// On `AbortOutcome::Unknown` after a commit CAS error in both
/// `commit_fenced_single_item_write` and `transact_write_items`, the engine
/// marks participating tables as having deferred index work so the next LSI
/// read rolls the transaction log forward.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_unknown_commit_outcome_marks_deferred_index_table_for_lsi_reads() {
    use extenddb_core::types::LsiInput;
    use std::sync::atomic::Ordering;

    let Some((_client, engine_clean, engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_lsi_unknown_commit");
    engine_clean
        .create_table(
            &acct,
            CreateTableInput {
                table_name: tbl.clone(),
                key_schema: vec![
                    KeySchemaElement {
                        attribute_name: "pk".into(),
                        key_type: KeyType::Hash,
                    },
                    KeySchemaElement {
                        attribute_name: "sk".into(),
                        key_type: KeyType::Range,
                    },
                ],
                attribute_definitions: vec![
                    AttributeDefinition {
                        attribute_name: "pk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "sk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "lsi_sk".into(),
                        attribute_type: ScalarAttributeType::S,
                    },
                ],
                billing_mode: Some(BillingMode::PayPerRequest),
                provisioned_throughput: None,
                global_secondary_indexes: None,
                local_secondary_indexes: Some(vec![LsiInput {
                    index_name: "lsi_idx".into(),
                    key_schema: vec![
                        KeySchemaElement {
                            attribute_name: "pk".into(),
                            key_type: KeyType::Hash,
                        },
                        KeySchemaElement {
                            attribute_name: "lsi_sk".into(),
                            key_type: KeyType::Range,
                        },
                    ],
                    projection: Projection {
                        projection_type: ProjectionType::All,
                        non_key_attributes: None,
                    },
                }]),
                stream_specification: Some(StreamSpecification {
                    stream_enabled: true,
                    stream_view_type: Some(StreamViewType::NewImage),
                }),
                ..CreateTableInput::default()
            },
        )
        .await
        .unwrap();
    let ki = engine_proxy.table_key_info(&acct, &tbl).await.unwrap();
    let data_table = engine_proxy.data_table_for(&ki).await.unwrap();

    let query_lsi = |pk: &str| {
        let engine = engine_proxy.clone();
        let ki = ki.clone();
        let pk = pk.to_owned();
        async move {
            let kc = parse_kc("pk = :p");
            let mut maps = ExpressionMaps::default();
            maps.values.insert("p".into(), AttributeValue::S(pk));
            let (rows, _) = engine
                .query(&ki, &kc, &maps, true, None, None, Some("lsi_idx"))
                .await
                .unwrap();
            rows
        }
    };

    // Initial LSI query marks the table verified on `engine_proxy`.
    assert!(query_lsi("p1").await.is_empty());
    assert!(!engine_proxy.debug_lsi_roll_forward_needed(&data_table));

    let marker = String::from_utf8(GOAWAY_AFTER_APPLY_MARKER.to_vec()).unwrap();
    let cap = StreamCapture {
        view_type: StreamViewType::NewImage,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };

    // 1. Fenced single-item write: commit CAS applies on emulator, answer lost,
    //    subsequent txn-log RPCs dropped -> `AbortOutcome::Unknown`.
    proxy
        .txn_log_drop_after_commit_goaway
        .store(true, Ordering::SeqCst);
    proxy
        .goaway_after_txn_commit_budget
        .store(1, Ordering::SeqCst);
    let res1 = engine_proxy
        .put_item(
            &ki,
            s_item(&[
                ("pk", "p1"),
                ("sk", "s1"),
                ("lsi_sk", "l1"),
                ("tag", &marker),
            ]),
            false,
            None,
            &ExpressionMaps::default(),
            Some(&cap),
        )
        .await;
    proxy.txn_log_drop_all.store(false, Ordering::SeqCst);
    proxy
        .txn_log_drop_after_commit_goaway
        .store(false, Ordering::SeqCst);
    assert_eq!(
        proxy.goaway_after_txn_commit_budget.load(Ordering::SeqCst),
        0,
        "proxy must have fired GOAWAY on single-item commit CAS"
    );
    assert!(res1.is_err(), "lost commit with dropped abort must error");
    assert!(
        engine_proxy.debug_lsi_roll_forward_needed(&data_table),
        "AbortOutcome::Unknown in single-item fenced write must mark deferred index table"
    );
    assert_eq!(
        query_lsi("p1").await.len(),
        1,
        "LSI read rolls forward the committed single-item write"
    );
    assert!(!engine_proxy.debug_lsi_roll_forward_needed(&data_table));

    // 2. `TransactWriteItems`: same lost commit + `AbortOutcome::Unknown`.
    proxy
        .txn_log_drop_after_commit_goaway
        .store(true, Ordering::SeqCst);
    proxy
        .goaway_after_txn_commit_budget
        .store(1, Ordering::SeqCst);
    let txn_item = s_item(&[
        ("pk", "p2"),
        ("sk", "s2"),
        ("lsi_sk", "l2"),
        ("tag", &marker),
    ]);
    let empty_maps = ExpressionMaps::default();
    let res2 = engine_proxy
        .transact_write_items(
            &[TransactWriteOp::Put {
                key_info: &ki,
                item: &txn_item,
                condition: None,
                maps: &empty_maps,
                return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                stream: None,
            }],
            None,
        )
        .await;
    proxy.txn_log_drop_all.store(false, Ordering::SeqCst);
    proxy
        .txn_log_drop_after_commit_goaway
        .store(false, Ordering::SeqCst);
    assert_eq!(
        proxy.goaway_after_txn_commit_budget.load(Ordering::SeqCst),
        0,
        "proxy must have fired GOAWAY on TransactWriteItems commit CAS"
    );
    assert!(
        res2.is_err(),
        "lost txn commit with dropped abort must error"
    );
    assert!(
        engine_proxy.debug_lsi_roll_forward_needed(&data_table),
        "AbortOutcome::Unknown in transact_write_items must mark deferred index table"
    );
    assert_eq!(
        query_lsi("p2").await.len(),
        1,
        "LSI read rolls forward the committed transaction"
    );
}

/// `confirm_staged_side_effects` must stamp `t:base_guard` (`staged: false`)
/// strictly after `staged_ts_micros` (`monotonic_timestamp_after_micros`) so
/// same-millisecond confirmation or backward wall-clock skew never leaves
/// `staged: true` newer under `CellsPerColumnLimitFilter(1)`.
#[tokio::test]
async fn test_confirm_staged_side_effects_stamps_strictly_newer_timestamp() {
    use extenddb_storage_bigtable::transact::{
        ParticipantMutation, ParticipantRow, SideEffectBaseGuard, TXN_LOG_TABLE, TxnCoordinator,
        TxnOpPayload,
    };

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let coord = TxnCoordinator::new(ctx.engine.client_ref(), Duration::from_mins(1));
    let txn_id = format!("pre-ts-{}", Uuid::new_v4().simple());
    let part = ParticipantRow {
        data_table: "t0000000000000000".to_owned(),
        row_key: b"rk".to_vec(),
    };
    let staged_guard = SideEffectBaseGuard {
        participant: part.clone(),
        base_version: 42,
        staged: true,
        base_item_digest: None,
    };
    let mutations = [ParticipantMutation {
        participant: part,
        payload: TxnOpPayload::Delete,
        expected_version: None,
        row_existed: true,
        new_version: Some(42),
    }];

    // 1. Immediate back-to-back stage + confirm (often within the same millisecond).
    let staged_ts = coord
        .write_committed_side_effects_guarded(&txn_id, Some(&staged_guard), &mutations, &[])
        .await
        .unwrap();
    assert!(staged_ts > 0);

    let confirmed_guard = SideEffectBaseGuard {
        staged: false,
        ..staged_guard.clone()
    };
    coord
        .confirm_staged_side_effects(&txn_id, &confirmed_guard, staged_ts)
        .await
        .unwrap();

    let state = coord.get_state(&txn_id).await.unwrap().unwrap();
    assert_eq!(state.base_guard.as_ref().map(|g| g.staged), Some(false));

    let read_guard_ts = || {
        let client = ctx.engine.client_ref();
        let row_key = format!("txn:{txn_id}").into_bytes();
        async move {
            let rows = client
                .data()
                .read_rows(ReadRowsRequest {
                    table_name: client.full_table_name(TXN_LOG_TABLE),
                    rows: Some(RowSet {
                        row_keys: vec![row_key],
                        row_ranges: vec![],
                    }),
                    ..ReadRowsRequest::default()
                })
                .await
                .unwrap();
            rows[0]
                .1
                .iter()
                .filter(|c| c.family_name == "t" && c.qualifier == b"base_guard")
                .map(|c| c.timestamp_micros)
                .max()
                .expect("base_guard cell")
        }
    };
    let guard_ts = read_guard_ts().await;
    assert!(
        guard_ts > staged_ts,
        "confirmed base_guard timestamp ({guard_ts}) must exceed staged timestamp ({staged_ts})"
    );

    // 2. Simulate backward wall-clock skew by stamping a staged `base_guard`
    //    cell 60 seconds in the future and confirming after that timestamp.
    let future_ts = staged_ts + 60_000_000;
    let future_guard_bytes = serde_json::to_vec(&staged_guard).unwrap();
    ctx.engine
        .client_ref()
        .data()
        .mutate_row(
            googleapis_tonic_google_bigtable_v2::google::bigtable::v2::MutateRowRequest {
                table_name: ctx.engine.client_ref().full_table_name(TXN_LOG_TABLE),
                row_key: format!("txn:{txn_id}").into_bytes(),
                mutations: vec![
                    googleapis_tonic_google_bigtable_v2::google::bigtable::v2::Mutation {
                        mutation: Some(
                            googleapis_tonic_google_bigtable_v2::google::bigtable::v2::mutation::Mutation::SetCell(
                                googleapis_tonic_google_bigtable_v2::google::bigtable::v2::mutation::SetCell {
                                    family_name: "t".to_owned(),
                                    column_qualifier: b"base_guard".to_vec(),
                                    timestamp_micros: future_ts,
                                    value: future_guard_bytes,
                                },
                            ),
                        ),
                    },
                ],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        coord
            .get_state(&txn_id)
            .await
            .unwrap()
            .unwrap()
            .base_guard
            .map(|g| g.staged),
        Some(true)
    );
    coord
        .confirm_staged_side_effects(&txn_id, &confirmed_guard, future_ts)
        .await
        .unwrap();
    let state_after_skew = coord.get_state(&txn_id).await.unwrap().unwrap();
    assert_eq!(
        state_after_skew.base_guard.as_ref().map(|g| g.staged),
        Some(false),
        "confirm_staged_side_effects must supersede a future-skewed staged cell"
    );
    let skew_guard_ts = read_guard_ts().await;
    assert!(
        skew_guard_ts > future_ts,
        "confirmed base_guard timestamp ({skew_guard_ts}) must exceed future-skewed timestamp ({future_ts})"
    );
    coord.drop(&txn_id).await.unwrap();
}

/// Losing the GSI build lease mid-backfill releases the lock best-effort and
/// returns the `CREATING` table description (rather than HTTP 503), leaving the
/// committed index for `gsi_worker` to finish.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_update_table_returns_creating_when_gsi_build_lease_is_lost_mid_backfill() {
    use extenddb_core::types::{CreateGsiAction, GlobalSecondaryIndexUpdate, UpdateTableInput};
    use extenddb_storage_bigtable::catalog::Catalog;
    use extenddb_storage_bigtable::gsi_worker;

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_gsi_lost_lease");
    ctx.engine
        .create_table(&ctx.account_id, hash_only_table(&tbl))
        .await
        .unwrap();
    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl)
        .await
        .unwrap();
    for i in 0..3 {
        ctx.engine
            .put_item(
                &ki,
                s_item(&[("pk", &format!("k{i}")), ("gsi_pk", "grp")]),
                false,
                None,
                &ExpressionMaps::default(),
                None,
            )
            .await
            .unwrap();
    }

    ctx.engine.debug_lose_next_gsi_build_lease();
    let desc = ctx
        .engine
        .update_table(
            &ctx.account_id,
            UpdateTableInput {
                table_name: tbl.clone(),
                billing_mode: None,
                table_throughput_mode: None,
                provisioned_throughput: None,
                deletion_protection_enabled: None,
                global_secondary_index_updates: Some(vec![GlobalSecondaryIndexUpdate {
                    create: Some(CreateGsiAction {
                        index_name: "gsi_idx".to_string(),
                        key_schema: vec![KeySchemaElement {
                            attribute_name: "gsi_pk".to_string(),
                            key_type: KeyType::Hash,
                        }],
                        projection: Projection {
                            projection_type: ProjectionType::All,
                            non_key_attributes: None,
                        },
                        provisioned_throughput: None,
                        warm_throughput: None,
                    }),
                    update: None,
                    delete: None,
                }]),
                attribute_definitions: Some(vec![AttributeDefinition {
                    attribute_name: "gsi_pk".to_string(),
                    attribute_type: ScalarAttributeType::S,
                }]),
                stream_specification: None,
                table_class: None,
                on_demand_throughput: None,
                vector_index_updates: None,
                warm_throughput: None,
                sse_specification: None,
            },
        )
        .await
        .expect("mid-build lease loss must answer the committed CREATING description");
    let status = |d: &extenddb_core::types::TableDescription| {
        d.global_secondary_indexes
            .as_deref()
            .unwrap_or_default()
            .iter()
            .find(|g| g.index_name == "gsi_idx")
            .map(|g| g.index_status.clone())
    };
    assert_eq!(status(&desc).as_deref(), Some("CREATING"));

    let cat = Catalog::new(ctx.engine.catalog_client_ref());
    let lock_name = gsi_worker::gsi_build_lock_name(&ki.table_id, "gsi_idx");
    assert!(
        cat.get(&format!("lock:{lock_name}"))
            .await
            .unwrap()
            .is_none(),
        "mid-build lease loss must release the build lock best-effort"
    );

    gsi_worker::sweep_once(&ctx.engine).await.unwrap();
    let built = ctx
        .engine
        .describe_table(
            &ctx.account_id,
            DescribeTableInput {
                table_name: tbl.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(status(&built).as_deref(), Some("ACTIVE"));
    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl)
        .await
        .unwrap();
    assert_eq!(gsi_idx_matches(&ctx.engine, &ki, "grp").await, 3);
}

/// End-to-end live fault-injection test for lost-answer `UpdateTable` stream
/// enable CAS: `L1` commits on Bigtable, its CAS answer is lost via HTTP/2
/// `GOAWAY`, `L1` is disabled and superseded by `L2 > L1`, and `L1`'s error
/// cleanup (`cas_outcome_unknown == true`) must keep `L1`'s closed shard rows.
#[tokio::test]
async fn test_update_table_lost_answer_stream_enable_cas_preserves_superseded_shards() {
    use extenddb_storage_bigtable::catalog::{Catalog, keys};
    use std::sync::atomic::Ordering;

    let Some((clean_client, engine_clean, engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };
    let tbl = unique_name("tbl_streamcasgoaway");
    let created = engine_clean
        .create_table(&acct, hash_only_table(&tbl))
        .await
        .unwrap();

    proxy.stream_cas_goaway_budget.store(1, Ordering::SeqCst);
    let hit = proxy.stream_cas_hit.clone();
    let rel = proxy.stream_cas_release.clone();

    let enable_l1_fut = engine_proxy.update_table(&acct, enable_stream_input(&tbl, "NEW_IMAGE"));
    let supersede_fut = async {
        tokio::time::timeout(Duration::from_secs(10), hit.notified())
            .await
            .expect("proxy must intercept L1's stream-enable CAS within 10 s");
        // `L1` has committed on the emulator; disable `L1` (closing its shards)
        // and enable `L2 > L1` before releasing `L1`'s `GOAWAY` error path.
        let desc_l1 = engine_clean
            .describe_table(
                &acct,
                DescribeTableInput {
                    table_name: tbl.clone(),
                },
            )
            .await
            .unwrap();
        let label1 = desc_l1
            .latest_stream_label
            .clone()
            .expect("L1 CAS must have committed on the emulator");
        let arn1 = desc_l1.latest_stream_arn.clone().unwrap();

        let mut disable_in = enable_stream_input(&tbl, "NEW_IMAGE");
        disable_in.stream_specification = Some(StreamSpecification {
            stream_enabled: false,
            stream_view_type: None,
        });
        engine_clean.update_table(&acct, disable_in).await.unwrap();
        let desc_l2 = engine_clean
            .update_table(&acct, enable_stream_input(&tbl, "NEW_IMAGE"))
            .await
            .unwrap();
        let label2 = desc_l2.latest_stream_label.clone().unwrap();
        assert!(label2 > label1);
        rel.notify_waiters();
        (label1, arn1)
    };
    let (l1_res, (label1, arn1)) = tokio::join!(enable_l1_fut, supersede_fut);
    assert_eq!(
        proxy.stream_cas_goaway_budget.load(Ordering::SeqCst),
        0,
        "proxy must have intercepted L1's stream-enable CAS"
    );
    assert!(
        l1_res.is_err(),
        "L1 UpdateTable must see the GOAWAY transport error, got {l1_res:?}"
    );

    let cat = Catalog::new(clean_client.as_ref());
    for idx in 0..extenddb_storage::stream_lineage::SHARDS_PER_STREAM {
        let sid = extenddb_storage::stream_lineage::shard_id(
            &created.table_id,
            &label1,
            StreamViewType::NewImage,
            idx,
        )
        .unwrap();
        assert!(
            cat.get(&keys::stream_shard(&sid)).await.unwrap().is_some(),
            "lost-answer UpdateTable CAS cleanup must keep closed shard {sid} of superseded L1"
        );
    }
    let sdesc1 = engine_clean
        .describe_stream(
            &acct,
            &DescribeStreamInput {
                stream_arn: arn1,
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        sdesc1.shards.len(),
        4,
        "L1 must remain describable with all 4 closed shards"
    );
}

// -----------------------------------------------------------------------------
// Regression Tests: Incarnation-Fenced 2PC Intents & Cleaned CAS, Closed Empty
// Stream Shards, Online GSI Incarnation & Lease Fencing, Table-Scoped TTL Keys,
// Unpublished Stream Filtering, IdempotentReplay LSI Read-After-Write, and
// Pre-CAS Staged-Recovery Elapsed Guard
// -----------------------------------------------------------------------------

#[tokio::test]
async fn test_2pc_token_reuse_incarnation_fences_intent_clear_and_placement() {
    use extenddb_storage_bigtable::data::encoding::row_key::encode_key;
    use extenddb_storage_bigtable::data::item_ops::{ItemOps, next_occ_version};
    use extenddb_storage_bigtable::transact::{
        ParticipantMutation, ParticipantRow, TxnCoordinator, TxnOpPayload, TxnTokenMeta,
    };
    use sha2::{Digest, Sha256};

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let tbl = unique_name("tbl_2pc_incarnation_reuse");
    ctx.engine
        .create_table(&ctx.account_id, hash_only_table(&tbl))
        .await
        .unwrap();
    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl)
        .await
        .unwrap();
    let dt = ctx.engine.data_table_for(&ki).await.unwrap();
    let empty_maps = ExpressionMaps::default();

    for pk in ["k1", "k2", "k3"] {
        ctx.engine
            .put_item(
                &ki,
                s_item(&[("pk", pk), ("val", "init")]),
                false,
                None,
                &empty_maps,
                None,
            )
            .await
            .unwrap();
    }

    let rk1 = encode_key(&s_item(&[("pk", "k1")]), &ki.key_schema).unwrap();
    let rk2 = encode_key(&s_item(&[("pk", "k2")]), &ki.key_schema).unwrap();
    let rk3 = encode_key(&s_item(&[("pk", "k3")]), &ki.key_schema).unwrap();
    let p1 = ParticipantRow {
        data_table: dt.clone(),
        row_key: rk1.clone(),
    };
    let p2 = ParticipantRow {
        data_table: dt.clone(),
        row_key: rk2.clone(),
    };
    let p3 = ParticipantRow {
        data_table: dt.clone(),
        row_key: rk3.clone(),
    };

    let tok = format!("tok-reuse-{}", Uuid::new_v4().simple());
    let txn_id = {
        let mut h = Sha256::new();
        h.update(ctx.account_id.as_bytes());
        h.update(b":");
        h.update(tok.as_bytes());
        format!("{:x}", h.finalize())
    };
    let tmeta = TxnTokenMeta {
        account_id: ctx.account_id.clone(),
        token: tok.clone(),
        fingerprint: "fp-reuse".to_owned(),
    };
    let coord = TxnCoordinator::new(ctx.engine.client_ref(), Duration::from_secs(60));
    let ops = ItemOps::new(ctx.engine.client_ref(), &dt, 60);

    // Incarnation 1 opens, places intent on k1, then aborts and is dropped.
    let (created1, s1) = coord
        .open_with_token(&txn_id, &[p1.clone(), p2.clone()], Some(&tmeta))
        .await
        .unwrap();
    assert!(created1);
    assert!(coord.place_intent_once(&txn_id, s1, &p1).await.unwrap());
    assert!(coord.try_abort_pending(&txn_id, s1, s1).await.unwrap());
    coord
        .clear_intent_for_incarnation(&txn_id, s1, &p1)
        .await
        .unwrap();
    coord.drop_matching_start(&txn_id, s1).await.unwrap();

    // Incarnation 2 opens on the same deterministic txn_id with strictly greater `started_at`.
    let (created2, s2) = coord
        .open_with_token_after(&txn_id, &[p1.clone(), p2.clone()], Some(&tmeta), s1)
        .await
        .unwrap();
    assert!(created2);
    assert!(s2 > s1, "reused-token incarnation must have s2 > s1");
    assert!(coord.place_intent_once(&txn_id, s2, &p1).await.unwrap());
    assert!(coord.place_intent_once(&txn_id, s2, &p2).await.unwrap());

    // Delayed Incarnation 1 cleanup MUST NOT delete Incarnation 2's live intent on k1.
    coord
        .clear_intent_for_incarnation(&txn_id, s1, &p1)
        .await
        .unwrap();
    let snap_k1 = ops.get_row_snapshot_by_raw_key(&rk1).await.unwrap();
    assert_eq!(
        snap_k1.intent_incarnations.get(&txn_id).copied(),
        Some(s2),
        "delayed Inc1 clear_intent_for_incarnation must preserve Inc2's intent"
    );

    // Because Inc2's intent survived, a concurrent PutItem on k1 must still see contention.
    let concurrent_put = ctx
        .engine
        .put_item(
            &ki,
            s_item(&[("pk", "k1"), ("val", "intruder")]),
            false,
            None,
            &empty_maps,
            None,
        )
        .await;
    assert!(
        matches!(concurrent_put, Err(StorageError::TransactionConflict(_))),
        "concurrent PutItem must be blocked by Inc2's surviving intent, got {concurrent_put:?}"
    );

    // Stalled Incarnation 1 place_intent_once MUST NOT mistake Inc2's intent for its own.
    assert!(
        !coord.place_intent_once(&txn_id, s1, &p1).await.unwrap(),
        "stalled Inc1 place_intent_once must return false when Inc2 holds the intent"
    );

    // Delayed Incarnation 1 Phase 2 apply MUST NOT mistake Incarnation 2's intent for its own.
    let v1 = snap_k1.version;
    let inc1_ver = next_occ_version(v1);
    let stale_applied = coord
        .apply_fenced_mutation(
            &txn_id,
            Some(s1),
            &p1,
            &TxnOpPayload::Put {
                item: s_item(&[("pk", "k1"), ("val", "stale_inc1")]),
            },
            v1,
            true,
            inc1_ver,
        )
        .await
        .unwrap();
    assert!(
        !stale_applied,
        "stale Inc1 apply_fenced_mutation must not apply under Inc2's intent"
    );

    // Commit Incarnation 2 atomically and roll forward.
    let snap_k2 = ops.get_row_snapshot_by_raw_key(&rk2).await.unwrap();
    let v2 = snap_k2.version;
    let next_v = next_occ_version(v1.max(v2));
    let muts = vec![
        ParticipantMutation {
            participant: p1.clone(),
            payload: TxnOpPayload::Put {
                item: s_item(&[("pk", "k1"), ("val", "inc2")]),
            },
            expected_version: v1,
            row_existed: true,
            new_version: Some(next_v),
        },
        ParticipantMutation {
            participant: p2.clone(),
            payload: TxnOpPayload::Put {
                item: s_item(&[("pk", "k2"), ("val", "inc2")]),
            },
            expected_version: v2,
            row_existed: true,
            new_version: Some(next_v),
        },
    ];
    assert!(
        coord
            .try_commit_full(&txn_id, s2, &muts, None, None)
            .await
            .unwrap()
            .is_some()
    );
    let st2 = coord.get_state(&txn_id).await.unwrap().unwrap();
    ctx.engine.roll_forward(&txn_id, &st2).await.unwrap();

    assert_eq!(
        ctx.engine
            .get_item(&ki, &s_item(&[("pk", "k1")]))
            .await
            .unwrap()
            .and_then(|it| it.get("val").cloned()),
        Some(AttributeValue::S("inc2".into()))
    );
    assert_eq!(
        ctx.engine
            .get_item(&ki, &s_item(&[("pk", "k2")]))
            .await
            .unwrap()
            .and_then(|it| it.get("val").cloned()),
        Some(AttributeValue::S("inc2".into()))
    );

    // Verify a dead earlier-incarnation orphan intent `{tid}@{s1}` on k3 does not
    // permanently block a new transaction reusing the same token.
    let tok_orphan = format!("tok-orphan-{}", Uuid::new_v4().simple());
    let orphan_tid = {
        let mut h = Sha256::new();
        h.update(ctx.account_id.as_bytes());
        h.update(b":");
        h.update(tok_orphan.as_bytes());
        format!("{:x}", h.finalize())
    };
    let (_, old_s) = coord
        .open(&orphan_tid, std::slice::from_ref(&p3))
        .await
        .unwrap();
    assert!(
        coord
            .place_intent_once(&orphan_tid, old_s, &p3)
            .await
            .unwrap()
    );
    assert!(
        coord
            .try_abort_pending(&orphan_tid, old_s, old_s)
            .await
            .unwrap()
    );
    coord.drop_matching_start(&orphan_tid, old_s).await.unwrap();
    // Coordinator row is gone, leaving an orphaned Inc1 intent on k3; a fresh
    // TransactWriteItems reusing `tok_orphan` must clear the stale orphan and commit.
    let new_k3 = s_item(&[("pk", "k3"), ("val", "recovered")]);
    ctx.engine
        .transact_write_items(
            &[TransactWriteOp::Put {
                key_info: &ki,
                item: &new_k3,
                condition: None,
                maps: &empty_maps,
                return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                stream: None,
            }],
            Some(IdempotencyKey {
                account_id: &ctx.account_id,
                token: &tok_orphan,
                fingerprint: "fp-orphan",
            }),
        )
        .await
        .expect("reused token must clear dead earlier-incarnation orphan intent");
    assert_eq!(
        ctx.engine
            .get_item(&ki, &s_item(&[("pk", "k3")]))
            .await
            .unwrap()
            .and_then(|it| it.get("val").cloned()),
        Some(AttributeValue::S("recovered".into()))
    );

    // Multi-chunk incarnation fencing: stale Inc1 chunked apply MUST fail when Inc2 holds the
    // intent, Inc2's multi-chunk apply succeeds across `{txn_id}@{s2}:attr:<offset>` stages, and
    // stale Inc1 clear_intent_for_incarnation must not clear Inc2's `:chunk:done` intent.
    #[cfg(feature = "test-hooks")]
    {
        let k4 = s_item(&[("pk", "k4_chunk")]);
        let p4 = ParticipantRow {
            data_table: dt,
            row_key: encode_key(&k4, &ki.key_schema).unwrap(),
        };
        let chunk_tid = format!("det-chunk-reuse-{}", Uuid::new_v4().simple());
        let (_, cs1) = coord
            .open(&chunk_tid, std::slice::from_ref(&p4))
            .await
            .unwrap();
        assert!(coord.try_abort_pending(&chunk_tid, cs1, cs1).await.unwrap());
        coord.drop_matching_start(&chunk_tid, cs1).await.unwrap();
        let (_, cs2) = coord
            .open_with_token_after(&chunk_tid, std::slice::from_ref(&p4), None, cs1)
            .await
            .unwrap();
        assert!(cs2 > cs1);
        assert!(coord.place_intent_once(&chunk_tid, cs2, &p4).await.unwrap());
        let mut wide_item = k4.clone();
        for i in 0..10 {
            wide_item.insert(format!("a{i:02}"), AttributeValue::S(format!("val_{i:02}")));
        }
        let chunk_ver = next_occ_version(None);
        let stale_chunk_applied =
            extenddb_storage_bigtable::data::item_ops::with_max_mutations_per_rpc(
                4,
                coord.apply_fenced_mutation(
                    &chunk_tid,
                    Some(cs1),
                    &p4,
                    &TxnOpPayload::Put {
                        item: wide_item.clone(),
                    },
                    None,
                    false,
                    chunk_ver,
                ),
            )
            .await
            .unwrap();
        assert!(
            !stale_chunk_applied,
            "stale Inc1 multi-chunk apply must refuse under Inc2's intent"
        );
        let live_chunk_applied =
            extenddb_storage_bigtable::data::item_ops::with_max_mutations_per_rpc(
                4,
                coord.apply_fenced_mutation(
                    &chunk_tid,
                    Some(cs2),
                    &p4,
                    &TxnOpPayload::Put {
                        item: wide_item.clone(),
                    },
                    None,
                    false,
                    chunk_ver,
                ),
            )
            .await
            .unwrap();
        assert!(
            live_chunk_applied,
            "Inc2 multi-chunk apply must succeed under Inc2's own incarnation intent"
        );
        coord
            .clear_intent_for_incarnation(&chunk_tid, cs1, &p4)
            .await
            .unwrap();
        let snap4 = ops.get_row_snapshot_by_raw_key(&p4.row_key).await.unwrap();
        assert_eq!(
            snap4.intent_incarnations.get(&chunk_tid).copied(),
            Some(cs2),
            "stale Inc1 clear must not clear Inc2's :chunk:done intent"
        );
        coord
            .clear_intent_for_incarnation(&chunk_tid, cs2, &p4)
            .await
            .unwrap();
        coord.drop_matching_start(&chunk_tid, cs2).await.unwrap();
        let got4 = ctx.engine.get_item(&ki, &k4).await.unwrap().unwrap();
        assert_eq!(got4.len(), 11);
    }
}

#[tokio::test]
async fn test_2pc_cleaned_fenced_by_started_at_incarnation() {
    use extenddb_storage_bigtable::data::encoding::row_key::encode_key;
    use extenddb_storage_bigtable::data::item_ops::{ItemOps, next_occ_version};
    use extenddb_storage_bigtable::transact::{
        ParticipantMutation, ParticipantRow, TxnCoordinator, TxnOpPayload,
    };

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let tbl = unique_name("tbl_2pc_cleaned_fenced");
    ctx.engine
        .create_table(&ctx.account_id, hash_only_table(&tbl))
        .await
        .unwrap();
    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl)
        .await
        .unwrap();
    let dt = ctx.engine.data_table_for(&ki).await.unwrap();
    let empty_maps = ExpressionMaps::default();

    for pk in ["k1", "k2"] {
        ctx.engine
            .put_item(
                &ki,
                s_item(&[("pk", pk), ("val", "v0")]),
                false,
                None,
                &empty_maps,
                None,
            )
            .await
            .unwrap();
    }

    let rk1 = encode_key(&s_item(&[("pk", "k1")]), &ki.key_schema).unwrap();
    let rk2 = encode_key(&s_item(&[("pk", "k2")]), &ki.key_schema).unwrap();
    let p1 = ParticipantRow {
        data_table: dt.clone(),
        row_key: rk1.clone(),
    };
    let p2 = ParticipantRow {
        data_table: dt.clone(),
        row_key: rk2.clone(),
    };
    let coord = TxnCoordinator::new(ctx.engine.client_ref(), Duration::from_secs(60));
    let txn_id = format!("det-clean-{}", Uuid::new_v4().simple());

    // Incarnation 1 opens, commits on k1, rolls forward, and is dropped (simulating completion
    // followed by token reuse after window expiry while a delayed Inc1 peer holds a stale snapshot).
    let ops = ItemOps::new(ctx.engine.client_ref(), &dt, 60);
    let v1_init = ops.get_row_snapshot_by_raw_key(&rk1).await.unwrap().version;
    let (_, s1) = coord
        .open(&txn_id, std::slice::from_ref(&p1))
        .await
        .unwrap();
    assert!(coord.place_intent_once(&txn_id, s1, &p1).await.unwrap());
    let inc1_ver = next_occ_version(v1_init);
    let m1 = vec![ParticipantMutation {
        participant: p1.clone(),
        payload: TxnOpPayload::Put {
            item: s_item(&[("pk", "k1"), ("val", "v10")]),
        },
        expected_version: v1_init,
        row_existed: true,
        new_version: Some(inc1_ver),
    }];
    assert!(
        coord
            .try_commit_full(&txn_id, s1, &m1, None, None)
            .await
            .unwrap()
            .is_some()
    );
    let st1_snapshot = coord.get_state(&txn_id).await.unwrap().unwrap();
    ctx.engine
        .roll_forward(&txn_id, &st1_snapshot)
        .await
        .unwrap();
    assert!(coord.get_state(&txn_id).await.unwrap().is_none());

    // Incarnation 2 opens with `s2 > s1`, locks both rows, and commits WITHOUT roll_forward yet.
    let (_, s2) = coord
        .open_with_token_after(&txn_id, &[p1.clone(), p2.clone()], None, s1)
        .await
        .unwrap();
    assert!(s2 > s1);
    assert!(coord.place_intent_once(&txn_id, s2, &p1).await.unwrap());
    assert!(coord.place_intent_once(&txn_id, s2, &p2).await.unwrap());

    let v1 = ops.get_row_snapshot_by_raw_key(&rk1).await.unwrap().version;
    let v2 = ops.get_row_snapshot_by_raw_key(&rk2).await.unwrap().version;
    let next_v = next_occ_version(v1.max(v2));
    let muts = vec![
        ParticipantMutation {
            participant: p1.clone(),
            payload: TxnOpPayload::Put {
                item: s_item(&[("pk", "k1"), ("val", "v20")]),
            },
            expected_version: v1,
            row_existed: true,
            new_version: Some(next_v),
        },
        ParticipantMutation {
            participant: p2.clone(),
            payload: TxnOpPayload::Put {
                item: s_item(&[("pk", "k2"), ("val", "v20")]),
            },
            expected_version: v2,
            row_existed: true,
            new_version: Some(next_v),
        },
    ];
    let commit2_ts = coord
        .try_commit_full(&txn_id, s2, &muts, None, None)
        .await
        .unwrap()
        .expect("Inc2 commit must succeed");

    // Delayed Inc1 peer attempts both direct `cleaned()` carrying Inc1's `started_at = Some(s1)`
    // and full `roll_forward` using Inc1's cached `COMMITTED` snapshot.
    coord
        .cleaned(&txn_id, commit2_ts + 1_000, Some(s1))
        .await
        .unwrap();
    ctx.engine
        .roll_forward(&txn_id, &st1_snapshot)
        .await
        .unwrap();

    let state = coord
        .get_state(&txn_id)
        .await
        .unwrap()
        .expect("Inc2 coordinator row must remain present");
    assert_eq!(
        state.state, "COMMITTED",
        "stale Inc1 cleaned() must NOT flip Inc2 from COMMITTED to CLEANED"
    );
    assert_eq!(state.started_at, Some(s2));

    // Sweeper rolls Inc2 forward completely.
    extenddb_storage_bigtable::sweeper::sweep_once(&ctx.engine)
        .await
        .unwrap();
    for pk in ["k1", "k2"] {
        assert_eq!(
            ctx.engine
                .get_item(&ki, &s_item(&[("pk", pk)]))
                .await
                .unwrap()
                .and_then(|it| it.get("val").cloned()),
            Some(AttributeValue::S("v20".into())),
            "Inc2 committed write for {pk} must be materialized after sweeper roll-forward"
        );
    }
}

fn empty_update_table(table_name: &str) -> extenddb_core::types::UpdateTableInput {
    extenddb_core::types::UpdateTableInput {
        table_name: table_name.to_owned(),
        billing_mode: None,
        table_throughput_mode: None,
        provisioned_throughput: None,
        deletion_protection_enabled: None,
        global_secondary_index_updates: None,
        attribute_definitions: None,
        stream_specification: None,
        table_class: None,
        on_demand_throughput: None,
        vector_index_updates: None,
        warm_throughput: None,
        sse_specification: None,
    }
}

#[tokio::test]
async fn test_closed_empty_stream_shard_unreadable_and_rejects_late_writes() {
    use extenddb_core::types::{DescribeStreamInput, StreamSpecification};
    use extenddb_storage_bigtable::catalog::{Catalog, keys};

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let tbl = unique_name("tbl_closed_empty_shard");
    let mut create = hash_only_table(&tbl);
    create.stream_specification = Some(StreamSpecification {
        stream_enabled: true,
        stream_view_type: Some(StreamViewType::NewAndOldImages),
    });
    let created = ctx
        .engine
        .create_table(&ctx.account_id, create)
        .await
        .unwrap();
    let stream_arn = created.latest_stream_arn.clone().unwrap();

    // Immediately disable the stream before any writes occur so all 4 shards seal empty.
    let mut disable_in = empty_update_table(&tbl);
    disable_in.stream_specification = Some(StreamSpecification {
        stream_enabled: false,
        stream_view_type: None,
    });
    ctx.engine
        .update_table(&ctx.account_id, disable_in)
        .await
        .unwrap();

    let sdesc = ctx
        .engine
        .describe_stream(
            &ctx.account_id,
            &DescribeStreamInput {
                stream_arn: stream_arn.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(sdesc.shards.len(), 4);
    let shard0 = &sdesc.shards[0];
    let seq_range = &shard0.sequence_number_range;
    assert_eq!(
        seq_range.ending_sequence_number.as_deref(),
        Some(seq_range.starting_sequence_number.as_str()),
        "closed empty shard must preserve wire EndingSequenceNumber == StartingSequenceNumber"
    );

    let cat = Catalog::new(ctx.engine.catalog_client_ref());
    let raw_meta: extenddb_storage_bigtable::streams::ShardMeta = serde_json::from_value(
        cat.get(&keys::stream_shard(&shard0.shard_id))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(raw_meta.closed_empty);
    assert_eq!(raw_meta.readable_upper_sequence(), None);

    // Plant an uncommitted slot 1 record + minute checkpoint + dedup row, simulating
    // an in-flight writer that claimed slot 1 before `close_shards_by_id` ran.
    let slot1_seq = seq_range.starting_sequence_number.clone();
    let sample_item = s_item(&[("pk", "ghost")]);
    let ks = vec![KeySchemaElement {
        attribute_name: "pk".into(),
        key_type: KeyType::Hash,
    }];
    let (mut ghost_rec, now_ms) = extenddb_storage_bigtable::streams::build_record_with_timestamp(
        created.stream_specification.as_ref(),
        None,
        &ks,
        None,
        Some(&sample_item),
        &slot1_seq,
        ctx.engine.region(),
    )
    .unwrap();
    ghost_rec.dynamodb.sequence_number = slot1_seq.clone();
    let rec_key = keys::stream_record(&shard0.shard_id, &slot1_seq);
    cat.put(
        &rec_key,
        &serde_json::json!({
            "record": ghost_rec,
            "created_at_ms": now_ms,
        }),
    )
    .await
    .unwrap();
    let minute_bucket = now_ms.div_euclid(60_000);
    cat.put(
        &keys::stream_minute(&shard0.shard_id, minute_bucket),
        &serde_json::json!({
            "first_seq": slot1_seq,
            "first_ts_ms": now_ms,
        }),
    )
    .await
    .unwrap();

    // Closed empty shard must NOT expose the uncommitted slot 1 record via GetRecords,
    // LATEST, or AT_TIMESTAMP.
    let (recs, next_seq) = ctx
        .engine
        .get_stream_records(&ctx.account_id, &stream_arn, &shard0.shard_id, None, 100)
        .await
        .unwrap();
    assert!(recs.is_empty(), "closed empty shard must return 0 records");
    assert!(next_seq.is_none());
    assert_eq!(
        ctx.engine
            .latest_sequence_number(&shard0.shard_id)
            .await
            .unwrap(),
        None,
        "latest_sequence_number on closed empty shard must be None"
    );
    assert_eq!(
        ctx.engine
            .first_sequence_number_at_or_after(&shard0.shard_id, now_ms - 1_000)
            .await
            .unwrap(),
        None,
        "AT_TIMESTAMP on closed empty shard must return None"
    );

    // Retention pruning on an orphan slot 1 record must NOT advance `next_seq_num` or clear `closed_empty`.
    extenddb_storage_bigtable::streams::ensure_shard_past_record(&cat, &rec_key)
        .await
        .unwrap();
    let meta_after_prune: extenddb_storage_bigtable::streams::ShardMeta = serde_json::from_value(
        cat.get(&keys::stream_shard(&shard0.shard_id))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(meta_after_prune.next_seq_num, 1);
    assert!(meta_after_prune.closed_empty);

    // Step 2 dedup retry for slot 1 on closed empty shard must drop the record and return Ok(None).
    let dedup_key = "dedup-closed-empty";
    cat.put(
        &keys::stream_dedup(&shard0.shard_id, dedup_key),
        &serde_json::json!({
            "seq": slot1_seq,
            "created_at": now_ms / 1_000,
        }),
    )
    .await
    .unwrap();
    let step2_res = extenddb_storage_bigtable::streams::write_record_ordered_at(
        &cat,
        &shard0.shard_id,
        &ghost_rec,
        Some(now_ms),
        Some(dedup_key),
    )
    .await
    .unwrap();
    assert_eq!(
        step2_res, None,
        "write_record_ordered_at Step 2 must drop slot 1 on closed empty shard"
    );
    assert!(
        cat.get(&rec_key).await.unwrap().is_none(),
        "unexposed slot 1 record must be deleted"
    );

    // Fresh Step 3 write to a closed empty shard must also return Ok(None) without exposing any record.
    let step3_res = extenddb_storage_bigtable::streams::write_record_ordered_at(
        &cat,
        &shard0.shard_id,
        &ghost_rec,
        Some(now_ms),
        Some("dedup-fresh-late"),
    )
    .await
    .unwrap();
    assert_eq!(
        step3_res, None,
        "fresh write_record_ordered_at to closed empty shard must return Ok(None)"
    );
    assert!(
        cat.scan_prefix(&keys::stream_record_shard_prefix(&shard0.shard_id))
            .await
            .unwrap()
            .is_empty(),
        "no stream_record rows may remain on a closed empty shard"
    );
}

#[tokio::test]
async fn test_online_gsi_schema_table_and_shadow_incarnation_fencing() {
    use extenddb_core::types::{
        CreateGsiAction, DeleteGsiAction, DeleteTableInput, DescribeTableInput,
        GlobalSecondaryIndexUpdate,
    };
    use extenddb_storage_bigtable::catalog::{Catalog, keys};

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    // Subtest A: Delete + recreate CREATING `idx1` with different key schema (`g1` -> `g2`)
    // during Task 1's visibility fence must prevent Task 1 from prematurely promoting `g2`.
    let tbl_a = unique_name("tbl_gsi_schema_fence");
    ctx.engine
        .create_table(&ctx.account_id, hash_only_table(&tbl_a))
        .await
        .unwrap();
    let ki_a = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl_a)
        .await
        .unwrap();
    ctx.engine
        .put_item(
            &ki_a,
            s_item(&[("pk", "row1"), ("g1", "val1"), ("g2", "val2")]),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .unwrap();

    let mk_create_idx1 = |tbl: &str, attr: &str| {
        let mut u = empty_update_table(tbl);
        u.attribute_definitions = Some(vec![AttributeDefinition {
            attribute_name: attr.to_owned(),
            attribute_type: ScalarAttributeType::S,
        }]);
        u.global_secondary_index_updates = Some(vec![GlobalSecondaryIndexUpdate {
            create: Some(CreateGsiAction {
                index_name: "idx1".to_owned(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: attr.to_owned(),
                    key_type: KeyType::Hash,
                }],
                projection: Projection {
                    projection_type: ProjectionType::All,
                    non_key_attributes: None,
                },
                provisioned_throughput: None,
                warm_throughput: None,
            }),
            update: None,
            delete: None,
        }]);
        u
    };

    let eng1 = ctx.engine.clone();
    let acct1 = ctx.account_id.clone();
    let tbl_a1 = tbl_a.clone();
    let task1 = tokio::spawn(async move {
        eng1.update_table(&acct1, mk_create_idx1(&tbl_a1, "g1"))
            .await
    });

    // Wait until Task 1 has published `idx1` on `g1` as `CREATING` and entered its visibility fence.
    let mut shadow_g1 = String::new();
    for _ in 0..200 {
        let desc = ctx
            .engine
            .describe_table(
                &ctx.account_id,
                DescribeTableInput {
                    table_name: tbl_a.clone(),
                },
            )
            .await
            .unwrap();
        if desc
            .global_secondary_indexes
            .as_deref()
            .unwrap_or_default()
            .iter()
            .any(|g| g.index_name == "idx1" && g.index_status == "CREATING")
        {
            let dt = ctx.engine.data_table_for(&ki_a).await.unwrap();
            shadow_g1 =
                lookup_gsi_shadow_table(&ctx.client, &ctx.account_id, &tbl_a, &dt, "idx1").await;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!shadow_g1.is_empty(), "Task 1 must publish CREATING idx1");

    // Delete `idx1` (`g1`) and recreate `idx1` (`g2`) while Task 1 still holds the build lock.
    let mut del_idx1 = empty_update_table(&tbl_a);
    del_idx1.global_secondary_index_updates = Some(vec![GlobalSecondaryIndexUpdate {
        create: None,
        update: None,
        delete: Some(DeleteGsiAction {
            index_name: "idx1".to_owned(),
        }),
    }]);
    ctx.engine
        .update_table(&ctx.account_id, del_idx1)
        .await
        .unwrap();
    let desc_g2 = ctx
        .engine
        .update_table(&ctx.account_id, mk_create_idx1(&tbl_a, "g2"))
        .await
        .unwrap();
    assert_eq!(
        desc_g2
            .global_secondary_indexes
            .as_deref()
            .and_then(|gs| gs.iter().find(|g| g.index_name == "idx1"))
            .map(|g| g.index_status.as_str()),
        Some("CREATING"),
        "Task 2 should leave recreated idx1(g2) in CREATING while Task 1 holds lock"
    );

    let dt_a = ctx.engine.data_table_for(&ki_a).await.unwrap();
    let shadow_g2 =
        lookup_gsi_shadow_table(&ctx.client, &ctx.account_id, &tbl_a, &dt_a, "idx1").await;
    assert_eq!(shadow_g1.len(), 44);
    assert_eq!(shadow_g2.len(), 44);
    assert!(
        extenddb_storage_bigtable::bootstrapper::is_extenddb_managed_data_table(&shadow_g2),
        "per-incarnation GSI shadow table must be recognized by drop_databases/bootstrapper"
    );
    assert_ne!(
        shadow_g1, shadow_g2,
        "recreated GSI must receive a distinct incarnation-scoped shadow table ID"
    );
    assert_eq!(
        ctx.engine
            .lookup_gsi_shadow_table_for(&ctx.account_id, &tbl_a, "idx1")
            .await
            .unwrap(),
        shadow_g2
    );

    // Let Task 1 finish; its promote CAS must NOT promote `idx1(g2)`.
    let _ = task1.await.unwrap();
    let after_task1 = ctx
        .engine
        .describe_table(
            &ctx.account_id,
            DescribeTableInput {
                table_name: tbl_a.clone(),
            },
        )
        .await
        .unwrap();
    let idx_after_t1 = after_task1
        .global_secondary_indexes
        .as_deref()
        .and_then(|gs| gs.iter().find(|g| g.index_name == "idx1"))
        .expect("idx1(g2) must remain present");
    assert_eq!(
        idx_after_t1.key_schema[0].attribute_name, "g2",
        "key schema must remain g2"
    );
    assert_eq!(
        idx_after_t1.index_status, "CREATING",
        "Task 1 for deleted g1 incarnation must NOT prematurely promote g2 to ACTIVE"
    );

    // gsi_worker finishes backfilling `idx1(g2)` and promotes it to ACTIVE.
    extenddb_storage_bigtable::gsi_worker::sweep_once(&ctx.engine)
        .await
        .unwrap();
    let ki_a_fresh = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl_a)
        .await
        .unwrap();
    let mut qmaps = ExpressionMaps::default();
    qmaps
        .values
        .insert("v".into(), AttributeValue::S("val2".into()));
    let kc = parse_kc("g2 = :v");
    let (items, _) = ctx
        .engine
        .query(&ki_a_fresh, &kc, &qmaps, true, None, None, Some("idx1"))
        .await
        .expect("query on promoted idx1(g2) must succeed");
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].get("pk"), Some(&AttributeValue::S("row1".into())));

    // Stale deletion of gen1's shadow table must leave gen2's ACTIVE shadow intact.
    let mut admin = AdminClient::connect(&ctx.client).await.unwrap();
    let _ = admin.delete_table(&shadow_g1).await;
    let (items_after_stale_del, _) = ctx
        .engine
        .query(&ki_a_fresh, &kc, &qmaps, true, None, None, Some("idx1"))
        .await
        .expect("stale deletion of old incarnation shadow must not affect new ACTIVE GSI");
    assert_eq!(items_after_stale_del.len(), 1);

    // Subtest B: DeleteTable(T1) + CreateTable(T2) while T1's GSI backfill fails must
    // NOT roll back T2's brand-new CREATING GSI of the same index name.
    let tbl_b = unique_name("tbl_gsi_table_id_fence");
    ctx.engine
        .create_table(&ctx.account_id, hash_only_table(&tbl_b))
        .await
        .unwrap();
    let ki_b1 = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl_b)
        .await
        .unwrap();
    let dt_b1 = ctx.engine.data_table_for(&ki_b1).await.unwrap();
    ctx.engine
        .put_item(
            &ki_b1,
            s_item(&[("pk", "r1"), ("g1", "x")]),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .unwrap();

    let eng_b = ctx.engine.clone();
    let acct_b = ctx.account_id.clone();
    let tbl_b_clone = tbl_b.clone();
    let task_b1 = tokio::spawn(async move {
        eng_b
            .update_table(&acct_b, mk_create_idx1(&tbl_b_clone, "g1"))
            .await
    });

    // Wait for T1's CREATING idx1, then delete T1 (which deletes T1's base & shadow tables,
    // forcing T1's backfill to fail) and recreate T2 with its own CREATING idx1.
    let cat = Catalog::new(ctx.engine.catalog_client_ref());
    for _ in 0..200 {
        if let Some(row) = cat
            .get(&keys::table_meta(&ctx.account_id, &tbl_b))
            .await
            .unwrap()
            && row
                .get("description")
                .and_then(|d| d.get("GlobalSecondaryIndexes"))
                .and_then(serde_json::Value::as_array)
                .is_some_and(|arr| !arr.is_empty())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = dt_b1;
    ctx.engine
        .delete_table(
            &ctx.account_id,
            DeleteTableInput {
                table_name: tbl_b.clone(),
            },
        )
        .await
        .unwrap();
    let desc_b2 = ctx
        .engine
        .create_table(&ctx.account_id, hash_only_table(&tbl_b))
        .await
        .unwrap();
    assert_ne!(desc_b2.table_id, ki_b1.table_id);

    // Start creating `idx1` on T2 while T1's task is failing and attempting rollback.
    let eng_b2 = ctx.engine.clone();
    let acct_b2 = ctx.account_id.clone();
    let tbl_b2 = tbl_b.clone();
    let task_b2 = tokio::spawn(async move {
        eng_b2
            .update_table(&acct_b2, mk_create_idx1(&tbl_b2, "g1"))
            .await
    });

    let _t1_res = task_b1.await.unwrap();
    let t2_desc = task_b2.await.unwrap().expect("T2 UpdateTable must succeed");
    assert_eq!(
        t2_desc
            .global_secondary_indexes
            .as_deref()
            .and_then(|gs| gs.iter().find(|g| g.index_name == "idx1"))
            .map(|g| g.index_status.as_str()),
        Some("ACTIVE"),
        "T1's failed GSI rollback must NEVER wipe T2's recreated GSI"
    );

    // Subtest C: Slow write on a stale metadata cache after same-name GSI delete+recreate
    // commits past SCHEMA_STALENESS_BUDGET and triggers `repair_slow_write_schema_drift`
    // into the recreated GSI's distinct shadow table.
    let Some((_clean_c, eng_clean_c, eng_proxy_c, proxy_c, acct_c)) =
        setup_fault_proxy_context(2).await
    else {
        return;
    };
    let tbl_c = unique_name("tbl_gsi_drift_recreate");
    eng_clean_c
        .create_table(&acct_c, hash_only_table(&tbl_c))
        .await
        .unwrap();
    let ki_c = eng_clean_c.table_key_info(&acct_c, &tbl_c).await.unwrap();
    let empty_maps = ExpressionMaps::default();
    eng_clean_c
        .put_item(
            &ki_c,
            s_item(&[("pk", "p1"), ("g1", "alpha"), ("g2", "beta")]),
            false,
            None,
            &empty_maps,
            None,
        )
        .await
        .unwrap();
    eng_clean_c
        .update_table(&acct_c, mk_create_idx1(&tbl_c, "g1"))
        .await
        .unwrap();
    let shadow_c1 = eng_clean_c
        .lookup_gsi_shadow_table_for(&acct_c, &tbl_c, "idx1")
        .await
        .unwrap();
    // Warm `eng_proxy_c`'s metadata cache while `(idx1, shadow_c1)` is active.
    let _ = eng_proxy_c
        .get_item(&ki_c, &s_item(&[("pk", "p1")]))
        .await
        .unwrap();
    // Delete `idx1(g1)` and recreate `idx1(g2)` with a new physical shadow table.
    let mut del_c = empty_update_table(&tbl_c);
    del_c.global_secondary_index_updates = Some(vec![GlobalSecondaryIndexUpdate {
        create: None,
        update: None,
        delete: Some(DeleteGsiAction {
            index_name: "idx1".to_owned(),
        }),
    }]);
    eng_clean_c.update_table(&acct_c, del_c).await.unwrap();
    eng_clean_c
        .update_table(&acct_c, mk_create_idx1(&tbl_c, "g2"))
        .await
        .unwrap();
    let shadow_c2 = eng_clean_c
        .lookup_gsi_shadow_table_for(&acct_c, &tbl_c, "idx1")
        .await
        .unwrap();
    assert_ne!(shadow_c1, shadow_c2);
    proxy_c
        .updated_val_delay_ms
        .store(1_400, std::sync::atomic::Ordering::SeqCst);
    eng_proxy_c
        .put_item(
            &ki_c,
            s_item(&[("pk", "p2"), ("g1", "alpha2"), ("g2", "beta2")]),
            false,
            None,
            &empty_maps,
            None,
        )
        .await
        .unwrap();
    let ki_c_fresh = eng_clean_c.table_key_info(&acct_c, &tbl_c).await.unwrap();
    let mut qmaps_c = ExpressionMaps::default();
    qmaps_c
        .values
        .insert("v".into(), AttributeValue::S("beta2".into()));
    let (rows_c, _) = eng_clean_c
        .query(
            &ki_c_fresh,
            &parse_kc("g2 = :v"),
            &qmaps_c,
            true,
            None,
            None,
            Some("idx1"),
        )
        .await
        .unwrap();
    assert_eq!(
        rows_c.len(),
        1,
        "slow-write schema-drift repair must detect same-name GSI recreation via shadow table ID"
    );
    assert_eq!(rows_c[0].get("pk"), Some(&AttributeValue::S("p2".into())));
}

#[tokio::test]
async fn test_ttl_row_key_table_id_isolation_across_delete_and_recreate() {
    use extenddb_core::types::DeleteTableInput;
    use extenddb_storage_bigtable::data::encoding::row_key::encode_key;
    use extenddb_storage_bigtable::data::encoding::ttl_key::{TTL_INDEX_TABLE, encode_ttl_key};
    use extenddb_storage_bigtable::data::item_ops::now_millis;
    use extenddb_storage_bigtable::transact::{
        ParticipantMutation, ParticipantRow, TxnCoordinator, TxnOpPayload, TxnTtlMutation,
    };

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let tbl = unique_name("tbl_ttl_tid_iso");
    ctx.engine
        .create_table(&ctx.account_id, hash_only_table(&tbl))
        .await
        .unwrap();
    let ki1 = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl)
        .await
        .unwrap();
    let dt1 = ctx.engine.data_table_for(&ki1).await.unwrap();
    ctx.engine
        .update_ttl(&ctx.account_id, &tbl, "exp", true)
        .await
        .unwrap();
    ctx.engine
        .create_ttl_index(&ctx.account_id, &tbl, "exp")
        .await
        .unwrap();

    // Write expired item on T1 with a future-skewed version V1 > now_millis() (simulating
    // a high-OCC-version table before deletion).
    let shared_item = s_item(&[("pk", "shared_pk")]);
    let mut item_with_ttl = shared_item.clone();
    item_with_ttl.insert("exp".into(), AttributeValue::N("1000".into()));
    let base_rk = encode_key(&shared_item, &ki1.key_schema).unwrap();
    let v1_high = now_millis() + 60_000;
    let coord = TxnCoordinator::new(ctx.engine.client_ref(), Duration::from_secs(60));
    let tid = TxnCoordinator::new_txn_id();
    let part = ParticipantRow {
        data_table: dt1.clone(),
        row_key: base_rk.clone(),
    };
    let (_, st) = coord.open(&tid, std::slice::from_ref(&part)).await.unwrap();
    assert!(coord.place_intent_once(&tid, st, &part).await.unwrap());
    let muts = [ParticipantMutation {
        participant: part.clone(),
        payload: TxnOpPayload::Put {
            item: item_with_ttl.clone(),
        },
        expected_version: None,
        row_existed: false,
        new_version: Some(v1_high),
    }];
    let ttls = [TxnTtlMutation {
        participant: part,
        account_id: ctx.account_id.clone(),
        table_name: tbl.clone(),
        table_id: Some(ki1.table_id.clone()),
        old_expiry: None,
        new_expiry: Some(1_000),
        new_version: v1_high,
    }];
    coord
        .try_commit_full(&tid, st, &muts, None, Some(&ttls))
        .await
        .unwrap()
        .unwrap();
    let committed = coord.get_state(&tid).await.unwrap().unwrap();
    ctx.engine.roll_forward(&tid, &committed).await.unwrap();

    // Delete T1 and immediately recreate T2 under the same table name.
    ctx.engine
        .delete_table(
            &ctx.account_id,
            DeleteTableInput {
                table_name: tbl.clone(),
            },
        )
        .await
        .unwrap();
    ctx.engine
        .create_table(&ctx.account_id, hash_only_table(&tbl))
        .await
        .unwrap();
    let ki2 = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl)
        .await
        .unwrap();
    assert_ne!(ki1.table_id, ki2.table_id);
    ctx.engine
        .update_ttl(&ctx.account_id, &tbl, "exp", true)
        .await
        .unwrap();
    ctx.engine
        .create_ttl_index(&ctx.account_id, &tbl, "exp")
        .await
        .unwrap();

    // Insert the exact same expired `(pk, exp=1000)` into T2 at normal wall-clock V2 < V1.
    ctx.engine
        .put_item(
            &ki2,
            item_with_ttl,
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .unwrap();

    let key_t1 = encode_ttl_key(&ctx.account_id, &tbl, Some(&ki1.table_id), &base_rk, 1_000);
    let key_t2 = encode_ttl_key(&ctx.account_id, &tbl, Some(&ki2.table_id), &base_rk, 1_000);
    assert_ne!(
        key_t1, key_t2,
        "deleted T1 and recreated T2 must occupy disjoint TTL index row keys"
    );

    let ttl_rows = ctx
        .client
        .data()
        .read_rows(ReadRowsRequest {
            table_name: ctx.client.full_table_name(TTL_INDEX_TABLE),
            rows: Some(RowSet {
                row_keys: vec![key_t1.clone(), key_t2.clone()],
                row_ranges: vec![],
            }),
            ..ReadRowsRequest::default()
        })
        .await
        .unwrap();
    assert_eq!(
        ttl_rows.len(),
        2,
        "both T1 orphan and T2 live TTL rows must coexist without timestamp shadowing"
    );

    // One ttl_worker sweep must retire T1's orphan AND expire T2's item!
    sweep_once(&ctx.engine).await.unwrap();
    assert!(
        ctx.engine
            .get_item(&ki2, &shared_item)
            .await
            .unwrap()
            .is_none(),
        "T2's expired item must be evicted even when deleted T1 had a higher cell version"
    );
    let remaining = ctx
        .client
        .data()
        .read_rows(ReadRowsRequest {
            table_name: ctx.client.full_table_name(TTL_INDEX_TABLE),
            rows: Some(RowSet {
                row_keys: vec![key_t1, key_t2],
                row_ranges: vec![],
            }),
            ..ReadRowsRequest::default()
        })
        .await
        .unwrap();
    assert!(
        remaining.is_empty(),
        "both T1 orphan and T2 expired TTL index entries must be cleaned up"
    );
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_unpublished_stream_shards_hidden_and_discarded_after_supersede() {
    use extenddb_core::types::{DescribeStreamInput, StreamSpecification};
    use extenddb_storage_bigtable::catalog::{Catalog, keys};

    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let tbl = unique_name("tbl_unpublished_stream");
    let mut create = hash_only_table(&tbl);
    create.stream_specification = Some(StreamSpecification {
        stream_enabled: true,
        stream_view_type: Some(StreamViewType::NewImage),
    });
    let created = ctx
        .engine
        .create_table(&ctx.account_id, create)
        .await
        .unwrap();
    let l1 = created.latest_stream_label.clone().unwrap();
    let arn_l1 = created.latest_stream_arn.clone().unwrap();

    // Disable L1 so no stream is open.
    let mut disable_l1 = empty_update_table(&tbl);
    disable_l1.stream_specification = Some(StreamSpecification {
        stream_enabled: false,
        stream_view_type: None,
    });
    ctx.engine
        .update_table(&ctx.account_id, disable_l1)
        .await
        .unwrap();

    // Plant pre-created unpublished L2 shards (`L2 > L1`) directly in catalog, simulating
    // a concurrent UpdateTable that stalled before its publishing CAS.
    let l2 = extenddb_storage::stream_lineage::next_stream_label(Some(&l1));
    let arn_l2 = extenddb_storage_bigtable::streams::build_stream_arn(
        ctx.engine.region(),
        &ctx.account_id,
        &tbl,
        &l2,
    );
    let cat = Catalog::new(ctx.engine.catalog_client_ref());
    let mut l2_sids = Vec::new();
    for idx in 0..extenddb_storage::stream_lineage::SHARDS_PER_STREAM {
        let sid = extenddb_storage::stream_lineage::shard_id(
            &created.table_id,
            &l2,
            StreamViewType::NewImage,
            idx,
        )
        .unwrap();
        let mut meta = extenddb_storage_bigtable::streams::ShardMeta::new_open(
            created.table_id.clone(),
            sid.clone(),
            None,
        );
        meta.creator = Some("stalled-u2".to_owned());
        extenddb_storage_bigtable::streams::put_shard(&cat, &meta)
            .await
            .unwrap();
        l2_sids.push(sid);
    }

    // Unpublished L2 must be invisible to every stream API.
    let (listed, _) = ctx
        .engine
        .list_streams(&ctx.account_id, Some(&tbl), 100, None)
        .await
        .unwrap();
    assert_eq!(
        listed.len(),
        1,
        "list_streams must expose only published L1, never unpublished L2"
    );
    assert_eq!(listed[0].stream_arn, arn_l1);
    assert!(
        ctx.engine
            .describe_stream(
                &ctx.account_id,
                &DescribeStreamInput {
                    stream_arn: arn_l2.clone(),
                    limit: None,
                    exclusive_start_shard_id: None,
                },
            )
            .await
            .is_err(),
        "describe_stream must reject unpublished L2"
    );
    assert!(
        ctx.engine
            .validate_shard(&ctx.account_id, &arn_l2, &l2_sids[0])
            .await
            .is_err(),
        "validate_shard must reject unpublished L2"
    );
    assert!(
        ctx.engine
            .assign_shard(&ctx.account_id, &tbl, "pk1")
            .await
            .is_err(),
        "assign_shard must not route to unpublished L2 shards"
    );
    assert!(
        ctx.engine
            .get_stream_records(&ctx.account_id, &arn_l2, &l2_sids[0], None, 10)
            .await
            .is_err(),
        "get_stream_records must reject unpublished L2"
    );

    // Enable L3 > L2: winner must NOT close unpublished L2 shards, and L2 remains hidden.
    tokio::time::sleep(Duration::from_millis(5)).await;
    let mut enable_l3 = empty_update_table(&tbl);
    enable_l3.stream_specification = Some(StreamSpecification {
        stream_enabled: true,
        stream_view_type: Some(StreamViewType::NewImage),
    });
    let enabled_l3 = ctx
        .engine
        .update_table(&ctx.account_id, enable_l3)
        .await
        .unwrap();
    let l3 = enabled_l3.latest_stream_label.clone().unwrap();
    assert!(l3 > l2, "expected L3 ({l3}) > L2 ({l2})");

    let l2_meta_after_l3: extenddb_storage_bigtable::streams::ShardMeta = serde_json::from_value(
        cat.get(&keys::stream_shard(&l2_sids[0]))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(
        l2_meta_after_l3.ending_sequence_number.is_none(),
        "publishing L3 must not close unpublished L2 shards"
    );

    // Unknown-outcome cleanup for unpublished L2 MUST delete L2's shards even though L3 > L2.
    ctx.engine
        .debug_discard_precreated_stream_shards(
            &ctx.account_id,
            &tbl,
            &l2,
            StreamViewType::NewImage,
            Some("stalled-u2"),
            true,
        )
        .await
        .unwrap();
    for sid in &l2_sids {
        assert!(
            cat.get(&keys::stream_shard(sid)).await.unwrap().is_none(),
            "unpublished L2 shard {sid} must be deleted even when cas_outcome_unknown=true"
        );
    }

    // Conversely, unknown-outcome cleanup for published L1 MUST retain L1's shards.
    let l1_sids: Vec<String> = (0..extenddb_storage::stream_lineage::SHARDS_PER_STREAM)
        .map(|idx| {
            extenddb_storage::stream_lineage::shard_id(
                &created.table_id,
                &l1,
                StreamViewType::NewImage,
                idx,
            )
            .unwrap()
        })
        .collect();
    ctx.engine
        .debug_discard_precreated_stream_shards(
            &ctx.account_id,
            &tbl,
            &l1,
            StreamViewType::NewImage,
            None,
            true,
        )
        .await
        .unwrap();
    for sid in &l1_sids {
        assert!(
            cat.get(&keys::stream_shard(sid)).await.unwrap().is_some(),
            "published L1 shard {sid} must be preserved"
        );
    }
}

#[tokio::test]
async fn test_idempotent_replay_marks_deferred_lsi_roll_forward_on_peer_failure() {
    use extenddb_core::types::LsiInput;
    use extenddb_storage_bigtable::data::encoding::row_key::encode_key;
    use extenddb_storage_bigtable::data::item_ops::next_occ_version;
    use extenddb_storage_bigtable::transact::{
        ParticipantMutation, ParticipantRow, TxnCoordinator, TxnOpPayload, TxnTokenMeta,
    };
    use sha2::{Digest, Sha256};
    use std::sync::atomic::Ordering;

    let Some((clean_client, engine_clean, engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(2).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let tbl = unique_name("tbl_idem_replay_lsi");
    let gsi_schema = vec![KeySchemaElement {
        attribute_name: "gpk".into(),
        key_type: KeyType::Hash,
    }];
    let lsi_schema = vec![
        KeySchemaElement {
            attribute_name: "pk".into(),
            key_type: KeyType::Hash,
        },
        KeySchemaElement {
            attribute_name: "lsk".into(),
            key_type: KeyType::Range,
        },
    ];
    let create = CreateTableInput {
        table_name: tbl.clone(),
        key_schema: vec![
            KeySchemaElement {
                attribute_name: "pk".into(),
                key_type: KeyType::Hash,
            },
            KeySchemaElement {
                attribute_name: "sk".into(),
                key_type: KeyType::Range,
            },
        ],
        attribute_definitions: vec![
            AttributeDefinition {
                attribute_name: "pk".into(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: "sk".into(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: "lsk".into(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: "gpk".into(),
                attribute_type: ScalarAttributeType::S,
            },
        ],
        local_secondary_indexes: Some(vec![LsiInput {
            index_name: "by_lsi".into(),
            key_schema: lsi_schema.clone(),
            projection: Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            },
        }]),
        global_secondary_indexes: Some(vec![GsiInput {
            index_name: "by_gpk".into(),
            key_schema: gsi_schema.clone(),
            projection: Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            },
            provisioned_throughput: None,
            warm_throughput: None,
        }]),
        billing_mode: Some(BillingMode::PayPerRequest),
        deletion_protection_enabled: Some(false),
        ..CreateTableInput::default()
    };
    engine_clean.create_table(&acct, create).await.unwrap();
    let ki = engine_clean.table_key_info(&acct, &tbl).await.unwrap();
    let dt = engine_clean.data_table_for(&ki).await.unwrap();
    let gsi_shadow = lookup_gsi_shadow_table(&clean_client, &acct, &tbl, &dt, "by_gpk").await;
    let lsi_shadow = extenddb_storage_bigtable::gsi::lsi_shadow_table_id(&dt, "by_lsi");

    // Warm `engine_proxy` so `verified` marks `dt` clean before the replay.
    let empty_maps = ExpressionMaps::default();
    let mut lsi_qmaps = ExpressionMaps::default();
    lsi_qmaps
        .values
        .insert("p".into(), AttributeValue::S("p1".into()));
    let kc = parse_kc("pk = :p");
    let (initial_rows, _) = engine_proxy
        .query(&ki, &kc, &lsi_qmaps, true, None, None, Some("by_lsi"))
        .await
        .unwrap();
    assert!(initial_rows.is_empty());
    #[cfg(feature = "test-hooks")]
    assert!(
        !engine_proxy.debug_lsi_roll_forward_needed(&dt),
        "initial LSI query must mark table verified"
    );

    // Stage a COMMITTED 2PC transaction with deterministic ClientRequestToken that has
    // NOT rolled forward yet, with GSI shadow mutation preceding LSI shadow mutation.
    let item = s_item(&[
        ("pk", "p1"),
        ("sk", "s1"),
        ("lsk", "l1"),
        ("gpk", "g1"),
        ("v", "committed"),
    ]);
    let base_rk = encode_key(&item, &ki.key_schema).unwrap();
    let gsi_rk =
        extenddb_storage_bigtable::gsi::shadow_row_key_for_item(&item, &gsi_schema, &ki.key_schema)
            .unwrap()
            .unwrap();
    let lsi_rk =
        extenddb_storage_bigtable::gsi::shadow_row_key_for_item(&item, &lsi_schema, &ki.key_schema)
            .unwrap()
            .unwrap();

    let tok = format!("tok-lsi-replay-{}", Uuid::new_v4().simple());
    let fp = "fp-lsi-replay";
    let txn_id = {
        let mut h = Sha256::new();
        h.update(acct.as_bytes());
        h.update(b":");
        h.update(tok.as_bytes());
        format!("{:x}", h.finalize())
    };
    let coord = TxnCoordinator::new(engine_clean.client_ref(), Duration::from_secs(60));
    let part = ParticipantRow {
        data_table: dt.clone(),
        row_key: base_rk,
    };
    let tmeta = TxnTokenMeta {
        account_id: acct.clone(),
        token: tok.clone(),
        fingerprint: fp.to_owned(),
    };
    let (_, st) = coord
        .open_with_token(&txn_id, std::slice::from_ref(&part), Some(&tmeta))
        .await
        .unwrap();
    assert!(coord.place_intent_once(&txn_id, st, &part).await.unwrap());
    let ver = next_occ_version(None);
    let muts = vec![
        ParticipantMutation {
            participant: part,
            payload: TxnOpPayload::Put { item: item.clone() },
            expected_version: None,
            row_existed: false,
            new_version: Some(ver),
        },
        ParticipantMutation {
            participant: ParticipantRow {
                data_table: gsi_shadow,
                row_key: gsi_rk,
            },
            payload: TxnOpPayload::Put { item: item.clone() },
            expected_version: None,
            row_existed: false,
            new_version: Some(ver),
        },
        ParticipantMutation {
            participant: ParticipantRow {
                data_table: lsi_shadow,
                row_key: lsi_rk,
            },
            payload: TxnOpPayload::Put { item: item.clone() },
            expected_version: None,
            row_existed: false,
            new_version: Some(ver),
        },
    ];
    coord
        .try_commit_full(&txn_id, st, &muts, None, None)
        .await
        .unwrap()
        .unwrap();

    // Drop GSI shadow writes on `engine_proxy` so `roll_forward_as_peer` fails before LSI write.
    proxy.shadow_drop_budget.store(30, Ordering::SeqCst);
    let replay = engine_proxy
        .transact_write_items(
            &[TransactWriteOp::Put {
                key_info: &ki,
                item: &item,
                condition: None,
                maps: &empty_maps,
                return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                stream: None,
            }],
            Some(IdempotencyKey {
                account_id: &acct,
                token: &tok,
                fingerprint: fp,
            }),
        )
        .await;
    assert!(
        matches!(replay, Err(StorageError::IdempotentReplay)),
        "expected IdempotentReplay, got {replay:?}"
    );
    #[cfg(feature = "test-hooks")]
    assert!(
        engine_proxy.debug_lsi_roll_forward_needed(&dt),
        "failed roll_forward_as_peer on COMMITTED replay must mark table for LSI roll-forward"
    );

    // Restore connectivity and immediately query the LSI; it must observe the committed item.
    proxy.shadow_drop_budget.store(0, Ordering::SeqCst);
    let (rows_after, _) = engine_proxy
        .query(&ki, &kc, &lsi_qmaps, true, None, None, Some("by_lsi"))
        .await
        .unwrap();
    assert_eq!(
        rows_after.len(),
        1,
        "LSI read-after-write after IdempotentReplay must roll forward and see committed item"
    );
    assert_eq!(
        rows_after[0].get("v"),
        Some(&AttributeValue::S("committed".into()))
    );
}

#[tokio::test]
async fn test_online_gsi_rollback_verifies_live_build_lease_before_dropping() {
    use extenddb_core::types::{CreateGsiAction, DescribeTableInput, GlobalSecondaryIndexUpdate};
    use extenddb_storage_bigtable::catalog::Catalog;
    use std::sync::atomic::Ordering;

    let Some((clean_client, engine_clean, engine_proxy, proxy, acct)) =
        setup_fault_proxy_context(5).await
    else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let tbl = unique_name("tbl_gsi_rollback_lease");
    engine_clean
        .create_table(&acct, hash_only_table(&tbl))
        .await
        .unwrap();
    let ki = engine_clean.table_key_info(&acct, &tbl).await.unwrap();
    let dt = engine_clean.data_table_for(&ki).await.unwrap();
    for pk in ["k1", "k2"] {
        engine_clean
            .put_item(
                &ki,
                s_item(&[("pk", pk), ("gpk", "v1")]),
                false,
                None,
                &ExpressionMaps::default(),
                None,
            )
            .await
            .unwrap();
    }

    let eng = engine_proxy.clone();
    let acct_u = acct.clone();
    let tbl_clone = tbl.clone();
    let build_task = tokio::spawn(async move {
        let mut upd = empty_update_table(&tbl_clone);
        upd.attribute_definitions = Some(vec![AttributeDefinition {
            attribute_name: "gpk".into(),
            attribute_type: ScalarAttributeType::S,
        }]);
        upd.global_secondary_index_updates = Some(vec![GlobalSecondaryIndexUpdate {
            create: Some(CreateGsiAction {
                index_name: "idx_lease".into(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "gpk".into(),
                    key_type: KeyType::Hash,
                }],
                projection: Projection {
                    projection_type: ProjectionType::All,
                    non_key_attributes: None,
                },
                provisioned_throughput: None,
                warm_throughput: None,
            }),
            update: None,
            delete: None,
        }]);
        eng.update_table(&acct_u, upd).await
    });

    // Wait until `idx_lease` is published as `CREATING` and its build lock is acquired
    // (during the 1.35 s visibility fence, well before the 20 s lease renewal task ticks).
    let cat = Catalog::new(clean_client.as_ref());
    let lock_name =
        extenddb_storage_bigtable::gsi_worker::gsi_build_lock_name(&ki.table_id, "idx_lease");
    let lock_key = format!("lock:{lock_name}");
    let mut shadow_tbl = String::new();
    let mut data_client = clean_client.data();
    for _ in 0..200 {
        let rows = data_client
            .read_rows(ReadRowsRequest {
                table_name: clean_client
                    .full_table_name(extenddb_storage_bigtable::catalog::CATALOG_TABLE),
                rows: Some(RowSet {
                    row_keys: vec![lock_key.as_bytes().to_vec()],
                    row_ranges: vec![],
                }),
                rows_limit: 1,
                ..ReadRowsRequest::default()
            })
            .await
            .unwrap();
        if !rows.is_empty() {
            shadow_tbl =
                lookup_gsi_shadow_table(&clean_client, &acct, &tbl, &dt, "idx_lease").await;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!shadow_tbl.is_empty(), "build lock must be acquired");
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Simulate lease handoff to another worker AND inject shadow backfill write failures via
    // proxy so UpdateTable enters the rollback branch before its background renewal ticks.
    cat.delete(&lock_key).await.unwrap();
    assert!(
        cat.try_lock(&lock_name, "other-worker", Duration::from_secs(300))
            .await
            .unwrap(),
        "other-worker must acquire build lock"
    );
    proxy.shadow_drop_budget.store(24, Ordering::SeqCst);

    // UpdateTable must verify the lease via synchronous `renew_lock`, detect ownership loss,
    // leave both `idx_lease` (`CREATING`) and its physical shadow table intact, and return Ok.
    let returned = build_task
        .await
        .unwrap()
        .expect("UpdateTable must leave CREATING index intact when lease moved before rollback");
    proxy.shadow_drop_budget.store(0, Ordering::SeqCst);
    assert_eq!(
        returned
            .global_secondary_indexes
            .as_deref()
            .and_then(|gs| gs.iter().find(|g| g.index_name == "idx_lease"))
            .map(|g| g.index_status.as_str()),
        Some("CREATING"),
        "idx_lease must remain CREATING instead of being rolled back without the lease"
    );
    // Verify the physical shadow table itself was NOT deleted by the stale caller.
    let mut admin = AdminClient::connect(&clean_client).await.unwrap();
    let existing_tables = admin.list_tables().await.unwrap();
    assert!(
        existing_tables.iter().any(|t| t == &shadow_tbl),
        "physical GSI shadow table {shadow_tbl} must NOT be deleted when rollback lease check fails"
    );

    // Release the hijacked lock; `gsi_worker` backfills the intact shadow table and promotes.
    cat.release_lock(&lock_name, "other-worker").await.unwrap();
    extenddb_storage_bigtable::gsi_worker::sweep_once(&engine_clean)
        .await
        .unwrap();
    let after = engine_clean
        .describe_table(
            &acct,
            DescribeTableInput {
                table_name: tbl.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        after
            .global_secondary_indexes
            .as_deref()
            .and_then(|gs| gs.iter().find(|g| g.index_name == "idx_lease"))
            .map(|g| g.index_status.as_str()),
        Some("ACTIVE")
    );
    let ki_fresh = engine_clean.table_key_info(&acct, &tbl).await.unwrap();
    let mut lease_qmaps = ExpressionMaps::default();
    lease_qmaps
        .values
        .insert("v".into(), AttributeValue::S("v1".into()));
    let (items, _) = engine_clean
        .query(
            &ki_fresh,
            &parse_kc("gpk = :v"),
            &lease_qmaps,
            true,
            None,
            None,
            Some("idx_lease"),
        )
        .await
        .unwrap();
    assert_eq!(items.len(), 2);
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_pre_cas_staged_recovery_elapsed_guard_aborts_before_base_cas() {
    let Some(ctx) = setup_emulator_context().await else {
        eprintln!("Skipping Bigtable test: emulator unavailable");
        return;
    };

    let tbl = unique_name("tbl_pre_cas_guard");
    ctx.engine
        .create_table(&ctx.account_id, single_hash_table_with_all_gsi(&tbl))
        .await
        .unwrap();
    let ki = ctx
        .engine
        .table_key_info(&ctx.account_id, &tbl)
        .await
        .unwrap();
    let dt = ctx.engine.data_table_for(&ki).await.unwrap();
    let empty_maps = ExpressionMaps::default();

    // PutItem hitting the pre-CAS elapsed guard must discard its staged `pre-*` entry and
    // return Transient without applying the base row or GSI shadow row.
    ctx.engine
        .debug_set_pre_cas_stage_max_elapsed(Some(Duration::ZERO));
    let put_res = ctx
        .engine
        .put_item(
            &ki,
            s_item(&[("pk", "guard_put"), ("gsi_pk", "g_put")]),
            false,
            None,
            &empty_maps,
            None,
        )
        .await;
    ctx.engine.debug_set_pre_cas_stage_max_elapsed(None);
    assert!(
        matches!(put_res, Err(StorageError::Transient(_))),
        "expected Transient when pre-CAS elapsed guard trips on PutItem, got {put_res:?}"
    );
    assert!(
        ctx.engine
            .get_item(&ki, &s_item(&[("pk", "guard_put")]))
            .await
            .unwrap()
            .is_none(),
        "base row must not be written when pre-CAS guard rejects PutItem"
    );
    let mut guard_qmaps = ExpressionMaps::default();
    guard_qmaps
        .values
        .insert("g".into(), AttributeValue::S("g_put".into()));
    let (gsi_rows, _) = ctx
        .engine
        .query(
            &ki,
            &parse_kc("gsi_pk = :g"),
            &guard_qmaps,
            true,
            None,
            None,
            Some("gsi_idx"),
        )
        .await
        .unwrap();
    assert!(gsi_rows.is_empty(), "GSI shadow must remain empty");
    let pre_rows = ctx
        .client
        .data()
        .read_rows(ReadRowsRequest {
            table_name: ctx
                .client
                .full_table_name(extenddb_storage_bigtable::transact::TXN_LOG_TABLE),
            rows: Some(RowSet {
                row_keys: vec![],
                row_ranges: vec![
                    googleapis_tonic_google_bigtable_v2::google::bigtable::v2::RowRange {
                        start_key: Some(
                            googleapis_tonic_google_bigtable_v2::google::bigtable::v2::row_range::StartKey::StartKeyClosed(
                                b"txn:pre-".to_vec(),
                            ),
                        ),
                        end_key: Some(
                            googleapis_tonic_google_bigtable_v2::google::bigtable::v2::row_range::EndKey::EndKeyOpen(
                                b"txn:pre.".to_vec(),
                            ),
                        ),
                    },
                ],
            }),
            ..ReadRowsRequest::default()
        })
        .await
        .unwrap();
    let has_leftover_pre = pre_rows.iter().any(|(_, cells)| {
        cells.iter().any(|cell| {
            cell.qualifier == b"base_guard"
                && serde_json::from_slice::<serde_json::Value>(&cell.value)
                    .ok()
                    .and_then(|v| {
                        v.get("data_table")
                            .and_then(serde_json::Value::as_str)
                            .map(|s| s == dt)
                    })
                    .unwrap_or(false)
        })
    });
    assert!(
        !has_leftover_pre,
        "staged pre-* recovery row must be discarded when pre-CAS elapsed guard aborts PutItem"
    );

    // Restoring default bound allows PutItem to succeed cleanly across base and GSI.
    ctx.engine
        .put_item(
            &ki,
            s_item(&[("pk", "guard_del"), ("gsi_pk", "g_del")]),
            false,
            None,
            &empty_maps,
            None,
        )
        .await
        .unwrap();
    // DeleteItem hitting the pre-CAS elapsed guard must also reject before mutating the row.
    ctx.engine
        .debug_set_pre_cas_stage_max_elapsed(Some(Duration::ZERO));
    let del_res = ctx
        .engine
        .delete_item(
            &ki,
            &s_item(&[("pk", "guard_del")]),
            false,
            None,
            &empty_maps,
            None,
        )
        .await;
    ctx.engine.debug_set_pre_cas_stage_max_elapsed(None);
    assert!(
        matches!(del_res, Err(StorageError::Transient(_))),
        "expected Transient when pre-CAS elapsed guard trips on DeleteItem, got {del_res:?}"
    );
    assert!(
        ctx.engine
            .get_item(&ki, &s_item(&[("pk", "guard_del")]))
            .await
            .unwrap()
            .is_some(),
        "base row must survive when pre-CAS guard rejects DeleteItem"
    );
    let mut del_qmaps = ExpressionMaps::default();
    del_qmaps
        .values
        .insert("g".into(), AttributeValue::S("g_del".into()));
    let (del_gsi_rows, _) = ctx
        .engine
        .query(
            &ki,
            &parse_kc("gsi_pk = :g"),
            &del_qmaps,
            true,
            None,
            None,
            Some("gsi_idx"),
        )
        .await
        .unwrap();
    assert_eq!(
        del_gsi_rows.len(),
        1,
        "GSI shadow entry for guard_del must remain intact after pre-CAS abort"
    );
}

#[tokio::test]
async fn update_table_window_conformance_stream_expiry_and_corrupt_timestamp() {
    let Some(ctx) = setup_emulator_context().await else {
        return;
    };

    let cat_store = Arc::new(extenddb_storage_bigtable::BigtableCatalogStore::new(
        ctx.client.clone(),
        None,
    ));
    let set_delay = {
        let cat_store = cat_store.clone();
        move |value: &'static str| -> futures::future::BoxFuture<'static, ()> {
            let cat_store = cat_store.clone();
            Box::pin(async move {
                use extenddb_storage::management_store::SettingsStore as _;
                cat_store
                    .set_setting("control_plane_delay_seconds", value)
                    .await
                    .expect("set control_plane_delay_seconds");
            })
        }
    };

    let prefix = unique_name("uwc_");
    extenddb_storage::update_window_conformance::run(
        ctx.engine.as_ref(),
        &ctx.account_id,
        &prefix,
        &set_delay,
    )
    .await;

    // Verify a short UPDATING window expires cleanly back to ACTIVE and that
    // stream enable/disable open the UPDATING window as well.
    set_delay("0.15").await;
    let stream_tbl = unique_name("uwc_stream");
    ctx.engine
        .create_table(
            &ctx.account_id,
            CreateTableInput {
                table_name: stream_tbl.clone(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".into(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".into(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                ..CreateTableInput::default()
            },
        )
        .await
        .expect("create stream window table");

    let enable_input: extenddb_core::types::UpdateTableInput =
        serde_json::from_value(serde_json::json!({
            "TableName": stream_tbl,
            "StreamSpecification": {
                "StreamEnabled": true,
                "StreamViewType": "NEW_AND_OLD_IMAGES"
            }
        }))
        .expect("enable stream input");
    let enabled_desc = ctx
        .engine
        .update_table(&ctx.account_id, enable_input)
        .await
        .expect("enable stream");
    assert_eq!(enabled_desc.table_status, TableStatus::Updating);
    assert_eq!(
        ctx.engine
            .describe_table(
                &ctx.account_id,
                DescribeTableInput {
                    table_name: stream_tbl.clone(),
                },
            )
            .await
            .expect("describe during enable window")
            .table_status,
        TableStatus::Updating
    );
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        ctx.engine
            .describe_table(
                &ctx.account_id,
                DescribeTableInput {
                    table_name: stream_tbl.clone(),
                },
            )
            .await
            .expect("describe after enable window")
            .table_status,
        TableStatus::Active
    );

    let disable_input: extenddb_core::types::UpdateTableInput =
        serde_json::from_value(serde_json::json!({
            "TableName": stream_tbl,
            "StreamSpecification": {
                "StreamEnabled": false
            }
        }))
        .expect("disable stream input");
    let disabled_desc = ctx
        .engine
        .update_table(&ctx.account_id, disable_input)
        .await
        .expect("disable stream");
    assert_eq!(disabled_desc.table_status, TableStatus::Updating);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        ctx.engine
            .describe_table(
                &ctx.account_id,
                DescribeTableInput {
                    table_name: stream_tbl,
                },
            )
            .await
            .expect("describe after disable window")
            .table_status,
        TableStatus::Active
    );
    set_delay("0").await;

    // A corrupt `status_transition_at` persisted on a table catalog row must
    // surface `StorageError::Internal` from `DescribeTable` and `UpdateTable`
    // rather than silently treating the table as `ACTIVE`.
    let table_name = format!("{prefix}p");
    let meta_key =
        extenddb_storage_bigtable::catalog::keys::table_meta(&ctx.account_id, &table_name);
    let cat = extenddb_storage_bigtable::catalog::Catalog::new(&ctx.client);
    let original_row = cat
        .get(&meta_key)
        .await
        .expect("read table_meta")
        .expect("table_meta exists");
    let mut corrupt_row = original_row.clone();
    corrupt_row
        .as_object_mut()
        .expect("table_meta object")
        .insert("status_transition_at".into(), serde_json::json!("soon"));
    cat.put(&meta_key, &corrupt_row)
        .await
        .expect("corrupt status_transition_at");

    let desc_err = ctx
        .engine
        .describe_table(
            &ctx.account_id,
            DescribeTableInput {
                table_name: table_name.clone(),
            },
        )
        .await
        .expect_err("corrupt status_transition_at must fail describe_table");
    assert!(
        matches!(&desc_err, StorageError::Internal(m) if m.starts_with("Parse status_transition_at:")),
        "unexpected describe_table error: {desc_err:?}"
    );

    let upd_input: extenddb_core::types::UpdateTableInput =
        serde_json::from_value(serde_json::json!({
            "TableName": table_name,
            "DeletionProtectionEnabled": true
        }))
        .expect("UpdateTableInput");
    let upd_err = ctx
        .engine
        .update_table(&ctx.account_id, upd_input)
        .await
        .expect_err("corrupt status_transition_at must fail update_table");
    assert!(
        matches!(&upd_err, StorageError::Internal(m) if m.starts_with("Parse status_transition_at:")),
        "unexpected update_table error: {upd_err:?}"
    );

    // Restore the original row so no corrupt catalog entry remains.
    cat.put(&meta_key, &original_row)
        .await
        .expect("restore table_meta");
}

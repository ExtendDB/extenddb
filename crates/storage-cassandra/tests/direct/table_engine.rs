// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Direct integration tests for TableEngine.
//!
//! Run with: cargo test -- --nocapture

#[cfg(test)]
mod tests {
    use extenddb_storage_cassandra::CassandraEngine;

    /// Tests table lifecycle operations.
    ///
    /// The test automatically provisions a test account and adjusts replication factors
    /// for single-node testing. No manual setup required beyond running Cassandra and
    /// `extenddb init --backend cassandra --keyspace-prefix extenddb_test`.
    #[tokio::test]
    async fn test_table_lifecycle() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        use crate::helpers::test_config;
        use extenddb_core::types::{
            AttributeDefinition, BillingMode, CreateTableInput, DeleteTableInput,
            DescribeTableInput, KeySchemaElement, KeyType, ListTablesInput, ScalarAttributeType,
        };
        use extenddb_storage::TableEngine;

        let config = test_config();
        let engine = CassandraEngine::new(&config, "us-east-1")
            .await
            .expect("Failed to create engine");

        let account_id = crate::helpers::test_account_id(&engine)
            .await
            .expect("Failed to get test account");
        let table_name = "DirectTestTable";

        println!("=== Testing Table Lifecycle ===");

        // Test create_table
        let create_input = CreateTableInput {
            vector_indexes: None,
            table_throughput_mode: None,
            table_name: table_name.to_string(),
            key_schema: vec![KeySchemaElement {
                attribute_name: "pk".to_string(),
                key_type: KeyType::Hash,
            }],
            attribute_definitions: vec![AttributeDefinition {
                attribute_name: "pk".to_string(),
                attribute_type: ScalarAttributeType::S,
            }],
            billing_mode: Some(BillingMode::PayPerRequest),
            global_secondary_indexes: None,
            local_secondary_indexes: None,
            provisioned_throughput: None,
            on_demand_throughput: None,
            sse_specification: None,
            stream_specification: None,
            tags: None,
            deletion_protection_enabled: None,
            table_class: None,
            warm_throughput: None,
        };

        engine
            .create_table(&account_id, create_input)
            .await
            .expect("create_table failed");

        // Test describe_table
        let describe_input = DescribeTableInput {
            table_name: table_name.to_string(),
        };
        let desc = engine
            .describe_table(&account_id, describe_input)
            .await
            .expect("describe_table failed");
        assert_eq!(desc.table_name, table_name);

        // Test list_tables
        let list_input = ListTablesInput {
            exclusive_start_table_name: None,
            limit: None,
        };
        let listed = engine
            .list_tables(&account_id, list_input)
            .await
            .expect("list_tables failed");
        assert!(
            listed.table_names.iter().any(|t| t == table_name),
            "created table missing from list_tables"
        );

        // Test delete_table
        let delete_input = DeleteTableInput {
            table_name: table_name.to_string(),
        };
        engine
            .delete_table(&account_id, delete_input)
            .await
            .expect("delete_table failed");

        // Verify deletion
        let describe_input = DescribeTableInput {
            table_name: table_name.to_string(),
        };
        assert!(
            engine
                .describe_table(&account_id, describe_input)
                .await
                .is_err(),
            "table still describable after deletion"
        );
    }

    /// Tests index_info_by_table_id against a table with a GSI.
    ///
    /// Uses the table_id path (the engine's hot path for index Query/Scan
    /// routing) because it doesn't require the table to be ACTIVE — in these
    /// direct tests there is no control-plane worker to transition the table
    /// out of CREATING, which index_info()-by-name would require via
    /// fetch_table_key_info. The by-name wrapper shares this logic and is
    /// covered by the Python integration suite (where tables are ACTIVE).
    #[tokio::test]
    async fn test_index_info() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        use crate::helpers::{TestTable, setup_engine};
        use extenddb_core::types::IndexType;
        use extenddb_storage::TableEngine;

        let engine = setup_engine().await;
        let table = TestTable::with_gsi(&engine, "IndexInfoTable", "StatusIndex", "status").await;

        // Known index resolves to its metadata.
        let info = engine
            .index_info_by_table_id(&table.key_info.table_id, "StatusIndex")
            .await
            .expect("index_info_by_table_id should succeed");
        assert_eq!(info.index_name, "StatusIndex");
        assert!(matches!(info.index_type, IndexType::Gsi));
        assert_eq!(info.key_schema[0].attribute_name, "status");

        // Unknown index returns an error (not the old "not yet implemented" stub).
        let missing = engine
            .index_info_by_table_id(&table.key_info.table_id, "NoSuchIndex")
            .await;
        assert!(missing.is_err(), "unknown index should return an error");
    }

    /// The UPDATING window checks every backend runs
    /// (`extenddb_storage::update_window_conformance`).
    #[tokio::test]
    async fn update_table_opens_one_window_for_changes_sent_together() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        use extenddb_storage::management_store::SettingsStore;
        let isolated = crate::helpers::isolated_engine("upd_window").await;
        let seed = serde_json::from_value(serde_json::json!({
            "TableName": "seed",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .expect("seed table");
        let account = crate::helpers::isolated_account(&isolated, seed).await;
        let settings = std::sync::Arc::new(isolated.settings());
        let set_delay = move |value: &'static str| -> futures::future::BoxFuture<'static, ()> {
            let settings = std::sync::Arc::clone(&settings);
            Box::pin(async move {
                settings
                    .set_setting("control_plane_delay_seconds", value)
                    .await
                    .expect("delay");
            })
        };
        extenddb_storage::update_window_conformance::run(
            &*isolated.engine,
            &account.key_info.account_id,
            "w",
            &set_delay,
        )
        .await;
    }

    /// #1606: a control-plane round whose schema agreement wait fails, as it
    /// fails while the live nodes disagree, moves no due CREATING table to
    /// ACTIVE and still removes a due DELETING table. The next round moves
    /// the CREATING table.
    #[cfg(feature = "test-hooks")]
    #[tokio::test]
    async fn a_round_whose_agreement_wait_fails_still_removes_deleting_tables() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        use crate::update_item_retry::table_input;
        use extenddb_core::types::{DescribeTableInput, TableStatus};
        use extenddb_storage::TableEngine;
        use extenddb_storage::error::StorageError;

        let isolated = crate::helpers::isolated_engine("cp_disagree").await;
        let engine = &isolated.engine;
        let account = crate::helpers::isolated_account(&isolated, table_input("creating")).await;
        let account_id = account.key_info.account_id.as_str();
        let deleting = engine
            .create_table(account_id, table_input("deleting"))
            .await
            .expect("CreateTable");
        crate::backup_engine::apply(
            engine,
            &format!(
                "UPDATE {}.tables SET table_status = 'DELETING', \
                 status_transition_at = toTimestamp(now()) \
                 WHERE account_id = ? AND table_name = ? IF table_id = ?",
                engine.catalog_keyspace()
            ),
            cdrs_tokio::query_values!(account_id, "deleting", deleting.table_id.as_str()),
        )
        .await;
        // Past the default delay of 0.25 s, so the CREATING table is due.
        tokio::time::sleep(std::time::Duration::from_millis(350)).await;

        extenddb_storage_cassandra::test_hooks::fail_control_plane_agreement(
            &isolated.config.keyspace_prefix,
        );
        let moved = engine
            .process_control_plane_transitions()
            .await
            .expect("the round whose agreement wait fails");
        assert_eq!(moved, [("deleting".to_owned(), "DELETING → deleted")]);
        let creating = crate::stream_disable::describe_table(engine, account_id, "creating").await;
        assert_eq!(creating.table_status, TableStatus::Creating);
        let deleted = engine
            .describe_table(
                account_id,
                DescribeTableInput {
                    table_name: "deleting".to_owned(),
                },
            )
            .await;
        assert!(
            matches!(deleted, Err(StorageError::TableNotFound(_))),
            "{deleted:?}"
        );

        let moved = engine
            .process_control_plane_transitions()
            .await
            .expect("the next round");
        assert_eq!(moved, [("creating".to_owned(), "CREATING → active")]);
    }

    /// An engine of its own with a control-plane delay of 0, so CreateTable
    /// moves a table to ACTIVE itself once the nodes agree, and the id of an
    /// account on it.
    #[cfg(feature = "test-hooks")]
    async fn engine_without_delay(tag: &str) -> (crate::helpers::IsolatedEngine, String) {
        use extenddb_storage::management_store::SettingsStore;
        let isolated = crate::helpers::isolated_engine(tag).await;
        isolated
            .settings()
            .set_setting("control_plane_delay_seconds", "0")
            .await
            .expect("delay");
        let seed = crate::update_item_retry::table_input("seed");
        let account = crate::helpers::isolated_account(&isolated, seed).await;
        (isolated, account.key_info.account_id)
    }

    /// Start CreateTable of `input` in a task, and wait until it is paused
    /// after its data table DDL, before its index tables' DDL and its
    /// schema agreement wait.
    #[cfg(feature = "test-hooks")]
    async fn create_table_paused(
        engine: &std::sync::Arc<CassandraEngine>,
        account_id: &str,
        input: extenddb_core::types::CreateTableInput,
    ) -> (
        std::sync::Arc<extenddb_storage_cassandra::test_hooks::Pause>,
        tokio::task::JoinHandle<
            Result<extenddb_core::types::TableDescription, extenddb_storage::error::StorageError>,
        >,
    ) {
        use extenddb_storage::TableEngine;
        let pause =
            extenddb_storage_cassandra::test_hooks::pause_create_table_before_agreement(account_id);
        let task = {
            let engine = std::sync::Arc::clone(engine);
            let account_id = account_id.to_owned();
            tokio::spawn(async move { engine.create_table(&account_id, input).await })
        };
        pause.reached().await;
        (pause, task)
    }

    /// #1606: a control-plane round while CreateTable is paused after its
    /// data table DDL, before its index tables' DDL and its schema agreement
    /// wait, then a round after CreateTable answers. The row is inserted
    /// CREATING and due 60 s past its deadline. A case dates it back so the
    /// first round finds it due, gives the table a GSI whose index table
    /// does not exist yet at that round, fails CreateTable's agreement wait,
    /// or fails its write to the row after the DDL. A round moves a due row
    /// only when its data table and index tables exist. With a delay of 0,
    /// CreateTable answers the row's status; with a delay, it answers
    /// CREATING, as DynamoDB does.
    #[cfg(feature = "test-hooks")]
    #[tokio::test]
    async fn create_table_and_a_round_during_it() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        use extenddb_core::types::TableStatus::{Active, Creating};
        use extenddb_storage::management_store::SettingsStore;
        use extenddb_storage_cassandra::test_hooks::{
            fail_control_plane_agreement, fail_creating_row_writes,
        };

        // What the test does while CreateTable is paused, the delay, whether
        // the first round moves the row, CreateTable's answer, and whether
        // a round after CreateTable moves the row.
        let cases = [
            ("nothing", "0", false, Active, false),
            ("due", "0", true, Active, false),
            ("due", "0.25", true, Creating, false),
            ("due, with a GSI", "0.25", false, Creating, true),
            ("no agreement", "0", false, Creating, true),
            ("write fails", "0.25", false, Creating, false),
        ];
        let (isolated, account_id) = engine_without_delay("cp_during").await;
        let engine = &isolated.engine;
        let status = async |name: &str| {
            crate::stream_disable::describe_table(engine, &account_id, name)
                .await
                .table_status
        };
        let moves = |name: &str, moved: bool| -> Vec<(String, &'static str)> {
            moved
                .then(|| (name.to_owned(), "CREATING → active"))
                .into_iter()
                .collect()
        };
        let active = |moved: bool| if moved { Active } else { Creating };
        for (i, (step, delay, first, answer, second)) in cases.into_iter().enumerate() {
            let name = format!("t{i}");
            let case = format!("{step}, delay {delay}");
            isolated
                .settings()
                .set_setting("control_plane_delay_seconds", delay)
                .await
                .expect("delay");
            let input = if step.ends_with("GSI") {
                crate::index_delay_reads::table_input(&name, true, false)
            } else {
                crate::update_item_retry::table_input(&name)
            };
            let (pause, created) = create_table_paused(engine, &account_id, input).await;
            if step.starts_with("due") {
                let table_id = crate::stream_disable::describe_table(engine, &account_id, &name)
                    .await
                    .table_id;
                crate::backup_engine::apply(
                    engine,
                    &format!(
                        "UPDATE {}.tables SET status_transition_at = toTimestamp(now()) \
                         WHERE account_id = ? AND table_name = ? IF table_id = ?",
                        engine.catalog_keyspace()
                    ),
                    cdrs_tokio::query_values!(
                        account_id.as_str(),
                        name.as_str(),
                        table_id.as_str()
                    ),
                )
                .await;
            }
            let moved = engine.process_control_plane_transitions().await;
            assert_eq!(moved.expect("first round"), moves(&name, first), "{case}");
            assert_eq!(status(&name).await, active(first), "{case}: during");
            if step == "no agreement" {
                fail_control_plane_agreement(&isolated.config.keyspace_prefix);
            } else if step == "write fails" {
                fail_creating_row_writes(&account_id, 1);
            }
            pause.release();
            let created = created.await.expect("join").expect("CreateTable");
            assert_eq!(created.table_status, answer, "{case}: CreateTable");
            let moved_before = first || answer == Active;
            assert_eq!(status(&name).await, active(moved_before), "{case}: after");
            // CreateTable makes the row due at its deadline, the delay after
            // CreateTable started. Wait past it, so that the round finds the
            // row due also when CreateTable took less time than the delay.
            let delay_seconds: f64 = delay.parse().expect("delay");
            tokio::time::sleep(std::time::Duration::from_secs_f64(delay_seconds)).await;
            let moved = engine.process_control_plane_transitions().await;
            assert_eq!(moved.expect("second round"), moves(&name, second), "{case}");
            let after = active(moved_before || second);
            assert_eq!(status(&name).await, after, "{case}: after the round");
        }
    }

    /// #1606: two control-plane rounds at once, as on two servers, both
    /// read a due CREATING table, and only the round whose write applied
    /// records the move.
    #[cfg(feature = "test-hooks")]
    #[tokio::test]
    async fn two_rounds_at_once_record_one_move() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let isolated = crate::helpers::isolated_engine("cp_twice").await;
        let engine = &isolated.engine;
        let seed = crate::update_item_retry::table_input("t");
        crate::helpers::isolated_account(&isolated, seed).await;
        // Past the default delay of 0.25 s, so the table is due.
        tokio::time::sleep(std::time::Duration::from_millis(350)).await;
        let (first, second) = tokio::join!(
            engine.process_control_plane_transitions(),
            engine.process_control_plane_transitions()
        );
        let mut moved = first.expect("first round");
        moved.extend(second.expect("second round"));
        assert_eq!(moved, [("t".to_owned(), "CREATING → active")]);
    }

    /// #1606: CreateTable conditions its write after the DDL on its table
    /// id. A CreateTable paused there while its table is deleted and created
    /// again leaves the row of the later table as it was.
    #[cfg(feature = "test-hooks")]
    #[tokio::test]
    async fn create_table_leaves_a_later_table_of_its_name_unchanged() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        use extenddb_core::types::{DeleteTableInput, TableStatus};
        use extenddb_storage::TableEngine;

        let (isolated, account_id) = engine_without_delay("cp_later").await;
        let engine = &isolated.engine;
        let input = || crate::update_item_retry::table_input("t");
        let (first_pause, first) = create_table_paused(engine, &account_id, input()).await;
        // The storage engine deletes a CREATING table (#603). #1329 refuses
        // that in the request layer and leaves this delete path as it is.
        engine
            .delete_table(
                &account_id,
                DeleteTableInput {
                    table_name: "t".to_owned(),
                },
            )
            .await
            .expect("DeleteTable");
        let (second_pause, second) = create_table_paused(engine, &account_id, input()).await;
        let later = crate::stream_disable::describe_table(engine, &account_id, "t").await;
        first_pause.release();
        let first = first.await.expect("join").expect("the first CreateTable");
        let after = crate::stream_disable::describe_table(engine, &account_id, "t").await;
        assert_eq!(
            (after.table_id.as_str(), after.table_status),
            (later.table_id.as_str(), later.table_status),
            "the first CreateTable wrote to the row of the later table"
        );
        assert_eq!(first.table_status, TableStatus::Creating);
        second_pause.release();
        let second = second.await.expect("join").expect("the second CreateTable");
        assert_eq!(
            (second.table_id, second.table_status),
            (later.table_id, TableStatus::Active)
        );
    }

    /// A read that times out after the request wrote answers 500, because
    /// the request can have applied. DeleteTable reads the TTL buckets after
    /// it dropped the data table. ImportTable reads the key schema of its new
    /// table, and the item before it writes the first one. A test hook lets
    /// `after` reads of the named table answer and times out the next one.
    #[cfg(feature = "test-hooks")]
    #[tokio::test]
    async fn test_a_read_after_the_request_wrote_answers_internal() {
        use extenddb_core::types::DeleteTableInput;
        use extenddb_storage::TableEngine;
        use extenddb_storage_cassandra::test_hooks::time_out_reads;

        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let (isolated, account) = engine_without_delay("readafterwrite").await;
        let engine = &isolated.engine;
        let (catalog, data) = (engine.catalog_keyspace(), engine.account_keyspace(&account));
        for (request, hooked, after) in [
            ("DeleteTable", format!("{data}.ttl_expiration_buckets"), 0),
            ("ImportTable", format!("{data}.items_"), 0),
            // After the table list of the quota check and the read of
            // DescribeTable in the wait for ACTIVE.
            ("ImportTableKeys", format!("{catalog}.tables"), 2),
        ] {
            if request == "DeleteTable" {
                let input = crate::update_item_retry::table_input(request);
                engine
                    .create_table(&account, input)
                    .await
                    .expect("CreateTable");
            }
            time_out_reads(&hooked, after, 1);
            let answer = if request == "DeleteTable" {
                let input = DeleteTableInput {
                    table_name: request.to_owned(),
                };
                format!("{:?}", engine.delete_table(&account, input).await.map(drop))
            } else {
                format!("{:?}", import(engine, &account, request).await.map(drop))
            };
            time_out_reads(&hooked, 0, 0);
            assert!(answer.starts_with("Err(Internal"), "{request}: {answer}");
        }
    }

    /// ImportTable of a table `name` keyed as `table_input` keys it, from a
    /// file of one item, through the engine's handler on `engine`.
    #[cfg(feature = "test-hooks")]
    async fn import(
        engine: &std::sync::Arc<CassandraEngine>,
        account: &str,
        name: &str,
    ) -> Result<serde_json::Value, extenddb_core::error::DynamoDbError> {
        use std::sync::Arc;
        let dir = tempfile::TempDir::new().expect("a directory");
        let root = dir.path().canonicalize().expect("a canonical path");
        std::fs::create_dir_all(root.join(account)).expect("the account's directory");
        let file = root.join(account).join("items.json");
        std::fs::write(&file, r#"{"Item": {"id": {"S": "a"}}}"#).expect("the file");
        let storage: Arc<CassandraEngine> = Arc::clone(engine);
        let ctx = extenddb_engine::OperationContext {
            storage,
            backup: Arc::new(extenddb_engine::BackupRuntime::new(1)),
            limits: Arc::new(extenddb_core::limits::LimitsConfig::default()),
            region: Arc::from("us-east-1"),
            account_id: Arc::from(account),
            import_paths: Arc::from(vec![Arc::new(root)]),
            export_paths: Arc::from(Vec::new()),
            authorized_key_info: extenddb_engine::AuthorizedKeyInfo::new(),
            auth_cache: Default::default(),
            table_key_info_lookup: None,
            item_authorizer: None,
        };
        let body = serde_json::json!({
            "FileSource": {"Path": file.display().to_string()},
            "InputFormat": "DYNAMODB_JSON",
            "TableCreationParameters": {
                "TableName": name,
                "KeySchema": [{"AttributeName": "id", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "id", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST"
            }
        });
        extenddb_engine::handle_import_table(body, &ctx).await
    }

    /// An index ProvisionedThroughput Update whose index is deleted after the
    /// request's reads and before its first write answers IndexNotFound and
    /// writes nothing: the table keeps its units and the index stays deleted.
    /// An unconditional write of the units made a row with no `index_type`
    /// or `index_status`, which every later DescribeTable failed to read.
    #[cfg(feature = "test-hooks")]
    #[tokio::test]
    async fn an_index_deleted_before_its_units_are_written_stays_deleted() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        use extenddb_core::types::{DescribeTableInput, TableStatus};
        use extenddb_storage::TableEngine;
        use extenddb_storage::error::StorageError;
        use extenddb_storage::management_store::SettingsStore;
        use std::time::Duration;

        fn update_input(members: serde_json::Value) -> extenddb_core::types::UpdateTableInput {
            let mut body = serde_json::json!({ "TableName": "t" });
            body.as_object_mut()
                .expect("object")
                .extend(members.as_object().expect("members").clone());
            serde_json::from_value(body).expect("UpdateTable input")
        }

        let isolated = crate::helpers::isolated_engine("idx_units").await;
        isolated
            .settings()
            .set_setting("control_plane_delay_seconds", "0")
            .await
            .expect("delay");
        let table = serde_json::from_value(serde_json::json!({
            "TableName": "t",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "gk", "AttributeType": "S"}
            ],
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
            "GlobalSecondaryIndexes": [{
                "IndexName": "gup",
                "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
                "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
            }]
        }))
        .expect("CreateTable input");
        let account = crate::helpers::isolated_account(&isolated, table).await;
        let engine = std::sync::Arc::clone(&isolated.engine);
        let account_id = account.key_info.account_id.clone();
        let describe = || {
            engine.describe_table(
                &account_id,
                DescribeTableInput {
                    table_name: "t".to_owned(),
                },
            )
        };
        for _ in 0..100 {
            if describe().await.expect("describe").table_status == TableStatus::Active {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        let pause = extenddb_storage_cassandra::test_hooks::pause_before_index_units(
            &account.key_info.table_id,
        );
        let racing = tokio::spawn({
            let engine = std::sync::Arc::clone(&engine);
            let account_id = account_id.clone();
            async move {
                engine
                    .update_table(
                        &account_id,
                        update_input(serde_json::json!({
                            "ProvisionedThroughput":
                                {"ReadCapacityUnits": 7, "WriteCapacityUnits": 5},
                            "GlobalSecondaryIndexUpdates": [{"Update": {
                                "IndexName": "gup",
                                "ProvisionedThroughput":
                                    {"ReadCapacityUnits": 9, "WriteCapacityUnits": 9}
                            }}]
                        })),
                    )
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(30), pause.reached())
            .await
            .expect("the Update reaches its first write");
        engine
            .update_table(
                &account_id,
                update_input(serde_json::json!({
                    "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "gup"}}]
                })),
            )
            .await
            .expect("delete gup");
        pause.release();
        let refused = tokio::time::timeout(Duration::from_secs(30), racing)
            .await
            .expect("the Update answers")
            .expect("update task");
        assert!(
            matches!(&refused, Err(StorageError::IndexNotFound(name)) if name == "gup"),
            "{refused:?}"
        );
        let desc = describe().await.expect("the table is still readable");
        assert_eq!(desc.provisioned_throughput.read_capacity_units, 5);
        assert!(
            desc.global_secondary_indexes.unwrap_or_default().is_empty(),
            "gup stays deleted"
        );
    }

    /// A table `t` at 5/5 with the GSIs `names`, each at 5/5, on an engine
    /// of its own with a control-plane delay of 0, once it is ACTIVE.
    #[cfg(feature = "test-hooks")]
    async fn indexed_table(
        tag: &str,
        names: &[&str],
    ) -> (
        crate::helpers::IsolatedEngine,
        std::sync::Arc<extenddb_storage_cassandra::CassandraEngine>,
        String,
        String,
    ) {
        use extenddb_core::types::{DescribeTableInput, TableStatus};
        use extenddb_storage::TableEngine;
        use extenddb_storage::management_store::SettingsStore;
        let isolated = crate::helpers::isolated_engine(tag).await;
        isolated
            .settings()
            .set_setting("control_plane_delay_seconds", "0")
            .await
            .expect("delay");
        let indexes: Vec<serde_json::Value> = names
            .iter()
            .map(|name| {
                serde_json::json!({
                    "IndexName": name,
                    "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"},
                    "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
                })
            })
            .collect();
        let table = serde_json::from_value(serde_json::json!({
            "TableName": "t",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "gk", "AttributeType": "S"}
            ],
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
            "GlobalSecondaryIndexes": indexes
        }))
        .expect("CreateTable input");
        let account = crate::helpers::isolated_account(&isolated, table).await;
        let engine = std::sync::Arc::clone(&isolated.engine);
        let account_id = account.key_info.account_id.clone();
        for _ in 0..100 {
            let desc = engine
                .describe_table(
                    &account_id,
                    DescribeTableInput {
                        table_name: "t".to_owned(),
                    },
                )
                .await
                .expect("describe");
            if desc.table_status == TableStatus::Active {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        let table_id = account.key_info.table_id.clone();
        (isolated, engine, account_id, table_id)
    }

    /// `t`'s read and write units, and each GSI's, by name.
    #[cfg(feature = "test-hooks")]
    async fn units_of(
        engine: &extenddb_storage_cassandra::CassandraEngine,
        account_id: &str,
    ) -> ((i64, i64), Vec<(String, i64, i64)>) {
        use extenddb_storage::TableEngine;
        let desc = engine
            .describe_table(
                account_id,
                extenddb_core::types::DescribeTableInput {
                    table_name: "t".to_owned(),
                },
            )
            .await
            .expect("the table is readable");
        let table = (
            desc.provisioned_throughput.read_capacity_units,
            desc.provisioned_throughput.write_capacity_units,
        );
        let indexes = desc
            .global_secondary_indexes
            .unwrap_or_default()
            .into_iter()
            .map(|g| {
                let pt = g.provisioned_throughput.unwrap_or_default();
                (
                    g.index_name,
                    pt.read_capacity_units,
                    pt.write_capacity_units,
                )
            })
            .collect();
        (table, indexes)
    }

    #[cfg(feature = "test-hooks")]
    fn update_of(members: serde_json::Value) -> extenddb_core::types::UpdateTableInput {
        let mut body = serde_json::json!({ "TableName": "t" });
        body.as_object_mut()
            .expect("object")
            .extend(members.as_object().expect("members").clone());
        serde_json::from_value(body).expect("UpdateTable input")
    }

    /// An Update of two indexes whose second index is deleted after the
    /// request's reads answers IndexNotFound and writes the units of neither.
    #[cfg(feature = "test-hooks")]
    #[tokio::test]
    async fn an_update_of_two_indexes_writes_neither_when_one_is_deleted() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        use extenddb_storage::TableEngine;
        use extenddb_storage::error::StorageError;
        use std::time::Duration;
        let (_isolated, engine, account_id, table_id) =
            indexed_table("idx_units_two", &["gup", "gtwo"]).await;
        let pause = extenddb_storage_cassandra::test_hooks::pause_before_index_units(&table_id);
        let nine = serde_json::json!({"ReadCapacityUnits": 9, "WriteCapacityUnits": 9});
        let racing = tokio::spawn({
            let engine = std::sync::Arc::clone(&engine);
            let account_id = account_id.clone();
            let input = update_of(serde_json::json!({"GlobalSecondaryIndexUpdates": [
                {"Update": {"IndexName": "gup", "ProvisionedThroughput": nine}},
                {"Update": {"IndexName": "gtwo", "ProvisionedThroughput": nine}}
            ]}));
            async move { engine.update_table(&account_id, input).await }
        });
        tokio::time::timeout(Duration::from_secs(30), pause.reached())
            .await
            .expect("the Update reaches its first write");
        engine
            .update_table(
                &account_id,
                update_of(serde_json::json!({
                    "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "gtwo"}}]
                })),
            )
            .await
            .expect("delete gtwo");
        pause.release();
        let refused = tokio::time::timeout(Duration::from_secs(30), racing)
            .await
            .expect("the Update answers")
            .expect("update task");
        assert!(
            matches!(&refused, Err(StorageError::IndexNotFound(name)) if name == "gtwo"),
            "{refused:?}"
        );
        let (table, indexes) = units_of(&engine, &account_id).await;
        assert_eq!(table, (5, 5));
        assert_eq!(indexes, [("gup".to_owned(), 5, 5)], "gup keeps its units");
    }

    /// An index Delete whose write is timestamped before an index units
    /// Update commits, and reaches Cassandra after that commit, removes the
    /// whole row. A coordinator timestamps a write when it takes it, so two
    /// requests in flight together can land this way, and a coordinator
    /// whose clock is behind gives the same order. A plain DELETE then
    /// removed every column older than its timestamp and kept the units the
    /// Update's Paxos commit wrote: a row with no `index_type` or
    /// `index_status`, which the Delete and every later DescribeTable failed
    /// to read. A test hook takes the Delete's timestamp and holds the write
    /// while the Update runs. The Delete that lands before the Update's
    /// write is `an_index_deleted_before_its_units_are_written_stays_deleted`.
    #[cfg(feature = "test-hooks")]
    #[tokio::test]
    async fn an_index_delete_timestamped_before_a_units_update_removes_the_row() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        use cdrs_tokio::types::IntoRustByName;
        use extenddb_storage::TableEngine;
        use extenddb_storage::error::StorageError;
        use std::time::Duration;
        let (_isolated, engine, account_id, table_id) =
            indexed_table("idx_units_del", &["gup"]).await;
        let pause = extenddb_storage_cassandra::test_hooks::pause_before_index_rows(&table_id);
        let deleting = tokio::spawn({
            let engine = std::sync::Arc::clone(&engine);
            let account_id = account_id.clone();
            let input = update_of(serde_json::json!({
                "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "gup"}}]
            }));
            async move { engine.update_table(&account_id, input).await }
        });
        tokio::time::timeout(Duration::from_secs(30), pause.reached())
            .await
            .expect("the Delete reaches its write");
        let nine = serde_json::json!({"ReadCapacityUnits": 9, "WriteCapacityUnits": 9});
        engine
            .update_table(
                &account_id,
                update_of(serde_json::json!({"GlobalSecondaryIndexUpdates": [
                    {"Update": {"IndexName": "gup", "ProvisionedThroughput": nine}}
                ]})),
            )
            .await
            .expect("the Update commits first");
        pause.release();
        let deleted = tokio::time::timeout(Duration::from_secs(30), deleting)
            .await
            .expect("the Delete answers")
            .expect("delete task");
        let rows = extenddb_storage_cassandra::cassandra_util::query_rows::<StorageError>(
            &engine.session_arc(),
            &format!(
                "SELECT index_name, index_type, index_status, provisioned_throughput \
                 FROM {}.indexes WHERE table_id = ?",
                engine.catalog_keyspace()
            ),
            cdrs_tokio::query_values!(table_id.as_str()),
            "index rows",
        )
        .await
        .expect("read the index rows");
        let left: Vec<[Option<String>; 4]> = rows
            .iter()
            .map(|row| {
                [
                    "index_name",
                    "index_type",
                    "index_status",
                    "provisioned_throughput",
                ]
                .map(|column| row.get_by_name(column).ok().flatten())
            })
            .collect();
        assert!(left.is_empty(), "index rows left: {left:?}");
        let (table, indexes) = units_of(&engine, &account_id).await;
        assert_eq!((table, indexes), ((5, 5), Vec::new()));
        deleted.expect("the Delete answers the table");
    }

    /// An Update of the table's and an index's units whose tables row write
    /// does not apply, because another UpdateTable changed the table's units
    /// after the request read them, puts the index's units back: the refused
    /// request writes nothing.
    #[cfg(feature = "test-hooks")]
    #[tokio::test]
    async fn an_update_refused_at_its_table_write_puts_the_index_units_back() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        use extenddb_storage::TableEngine;
        use std::time::Duration;
        let (_isolated, engine, account_id, _table_id) =
            indexed_table("idx_units_back", &["gup"]).await;
        let pause =
            extenddb_storage_cassandra::test_hooks::pause_before_update_table_write(&account_id);
        let racing = tokio::spawn({
            let engine = std::sync::Arc::clone(&engine);
            let account_id = account_id.clone();
            let input = update_of(serde_json::json!({
                "ProvisionedThroughput": {"ReadCapacityUnits": 7, "WriteCapacityUnits": 5},
                "GlobalSecondaryIndexUpdates": [{"Update": {"IndexName": "gup",
                    "ProvisionedThroughput": {"ReadCapacityUnits": 9, "WriteCapacityUnits": 9}}}]
            }));
            async move { engine.update_table(&account_id, input).await }
        });
        tokio::time::timeout(Duration::from_secs(30), pause.reached())
            .await
            .expect("the Update reaches its tables row write");
        assert_eq!(
            units_of(&engine, &account_id).await.1,
            [("gup".to_owned(), 9, 9)],
            "the units are written before the tables row"
        );
        engine
            .update_table(
                &account_id,
                update_of(serde_json::json!({
                    "ProvisionedThroughput": {"ReadCapacityUnits": 8, "WriteCapacityUnits": 8}
                })),
            )
            .await
            .expect("another UpdateTable changes the table's units");
        pause.release();
        let refused = tokio::time::timeout(Duration::from_secs(30), racing)
            .await
            .expect("the Update answers")
            .expect("update task");
        assert!(refused.is_err(), "{refused:?}");
        let (table, indexes) = units_of(&engine, &account_id).await;
        assert_eq!(table, (8, 8), "the other UpdateTable's units");
        assert_eq!(
            indexes,
            [("gup".to_owned(), 5, 5)],
            "gup's units are put back"
        );
    }

    /// The known gap of ADR-0021 for index units: an Update writes the units
    /// of its indexes before the tables row, and only the running request
    /// puts them back when a later step fails. A request that stops between
    /// the two writes, as its process stopping ends it, leaves the index at
    /// the new units and the table as it was, and nothing finishes or
    /// reverts the change. This test asserts that state, and changes when
    /// the gap is closed.
    #[cfg(feature = "test-hooks")]
    #[tokio::test]
    async fn known_gap_an_update_stopped_before_its_table_write_keeps_the_index_units() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        use extenddb_core::types::{DescribeTableInput, TableStatus};
        use extenddb_storage::TableEngine;
        use std::time::Duration;
        let (_isolated, engine, account_id, _table_id) =
            indexed_table("idx_units_stop", &["gup"]).await;
        let pause =
            extenddb_storage_cassandra::test_hooks::pause_before_update_table_write(&account_id);
        let stopped = tokio::spawn({
            let engine = std::sync::Arc::clone(&engine);
            let account_id = account_id.clone();
            let input = update_of(serde_json::json!({
                "ProvisionedThroughput": {"ReadCapacityUnits": 7, "WriteCapacityUnits": 5},
                "GlobalSecondaryIndexUpdates": [{"Update": {"IndexName": "gup",
                    "ProvisionedThroughput": {"ReadCapacityUnits": 9, "WriteCapacityUnits": 9}}}]
            }));
            async move { engine.update_table(&account_id, input).await }
        });
        tokio::time::timeout(Duration::from_secs(30), pause.reached())
            .await
            .expect("the Update reaches its tables row write");
        stopped.abort();
        let stop = stopped.await.expect_err("the Update is stopped");
        assert!(stop.is_cancelled(), "{stop:?}");
        assert_eq!(
            units_of(&engine, &account_id).await,
            ((5, 5), vec![("gup".to_owned(), 9, 9)]),
            "the index keeps the new units and the table the old ones"
        );
        let desc = engine
            .describe_table(
                &account_id,
                DescribeTableInput {
                    table_name: "t".to_owned(),
                },
            )
            .await
            .expect("describe");
        assert_eq!(desc.table_status, TableStatus::Active);
    }
}

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

#![allow(dead_code)]

//! Shared test helpers.

use extenddb_core::types::{
    AttributeDefinition, Item, KeySchemaElement, KeyType, ScalarAttributeType, TableKeyInfo,
};
use extenddb_storage::{ReadOptions, TableEngine};
use extenddb_storage_cassandra::{
    CassandraCatalogStore, CassandraEngine, CassandraSession, CassandraStorageConfig,
};
use std::io::Write as _;
use std::sync::Arc;

/// The result of the migration run `run` for a test's setup, run again
/// while it stops on a request that got no answer within its bound, up to
/// three runs (#1600). The runner bounds each request it sends: a schema
/// statement, which waits behind every other schema change on its node
/// (`LOCKED_DDL_TIMEOUT`), a code body's store call, and the wait for
/// schema agreement after a schema statement. With the tests of a binary
/// running at once, one can take longer than its bound, and the runner then
/// stops on it; a deployment runs it again. A run applies only what an
/// earlier run did not commit.
pub async fn rerun_migration<F, Fut>(
    mut run: F,
) -> Result<extenddb_storage::migrations::RunReport, extenddb_storage::migrations::MigrationError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<
            Output = Result<
                extenddb_storage::migrations::RunReport,
                extenddb_storage::migrations::MigrationError,
            >,
        >,
{
    use extenddb_storage::migrations::MigrationError;
    fn no_answer(error: &MigrationError) -> bool {
        match error {
            MigrationError::Stopped { error, .. } => no_answer(error),
            MigrationError::Store(text) => {
                text.contains("no answer within") || text.contains("did not answer within")
            }
            _ => false,
        }
    }
    let mut attempt = 1;
    loop {
        match run().await {
            Err(error) if attempt < 3 && no_answer(&error) => attempt += 1,
            other => return other,
        }
    }
}

/// `migrate_catalog_keyspace` of `<prefix>_catalog` for a test's setup,
/// through [`rerun_migration`].
pub async fn migrate_catalog(
    session: Arc<CassandraSession>,
    prefix: &str,
    timeout: std::time::Duration,
) -> Result<extenddb_storage::migrations::RunReport, extenddb_storage::migrations::MigrationError> {
    rerun_migration(|| {
        extenddb_storage_cassandra::migrations::migrate_catalog_keyspace(
            session.clone(),
            prefix,
            "test",
            timeout,
        )
    })
    .await
}

/// [`migrate_catalog`] of the test catalog that [`setup_engine`] and
/// [`ensure_test_account`] share, one run at a time in this process. A run
/// holds the catalog's migration lock until it ends, and another run waits
/// at most 120 s for the lock. On a fresh node the first run applies every
/// migration. On a slow node that run took longer than 120 s, and the tests
/// that started beside it failed when their wait ran out (#3175). With the
/// mutex, a test of this binary asks for the lock only after the run before
/// it ends. The 120 s wait then applies only to a run of another process. A
/// test waits for the mutex until every run that asked for it earlier ends.
/// The runner bounds each run: each request has a timeout. A run that makes
/// no progress for 30 s stops renewing its lease, and it stops when the
/// lease ends.
async fn migrate_test_catalog(
    engine: &CassandraEngine,
) -> Result<extenddb_storage::migrations::RunReport, extenddb_storage::migrations::MigrationError> {
    static RUNS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _serialized = RUNS.lock().await;
    migrate_catalog(
        engine.session_arc(),
        &test_config().keyspace_prefix,
        std::time::Duration::from_secs(120),
    )
    .await
}

/// `migrate_account` of the account keyspace `keyspace` for a test's setup,
/// through [`rerun_migration`].
pub async fn migrate_account(
    session: Arc<CassandraSession>,
    prefix: &str,
    keyspace: &str,
) -> Result<extenddb_storage::migrations::RunReport, extenddb_storage::migrations::MigrationError> {
    rerun_migration(|| {
        extenddb_storage_cassandra::migrations::migrate_account(
            session.clone(),
            prefix,
            keyspace,
            "test",
        )
    })
    .await
}

/// The answer to `statement`, sent again while Cassandra answers it with a
/// read or a write timeout, up to five sends. For a setup statement on a
/// loaded node. Only for statements that give the same result when they
/// run twice.
pub async fn retry_timeouts<T, F, Fut>(mut statement: F) -> Result<T, cdrs_tokio::error::Error>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, cdrs_tokio::error::Error>>,
{
    use cdrs_tokio::frame::message_error::ErrorType;
    let mut send = 1;
    loop {
        match statement().await {
            Err(cdrs_tokio::error::Error::Server { body, .. })
                if send < 5
                    && matches!(
                        body.ty,
                        ErrorType::ReadTimeout(_) | ErrorType::WriteTimeout(_)
                    ) =>
            {
                eprintln!("send {send} timed out ({}); sending it again", body.message);
                tokio::time::sleep(std::time::Duration::from_millis(200 * send)).await;
                send += 1;
            }
            other => return other,
        }
    }
}

/// The bound on one keyspace drop of [`drop_keyspaces`]. A drop that fails
/// leaves its keyspace on the node. A drop that takes longer may leave it:
/// the node can still apply it after the bound.
const DROP_BOUND: std::time::Duration = std::time::Duration::from_secs(60);

/// A request to the thread that drops keyspaces: the keyspaces, and the
/// channel it answers on once it has sent their drops.
type DropRequest = (Vec<String>, std::sync::mpsc::Sender<()>);

/// Drop `keyspaces`, and return once each drop has finished, failed or run
/// past [`DROP_BOUND`]. The guards below call it when a test ends. A `Drop`
/// cannot await and the test's runtime may be shutting down, so the drops
/// run on one thread of the process with its own runtime and session.
///
/// Every keyspace a test leaves behind stays on the node for the rest of
/// the CI job: each one holds heap on the node, and a node whose heap fills
/// stops for tens of seconds in garbage collection, so that the setup of
/// later tests gets no answer (#1872, #1599, #2268).
pub fn drop_keyspaces(keyspaces: Vec<String>) {
    static DROPPER: std::sync::OnceLock<tokio::sync::mpsc::UnboundedSender<DropRequest>> =
        std::sync::OnceLock::new();
    if keyspaces.is_empty() {
        return;
    }
    let dropper = DROPPER.get_or_init(|| {
        let (requests, mut received) = tokio::sync::mpsc::unbounded_channel::<DropRequest>();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime for the keyspace drops");
            runtime.block_on(async move {
                let mut session = None;
                while let Some((keyspaces, sent)) = received.recv().await {
                    // `create_session` gives up after 10 s; the next request
                    // tries again.
                    if session.is_none() {
                        session = CassandraEngine::create_session(&test_config()).await.ok();
                    }
                    for keyspace in keyspaces {
                        let dropped = match &session {
                            Some(session) => {
                                let cql = format!("DROP KEYSPACE IF EXISTS {keyspace}");
                                let sent = tokio::time::timeout(DROP_BOUND, session.query(cql));
                                matches!(sent.await, Ok(Ok(_)))
                            }
                            None => false,
                        };
                        if !dropped {
                            // Not eprintln!: this thread starts inside the
                            // first test that drops, and libtest captures
                            // that test's output, so later lines would be lost.
                            let _ = writeln!(std::io::stderr(), "keyspace {keyspace} may be left");
                        }
                    }
                    let _ = sent.send(());
                }
            });
        });
        requests
    });
    let (sent, answer) = std::sync::mpsc::channel();
    if dropper.send((keyspaces, sent)).is_ok() {
        // An error means the thread has gone, and with it the request.
        let _ = answer.recv();
    }
}

/// Drops its keyspaces when the test holding it ends.
pub struct DropKeyspacesOnDrop(pub Vec<String>);

impl Drop for DropKeyspacesOnDrop {
    fn drop(&mut self) {
        drop_keyspaces(std::mem::take(&mut self.0));
    }
}
/// The node the tests use: `EXTENDDB_TEST_CASSANDRA_CONTACT_POINT`, else
/// 127.0.0.1:9042, the port CI's service container publishes.
pub fn test_contact_point() -> String {
    std::env::var("EXTENDDB_TEST_CASSANDRA_CONTACT_POINT")
        .unwrap_or_else(|_| "127.0.0.1:9042".to_string())
}

/// The replication factor of the catalog and account keyspaces the tests
/// create: `EXTENDDB_TEST_CASSANDRA_REPLICATION_FACTOR`, else 1.
pub fn test_replication_factor() -> u32 {
    std::env::var("EXTENDDB_TEST_CASSANDRA_REPLICATION_FACTOR").map_or(1, |rf| {
        rf.parse::<std::num::NonZeroU32>()
            .expect("EXTENDDB_TEST_CASSANDRA_REPLICATION_FACTOR is a positive integer")
            .get()
    })
}

/// Returns a standard test configuration for Cassandra.
pub fn test_config() -> CassandraStorageConfig {
    let mut config = CassandraStorageConfig {
        contact_points: vec![test_contact_point()],
        username: Some("cassandra".to_string()),
        password: Some("cassandra".to_string()),
        keyspace_prefix: "extenddb_ttl_test".to_string(),
        datacenter: "datacenter1".to_string(),
        replication_factor: test_replication_factor(),
        max_connections: 5,
        tls: None,
        cached_connection_string: None,
        instance_id: None,
    };
    config.ensure_cached_connection_string();
    config
}

/// Generates a unique test identifier.
pub fn unique_test_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

/// Generates a unique test account ID (12-digit format).
pub fn unique_test_account() -> String {
    format!("{:012}", rand::random::<u64>() % 1_000_000_000_000)
}

/// [`unique_test_account`] for a test that creates the account itself, with
/// `create_account` or [`ensure_test_account`], and a guard that drops the
/// account's keyspace on the shared test prefix when the test ends.
pub fn unique_dropped_test_account() -> (String, DropKeyspacesOnDrop) {
    let account_id = unique_test_account();
    let keyspace = format!("{}_account_{account_id}", test_config().keyspace_prefix);
    (account_id, DropKeyspacesOnDrop(vec![keyspace]))
}

/// Ensures account exists in catalog and creates keyspace.
pub async fn ensure_test_account(
    engine: &CassandraEngine,
    account_id: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let account_keyspace = format!("extenddb_ttl_test_account_{}", account_id);
    let catalog_keyspace = "extenddb_ttl_test_catalog";

    // Create and migrate the catalog keyspace if it doesn't exist yet.
    if !engine.keyspace_exists(catalog_keyspace).await? {
        engine.create_keyspace(catalog_keyspace).await?;
    }
    ensure_keyspace_rf(engine, catalog_keyspace).await?;
    // Always run the migrations: the runner applies only what is missing.
    migrate_test_catalog(engine)
        .await
        .map_err(|e| format!("Failed to run catalog migrations: {e}"))?;

    if !engine.keyspace_exists(&account_keyspace).await? {
        engine.create_keyspace(&account_keyspace).await?;
        ensure_keyspace_rf(engine, &account_keyspace).await?;
    } else {
        ensure_keyspace_rf(engine, &account_keyspace).await?;
    }
    // Always run the migrations: the runner applies only what is missing.
    migrate_account(engine.session_arc(), "extenddb_ttl_test", &account_keyspace)
        .await
        .map_err(|e| format!("Failed to run migrations: {e}"))?;

    let query = format!(
        "INSERT INTO {}.accounts (account_id, account_name, created_at) VALUES (?, ?, toTimestamp(now())) IF NOT EXISTS",
        catalog_keyspace
    );
    let _ = engine
        .session_arc()
        .query_with_values(
            &query,
            cdrs_tokio::query_values!(account_id, "Test Account"),
        )
        .await;

    Ok(())
}

/// RAII wrapper for test accounts - drops keyspace on cleanup.
pub struct TestAccount {
    session: Arc<CassandraSession>,
    keyspace_prefix: String,
    pub account_id: String,
}

impl TestAccount {
    pub async fn new(engine: &CassandraEngine, keyspace_prefix: &str) -> Self {
        let account_id = unique_test_account();
        ensure_test_account(engine, &account_id).await.unwrap();
        Self {
            session: engine.session_arc(),
            keyspace_prefix: keyspace_prefix.to_string(),
            account_id,
        }
    }
}

impl Drop for TestAccount {
    fn drop(&mut self) {
        let keyspace = format!("{}_account_{}", self.keyspace_prefix, self.account_id);
        drop_keyspaces(vec![keyspace]);
    }
}

/// RAII wrapper for test tables - deletes table on cleanup.
pub struct TestTable {
    session: Arc<CassandraSession>,
    owns_keyspace: bool,
    pub key_info: TableKeyInfo,
}

impl TestTable {
    pub async fn new(engine: &CassandraEngine, table_name: &str, has_sort_key: bool) -> Self {
        Self::with_account_and_schema(
            engine,
            &unique_test_account(),
            table_name,
            if has_sort_key {
                Some(ScalarAttributeType::S)
            } else {
                None
            },
            true,
        )
        .await
    }

    pub async fn with_sort_key_type(
        engine: &CassandraEngine,
        table_name: &str,
        sort_key_type: ScalarAttributeType,
    ) -> Self {
        Self::with_account_and_schema(
            engine,
            &unique_test_account(),
            table_name,
            Some(sort_key_type),
            true,
        )
        .await
    }

    pub async fn with_account(
        engine: &CassandraEngine,
        account_id: &str,
        table_name: &str,
        has_sort_key: bool,
    ) -> Self {
        let sort_key_type = if has_sort_key {
            Some(ScalarAttributeType::S)
        } else {
            None
        };
        Self::with_account_and_schema(engine, account_id, table_name, sort_key_type, false).await
    }

    pub async fn with_account_and_schema(
        engine: &CassandraEngine,
        account_id: &str,
        table_name: &str,
        sort_key_type: Option<ScalarAttributeType>,
        owns_keyspace: bool,
    ) -> Self {
        ensure_test_account(engine, account_id).await.unwrap();

        let (key_schema, attribute_definitions) = if let Some(sk_type) = sort_key_type {
            (
                vec![
                    KeySchemaElement {
                        attribute_name: "id".to_string(),
                        key_type: KeyType::Hash,
                    },
                    KeySchemaElement {
                        attribute_name: "sort".to_string(),
                        key_type: KeyType::Range,
                    },
                ],
                vec![
                    AttributeDefinition {
                        attribute_name: "id".to_string(),
                        attribute_type: ScalarAttributeType::S,
                    },
                    AttributeDefinition {
                        attribute_name: "sort".to_string(),
                        attribute_type: sk_type,
                    },
                ],
            )
        } else {
            (
                vec![KeySchemaElement {
                    attribute_name: "id".to_string(),
                    key_type: KeyType::Hash,
                }],
                vec![AttributeDefinition {
                    attribute_name: "id".to_string(),
                    attribute_type: ScalarAttributeType::S,
                }],
            )
        };

        let input = extenddb_core::types::CreateTableInput {
            table_name: table_name.to_string(),
            key_schema: key_schema.clone(),
            attribute_definitions: attribute_definitions.clone(),
            local_secondary_indexes: None,
            global_secondary_indexes: None,
            vector_indexes: None,
            billing_mode: None,
            table_throughput_mode: None,
            provisioned_throughput: None,
            on_demand_throughput: None,
            stream_specification: None,
            sse_specification: None,
            tags: None,
            table_class: None,
            deletion_protection_enabled: None,
            warm_throughput: None,
        };

        let table_desc = engine.create_table(account_id, input).await.unwrap();

        let key_info = TableKeyInfo {
            table_name: table_name.to_string(),
            account_id: account_id.to_string(),
            table_id: table_desc.table_id,
            key_schema: key_schema.clone(),
            base_key_schema: key_schema,
            attribute_definitions,
            has_lsi: false,
            global_secondary_indexes: Vec::new(),
            local_secondary_indexes: Vec::new(),
            vector_indexes: Vec::new(),
            stream_specification: None,
            creation_date_time: 0.0,
        };

        Self {
            session: engine.session_arc(),
            key_info,
            owns_keyspace,
        }
    }

    /// Create a test table with a GSI (synchronous by default with propagation_delay_ms=0).
    pub async fn with_gsi(
        engine: &CassandraEngine,
        table_name: &str,
        gsi_name: &str,
        gsi_pk_attr: &str,
    ) -> Self {
        use extenddb_core::types::GsiInput;

        let account_id = unique_test_account();
        ensure_test_account(engine, &account_id).await.unwrap();

        let key_schema = vec![KeySchemaElement {
            attribute_name: "id".to_string(),
            key_type: KeyType::Hash,
        }];

        let attribute_definitions = vec![
            AttributeDefinition {
                attribute_name: "id".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: gsi_pk_attr.to_string(),
                attribute_type: ScalarAttributeType::S,
            },
        ];

        let gsi = GsiInput {
            index_name: gsi_name.to_string(),
            key_schema: vec![KeySchemaElement {
                attribute_name: gsi_pk_attr.to_string(),
                key_type: KeyType::Hash,
            }],
            projection: extenddb_core::types::Projection {
                projection_type: extenddb_core::types::ProjectionType::All,
                non_key_attributes: None,
            },
            provisioned_throughput: None,
            warm_throughput: None,
        };

        let input = extenddb_core::types::CreateTableInput {
            table_name: table_name.to_string(),
            key_schema: key_schema.clone(),
            attribute_definitions: attribute_definitions.clone(),
            local_secondary_indexes: None,
            global_secondary_indexes: Some(vec![gsi]),
            vector_indexes: None,
            billing_mode: None,
            table_throughput_mode: None,
            provisioned_throughput: None,
            on_demand_throughput: None,
            stream_specification: None,
            sse_specification: None,
            tags: None,
            table_class: None,
            deletion_protection_enabled: None,
            warm_throughput: None,
        };

        let table_desc = engine.create_table(&account_id, input).await.unwrap();

        let key_info = TableKeyInfo {
            table_name: table_name.to_string(),
            account_id: account_id.to_string(),
            table_id: table_desc.table_id,
            key_schema: key_schema.clone(),
            base_key_schema: key_schema,
            attribute_definitions,
            has_lsi: false,
            global_secondary_indexes: Vec::new(),
            local_secondary_indexes: Vec::new(),
            vector_indexes: Vec::new(),
            stream_specification: None,
            creation_date_time: 0.0,
        };

        Self {
            session: engine.session_arc(),
            key_info,
            owns_keyspace: true,
        }
    }

    /// Create a test table with a GSI that has both partition and sort key.
    pub async fn with_gsi_with_sk(
        engine: &CassandraEngine,
        table_name: &str,
        gsi_name: &str,
        gsi_pk_attr: &str,
        gsi_sk_attr: &str,
    ) -> Self {
        use extenddb_core::types::GsiInput;

        let account_id = unique_test_account();
        ensure_test_account(engine, &account_id).await.unwrap();

        let key_schema = vec![KeySchemaElement {
            attribute_name: "id".to_string(),
            key_type: KeyType::Hash,
        }];

        let attribute_definitions = vec![
            AttributeDefinition {
                attribute_name: "id".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: gsi_pk_attr.to_string(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: gsi_sk_attr.to_string(),
                attribute_type: ScalarAttributeType::N,
            },
        ];

        let gsi = GsiInput {
            index_name: gsi_name.to_string(),
            key_schema: vec![
                KeySchemaElement {
                    attribute_name: gsi_pk_attr.to_string(),
                    key_type: KeyType::Hash,
                },
                KeySchemaElement {
                    attribute_name: gsi_sk_attr.to_string(),
                    key_type: KeyType::Range,
                },
            ],
            projection: extenddb_core::types::Projection {
                projection_type: extenddb_core::types::ProjectionType::All,
                non_key_attributes: None,
            },
            provisioned_throughput: None,
            warm_throughput: None,
        };

        let input = extenddb_core::types::CreateTableInput {
            table_name: table_name.to_string(),
            key_schema: key_schema.clone(),
            attribute_definitions: attribute_definitions.clone(),
            local_secondary_indexes: None,
            global_secondary_indexes: Some(vec![gsi]),
            vector_indexes: None,
            billing_mode: None,
            table_throughput_mode: None,
            provisioned_throughput: None,
            on_demand_throughput: None,
            stream_specification: None,
            sse_specification: None,
            tags: None,
            table_class: None,
            deletion_protection_enabled: None,
            warm_throughput: None,
        };

        let table_desc = engine.create_table(&account_id, input).await.unwrap();

        let key_info = TableKeyInfo {
            table_name: table_name.to_string(),
            account_id: account_id.to_string(),
            table_id: table_desc.table_id,
            key_schema: key_schema.clone(),
            base_key_schema: key_schema,
            attribute_definitions,
            has_lsi: false,
            global_secondary_indexes: Vec::new(),
            local_secondary_indexes: Vec::new(),
            vector_indexes: Vec::new(),
            stream_specification: None,
            creation_date_time: 0.0,
        };

        Self {
            session: engine.session_arc(),
            key_info,
            owns_keyspace: true,
        }
    }

    /// Create a test table with an LSI (shares PK with base table, different SK).
    pub async fn with_lsi(
        engine: &CassandraEngine,
        table_name: &str,
        lsi_name: &str,
        lsi_sk_attr: &str,
    ) -> Self {
        use extenddb_core::types::LsiInput;

        let account_id = unique_test_account();
        ensure_test_account(engine, &account_id).await.unwrap();

        let key_schema = vec![
            KeySchemaElement {
                attribute_name: "id".to_string(),
                key_type: KeyType::Hash,
            },
            KeySchemaElement {
                attribute_name: "sort".to_string(),
                key_type: KeyType::Range,
            },
        ];

        let attribute_definitions = vec![
            AttributeDefinition {
                attribute_name: "id".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: "sort".to_string(),
                attribute_type: ScalarAttributeType::N,
            },
            AttributeDefinition {
                attribute_name: lsi_sk_attr.to_string(),
                attribute_type: ScalarAttributeType::N,
            },
        ];

        let lsi = LsiInput {
            index_name: lsi_name.to_string(),
            key_schema: vec![
                KeySchemaElement {
                    attribute_name: "id".to_string(),
                    key_type: KeyType::Hash,
                },
                KeySchemaElement {
                    attribute_name: lsi_sk_attr.to_string(),
                    key_type: KeyType::Range,
                },
            ],
            projection: extenddb_core::types::Projection {
                projection_type: extenddb_core::types::ProjectionType::All,
                non_key_attributes: None,
            },
        };

        let input = extenddb_core::types::CreateTableInput {
            table_name: table_name.to_string(),
            key_schema: key_schema.clone(),
            attribute_definitions: attribute_definitions.clone(),
            local_secondary_indexes: Some(vec![lsi]),
            global_secondary_indexes: None,
            vector_indexes: None,
            billing_mode: None,
            table_throughput_mode: None,
            provisioned_throughput: None,
            on_demand_throughput: None,
            stream_specification: None,
            sse_specification: None,
            tags: None,
            table_class: None,
            deletion_protection_enabled: None,
            warm_throughput: None,
        };

        let table_desc = engine.create_table(&account_id, input).await.unwrap();

        let key_info = TableKeyInfo {
            table_name: table_name.to_string(),
            account_id: account_id.to_string(),
            table_id: table_desc.table_id,
            key_schema: key_schema.clone(),
            base_key_schema: key_schema,
            attribute_definitions,
            has_lsi: true,
            global_secondary_indexes: Vec::new(),
            local_secondary_indexes: Vec::new(),
            vector_indexes: Vec::new(),
            stream_specification: None,
            creation_date_time: 0.0,
        };

        Self {
            session: engine.session_arc(),
            key_info,
            owns_keyspace: true,
        }
    }
}

impl Drop for TestTable {
    fn drop(&mut self) {
        if self.owns_keyspace {
            let account_keyspace =
                format!("extenddb_ttl_test_account_{}", self.key_info.account_id);
            drop_keyspaces(vec![account_keyspace]);
        }
        // owns_keyspace=false: the account's keyspace belongs to the caller,
        // whose `TestAccount` drops it.
    }
}

/// Deprecated: Use TestAccount or ensure_test_account instead.
/// Returns a test account ID, ensuring the account keyspace exists.
/// Also ensures the account is registered in the catalog.
pub async fn test_account_id(
    engine: &extenddb_storage_cassandra::CassandraEngine,
) -> Result<String, Box<dyn std::error::Error>> {
    let account_id = "999999999999";
    ensure_test_account(engine, account_id).await?;
    Ok(account_id.to_string())
}

/// Sets a keyspace to [`test_replication_factor`] replicas in datacenter1.
pub async fn ensure_keyspace_rf(
    engine: &extenddb_storage_cassandra::CassandraEngine,
    keyspace: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let cql = format!(
        "ALTER KEYSPACE {} WITH replication = {{'class': 'NetworkTopologyStrategy', 'datacenter1': {}}}",
        keyspace,
        test_replication_factor()
    );
    // On more than one node, the node that runs a statement may not have
    // the keyspace that another node just created or altered yet.
    let session = engine.session_arc();
    extenddb_storage_cassandra::migrations::wait_for_schema_agreement(&session).await?;
    session.query(cql).await?;
    extenddb_storage_cassandra::migrations::wait_for_schema_agreement(&session).await?;
    Ok(())
}

/// The engine of a test's setup on `config`, built again while its session
/// build stops on the engine's 10 s connect bound, up to 15 builds. The CI
/// node stops answering for longer than that in a garbage collection pause
/// (37 s in one run), and a test whose setup built its engine in the pause
/// failed. Any other error ends the test at once.
pub async fn connect_engine(config: &CassandraStorageConfig) -> CassandraEngine {
    let mut build = 1;
    loop {
        match CassandraEngine::new(config, "us-east-1").await {
            Err(extenddb_storage::error::StorageError::Connection(text))
                if build < 15 && text.starts_with("Connection timeout") =>
            {
                eprintln!("engine build {build} got no answer; building it again");
                build += 1;
            }
            other => return other.unwrap(),
        }
    }
}

/// Sets up a CassandraEngine with standard test configuration.
/// Ensures the catalog keyspace exists and is migrated.
pub async fn setup_engine() -> CassandraEngine {
    let config = test_config();
    let engine = connect_engine(&config).await;

    let catalog_keyspace = format!("{}_catalog", config.keyspace_prefix);
    if !engine.keyspace_exists(&catalog_keyspace).await.unwrap() {
        engine.create_keyspace(&catalog_keyspace).await.unwrap();
    }
    ensure_keyspace_rf(&engine, &catalog_keyspace)
        .await
        .unwrap();
    // Always run the migrations: the runner applies only what is missing.
    migrate_test_catalog(&engine).await.unwrap();

    engine
}

/// An engine on a keyspace prefix of its own, with a migrated catalog.
///
/// Background work that walks every account keyspace under a prefix (the GSI
/// workers) sees only this engine's accounts, so other tests running at the
/// same time cannot change what a test observes. The catalog and every
/// account made with [`isolated_gsi_account`] are dropped when this is
/// dropped.
pub struct IsolatedEngine {
    pub engine: Arc<CassandraEngine>,
    pub config: CassandraStorageConfig,
    keyspaces: std::sync::Mutex<Vec<String>>,
}

impl IsolatedEngine {
    /// The catalog's settings store, as `extenddb settings set` writes it.
    pub fn settings(&self) -> CassandraCatalogStore {
        create_catalog_store(&self.engine, &self.config)
    }
}

impl Drop for IsolatedEngine {
    fn drop(&mut self) {
        if let Ok(mut keyspaces) = self.keyspaces.lock() {
            drop_keyspaces(std::mem::take(&mut *keyspaces));
        }
    }
}

/// Start an [`IsolatedEngine`] whose keyspace prefix begins with `tag`.
pub async fn isolated_engine(tag: &str) -> IsolatedEngine {
    let mut config = test_config();
    config.keyspace_prefix = format!("{tag}_{}", &unique_test_id()[..10]);
    config.cached_connection_string = None;
    config.ensure_cached_connection_string();
    let engine = Arc::new(connect_engine(&config).await);
    let catalog_ks = engine.catalog_keyspace();
    engine.create_keyspace(&catalog_ks).await.unwrap();
    ensure_keyspace_rf(&engine, &catalog_ks).await.unwrap();
    migrate_catalog(
        engine.session_arc(),
        &config.keyspace_prefix,
        std::time::Duration::from_secs(120),
    )
    .await
    .unwrap();
    IsolatedEngine {
        engine,
        config,
        keyspaces: std::sync::Mutex::new(vec![catalog_ks]),
    }
}

/// An account of an [`IsolatedEngine`] with one table.
pub struct IsolatedAccount {
    pub keyspace: String,
    pub key_info: TableKeyInfo,
}

/// Create a migrated account on `isolated`'s prefix, registered in its
/// catalog, with table `table`: hash key `id` (S) and GSI `gsi` on `gsi_pk`
/// (S), all attributes projected. The GSI sets no delay of its own, so it
/// follows the system `index_propagation_delay_ms`.
pub async fn isolated_gsi_account(
    isolated: &IsolatedEngine,
    table: &str,
    gsi: &str,
    gsi_pk: &str,
) -> IsolatedAccount {
    use extenddb_core::types::{CreateTableInput, GsiInput, Projection, ProjectionType};

    let input = CreateTableInput {
        table_name: table.to_string(),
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
                attribute_name: gsi_pk.to_string(),
                attribute_type: ScalarAttributeType::S,
            },
        ],
        local_secondary_indexes: None,
        global_secondary_indexes: Some(vec![GsiInput {
            index_name: gsi.to_string(),
            key_schema: vec![KeySchemaElement {
                attribute_name: gsi_pk.to_string(),
                key_type: KeyType::Hash,
            }],
            projection: Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            },
            provisioned_throughput: None,
            warm_throughput: None,
        }]),
        vector_indexes: None,
        billing_mode: None,
        table_throughput_mode: None,
        provisioned_throughput: None,
        on_demand_throughput: None,
        stream_specification: None,
        sse_specification: None,
        tags: None,
        table_class: None,
        deletion_protection_enabled: None,
        warm_throughput: None,
    };
    isolated_account(isolated, input).await
}

/// Create an account keyspace on `isolated`'s prefix that holds only an
/// empty `gsi_pending` table, so a GSI worker pass reads one more keyspace.
/// Cheaper than a migrated account: two schema changes. Returns its name.
pub async fn isolated_queue_keyspace(isolated: &IsolatedEngine) -> String {
    let engine = &isolated.engine;
    let keyspace = engine.account_keyspace(&unique_test_account());
    isolated.keyspaces.lock().unwrap().push(keyspace.clone());
    engine.create_keyspace(&keyspace).await.unwrap();
    ensure_keyspace_rf(engine, &keyspace).await.unwrap();
    engine
        .session()
        .query(format!(
            "CREATE TABLE IF NOT EXISTS {keyspace}.gsi_pending ( \
                 worker_partition int, last_ready_at timestamp STATIC, \
                 ready_at timestamp, id timeuuid, table_id text, old_item text, \
                 new_item text, index_context text, \
                 PRIMARY KEY ((worker_partition), ready_at, id) \
             ) WITH CLUSTERING ORDER BY (ready_at ASC, id ASC)"
        ))
        .await
        .unwrap();
    keyspace
}

/// The account keyspaces on `isolated`'s prefix, in the order the GSI workers
/// read them (`system_schema` order).
pub async fn isolated_account_keyspaces(isolated: &IsolatedEngine) -> Vec<String> {
    extenddb_storage_cassandra::workers::list_account_keyspaces_for_tests(&isolated.engine)
        .await
        .unwrap()
}

/// Create a migrated account on `isolated`'s prefix, registered in its
/// catalog, with the table `input` describes.
pub async fn isolated_account(
    isolated: &IsolatedEngine,
    input: extenddb_core::types::CreateTableInput,
) -> IsolatedAccount {
    let engine = &isolated.engine;
    let account_id = unique_test_account();
    let keyspace = engine.account_keyspace(&account_id);
    // Added to the guard first, so a failure below still drops it.
    isolated.keyspaces.lock().unwrap().push(keyspace.clone());
    engine.create_keyspace(&keyspace).await.unwrap();
    ensure_keyspace_rf(engine, &keyspace).await.unwrap();
    migrate_account(
        engine.session_arc(),
        &isolated.config.keyspace_prefix,
        &keyspace,
    )
    .await
    .unwrap();
    engine
        .session()
        .query_with_values(
            format!(
                "INSERT INTO {}.accounts (account_id, account_name, created_at) \
                 VALUES (?, ?, toTimestamp(now()))",
                engine.catalog_keyspace()
            ),
            cdrs_tokio::query_values!(account_id.as_str(), "Isolated Test Account"),
        )
        .await
        .unwrap();

    let table_name = input.table_name.clone();
    let key_schema = input.key_schema.clone();
    let attribute_definitions = input.attribute_definitions.clone();
    let has_lsi = input
        .local_secondary_indexes
        .as_ref()
        .is_some_and(|lsis| !lsis.is_empty());
    let description = engine.create_table(&account_id, input).await.unwrap();
    IsolatedAccount {
        keyspace,
        key_info: TableKeyInfo {
            table_name,
            account_id,
            table_id: description.table_id,
            key_schema: key_schema.clone(),
            base_key_schema: key_schema,
            attribute_definitions,
            has_lsi,
            global_secondary_indexes: Vec::new(),
            local_secondary_indexes: Vec::new(),
            vector_indexes: Vec::new(),
            stream_specification: None,
            creation_date_time: 0.0,
        },
    }
}

/// Creates a CassandraCatalogStore from engine for tests.
pub fn create_catalog_store(
    engine: &CassandraEngine,
    config: &CassandraStorageConfig,
) -> CassandraCatalogStore {
    CassandraCatalogStore::new(
        engine.session_arc(),
        config.keyspace_prefix.clone(),
        config.datacenter.clone(),
        config.replication_factor,
    )
}

/// [`create_catalog_store`] with a new catalog key, for the tests that
/// create access keys or store sessions.
pub fn create_keyed_catalog_store(
    engine: &CassandraEngine,
    config: &CassandraStorageConfig,
) -> CassandraCatalogStore {
    let key = extenddb_storage::bootstrapper::helpers::generate_encryption_key().expect("a key");
    let keys = extenddb_storage::secret_keys::SecretKeys::catalog_key(&key).expect("a key holder");
    create_catalog_store(engine, config).with_secret_keys(Some(Arc::new(keys)))
}

/// Whether the cluster has one node. `system.paxos` is local to each node,
/// so a test that reads it needs a cluster of one node.
pub async fn is_one_node_cluster(engine: &CassandraEngine) -> bool {
    extenddb_storage_cassandra::cassandra_util::system_read::<extenddb_storage::error::StorageError>(
        &engine.session_arc(),
        "SELECT peer FROM system.peers",
        cdrs_tokio::query_values!(),
        "count the peers",
    )
    .await
    .expect("read system.peers")
    .is_empty()
}

/// The id of the last Paxos commit that the node saved for partition `pk` of
/// `keyspace.table`. The result is `None` when the node holds no Paxos state
/// for that partition.
///
/// An LWT on the partition saves a new id. A plain write does not change it.
/// The row in `system.paxos` is found by table id and partition key, so rows
/// that other tests write do not change the result. Use it on a one-node
/// cluster only (see [`is_one_node_cluster`]).
pub async fn paxos_last_commit(
    engine: &CassandraEngine,
    keyspace: &str,
    table: &str,
    pk: &str,
) -> Option<uuid::Uuid> {
    use cdrs_tokio::types::IntoRustByName as _;
    use extenddb_storage::error::StorageError;
    use extenddb_storage_cassandra::cassandra_util::{get_column, system_read};

    let session = engine.session_arc();
    let ids = system_read::<StorageError>(
        &session,
        "SELECT id FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?",
        cdrs_tokio::query_values!(keyspace, table),
        "table id",
    )
    .await
    .expect("read the table id");
    let table_id: uuid::Uuid =
        get_column::<_, StorageError>(&ids[0], "id", "table id").expect("the table id");
    // `(text)` picks one of two `textAsBlob` overloads, as Cassandra needs.
    let rows = system_read::<StorageError>(
        &session,
        "SELECT most_recent_commit_at FROM system.paxos \
         WHERE row_key = textAsBlob((text) ?) AND cf_id = ?",
        cdrs_tokio::query_values!(pk, table_id),
        "last Paxos commit",
    )
    .await
    .expect("read system.paxos");
    rows.first().and_then(|row| {
        row.get_by_name("most_recent_commit_at")
            .expect("read most_recent_commit_at")
    })
}

/// Helper: insert an item then manually set its `prepared_txn_id` via raw CQL,
/// simulating a transaction that has prepared (locked) the item.
///
/// The item must have a string `"id"` partition key. If the table has a sort
/// key, the item must have a string `"sort"` attribute.
pub async fn put_item_then_lock(
    engine: &CassandraEngine,
    table: &TestTable,
    item: &std::collections::BTreeMap<String, extenddb_core::types::AttributeValue>,
) {
    use extenddb_storage::DataEngine;

    engine
        .put_item(
            &table.key_info,
            item.clone(),
            false,
            None,
            &Default::default(),
            None,
        )
        .await
        .expect("Initial put_item should succeed");

    let account_keyspace = format!("extenddb_ttl_test_account_{}", table.key_info.account_id);
    let data_table = format!("items_{}", table.key_info.table_id.replace("-", "_"));
    let fake_txn_id = uuid::Uuid::new_v4();

    let pk = match item.get("id").unwrap() {
        extenddb_core::types::AttributeValue::S(s) => s.as_str(),
        _ => panic!("Expected string partition key 'id'"),
    };

    let has_sk = table.key_info.key_schema.len() > 1;

    if has_sk {
        let sk = match item.get("sort").unwrap() {
            extenddb_core::types::AttributeValue::S(s) => s.clone(),
            _ => panic!("Expected string sort key 'sort'"),
        };
        let query = format!(
            "UPDATE {}.{} SET prepared_txn_id = ? WHERE pk = ? AND sk_s = ? \
             IF prepared_txn_id = null",
            account_keyspace, data_table
        );
        engine
            .session_arc()
            .query_with_values(
                &query,
                cdrs_tokio::query_values!(
                    cdrs_tokio::types::value::Bytes::new(fake_txn_id.as_bytes().to_vec()),
                    pk,
                    sk.as_str()
                ),
            )
            .await
            .expect("Setting prepared_txn_id should succeed");
    } else {
        let query = format!(
            "UPDATE {}.{} SET prepared_txn_id = ? WHERE pk = ? IF prepared_txn_id = null",
            account_keyspace, data_table
        );
        engine
            .session_arc()
            .query_with_values(
                &query,
                cdrs_tokio::query_values!(
                    cdrs_tokio::types::value::Bytes::new(fake_txn_id.as_bytes().to_vec()),
                    pk
                ),
            )
            .await
            .expect("Setting prepared_txn_id should succeed");
    }
}

/// True when the suite should be skipped because no Cassandra is reachable.
///
/// The workspace `cargo test` job in test.yml runs with no services, so these
/// suites probe 127.0.0.1:9042 and skip themselves when nothing is listening.
/// The dedicated integration-cassandra workflow provides a service container
/// and sets `EXTENDDB_TEST_CASSANDRA=required`, under which this never skips:
/// if Cassandra is down there, setup fails loudly rather than the suite
/// silently passing with zero tests executed (the failure mode integration.yml
/// documents for batch_transact_authz).
pub fn skip_without_cassandra() -> bool {
    if std::env::var("EXTENDDB_TEST_CASSANDRA").as_deref() == Ok("required") {
        return false;
    }
    let contact_point = test_contact_point();
    let reachable = contact_point
        .parse::<std::net::SocketAddr>()
        .is_ok_and(|address| {
            std::net::TcpStream::connect_timeout(&address, std::time::Duration::from_secs(2))
                .is_ok()
        });
    if !reachable {
        eprintln!(
            "skipping: no Cassandra at {contact_point} (set EXTENDDB_TEST_CASSANDRA=required to fail instead)"
        );
    }
    !reachable
}

/// The key of an item of a test table: `id`, and `sort` on a table with a
/// sort key.
pub fn key(
    id: &str,
    sort: Option<extenddb_core::types::AttributeValue>,
) -> extenddb_core::types::Item {
    let mut key = std::collections::BTreeMap::from([(
        "id".to_string(),
        extenddb_core::types::AttributeValue::S(id.to_string()),
    )]);
    if let Some(sort) = sort {
        key.insert("sort".to_string(), sort);
    }
    key
}

/// Puts the item with the key `key` and one more attribute, `v = "x"`.
pub async fn put(engine: &CassandraEngine, table: &TestTable, key: extenddb_core::types::Item) {
    use extenddb_storage::DataEngine;

    let mut item = key;
    item.insert(
        "v".to_string(),
        extenddb_core::types::AttributeValue::S("x".to_string()),
    );
    engine
        .put_item(
            &table.key_info,
            item,
            false,
            None,
            &Default::default(),
            None,
        )
        .await
        .expect("put_item");
}

/// The CQL name of `table`'s data table: `<keyspace>.items_<table id>`.
pub fn data_table(engine: &CassandraEngine, table: &TestTable) -> String {
    format!(
        "{}.items_{}",
        engine.account_keyspace(&table.key_info.account_id),
        table.key_info.table_id.replace('-', "_")
    )
}

/// The column that holds `table`'s sort key: `sk_s`, `sk_n` or `sk_b`.
fn sort_key_column(table: &TestTable) -> &'static str {
    let (_, sk_type) = extenddb_storage::util::sk_info(
        &table.key_info.key_schema,
        &table.key_info.attribute_definitions,
    )
    .expect("a table with a sort key");
    extenddb_storage::util::sk_column(sk_type)
}

/// Writes with CQL the row a TTL claim on the absent key `pk` (and `sk`, on
/// a table with a sort key) leaves: `prepared_txn_id` and
/// `prepared_txn_timestamp` set, and no `item_data`.
pub async fn claim_row(
    engine: &CassandraEngine,
    table: &TestTable,
    pk: &str,
    sk: Option<cdrs_tokio::types::value::Value>,
) {
    prepare_row(engine, table, pk, sk, uuid::Uuid::new_v4()).await;
}

/// Writes with CQL the marker PREPARE leaves on the row of `pk` (and `sk`, on
/// a table with a sort key) for transaction `txn_id`, and checks that the
/// write applied: `IF prepared_txn_id = null`.
pub async fn prepare_row(
    engine: &CassandraEngine,
    table: &TestTable,
    pk: &str,
    sk: Option<cdrs_tokio::types::value::Value>,
    txn_id: uuid::Uuid,
) {
    let set = format!(
        "UPDATE {} SET prepared_txn_id = ?, prepared_txn_timestamp = 1 WHERE pk = ?",
        data_table(engine, table)
    );
    let (cql, values) = match sk {
        Some(sk) => (
            format!(
                "{set} AND {} = ? IF prepared_txn_id = null",
                sort_key_column(table)
            ),
            cdrs_tokio::query_values!(txn_id, pk, sk),
        ),
        None => (
            format!("{set} IF prepared_txn_id = null"),
            cdrs_tokio::query_values!(txn_id, pk),
        ),
    };
    // `query_lwt` keeps the driver's error in its text, where `apply_lwt`
    // answers "Database error". The flag is read as `apply_lwt` reads it.
    let answer =
        extenddb_storage_cassandra::cassandra_util::query_lwt(engine.session(), &cql, values)
            .await
            .expect("prepare row");
    let applied = extenddb_storage_cassandra::cassandra_util::lwt_applied_flag::<
        extenddb_storage::error::StorageError,
    >(&answer, "prepare row")
    .expect("prepare row [applied]");
    assert!(applied, "the marker of {txn_id} applied to {pk}");
}

/// Writes with CQL partition `pk` as DeleteItem leaves it on a table with a
/// sort key once its items are gone: the static delete timestamp, and a
/// deleted row for each sort key in `deleted`. On a table without a sort key
/// and with no `deleted`, it writes the row that recovery of a Delete wrote on
/// a key with no row before #1684 was fixed: only the delete timestamp.
pub async fn emptied_partition(
    engine: &CassandraEngine,
    table: &TestTable,
    pk: &str,
    deleted: &[cdrs_tokio::types::value::Value],
) {
    use cdrs_tokio::types::value::Value;

    let t = data_table(engine, table);
    let mut cql = format!(
        "BEGIN UNLOGGED BATCH UPDATE {t} SET partition_max_delete_timestamp = 1 WHERE pk = ?; "
    );
    let mut values = vec![Value::from(pk)];
    for sk in deleted {
        let col = sort_key_column(table);
        cql.push_str(&format!("DELETE FROM {t} WHERE pk = ? AND {col} = ?; "));
        values.extend([Value::from(pk), sk.clone()]);
    }
    cql.push_str("APPLY BATCH");
    let session = engine.session_arc();
    retry_timeouts(|| {
        session.query_with_values(
            cql.clone(),
            cdrs_tokio::query::QueryValues::SimpleValues(values.clone()),
        )
    })
    .await
    .expect("emptied partition");
}

/// `column` of `system_views.<view>` for `table`'s data table: one of
/// Cassandra's read metrics of that table, such as the `count` of
/// `local_scan_latency` or the `max` of `tombstones_per_read`. `None` before
/// the table's first read.
pub async fn data_table_metric<T>(
    engine: &CassandraEngine,
    table: &TestTable,
    view: &str,
    column: &str,
) -> Option<T>
where
    cdrs_tokio::types::rows::Row: cdrs_tokio::types::IntoRustByName<T>,
{
    let keyspace = engine.account_keyspace(&table.key_info.account_id);
    let name = format!("items_{}", table.key_info.table_id.replace('-', "_"));
    table_metric(engine, &keyspace, &name, view, column).await
}

/// `column` of `system_views.<view>` for table `name` of `keyspace`, as
/// [`data_table_metric`] reads it for a data table. `None` before the
/// table's first read.
///
/// Cassandra 4.1 answers a read of these views with a server error,
/// `java.lang.AssertionError: Unknown keyspace <name>`, when another
/// keyspace is dropped while the read runs, so the read is sent again on
/// that error, up to five sends.
pub async fn table_metric<T>(
    engine: &CassandraEngine,
    keyspace: &str,
    name: &str,
    view: &str,
    column: &str,
) -> Option<T>
where
    cdrs_tokio::types::rows::Row: cdrs_tokio::types::IntoRustByName<T>,
{
    use cdrs_tokio::frame::message_error::ErrorType;
    use cdrs_tokio::types::IntoRustByName;

    let session = engine.session_arc();
    let mut send = 1;
    let answer = loop {
        match session
            .query_with_values(
                format!(
                    "SELECT {column} FROM system_views.{view} \
                     WHERE keyspace_name = ? AND table_name = ?"
                ),
                cdrs_tokio::query_values!(keyspace, name),
            )
            .await
        {
            Err(cdrs_tokio::error::Error::Server { body, .. })
                if send < 5
                    && matches!(body.ty, ErrorType::Server)
                    && body
                        .message
                        .contains("java.lang.AssertionError: Unknown keyspace ") =>
            {
                eprintln!("{view}: {}; sending the read again", body.message);
                tokio::time::sleep(std::time::Duration::from_millis(50 * send)).await;
                send += 1;
            }
            other => break other,
        }
    };
    let rows = answer
        .expect(view)
        .response_body()
        .expect(view)
        .into_rows()
        .unwrap_or_default();
    rows.first()
        .and_then(|row| IntoRustByName::<T>::get_by_name(row, column).expect(column))
}

/// One Scan page of `table` (or of one `(segment, total segments)` of it)
/// from `start`, with `arm` run before each read. On a node with a short
/// range timeout a read can time out at one row, so a page that answers a
/// read timeout is read again, up to five reads. The `Transient` error
/// carries only the driver's text, which names the error type.
pub async fn scan_page(
    engine: &CassandraEngine,
    table: &TestTable,
    limit: Option<i64>,
    start: Option<&Item>,
    segment: Option<(i64, i64)>,
    arm: impl Fn(),
) -> Result<(Vec<Item>, Option<Item>), extenddb_storage::error::StorageError> {
    use extenddb_storage::DataEngine;
    use extenddb_storage::error::StorageError;

    let mut read = 1;
    loop {
        arm();
        match engine
            .scan(
                &table.key_info,
                limit,
                start,
                segment.map(|(s, _)| s),
                segment.map(|(_, t)| t),
                None,
                ReadOptions::default(),
            )
            .await
        {
            Err(StorageError::Transient(text)) if read < 5 && text.contains("ReadTimeout(") => {
                eprintln!("scan read {read} of a page timed out ({text}); reading it again");
                tokio::time::sleep(std::time::Duration::from_millis(200 * read)).await;
                read += 1;
            }
            answer => return answer,
        }
    }
}

/// Pages a Scan of `table` (or of one `(segment, total segments)` of it)
/// with `limit` to the end, and returns the items in the order read.
pub async fn scan_all(
    engine: &CassandraEngine,
    table: &TestTable,
    limit: Option<i64>,
    segment: Option<(i64, i64)>,
) -> Vec<Item> {
    let (mut all, mut start) = (Vec::new(), None);
    for _ in 0..3000 {
        let (items, last_key) = scan_page(engine, table, limit, start.as_ref(), segment, || {})
            .await
            .expect("scan");
        all.extend(items);
        match last_key {
            Some(k) => start = Some(k),
            None => return all,
        }
    }
    panic!("more than 3000 pages");
}

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Each statement kind reaches Cassandra at its policy level (#770).
//!
//! Other tests check two parts of the policy. The unit tests on `params()`
//! check the level of each kind. The scan test checks that each statement
//! goes through `PolicySession::run`. These tests check the level that
//! `run`, the helpers and `run_batch` send to Cassandra. They use two
//! signals that one node gives:
//!
//! - The Unavailable error. The cluster has N nodes. The test keyspace has
//!   a replication factor of 2N + 1, so a quorum of its replicas is N + 1
//!   nodes. The cluster cannot supply N + 1 nodes. Cassandra therefore
//!   returns an Unavailable error for each statement at a quorum level. The
//!   error names the level that Cassandra could not get. A statement at
//!   `ONE` needs only one node, so Cassandra runs it.
//!
//!   For a statement at `LOCAL_SERIAL`, Cassandra 4.1 names `LOCAL_QUORUM`
//!   in the error. For a statement at `SERIAL`, it names `QUORUM`. So the
//!   error does not tell `LOCAL_SERIAL` from `LOCAL_QUORUM`.
//! - The `system.paxos` table. A read at `LOCAL_SERIAL` starts a Paxos
//!   round. Each replica of the partition saves a promise in its own
//!   `system.paxos` table. A read at `LOCAL_QUORUM` saves no promise. So
//!   this table tells a read at `LOCAL_SERIAL` from a read at
//!   `LOCAL_QUORUM`.
//!
//! These tests do not check two levels:
//!
//! - The commit level of an LWT. An LWT fails in its Paxos round, before
//!   its commit. The unit test on `params()` checks the commit level.
//! - The level of `Ddl` and `SystemRead`. A DDL statement and a read of
//!   `system.local` do not wait for the replicas of the test keyspace, at
//!   any level. These tests show only that the two kinds do not wait for
//!   those replicas.
//!
//! The tests use their own session with `FallthroughRetryPolicy`, so a
//! statement that gets an Unavailable error is not sent again. The
//! driver's default policy sends it to the next node, and when no node is
//! left, cdrs-tokio 9.1.0 returns the last node's error.

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use cdrs_tokio::authenticators::StaticPasswordAuthenticatorProvider;
    use cdrs_tokio::cluster::NodeTcpConfigBuilder;
    use cdrs_tokio::cluster::session::{SessionBuilder, TcpSessionBuilder};
    use cdrs_tokio::consistency::Consistency;
    use cdrs_tokio::frame::message_error::ErrorType;
    use cdrs_tokio::load_balancing::RoundRobinLoadBalancingStrategy;
    use cdrs_tokio::query::QueryValues;
    use cdrs_tokio::retry::FallthroughRetryPolicy;
    use extenddb_storage::error::StorageError;
    use extenddb_storage_cassandra::CassandraSession;
    use extenddb_storage_cassandra::cassandra_util::{self, PolicySession as _, Stmt};

    fn none() -> QueryValues {
        QueryValues::SimpleValues(vec![])
    }

    /// A session to the test cluster that returns each error as Cassandra
    /// sends it.
    async fn session_without_retries() -> Arc<CassandraSession> {
        let config = crate::helpers::test_config();
        let mut node = NodeTcpConfigBuilder::new();
        for contact_point in &config.contact_points {
            node = node.with_contact_point(contact_point.clone().into());
        }
        let (Some(username), Some(password)) = (&config.username, &config.password) else {
            panic!("test_config sets no credentials");
        };
        let cluster = node
            .with_authenticator_provider(Arc::new(StaticPasswordAuthenticatorProvider::new(
                username, password,
            )))
            .build()
            .await
            .expect("cluster config");
        let session = TcpSessionBuilder::new(RoundRobinLoadBalancingStrategy::new(), cluster)
            .with_retry_policy(Box::new(FallthroughRetryPolicy))
            .build()
            .await
            .expect("session");
        Arc::new(CassandraSession::Tcp(session))
    }

    /// A test keyspace with one table `t (pk text PRIMARY KEY, v int)`, and
    /// a session that does not retry. `drop` removes the keyspace.
    struct TestKeyspace {
        session: Arc<CassandraSession>,
        keyspace: String,
    }

    /// The replication factor whose quorum is one more than the cluster's
    /// node count: 2N + 1 on N nodes.
    async fn no_quorum_replicas(session: &Arc<CassandraSession>) -> usize {
        let peers = cassandra_util::system_read::<StorageError>(
            session,
            "SELECT peer FROM system.peers",
            none(),
            "count the peers",
        )
        .await
        .expect("read system.peers");
        2 * (peers.len() + 1) + 1
    }

    /// The replication map of a keyspace with `replicas` replicas in the
    /// test datacenter.
    fn replication(replicas: usize) -> String {
        let datacenter = crate::helpers::test_config().datacenter;
        format!("{{'class': 'NetworkTopologyStrategy', '{datacenter}': {replicas}}}")
    }

    impl TestKeyspace {
        /// A keyspace with `replicas` replicas in the test datacenter.
        async fn with_replicas(replicas: usize) -> Self {
            let session = session_without_retries().await;
            let keyspace = format!("consistency_{}", crate::helpers::unique_test_id());
            for cql in [
                format!(
                    "CREATE KEYSPACE {keyspace} WITH replication = {}",
                    replication(replicas)
                ),
                format!("CREATE TABLE {keyspace}.t (pk text PRIMARY KEY, v int)"),
            ] {
                cassandra_util::ddl::<StorageError>(&session, &cql, "set up")
                    .await
                    .expect("set up the keyspace");
                // On more than one node, the next statement may reach a node
                // that has not applied this one yet.
                extenddb_storage_cassandra::migrations::wait_for_schema_agreement(&session)
                    .await
                    .expect("wait for schema agreement");
            }
            Self { session, keyspace }
        }

        /// A keyspace whose quorum is one more than the cluster's node count.
        async fn under_replicated() -> Self {
            let session = session_without_retries().await;
            Self::with_replicas(no_quorum_replicas(&session).await).await
        }

        fn session(&self) -> Arc<CassandraSession> {
            Arc::clone(&self.session)
        }

        fn select(&self, pk: &str) -> String {
            format!("SELECT v FROM {}.t WHERE pk = '{pk}'", self.keyspace)
        }

        /// The number of Paxos promises that the node holds for partition
        /// `pk` of table `t`.
        async fn paxos_rows(&self, pk: &str) -> usize {
            let ids = cassandra_util::system_read::<StorageError>(
                &self.session,
                "SELECT id FROM system_schema.tables WHERE keyspace_name = ? AND table_name = 't'",
                cdrs_tokio::query_values!(self.keyspace.as_str()),
                "table id",
            )
            .await
            .expect("read the table id");
            let id: uuid::Uuid = cassandra_util::get_column::<_, StorageError>(&ids[0], "id", "id")
                .expect("the table id");
            cassandra_util::system_read::<StorageError>(
                &self.session,
                "SELECT cf_id FROM system.paxos WHERE row_key = textAsBlob((text) ?) AND cf_id = ?",
                cdrs_tokio::query_values!(pk, id),
                "paxos rows",
            )
            .await
            .expect("read system.paxos")
            .len()
        }

        async fn drop(self) {
            let cql = format!("DROP KEYSPACE IF EXISTS {}", self.keyspace);
            cassandra_util::ddl::<StorageError>(&self.session, &cql, "tear down")
                .await
                .expect("drop the keyspace");
        }
    }

    /// Collect the `tracing` events emitted on the current thread. Each entry
    /// is `"<LEVEL> <message>"`. The design is the one in
    /// `storage-sqlite/src/schema.rs`: one process-wide subscriber forwards
    /// each event to the buffer of the thread that emitted it. A per-thread
    /// `set_default` could leave a callsite cached as disabled by a test on
    /// another thread.
    mod log_capture {
        use std::cell::RefCell;
        use std::sync::{Arc, Mutex};

        pub(super) type Lines = Arc<Mutex<Vec<String>>>;

        thread_local! {
            static CAPTURING: RefCell<Option<Lines>> = const { RefCell::new(None) };
        }

        struct Forward;

        struct Message(String);

        impl tracing::field::Visit for Message {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }

        impl tracing::Subscriber for Forward {
            fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
                true
            }
            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
            fn event(&self, event: &tracing::Event<'_>) {
                CAPTURING.with(|c| {
                    if let Some(lines) = c.borrow().as_ref() {
                        let mut message = Message(String::new());
                        event.record(&mut message);
                        if let Ok(mut lines) = lines.lock() {
                            lines.push(format!("{} {}", event.metadata().level(), message.0));
                        }
                    }
                });
            }
            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
        }

        /// Stops capturing on drop.
        pub(super) struct Guard;

        impl Drop for Guard {
            fn drop(&mut self) {
                CAPTURING.with(|c| c.borrow_mut().take());
            }
        }

        /// Capture this thread's events until the guard is dropped. Use it
        /// from a current-thread runtime (the `#[tokio::test]` default).
        pub(super) fn capture() -> (Guard, Lines) {
            static INSTALL: std::sync::Once = std::sync::Once::new();
            INSTALL.call_once(|| {
                tracing::subscriber::set_global_default(Forward)
                    .expect("no other global subscriber in this test binary");
            });
            let lines = Lines::default();
            CAPTURING.with(|c| *c.borrow_mut() = Some(Arc::clone(&lines)));
            (Guard, lines)
        }
    }

    /// The level that Cassandra names in an Unavailable error, or a panic
    /// that names what came back instead.
    fn unavailable_level<T: std::fmt::Debug>(
        result: Result<T, cdrs_tokio::error::Error>,
    ) -> Consistency {
        match result {
            Err(cdrs_tokio::error::Error::Server { body, .. }) => match body.ty {
                ErrorType::Unavailable(error) => error.cl,
                other => panic!("not an Unavailable error: {other:?}"),
            },
            other => panic!("not a server error: {other:?}"),
        }
    }

    /// The level named in the Unavailable error inside a helper's error
    /// text. The helpers that return rows, and `query_lwt`, keep the
    /// driver's error text.
    fn level_in(error: &str) -> Consistency {
        for (name, level) in [
            ("cl: LocalQuorum", Consistency::LocalQuorum),
            ("cl: Quorum", Consistency::Quorum),
            ("cl: All", Consistency::All),
            ("cl: One", Consistency::One),
        ] {
            if error.contains("Unavailable") && error.contains(name) {
                return level;
            }
        }
        panic!("no Unavailable level in: {error}")
    }

    #[tokio::test]
    async fn run_sends_each_kind_at_its_level() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let keyspace = TestKeyspace::under_replicated().await;
        let session = keyspace.session();
        let ks = keyspace.keyspace.clone();
        let insert = format!("INSERT INTO {ks}.t (pk, v) VALUES ('a', 1)");

        for (kind, cql) in [
            (Stmt::Read, keyspace.select("a")),
            (Stmt::SerialRead, keyspace.select("a")),
            (Stmt::Write, insert.clone()),
            (Stmt::Lwt, format!("{insert} IF NOT EXISTS")),
            // The Paxos round of `LwtAll` runs at `LOCAL_SERIAL` and fails
            // before its commit at `ALL`.
            (Stmt::LwtAll, format!("{insert} IF NOT EXISTS")),
        ] {
            let result = session.run(kind, &cql, none()).await;
            assert_eq!(
                unavailable_level(result),
                Consistency::LocalQuorum,
                "{kind:?}"
            );
        }

        // `ReadAll` and `WriteAll` need every replica, so Cassandra names
        // `ALL`.
        assert_eq!(
            unavailable_level(
                session
                    .run(Stmt::ReadAll, keyspace.select("a"), none())
                    .await
            ),
            Consistency::All,
            "ReadAll"
        );
        assert_eq!(
            unavailable_level(session.run(Stmt::WriteAll, &insert, none()).await),
            Consistency::All,
            "WriteAll"
        );

        // A page of a read has the level of its kind. For `SerialRead`,
        // Cassandra names `LOCAL_QUORUM`, as it does for `run`.
        for (kind, level) in [
            (Stmt::Read, Consistency::LocalQuorum),
            (Stmt::SerialRead, Consistency::LocalQuorum),
            (Stmt::ReadAll, Consistency::All),
        ] {
            let result = session
                .run_paged(kind, keyspace.select("a"), none(), 10, None)
                .await;
            assert_eq!(unavailable_level(result), level, "run_paged {kind:?}");
        }

        session
            .run(
                Stmt::Ddl,
                format!("ALTER TABLE {ks}.t WITH comment = 'x'"),
                none(),
            )
            .await
            .expect("Ddl does not wait for the keyspace replicas");
        session
            .run(
                Stmt::SystemRead,
                "SELECT release_version FROM system.local",
                none(),
            )
            .await
            .expect("SystemRead does not wait for the keyspace replicas");

        keyspace.drop().await;
    }

    #[tokio::test]
    async fn only_a_serial_read_runs_a_paxos_round() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        // `system.paxos` is local to each node, and the read of it can go to
        // any node. On one node, that node holds every promise.
        let session = session_without_retries().await;
        let peers = cassandra_util::system_read::<StorageError>(
            &session,
            "SELECT peer FROM system.peers",
            none(),
            "count the peers",
        )
        .await
        .expect("read system.peers");
        if !peers.is_empty() {
            eprintln!("skipping: system.paxos is checked on a one-node cluster only");
            return;
        }
        let keyspace = TestKeyspace::with_replicas(1).await;
        let session = keyspace.session();

        session
            .run(Stmt::Read, keyspace.select("read"), none())
            .await
            .expect("Read");
        session
            .run(Stmt::SerialRead, keyspace.select("serial"), none())
            .await
            .expect("SerialRead");
        cassandra_util::query_rows::<StorageError>(&session, &keyspace.select("rows"), none(), "t")
            .await
            .expect("query_rows");
        cassandra_util::query_optional::<StorageError>(
            &session,
            &keyspace.select("optional"),
            none(),
            "t",
        )
        .await
        .expect("query_optional");
        cassandra_util::query_rows_serial::<StorageError>(
            &session,
            &keyspace.select("rows_serial"),
            none(),
            "t",
        )
        .await
        .expect("query_rows_serial");

        for (pk, promises) in [
            ("read", 0),
            ("serial", 1),
            ("rows", 0),
            ("optional", 0),
            ("rows_serial", 1),
        ] {
            assert_eq!(keyspace.paxos_rows(pk).await, promises, "{pk}");
        }

        keyspace.drop().await;
    }

    #[tokio::test]
    async fn the_helpers_send_at_their_levels() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let keyspace = TestKeyspace::under_replicated().await;
        let session = keyspace.session();
        let ks = keyspace.keyspace.clone();
        let select = keyspace.select("a");
        let insert = format!("INSERT INTO {ks}.t (pk, v) VALUES ('a', 1)");
        let insert_if = format!("{insert} IF NOT EXISTS");

        let rows = cassandra_util::query_rows::<StorageError>(&session, &select, none(), "t")
            .await
            .expect_err("query_rows");
        let serial =
            cassandra_util::query_rows_serial::<StorageError>(&session, &select, none(), "t")
                .await
                .expect_err("query_rows_serial");
        let optional =
            cassandra_util::query_optional::<StorageError>(&session, &select, none(), "t")
                .await
                .expect_err("query_optional");
        let lwt = cassandra_util::query_lwt(&session, &insert_if, none())
            .await
            .expect_err("query_lwt");
        for (helper, error) in [
            ("query_rows", rows.to_string()),
            ("query_rows_serial", serial.to_string()),
            ("query_optional", optional.to_string()),
            ("query_lwt", lwt.to_string()),
        ] {
            assert_eq!(level_in(&error), Consistency::LocalQuorum, "{helper}");
        }

        // `execute` and `apply_lwt` return only "Database error", and log the
        // driver's error. The level comes from the log line.
        let (guard, lines) = log_capture::capture();
        cassandra_util::execute::<StorageError>(&session, &insert, none(), "execute")
            .await
            .expect_err("execute");
        cassandra_util::apply_lwt::<StorageError>(&session, &insert_if, none(), "apply_lwt")
            .await
            .expect_err("apply_lwt");
        drop(guard);
        let lines = lines.lock().expect("the log lines").clone();
        for helper in ["execute", "apply_lwt"] {
            let line = lines
                .iter()
                .find(|line| line.contains(&format!("{helper} ")))
                .unwrap_or_else(|| panic!("no log line for {helper}: {lines:?}"));
            assert_eq!(level_in(line), Consistency::LocalQuorum, "{helper}");
        }

        cassandra_util::ddl::<StorageError>(
            &session,
            &format!("ALTER TABLE {ks}.t WITH comment = 'y'"),
            "t",
        )
        .await
        .expect("ddl does not wait for the keyspace replicas");
        cassandra_util::system_read::<StorageError>(
            &session,
            "SELECT release_version FROM system.local",
            none(),
            "t",
        )
        .await
        .expect("system_read does not wait for the keyspace replicas");

        keyspace.drop().await;
    }

    #[tokio::test]
    async fn run_batch_sends_a_batch_from_batch_at_its_levels() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let keyspace = TestKeyspace::under_replicated().await;
        let session = keyspace.session();
        let ks = keyspace.keyspace.clone();

        let plain = cassandra_util::batch()
            .add_query(
                format!("INSERT INTO {ks}.t (pk, v) VALUES ('a', 1)"),
                none(),
            )
            .add_query(
                format!("INSERT INTO {ks}.t (pk, v) VALUES ('b', 2)"),
                none(),
            )
            .build()
            .expect("a batch");
        assert_eq!(
            unavailable_level(session.run_batch(plain).await),
            Consistency::LocalQuorum,
            "a batch with no condition"
        );

        // With no serial level, the Paxos round of a conditional batch runs
        // at SERIAL, and Cassandra names QUORUM. LOCAL_QUORUM here shows
        // that `batch()` sets LOCAL_SERIAL.
        let conditional = cassandra_util::batch()
            .add_query(
                format!("INSERT INTO {ks}.t (pk, v) VALUES ('a', 1) IF NOT EXISTS"),
                none(),
            )
            .build()
            .expect("a batch");
        assert_eq!(
            unavailable_level(session.run_batch(conditional).await),
            Consistency::LocalQuorum,
            "a conditional batch"
        );

        keyspace.drop().await;
    }

    /// Three statements of the secret store run at `ALL` (RFC-0000 section
    /// 8.4): the page read, the rewrite and the write-time read of a delete.
    /// The test gives a migrated catalog keyspace the replication of
    /// [`TestKeyspace::under_replicated`] and calls four store methods. Each
    /// call fails at its first statement. The Unavailable error names `ALL`.
    /// Not checked here: `replace_setting`, the settings store's key row
    /// statements, and the tombstone write of a delete, which runs only after
    /// its read.
    #[tokio::test]
    async fn the_secret_store_sends_at_all() {
        use extenddb_storage::management_store::{ManagementStore as _, SecretWrite};
        use extenddb_storage::secret_keys::SecretTable;

        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let isolated = crate::helpers::isolated_engine("levels").await;
        let catalog = isolated.engine.catalog_keyspace();
        let session = session_without_retries().await;
        let replicas = no_quorum_replicas(&session).await;
        cassandra_util::ddl::<StorageError>(
            &session,
            &format!(
                "ALTER KEYSPACE {catalog} WITH replication = {}",
                replication(replicas)
            ),
            "raise the replication",
        )
        .await
        .expect("raise the catalog's replication");
        extenddb_storage_cassandra::migrations::wait_for_schema_agreement(&session)
            .await
            .expect("wait for schema agreement");
        let store = extenddb_storage_cassandra::CassandraCatalogStore::catalog_only(
            Arc::clone(&session),
            isolated.config.keyspace_prefix.clone(),
        );
        let key = "AKIAEXTENDDBLEVELS01".to_owned();
        let write = SecretWrite {
            key: key.clone(),
            secret_key_encrypted: vec![1],
            write_timestamp: None,
        };

        for (method, result) in [
            (
                "read_secret_page",
                store
                    .read_secret_page(SecretTable::IamSessions, None, 10)
                    .await
                    .map(drop),
            ),
            (
                "write_secrets",
                store.write_secrets(SecretTable::AccessKeys, &[write]).await,
            ),
            (
                "delete_secrets",
                store.delete_secrets(SecretTable::AccessKeys, &[key]).await,
            ),
            (
                "delete_setting",
                store.delete_setting("encryption_key").await,
            ),
        ] {
            let error = result.expect_err(method);
            assert_eq!(level_in(error.message()), Consistency::All, "{method}");
        }

        drop(isolated);
        crate::helpers::flush_pending_drops(&session).await;
    }

    /// The input of a test table `name` with the hash key `id` (S), and the
    /// sort key `sort` (S) if `sorted`.
    fn table_input(name: &str, sorted: bool) -> extenddb_core::types::CreateTableInput {
        use extenddb_core::types::{
            AttributeDefinition, CreateTableInput, KeySchemaElement, KeyType, ScalarAttributeType,
        };

        let keys: &[(&str, KeyType)] = if sorted {
            &[("id", KeyType::Hash), ("sort", KeyType::Range)]
        } else {
            &[("id", KeyType::Hash)]
        };
        CreateTableInput {
            table_name: name.to_owned(),
            key_schema: keys
                .iter()
                .map(|&(attribute_name, key_type)| KeySchemaElement {
                    attribute_name: attribute_name.to_owned(),
                    key_type,
                })
                .collect(),
            attribute_definitions: keys
                .iter()
                .map(|&(attribute_name, _)| AttributeDefinition {
                    attribute_name: attribute_name.to_owned(),
                    attribute_type: ScalarAttributeType::S,
                })
                .collect(),
            ..CreateTableInput::default()
        }
    }

    /// Wait until every node has the schema `session` changed, so a test
    /// passes on more than one node.
    async fn agreed(session: &CassandraSession) {
        extenddb_storage_cassandra::migrations::wait_for_schema_agreement(session)
            .await
            .expect("wait for schema agreement");
    }

    /// A request whose first read no replica can run fails with an error that
    /// the client can retry (#593): `Transient`, which the engine answers with
    /// 503, and 503 from the credential lookup. The test gives the account
    /// keyspaces, and then the catalog, the replication of
    /// [`TestKeyspace::under_replicated`]. They are on a prefix of their own,
    /// so the GSI workers of other tests do not read them.
    /// TransactWriteItems writes its ledger row first, with a lightweight
    /// transaction, and an Unavailable error does not tell whether a Paxos
    /// round committed, so that error stays `Internal`. BatchGetItem and
    /// BatchWriteItem send one GetItem, PutItem or DeleteItem per request.
    #[tokio::test]
    async fn a_request_that_no_replica_can_read_can_be_retried() {
        use extenddb_auth::CredentialStore as _;
        use extenddb_core::error::DynamoDbError;
        use extenddb_core::expression::{
            Expr, ExpressionMaps, KeyCondition, PathElement, UpdateAction,
        };
        use extenddb_core::types::{AttributeValue, ReturnValuesOnConditionCheckFailure};
        use extenddb_storage::{DataEngine as _, ReadOptions, TransactGetOp, TransactWriteOp};

        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let isolated = crate::helpers::isolated_engine("unavailable").await;
        let engine = &isolated.engine;
        let account =
            crate::helpers::isolated_account(&isolated, table_input("Unavailable", false)).await;
        let sorted =
            crate::helpers::isolated_account(&isolated, table_input("UnavailableSort", true)).await;
        let session = engine.session_arc();
        agreed(&session).await;
        let replicas = no_quorum_replicas(&session).await;
        let without_quorum = |keyspace: String| {
            let session = Arc::clone(&session);
            async move {
                cassandra_util::ddl::<StorageError>(
                    &session,
                    &format!(
                        "ALTER KEYSPACE {keyspace} WITH replication = {}",
                        replication(replicas)
                    ),
                    "raise the replication",
                )
                .await
                .expect("raise the replication");
                agreed(&session).await;
            }
        };
        without_quorum(account.keyspace.clone()).await;
        without_quorum(sorted.keyspace.clone()).await;

        let key = crate::helpers::key("a", None);
        let mut maps = ExpressionMaps::default();
        maps.values
            .insert(":v".to_owned(), AttributeValue::S("y".to_owned()));
        let item = {
            let mut item = key.clone();
            item.insert("v".to_owned(), AttributeValue::S("z".to_owned()));
            item
        };
        let set_v = [UpdateAction::Set {
            path: vec![PathElement::Attribute("v".to_owned())],
            value: Expr::Placeholder(":v".to_owned()),
        }];
        let partition = KeyCondition {
            pk_path: vec![PathElement::Attribute("id".to_owned())],
            pk_value: Expr::Placeholder(":v".to_owned()),
            sk_condition: None,
            extra_pk_conditions: vec![],
            extra_sk_conditions: vec![],
        };
        let put = [TransactWriteOp::Put {
            key_info: &account.key_info,
            item: &item,
            condition: None,
            maps: &maps,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        }];
        let k = &account.key_info;
        let sorted_key = crate::helpers::key("a", Some(AttributeValue::S("b".to_owned())));
        for (operation, result, class) in [
            (
                "GetItem",
                engine
                    .get_item(k, &key, ReadOptions::default())
                    .await
                    .map(drop),
                "Transient",
            ),
            (
                "GetItem with a sort key",
                engine
                    .get_item(&sorted.key_info, &sorted_key, ReadOptions::default())
                    .await
                    .map(drop),
                "Transient",
            ),
            (
                "TransactGetItems",
                engine
                    .transact_get_items(&[TransactGetOp {
                        key_info: k,
                        key: &key,
                    }])
                    .await
                    .map(drop),
                "Transient",
            ),
            (
                "Scan",
                engine
                    .scan(k, None, None, None, None, None, ReadOptions::default())
                    .await
                    .map(drop),
                "Transient",
            ),
            (
                "PutItem",
                engine
                    .put_item(k, item.clone(), false, None, &maps, None)
                    .await
                    .map(drop),
                "Transient",
            ),
            (
                "UpdateItem",
                engine
                    .update_item(k, &key, &set_v, false, false, None, &maps, None)
                    .await
                    .map(drop),
                "Transient",
            ),
            (
                "DeleteItem",
                engine
                    .delete_item(k, &key, false, None, &maps, None)
                    .await
                    .map(drop),
                "Transient",
            ),
            (
                "Query",
                engine
                    .query(
                        k,
                        &partition,
                        &maps,
                        true,
                        None,
                        None,
                        None,
                        ReadOptions::default(),
                    )
                    .await
                    .map(drop),
                "Transient",
            ),
            (
                "TransactWriteItems",
                engine.transact_write_items(&put, None).await.map(drop),
                "Internal",
            ),
        ] {
            let error = result.expect_err(operation);
            let found = match &error {
                StorageError::Transient(_) => "Transient",
                StorageError::Internal(_) => "Internal",
                _ => "another class",
            };
            assert_eq!(found, class, "{operation}: {error:?}");
        }

        without_quorum(engine.catalog_keyspace()).await;
        let credentials = extenddb_storage_cassandra::CassandraCredentialStore::new(
            engine.session_arc(),
            isolated.config.keyspace_prefix.clone(),
            None,
        );
        for (lookup, access_key_id) in [
            ("long-term key", "AKIAEXTENDDBUNAVAIL1"),
            ("session key", "ASIAEXTENDDBUNAVAIL1"),
        ] {
            let error = credentials.lookup_credential(access_key_id).await.err();
            assert!(
                matches!(error, Some(DynamoDbError::ServiceUnavailable(_))),
                "{lookup}: {error:?}"
            );
        }

        drop(isolated);
        crate::helpers::flush_pending_drops(&session).await;
    }

    /// A request that has written keeps `Internal` when a read after its
    /// write fails as one that no replica ran, because the write can have
    /// applied. PutItem, UpdateItem and DeleteItem, the requests BatchWriteItem
    /// sends, read `gsi_pending` after the base row committed. A
    /// TransactWriteItems whose ledger row is COMMITTING is committed by the
    /// recovery worker. The hook fails the first such read of each request.
    #[cfg(feature = "test-hooks")]
    #[tokio::test]
    async fn a_request_that_wrote_keeps_its_error() {
        use extenddb_core::expression::{Expr, ExpressionMaps, PathElement, UpdateAction};
        use extenddb_core::types::{AttributeValue, ReturnValuesOnConditionCheckFailure};
        use extenddb_storage::management_store::SettingsStore as _;
        use extenddb_storage::{DataEngine as _, ReadOptions, TransactWriteOp};
        use extenddb_storage_cassandra::test_hooks;

        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let isolated = crate::helpers::isolated_engine("wrote").await;
        let engine = &isolated.engine;
        let account =
            crate::helpers::isolated_gsi_account(&isolated, "Wrote", "WroteIdx", "gpk").await;
        let session = engine.session_arc();
        agreed(&session).await;
        // Index updates are queued, so every write reads `gsi_pending`.
        isolated
            .settings()
            .set_setting("index_propagation_delay_ms", "60000")
            .await
            .expect("queue the index updates");
        let k = &account.key_info;
        let mut maps = ExpressionMaps::default();
        maps.values
            .insert(":v".to_owned(), AttributeValue::S("y".to_owned()));
        let item = |id: &str| {
            let mut item = crate::helpers::key(id, None);
            item.insert("gpk".to_owned(), AttributeValue::S("g".to_owned()));
            item
        };
        for id in ["updated", "deleted"] {
            engine
                .put_item(k, item(id), false, None, &maps, None)
                .await
                .expect("put an item");
        }
        let set_v = [UpdateAction::Set {
            path: vec![PathElement::Attribute("v".to_owned())],
            value: Expr::Placeholder(":v".to_owned()),
        }];
        let transacted = item("transacted");
        let put = [TransactWriteOp::Put {
            key_info: k,
            item: &transacted,
            condition: None,
            maps: &maps,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        }];
        let key = |id: &str| crate::helpers::key(id, None);

        let keyspace = engine.account_keyspace(&k.account_id);
        test_hooks::fail_reads_after_write(&keyspace, 4);
        for (operation, result) in [
            (
                "PutItem",
                engine
                    .put_item(k, item("put"), false, None, &maps, None)
                    .await
                    .map(drop),
            ),
            (
                "UpdateItem",
                engine
                    .update_item(k, &key("updated"), &set_v, false, false, None, &maps, None)
                    .await
                    .map(drop),
            ),
            (
                "DeleteItem",
                engine
                    .delete_item(k, &key("deleted"), false, None, &maps, None)
                    .await
                    .map(drop),
            ),
            (
                "TransactWriteItems",
                engine.transact_write_items(&put, None).await.map(drop),
            ),
        ] {
            let error = result.expect_err(operation);
            assert!(
                matches!(error, StorageError::Internal(_)),
                "{operation}: {error:?}"
            );
        }
        test_hooks::fail_reads_after_write(&keyspace, 0);

        let read = |id: &'static str| async move {
            engine
                .get_item(k, &key(id), ReadOptions::default())
                .await
                .expect("read an item")
        };
        assert!(read("put").await.is_some(), "PutItem did not apply");
        assert_eq!(
            read("updated")
                .await
                .and_then(|item| item.get("v").cloned()),
            Some(AttributeValue::S("y".to_owned())),
            "UpdateItem did not apply"
        );
        assert!(read("deleted").await.is_none(), "DeleteItem did not apply");

        drop(isolated);
        crate::helpers::flush_pending_drops(&session).await;
    }

    /// The TTL audit skips an item whose repair answers `Transient`, the error
    /// of expiration work that holds the entry. A repair whose read fails
    /// after it wrote the bucket registration ends the pass with `Internal`
    /// instead, so the worker logs that the audit failed. The item is written
    /// before TTL is enabled and the backfill does not run, so the audit
    /// repairs it.
    #[cfg(feature = "test-hooks")]
    #[tokio::test]
    async fn a_ttl_audit_whose_read_after_a_write_fails_reports_the_error() {
        use extenddb_core::expression::ExpressionMaps;
        use extenddb_core::types::AttributeValue;
        use extenddb_storage::{DataEngine as _, MetadataEngine as _};
        use extenddb_storage_cassandra::test_hooks;

        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let isolated = crate::helpers::isolated_engine("ttlaudit").await;
        let engine = &isolated.engine;
        let account =
            crate::helpers::isolated_account(&isolated, table_input("TtlAudit", false)).await;
        let session = engine.session_arc();
        agreed(&session).await;
        crate::stream_disable::activate(engine).await;
        let k = &account.key_info;
        let mut item = crate::helpers::key("expiring", None);
        let tomorrow = chrono::Utc::now().timestamp() + 86_400;
        item.insert(
            "expires_at".to_owned(),
            AttributeValue::N(tomorrow.to_string()),
        );
        engine
            .put_item(k, item, false, None, &ExpressionMaps::default(), None)
            .await
            .expect("put an item");
        engine
            .update_ttl(&k.account_id, &k.table_name, "expires_at", true)
            .await
            .expect("enable TTL");

        let keyspace = engine.account_keyspace(&k.account_id);
        test_hooks::fail_reads_after_write(&keyspace, 1);
        let metrics = extenddb_core::metrics::MetricsCollector::new();
        let audit = engine
            .audit_ttl_queue_for_table(&k.account_id, &k.table_name, "expires_at", &metrics)
            .await;
        test_hooks::fail_reads_after_write(&keyspace, 0);
        assert!(
            matches!(audit, Err(StorageError::Internal(_))),
            "the audit: {audit:?}"
        );

        drop(isolated);
        crate::helpers::flush_pending_drops(&session).await;
    }
}

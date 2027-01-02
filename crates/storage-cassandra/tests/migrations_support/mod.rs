// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! What the catalog migration tests share: a session to the test node,
//! keyspaces of a test's own prefix, and statements followed by a schema
//! agreement wait.

use std::sync::Arc;
use std::time::Duration;

use extenddb_storage_cassandra::cassandra_util::CassandraSession;
use extenddb_storage_cassandra::engine::CassandraEngine;
use extenddb_storage_cassandra::migrations::{postcheck, wait_for_schema_agreement};

use crate::helpers;

pub const TIMEOUT: Duration = Duration::from_secs(60);

/// The columns and indexes migration 6 adds to the catalog keyspace.
pub const CATALOG_MIGRATION_6: &str =
    include_str!("../fixtures/0006_backup_catalog_index.expected.json");

/// The columns of `account_metrics`, which migration 10 creates in the
/// catalog keyspace in place of `metrics`, which it drops.
pub const CATALOG_MIGRATION_10: &str =
    include_str!("../fixtures/0010_account_metrics.expected.json");

/// The columns of `login_attempts_by_principal` and
/// `login_attempts_by_source`, which migration 17 creates in the catalog
/// keyspace in place of `login_attempts`, which it empties and keeps.
pub const CATALOG_MIGRATION_17: &str =
    include_str!("../fixtures/0017_login_attempts_by_source.expected.json");

/// The definitions a keyspace of `dir` (`catalog` or `account`) holds after
/// every migration: migration 1's, without `continuous_backups`, which
/// migration 5 drops, and in the catalog with what migration 6 adds, the
/// `warm_throughput` column migration 9 adds to `tables` and `indexes`,
/// `account_metrics` in place of `metrics` (migration 10), the
/// `table_class_updates` column migration 15 adds to `tables`, and the two
/// tables of failed logins that migration 17 adds.
///
/// # Panics
///
/// A committed file cannot be read or is not a definitions file.
#[must_use]
pub fn expected_definitions(dir: &str) -> postcheck::Definitions {
    let path = format!(
        "{}/migrations/{dir}/0001_baseline.expected.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let mut expected: postcheck::Definitions =
        serde_json::from_str(&std::fs::read_to_string(&path).expect("read")).expect("json");
    expected
        .columns
        .retain(|name, _| !name.starts_with("continuous_backups."));
    if dir == "catalog" {
        let added: postcheck::Definitions =
            serde_json::from_str(CATALOG_MIGRATION_6).expect("migration 6");
        expected.columns.extend(added.columns);
        expected.indexes.extend(added.indexes);
        expected
            .columns
            .retain(|name, _| !name.starts_with("metrics."));
        let added: postcheck::Definitions =
            serde_json::from_str(CATALOG_MIGRATION_10).expect("migration 10");
        expected.columns.extend(added.columns);
        expected.indexes.extend(added.indexes);
        let added: postcheck::Definitions =
            serde_json::from_str(CATALOG_MIGRATION_17).expect("migration 17");
        expected.columns.extend(added.columns);
        expected.indexes.extend(added.indexes);
        for column in [
            "tables.warm_throughput",
            "indexes.warm_throughput",
            "tables.table_class_updates",
        ] {
            expected.columns.insert(
                column.to_owned(),
                postcheck::Column {
                    kind: "regular".to_owned(),
                    position: -1,
                    clustering_order: "none".to_owned(),
                    data_type: "text".to_owned(),
                },
            );
        }
    }
    expected
}

/// Add IAM user `name` to `account` of the catalog of `prefix`, with the
/// columns and the self-service policy `create_user` writes. The row is a
/// plain insert: `create_user` also clears the failed logins of the name, in
/// tables that a catalog before migration 17 does not have, and inserts the
/// row with a lightweight transaction, which contends with others on the
/// account's partition on a loaded node.
pub async fn add_user(
    store: &extenddb_storage_cassandra::CassandraCatalogStore,
    prefix: &str,
    account: &str,
    name: &str,
) {
    use extenddb_storage::management_store::ManagementStore as _;
    let arn = format!("arn:aws:iam::{account}:user/{name}");
    store
        .session()
        .query_with_values(
            format!(
                "INSERT INTO {prefix}_catalog.iam_users \
                 (account_id, user_name, user_arn, password_hash, created_at) \
                 VALUES (?, ?, ?, ?, toTimestamp(now()))"
            ),
            cdrs_tokio::query_values!(account, name, arn.as_str(), None::<&str>),
        )
        .await
        .unwrap_or_else(|e| panic!("user {name}: {e}"));
    let self_service = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Action": [
                "iam:CreateAccessKey",
                "iam:DeleteAccessKey",
                "iam:ListAccessKeys",
                "iam:ChangePassword"
            ],
            "Resource": arn
        }]
    });
    store
        .put_policy(account, "user", name, "SelfServicePolicy", &self_service)
        .await
        .expect("self-service policy");
}

pub async fn session() -> Arc<CassandraSession> {
    Arc::new(
        CassandraEngine::create_session(&helpers::test_config())
            .await
            .expect("connect"),
    )
}

/// A prefix of this test's own, whose keyspaces are dropped at the end.
pub fn new_prefix(tag: &str) -> (String, helpers::DropKeyspacesOnDrop) {
    let prefix = format!("p2m_{tag}_{}", &helpers::unique_test_id()[..8]);
    let drops = helpers::DropKeyspacesOnDrop(vec![
        format!("{prefix}_catalog"),
        format!("{prefix}_account_111111111111"),
    ]);
    (prefix, drops)
}

/// Run `statement`, then wait until every live node agrees on the schema,
/// so the next statement finds what this one created on whichever node it
/// reaches (#637).
pub async fn cql(session: &CassandraSession, statement: &str) {
    session
        .query(statement)
        .await
        .unwrap_or_else(|e| panic!("{statement}: {e}"));
    wait_for_schema_agreement(session)
        .await
        .unwrap_or_else(|e| panic!("after {statement}: {e}"));
}

pub async fn keyspace(session: &CassandraSession, name: &str) {
    cql(
        session,
        &format!(
            "CREATE KEYSPACE IF NOT EXISTS {name} WITH replication = {{'class': \
             'SimpleStrategy', 'replication_factor': 1}}"
        ),
    )
    .await;
}

/// A TCP proxy in front of the test node that stops passing bytes on
/// command: a node that never answers, for the tests of the request bounds.
/// Connections through it stay open, so the driver waits for an answer that
/// never comes rather than failing on a closed connection.
// tests/migrations_stopped.rs compiles this module too and uses no proxy.
#[allow(dead_code)]
pub struct SilencingProxy {
    pub address: String,
    silent: Arc<std::sync::atomic::AtomicBool>,
    drop_next: Arc<std::sync::Mutex<Option<&'static str>>>,
    accepting: tokio::task::JoinHandle<()>,
}

#[allow(dead_code)]
impl SilencingProxy {
    pub async fn in_front_of(upstream: String) -> Self {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{TcpListener, TcpStream};

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the proxy");
        let address = listener.local_addr().expect("proxy address").to_string();
        let silent = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = Arc::clone(&silent);
        let drop_next = Arc::new(std::sync::Mutex::new(None));
        let dropping = Arc::clone(&drop_next);
        let accepting = tokio::spawn(async move {
            loop {
                let Ok((client, _)) = listener.accept().await else {
                    return;
                };
                let upstream = upstream.clone();
                let flag = Arc::clone(&flag);
                let dropping = Arc::clone(&dropping);
                tokio::spawn(async move {
                    let Ok(server) = TcpStream::connect(&upstream).await else {
                        return;
                    };
                    let (mut from_client, mut to_client) = client.into_split();
                    let (mut from_server, mut to_server) = server.into_split();
                    // Each direction: pass bytes until the proxy is silent,
                    // then read and drop them, so neither side sees the
                    // connection close.
                    let silent = Arc::clone(&flag);
                    let up = tokio::spawn(async move {
                        let dropping = dropping;
                        let mut buf = [0u8; 16384];
                        loop {
                            let n = match from_client.read(&mut buf).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => n,
                            };
                            if silent.load(std::sync::atomic::Ordering::SeqCst) {
                                continue;
                            }
                            // The armed request is not sent and its
                            // connection closes, once.
                            let hit = {
                                let mut armed = dropping.lock().unwrap();
                                let hit = armed.is_some_and(|text: &str| {
                                    buf[..n].windows(text.len()).any(|w| w == text.as_bytes())
                                });
                                if hit {
                                    *armed = None;
                                }
                                hit
                            };
                            if hit {
                                return;
                            }
                            if to_server.write_all(&buf[..n]).await.is_err() {
                                return;
                            }
                        }
                    });
                    let silent = Arc::clone(&flag);
                    let down = tokio::spawn(async move {
                        let mut buf = [0u8; 16384];
                        loop {
                            let n = match from_server.read(&mut buf).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => n,
                            };
                            if silent.load(std::sync::atomic::Ordering::SeqCst) {
                                continue;
                            }
                            if to_client.write_all(&buf[..n]).await.is_err() {
                                return;
                            }
                        }
                    });
                    let _ = tokio::join!(up, down);
                });
            }
        });
        Self {
            address,
            silent,
            drop_next,
            accepting,
        }
    }

    /// From now on no byte passes in either direction.
    pub fn go_silent(&self) {
        self.silent.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Drop the next request whose bytes hold `text` and close the
    /// connection that carried it. Later connections pass as before.
    pub fn drop_next_request(&self, text: &'static str) {
        *self.drop_next.lock().unwrap() = Some(text);
    }

    /// A session to the test node whose query plans hold only the proxy. On
    /// two nodes a session from `session()` would also send requests straight
    /// to the second node, which answers while the proxy is silent.
    pub async fn session(&self) -> Arc<CassandraSession> {
        pinned_session(&self.address).await
    }
}

/// A session whose query plans hold only the node reached at
/// `contact_point`, a host name or address with a port. The driver reads
/// the other nodes of a cluster from `system.peers_v2` (`system.peers`
/// before Cassandra 4.0) and sends requests to every node in turn; this
/// session leaves every node but that one out of its query plans. The schema
/// agreement wait still asks every node for its version, on a connection to
/// each. Like `CassandraEngine::create_session`, it logs in with the test
/// credentials when both are set and gives up on the connect after 10 s.
// tests/migrations_stopped.rs compiles this module too and uses no pinned
// session.
#[allow(dead_code)]
pub async fn pinned_session(contact_point: &str) -> Arc<CassandraSession> {
    use cdrs_tokio::authenticators::{
        NoneAuthenticatorProvider, StaticPasswordAuthenticatorProvider,
    };
    use cdrs_tokio::cluster::session::{SessionBuilder, TcpSessionBuilder};
    use cdrs_tokio::cluster::topology::NodeDistance;
    use cdrs_tokio::cluster::{NodeInfo, NodeTcpConfigBuilder};
    use cdrs_tokio::load_balancing::RoundRobinLoadBalancingStrategy;
    use cdrs_tokio::load_balancing::node_distance_evaluator::NodeDistanceEvaluator;

    struct OnlyThrough(std::net::SocketAddr);

    impl NodeDistanceEvaluator for OnlyThrough {
        fn compute_distance(&self, node: &NodeInfo) -> Option<NodeDistance> {
            (node.broadcast_rpc_address == self.0).then_some(NodeDistance::Local)
        }
    }

    let config = helpers::test_config();
    // The node reached at the contact point carries the address the driver
    // connected to, so the contact point is resolved once and the session is
    // given that address.
    let address = tokio::net::lookup_host(contact_point)
        .await
        .ok()
        .and_then(|mut found| found.next())
        .unwrap_or_else(|| panic!("contact point {contact_point} does not resolve"));
    let nodes = NodeTcpConfigBuilder::new().with_contact_point(address.to_string().into());
    let nodes = if let (Some(username), Some(password)) = (&config.username, &config.password) {
        nodes.with_authenticator_provider(Arc::new(StaticPasswordAuthenticatorProvider::new(
            username, password,
        )))
    } else {
        nodes.with_authenticator_provider(Arc::new(NoneAuthenticatorProvider))
    };
    let nodes = nodes.build().await.expect("the node config");
    let session = tokio::time::timeout(
        Duration::from_secs(10),
        TcpSessionBuilder::new(RoundRobinLoadBalancingStrategy::new(), nodes)
            .with_node_distance_evaluator(Box::new(OnlyThrough(address)))
            .build(),
    )
    .await
    .unwrap_or_else(|_| panic!("no session to {contact_point} within 10 s"))
    .unwrap_or_else(|e| panic!("connect to {contact_point}: {e}"));
    Arc::new(CassandraSession::Tcp(session))
}

impl Drop for SilencingProxy {
    fn drop(&mut self) {
        self.accepting.abort();
    }
}

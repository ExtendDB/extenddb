// Copyright 2026 ExtendDB Contributors
// SPDX-License-Identifier: Apache-2.0

//! `[storage.cassandra.tls]` against nodes that require TLS (issue #472).
//!
//! The `cassandra-tls` job of `integration-cassandra.yml` starts the nodes
//! with `devtools/start-cassandra-tls-nodes` and sets these variables. Without
//! them the suite skips, and under `EXTENDDB_TEST_CASSANDRA=required` it fails:
//!
//! - `EXTENDDB_TEST_CASSANDRA_TLS_DIR`: a directory with `ca.pem` (the CA
//!   the node certificates are signed with), `other-ca.pem` (a CA that
//!   signed none of them), `client.pem` and `client-key.pem` (a client
//!   certificate the CA signed, the key readable by its owner only).
//! - `EXTENDDB_TEST_CASSANDRA_TLS_CONTACT_POINT`: a node that requires TLS
//!   and presents a certificate for `localhost` and `127.0.0.1`, given as an
//!   IP address (`127.0.0.1:<port>`), so that its first row checks the node
//!   against its IP address.
//! - `EXTENDDB_TEST_CASSANDRA_MTLS_CONTACT_POINT`: such a node that also
//!   requires a client certificate (`require_client_auth: true`).
//! - `EXTENDDB_TEST_CASSANDRA_TLS_DNS_CONTACT_POINT`: `localhost:<port>`, a
//!   node that requires TLS and presents a certificate for `localhost` only.
//!
//! The nodes use `PasswordAuthenticator` with `cassandra`/`cassandra`, as
//! the plaintext test node does.

use std::time::Duration;

use extenddb_storage::bootstrapper::Bootstrapper as _;
use extenddb_storage::config::StorageConfig as _;
use extenddb_storage::error::StorageError;
use extenddb_storage::migrations::{CatalogMigrations as _, Target};
use extenddb_storage_cassandra::config::{CassandraStorageConfig, CassandraTlsConfig};
use extenddb_storage_cassandra::migrations::{CassandraCatalogMigrations, Deployment};
use extenddb_storage_cassandra::{CassandraBootstrapper, CassandraEngine};

/// What a session build with one section against one node must do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expect {
    /// The session is built and runs a statement.
    Connects,
    /// The TLS handshake fails, and the message gives this cause.
    Refused(&'static str),
    /// A plaintext session fails against a node that is up.
    RefusedInPlaintext,
}

/// The value of `name`, or `None` to skip the suite; under
/// `EXTENDDB_TEST_CASSANDRA=required` an unset variable fails it.
fn variable(name: &str) -> Option<String> {
    let value = std::env::var(name).ok();
    if value.is_none() {
        assert!(
            std::env::var("EXTENDDB_TEST_CASSANDRA").as_deref() != Ok("required"),
            "EXTENDDB_TEST_CASSANDRA=required and {name} is not set"
        );
        eprintln!("skipping: {name} is not set");
    }
    value
}

/// The test config for `contact_point`, with `tls`.
fn config(contact_point: &str, tls: Option<CassandraTlsConfig>) -> CassandraStorageConfig {
    let mut config = CassandraStorageConfig::new(vec![contact_point.to_owned()]);
    config.username = Some("cassandra".to_owned());
    config.password = Some("cassandra".to_owned());
    config.max_connections = 2;
    config.tls = tls;
    config.rebuild_cached_connection_string();
    config
}

/// One row: the node, the section, and what must happen.
struct Row {
    name: &'static str,
    contact_point: String,
    tls: Option<CassandraTlsConfig>,
    expect: Expect,
}

/// The node certificate is checked against the configured CA and for the
/// server name, which defaults to the contact point's host name when it is
/// given as one, and else to the node's IP address; a node that
/// requires a client certificate gets one from the section and refuses a
/// session without it; and a plaintext session is refused by a node that
/// requires TLS. A refused row names the handshake's cause, so a node that
/// is down cannot pass it.
#[tokio::test(flavor = "multi_thread")]
async fn tls_sections_against_nodes_that_require_tls() {
    let Some(dir) = variable("EXTENDDB_TEST_CASSANDRA_TLS_DIR") else {
        return;
    };
    let file = |name: &str| Some(format!("{dir}/{name}"));
    let host_of = |point: &str| point.rsplit_once(':').map_or(point, |(h, _)| h).to_owned();
    let mut rows = Vec::new();
    if let Some(point) = variable("EXTENDDB_TEST_CASSANDRA_TLS_CONTACT_POINT") {
        rows.extend([
            Row {
                name: "the right CA, the node's IP address as the server name",
                contact_point: point.clone(),
                tls: Some(CassandraTlsConfig {
                    ca_path: file("ca.pem"),
                    ..Default::default()
                }),
                expect: Expect::Connects,
            },
            Row {
                name: "the right CA, localhost as server_name",
                contact_point: point.clone(),
                tls: Some(CassandraTlsConfig {
                    ca_path: file("ca.pem"),
                    server_name: Some("localhost".to_owned()),
                    ..Default::default()
                }),
                expect: Expect::Connects,
            },
            Row {
                name: "a CA that did not sign the node certificate",
                contact_point: point.clone(),
                tls: Some(CassandraTlsConfig {
                    ca_path: file("other-ca.pem"),
                    ..Default::default()
                }),
                expect: Expect::Refused("invalid peer certificate: UnknownIssuer"),
            },
            Row {
                name: "a server name the node certificate is not for",
                contact_point: point.clone(),
                tls: Some(CassandraTlsConfig {
                    ca_path: file("ca.pem"),
                    server_name: Some("cassandra.example".to_owned()),
                    ..Default::default()
                }),
                expect: Expect::Refused("certificate not valid for name \"cassandra.example\""),
            },
            Row {
                name: "a section with enabled = false against a node that requires TLS",
                contact_point: point.clone(),
                tls: Some(CassandraTlsConfig {
                    enabled: false,
                    ca_path: file("ca.pem"),
                    ..Default::default()
                }),
                expect: Expect::RefusedInPlaintext,
            },
            Row {
                name: "no section against a node that requires TLS",
                contact_point: point,
                tls: None,
                expect: Expect::RefusedInPlaintext,
            },
        ]);
    }
    if let Some(point) = variable("EXTENDDB_TEST_CASSANDRA_MTLS_CONTACT_POINT") {
        rows.extend([
            Row {
                name: "the client certificate for a node that requires one",
                contact_point: point.clone(),
                tls: Some(CassandraTlsConfig {
                    ca_path: file("ca.pem"),
                    client_cert_path: file("client.pem"),
                    client_key_path: file("client-key.pem"),
                    ..Default::default()
                }),
                expect: Expect::Connects,
            },
            Row {
                name: "no client certificate for a node that requires one",
                contact_point: point,
                tls: Some(CassandraTlsConfig {
                    ca_path: file("ca.pem"),
                    ..Default::default()
                }),
                expect: Expect::Refused("received fatal alert: CertificateRequired"),
            },
        ]);
    }
    if let Some(point) = variable("EXTENDDB_TEST_CASSANDRA_TLS_DNS_CONTACT_POINT") {
        let ip_point = point.replacen("localhost", "127.0.0.1", 1);
        rows.extend([
            Row {
                name: "a certificate for localhost only, the contact point's host name",
                contact_point: point.clone(),
                tls: Some(CassandraTlsConfig {
                    ca_path: file("ca.pem"),
                    ..Default::default()
                }),
                expect: Expect::Connects,
            },
            Row {
                name: "a certificate for localhost only, the contact point's host name, \
                       and a server name the certificate is not for",
                contact_point: point,
                tls: Some(CassandraTlsConfig {
                    ca_path: file("ca.pem"),
                    server_name: Some("cassandra.example".to_owned()),
                    ..Default::default()
                }),
                expect: Expect::Refused("certificate not valid for name \"cassandra.example\""),
            },
            Row {
                name: "a certificate for localhost only, a contact point given as an IP address",
                contact_point: ip_point,
                tls: Some(CassandraTlsConfig {
                    ca_path: file("ca.pem"),
                    ..Default::default()
                }),
                expect: Expect::Refused("certificate not valid for name \"127.0.0.1\""),
            },
        ]);
    }
    assert!(
        !rows.is_empty(),
        "EXTENDDB_TEST_CASSANDRA_TLS_DIR is set but no contact point variable is"
    );

    for row in rows {
        let name = format!("{} ({})", row.name, host_of(&row.contact_point));
        let built = CassandraEngine::create_session(&config(&row.contact_point, row.tls)).await;
        match (row.expect, built) {
            (Expect::Connects, Ok(session)) => {
                let answer = session
                    .query("SELECT release_version FROM system.local")
                    .await
                    .unwrap_or_else(|e| panic!("{name}: the statement failed: {e}"));
                let rows = answer
                    .response_body()
                    .expect("a response body")
                    .into_rows()
                    .expect("rows");
                assert_eq!(rows.len(), 1, "{name}: one row");
                eprintln!("{name}: connected and ran a statement");
            }
            (Expect::Connects, Err(e)) => panic!("{name}: refused: {e}"),
            (_, Ok(_)) => panic!("{name}: connected, must be refused"),
            (Expect::Refused(cause), Err(StorageError::Connection(message))) => {
                assert!(
                    message.contains("The TLS handshake with ") && message.contains(cause),
                    "{name}: refused without the cause {cause:?}: {message}"
                );
                eprintln!("{name}: refused: {message}");
            }
            (Expect::RefusedInPlaintext, Err(StorageError::Connection(message))) => {
                // The node is up, so the session failed on the protocol: a
                // node that requires TLS closes a plaintext connection.
                let address = row.contact_point.clone();
                let up = tokio::net::TcpStream::connect(&address).await;
                assert!(up.is_ok(), "{name}: the node is down: {up:?}: {message}");
                assert!(
                    message.contains("Failed to build session"),
                    "{name}: refused before a connection: {message}"
                );
                eprintln!("{name}: refused: {message}");
            }
            (_, Err(e)) => panic!("{name}: refused with another error: {e}"),
        }
    }
}

/// `init` and the commands that get only the config's connection string
/// (`migrate`, `settings`, `verify`, `encryption-key`) against a node that
/// requires TLS. `init` reads the section from its config file, creates the
/// catalog keyspace over its admin session and takes the migration lock on
/// its `init_target()`; a deployment built from the connection string
/// connects and runs a statement. The keyspace `extenddb_tls_init_catalog`
/// stays on the node, and a second run reuses it.
#[tokio::test(flavor = "multi_thread")]
async fn init_and_the_connection_string_commands_connect_over_tls() {
    let (Some(dir), Some(point)) = (
        variable("EXTENDDB_TEST_CASSANDRA_TLS_DIR"),
        variable("EXTENDDB_TEST_CASSANDRA_TLS_CONTACT_POINT"),
    ) else {
        return;
    };
    let files = tempfile::tempdir().expect("a temporary directory");
    let file = files.path().join("extenddb.toml");
    std::fs::write(
        &file,
        format!(
            "[storage.cassandra]\ncontact_points = [\"{point}\"]\nusername = \"cassandra\"\n\
             password = \"cassandra\"\nkeyspace_prefix = \"extenddb_tls_init\"\n\
             replication_factor = 1\n\n[storage.cassandra.tls]\nca_path = \"{dir}/ca.pem\"\n"
        ),
    )
    .expect("write the config file");
    let args = [
        "--cassandra-user",
        "cassandra",
        "--cassandra-pass",
        "cassandra",
    ]
    .map(String::from);
    let bootstrapper = CassandraBootstrapper::from_config(file.to_str().expect("utf-8"), &args)
        .await
        .expect("init's admin session");
    bootstrapper
        .create_catalog_db()
        .await
        .expect("the catalog keyspace");
    let lock = CassandraCatalogMigrations
        .lock(&bootstrapper.init_target(), Duration::from_secs(30))
        .await
        .expect("init's migration lock");
    CassandraCatalogMigrations.release(lock).await;
    eprintln!("init: took and released the migration lock");

    let config = config(
        &point,
        Some(CassandraTlsConfig {
            ca_path: Some(format!("{dir}/ca.pem")),
            ..Default::default()
        }),
    );
    let session = Deployment::from_target(&Target::at(config.connection_config()))
        .expect("a deployment")
        .connect()
        .await
        .expect("a session from the connection string");
    session
        .query("SELECT release_version FROM system.local")
        .await
        .expect("a statement");
    eprintln!("the connection string: connected and ran a statement");
}

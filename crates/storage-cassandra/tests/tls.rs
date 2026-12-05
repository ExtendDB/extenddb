// Copyright 2026 ExtendDB Contributors
// SPDX-License-Identifier: Apache-2.0

//! `[storage.cassandra.tls]` against nodes that require TLS (issue #472).
//!
//! The nodes CI starts are plaintext, so this suite runs only where these
//! variables point at nodes made for it, and skips otherwise:
//!
//! - `EXTENDDB_TEST_CASSANDRA_TLS_DIR`: a directory with `ca.pem` (the CA
//!   the node certificates are signed with), `other-ca.pem` (a CA that
//!   signed none of them), `client.pem` and `client-key.pem` (a client
//!   certificate the CA signed, the key readable by its owner only).
//! - `EXTENDDB_TEST_CASSANDRA_TLS_CONTACT_POINT`: a node that requires TLS
//!   and presents a certificate for `localhost` and `127.0.0.1`.
//! - `EXTENDDB_TEST_CASSANDRA_MTLS_CONTACT_POINT`: such a node that also
//!   requires a client certificate (`require_client_auth: true`).
//!
//! Both nodes use `PasswordAuthenticator` with `cassandra`/`cassandra`, as
//! the plaintext test node does.

use extenddb_storage::error::StorageError;
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::config::{CassandraStorageConfig, CassandraTlsConfig};

/// What a session build with one section against one node must do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expect {
    /// The session is built and runs a statement.
    Connects,
    /// The build fails with a connection error before the 10 s bound.
    Refused,
}

/// A section with the file settings unset.
fn section() -> CassandraTlsConfig {
    CassandraTlsConfig {
        enabled: true,
        ca_path: None,
        server_name: None,
        client_cert_path: None,
        client_key_path: None,
    }
}

/// The test config for `contact_point`, with `tls`.
fn config(contact_point: &str, tls: Option<CassandraTlsConfig>) -> CassandraStorageConfig {
    let mut config = CassandraStorageConfig::new(vec![contact_point.to_owned()]);
    config.username = Some("cassandra".to_owned());
    config.password = Some("cassandra".to_owned());
    config.max_connections = 2;
    config.tls = tls;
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
/// server name, which defaults to the contact point's host; a node that
/// requires a client certificate gets one from the section and refuses a
/// session without it; and a plaintext session is refused by a node that
/// requires TLS.
#[tokio::test(flavor = "multi_thread")]
async fn tls_sections_against_nodes_that_require_tls() {
    let Ok(dir) = std::env::var("EXTENDDB_TEST_CASSANDRA_TLS_DIR") else {
        eprintln!("skipping: EXTENDDB_TEST_CASSANDRA_TLS_DIR is not set");
        return;
    };
    let file = |name: &str| Some(format!("{dir}/{name}"));
    let host_of = |point: &str| point.rsplit_once(':').map_or(point, |(h, _)| h).to_owned();
    let mut rows = Vec::new();
    if let Ok(point) = std::env::var("EXTENDDB_TEST_CASSANDRA_TLS_CONTACT_POINT") {
        // The same node by its IP, so the default server name is checked
        // as an IP address too.
        let port = point.rsplit_once(':').map_or("9042", |(_, p)| p);
        let by_ip = format!("127.0.0.1:{port}");
        rows.extend([
            Row {
                name: "the right CA, the contact point's host as the server name",
                contact_point: point.clone(),
                tls: Some(CassandraTlsConfig {
                    ca_path: file("ca.pem"),
                    ..section()
                }),
                expect: Expect::Connects,
            },
            Row {
                name: "the right CA, the contact point's IP as the server name",
                contact_point: by_ip,
                tls: Some(CassandraTlsConfig {
                    ca_path: file("ca.pem"),
                    ..section()
                }),
                expect: Expect::Connects,
            },
            Row {
                name: "a CA that did not sign the node certificate",
                contact_point: point.clone(),
                tls: Some(CassandraTlsConfig {
                    ca_path: file("other-ca.pem"),
                    ..section()
                }),
                expect: Expect::Refused,
            },
            Row {
                name: "a server name the node certificate is not for",
                contact_point: point.clone(),
                tls: Some(CassandraTlsConfig {
                    ca_path: file("ca.pem"),
                    server_name: Some("cassandra.example".to_owned()),
                    ..section()
                }),
                expect: Expect::Refused,
            },
            Row {
                name: "a section with enabled = false against a node that requires TLS",
                contact_point: point.clone(),
                tls: Some(CassandraTlsConfig {
                    enabled: false,
                    ca_path: file("ca.pem"),
                    ..section()
                }),
                expect: Expect::Refused,
            },
            Row {
                name: "no section against a node that requires TLS",
                contact_point: point,
                tls: None,
                expect: Expect::Refused,
            },
        ]);
    }
    if let Ok(point) = std::env::var("EXTENDDB_TEST_CASSANDRA_MTLS_CONTACT_POINT") {
        rows.extend([
            Row {
                name: "the client certificate a node that requires one",
                contact_point: point.clone(),
                tls: Some(CassandraTlsConfig {
                    ca_path: file("ca.pem"),
                    client_cert_path: file("client.pem"),
                    client_key_path: file("client-key.pem"),
                    ..section()
                }),
                expect: Expect::Connects,
            },
            Row {
                name: "no client certificate for a node that requires one",
                contact_point: point,
                tls: Some(CassandraTlsConfig {
                    ca_path: file("ca.pem"),
                    ..section()
                }),
                expect: Expect::Refused,
            },
        ]);
    }
    assert!(
        !rows.is_empty(),
        "EXTENDDB_TEST_CASSANDRA_TLS_DIR is set but neither contact point variable is"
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
            (Expect::Refused, Ok(_)) => panic!("{name}: connected, must be refused"),
            (Expect::Refused, Err(StorageError::Connection(message))) => {
                assert!(
                    !message.contains("Connection timeout"),
                    "{name}: refused by the 10 s bound, not by the handshake: {message}"
                );
                eprintln!("{name}: refused: {message}");
            }
            (Expect::Refused, Err(e)) => panic!("{name}: refused with another error: {e}"),
        }
    }
}

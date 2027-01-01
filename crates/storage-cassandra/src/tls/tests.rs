// Copyright 2026 ExtendDB Contributors
// SPDX-License-Identifier: Apache-2.0

//! `[storage.cassandra.tls]`: the client configuration it builds, the
//! handshakes that configuration refuses, and the settings it refuses.

use std::path::Path;
use std::sync::Arc;

use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair};
use rustls::pki_types::{PrivateKeyDer, ServerName};
use rustls::{ClientConnection, ServerConfig, ServerConnection};

use crate::config::CassandraTlsConfig;

/// A self-signed certificate for `localhost` and its key, written to
/// `cert.pem` and `key.pem` in `dir`, the key at `key_mode`.
fn write_certified_key(dir: &Path, key_mode: u32) -> (String, String) {
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])
        .expect("a self-signed certificate");
    let cert = dir.join("cert.pem");
    let key = dir.join("key.pem");
    std::fs::write(&cert, certified.cert.pem()).expect("write the certificate");
    std::fs::write(&key, certified.signing_key.serialize_pem()).expect("write the key");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(key_mode))
            .expect("set the key mode");
    }
    #[cfg(not(unix))]
    let _ = key_mode;
    (path_string(&cert), path_string(&key))
}

fn path_string(path: &Path) -> String {
    path.to_str().expect("utf-8 path").to_owned()
}

/// A CA bundle alone gives a configuration that sends no client
/// certificate; with a client certificate and its key, owner-only, the
/// configuration sends the certificate, and so it does when the key path is
/// a symlink to that key, which is judged and read by its target.
#[cfg(unix)]
#[test]
fn the_client_certificate_is_sent_only_when_the_section_names_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (cert, key) = write_certified_key(dir.path(), 0o600);
    let link = dir.path().join("key-link.pem");
    std::os::unix::fs::symlink(&key, &link).expect("symlink to the key");
    let rows = [
        (
            CassandraTlsConfig {
                ca_path: Some(cert.clone()),
                ..Default::default()
            },
            false,
        ),
        (
            CassandraTlsConfig {
                ca_path: Some(cert.clone()),
                client_cert_path: Some(cert.clone()),
                client_key_path: Some(key),
                ..Default::default()
            },
            true,
        ),
        (
            CassandraTlsConfig {
                ca_path: Some(cert.clone()),
                client_cert_path: Some(cert.clone()),
                client_key_path: Some(path_string(&link)),
                ..Default::default()
            },
            true,
        ),
    ];
    for (section, sends) in rows {
        let config = section.client_config().expect("a client configuration");
        assert_eq!(
            config.client_auth_cert_resolver.has_certs(),
            sends,
            "{section:?}"
        );
    }
}

/// A self-signed CA certificate and its key.
fn authority(name: &str) -> CertifiedIssuer<'static, KeyPair> {
    let mut params = CertificateParams::new(Vec::<String>::new()).expect("CA parameters");
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.distinguished_name.push(DnType::CommonName, name);
    CertifiedIssuer::self_signed(params, KeyPair::generate().expect("a CA key")).expect("a CA")
}

/// Records between the two ends of a handshake in memory until it
/// completes, or until one end refuses it.
fn handshake(
    client: &mut ClientConnection,
    server: &mut ServerConnection,
) -> Result<(), rustls::Error> {
    let mut records = Vec::new();
    for _ in 0..10 {
        if !client.is_handshaking() && !server.is_handshaking() {
            return Ok(());
        }
        records.clear();
        client
            .write_tls(&mut records)
            .expect("the client's records");
        server
            .read_tls(&mut records.as_slice())
            .expect("records to the server");
        server.process_new_packets()?;
        records.clear();
        server
            .write_tls(&mut records)
            .expect("the server's records");
        client
            .read_tls(&mut records.as_slice())
            .expect("records to the client");
        client.process_new_packets()?;
    }
    panic!("the handshake did not finish in 10 rounds");
}

/// The client configuration checks the node certificate on each handshake,
/// whatever the node: a handshake in memory with a server that presents a
/// certificate the CA signed for `localhost` completes, and one with a
/// certificate another CA signed, a certificate for another name or an
/// expired certificate is refused with that reason. `tests/tls.rs` runs the
/// checks against Cassandra nodes made for it; CI runs this test.
#[test]
fn the_node_certificate_is_checked_on_each_handshake() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ca = authority("ExtendDB test CA");
    let other_ca = authority("another CA");
    let ca_path = dir.path().join("ca.pem");
    std::fs::write(&ca_path, ca.pem()).expect("write the CA");
    let client_config = CassandraTlsConfig {
        ca_path: Some(path_string(&ca_path)),
        ..Default::default()
    }
    .client_config()
    .expect("a client configuration");

    // The node certificate's issuer, its name, whether it expired, and the
    // refusal (the `CertificateError` variant) or `None` for a handshake that
    // completes.
    let rows = [
        (&ca, "localhost", false, None),
        (&other_ca, "localhost", false, Some("UnknownIssuer")),
        (&ca, "other.example", false, Some("NotValidForNameContext")),
        (&ca, "localhost", true, Some("ExpiredContext")),
    ];
    for (issuer, name, expired, refusal) in rows {
        let what = format!("{name}, expired {expired}, refusal {refusal:?}");
        let key = KeyPair::generate().expect("a node key");
        let mut params = CertificateParams::new(vec![name.to_owned()]).expect("node parameters");
        if expired {
            params.not_before = rcgen::date_time_ymd(2020, 1, 1);
            params.not_after = rcgen::date_time_ymd(2020, 1, 2);
        }
        let cert = params
            .signed_by(&key, &**issuer)
            .expect("a node certificate");
        let server_config = ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.der().clone()],
            PrivateKeyDer::Pkcs8(key.serialize_der().into()),
        )
        .expect("a server configuration");
        let mut client = ClientConnection::new(
            client_config.clone(),
            ServerName::try_from("localhost").expect("a server name"),
        )
        .expect("a client connection");
        let mut server =
            ServerConnection::new(Arc::new(server_config)).expect("a server connection");
        match (refusal, handshake(&mut client, &mut server)) {
            (None, Ok(())) => {}
            (Some(variant), Err(rustls::Error::InvalidCertificate(e))) => {
                assert!(format!("{e:?}").starts_with(variant), "{what}: {e:?}");
            }
            (_, got) => panic!("{what}: {got:?}"),
        }
    }
}

/// The refusals, each with the setting named: a client key the KEK file's
/// rule refuses (its group can read it), a missing file, a file with no
/// certificate, a client certificate without its key, and a server name that
/// is neither a DNS name nor an IP address.
#[cfg(unix)]
#[test]
fn a_bad_section_is_refused_with_the_setting_named() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (cert, key) = write_certified_key(dir.path(), 0o640);
    let missing = path_string(&dir.path().join("missing.pem"));
    let empty = dir.path().join("empty.pem");
    std::fs::write(&empty, "not a certificate\n").expect("write");
    let empty = path_string(&empty);
    // A key file the PEM parser refuses, with a line that must not reach
    // the message, and the fault the message gives instead.
    let malformed = |name: &str, text: &str| {
        let path = dir.path().join(name);
        std::fs::write(&path, text).expect("write");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
                .expect("set the key mode");
        }
        CassandraTlsConfig {
            ca_path: Some(cert.clone()),
            client_cert_path: Some(cert.clone()),
            client_key_path: Some(path_string(&path)),
            ..Default::default()
        }
    };
    let begin = "-----BEGIN PRIVATE KEY-----\n";
    let end = "-----END PRIVATE KEY-----\n";
    let rows: [(CassandraTlsConfig, &str); 9] = [
        (
            malformed("begin.pem", "-----BEGIN PRIVATE KEY Secret1\n"),
            "begin.pem\": a PEM BEGIN line is malformed",
        ),
        (
            malformed("base64.pem", &format!("{begin}Secret*1\n{end}")),
            "base64.pem\": a PEM section is not valid base64",
        ),
        (
            malformed("end.pem", &format!("{begin}U2VjcmV0MQ==\n")),
            "end.pem\": a PEM section has no END line",
        ),
        (
            malformed("none.pem", "Secret1\n"),
            "none.pem\": the file holds no private key",
        ),
        (
            CassandraTlsConfig {
                ca_path: Some(cert.clone()),
                client_cert_path: Some(cert.clone()),
                client_key_path: Some(key.clone()),
                ..Default::default()
            },
            "group access is accepted only on a file that root owns; remove it with `chmod g-rwx`",
        ),
        (
            CassandraTlsConfig {
                ca_path: Some(missing.clone()),
                ..Default::default()
            },
            "cannot read ca_path",
        ),
        (
            CassandraTlsConfig {
                ca_path: Some(empty.clone()),
                ..Default::default()
            },
            "holds no certificate",
        ),
        (
            CassandraTlsConfig {
                ca_path: Some(cert.clone()),
                client_cert_path: Some(cert.clone()),
                ..Default::default()
            },
            "client_cert_path and client_key_path are set together or not at all",
        ),
        (
            CassandraTlsConfig {
                ca_path: Some(cert.clone()),
                server_name: Some("not a name".to_owned()),
                ..Default::default()
            },
            "server_name \"not a name\" is not a DNS name or an IP address",
        ),
    ];
    for (section, expected) in rows {
        let err = match &section.server_name {
            Some(_) => section.server_name().map(|_| ()).expect_err(expected),
            None => section.client_config().map(|_| ()).expect_err(expected),
        }
        .to_string();
        assert!(err.contains("[storage.cassandra.tls]"), "{err}");
        assert!(err.contains(expected), "{err}");
        assert!(!err.contains("Secret") && !err.contains("83, 101"), "{err}");
    }
}

/// Every node is checked against `server_name` when it is set. Without it
/// `server_name()` is `None`, and each node is checked against the IP
/// address the driver connects to it at, IPv4 or IPv6.
#[test]
fn each_node_is_checked_against_its_address_without_server_name() {
    assert_eq!(
        CassandraTlsConfig::default().server_name().expect("valid"),
        None
    );
    let named = CassandraTlsConfig {
        server_name: Some("cluster.internal".to_owned()),
        ..Default::default()
    }
    .server_name()
    .expect("valid")
    .expect("a server name");
    assert_eq!(named.to_str(), "cluster.internal");
    for (address, name) in [("10.0.0.5:9042", "10.0.0.5"), ("[::1]:9042", "::1")] {
        let address: std::net::SocketAddr = address.parse().expect("an address");
        assert_eq!(super::node_name(address).to_str(), name, "{address}");
    }
}

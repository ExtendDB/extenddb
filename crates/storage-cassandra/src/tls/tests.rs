// Copyright 2026 ExtendDB Contributors
// SPDX-License-Identifier: Apache-2.0

//! `[storage.cassandra.tls]`: the client configuration it builds and the
//! settings it refuses.

use std::path::Path;

use super::contact_host;
use crate::config::CassandraTlsConfig;

/// A section with every file setting unset.
fn section() -> CassandraTlsConfig {
    CassandraTlsConfig {
        enabled: true,
        ca_path: None,
        server_name: None,
        client_cert_path: None,
        client_key_path: None,
    }
}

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

/// A CA bundle alone gives a configuration that checks the node certificate
/// against it and sends no client certificate.
#[test]
fn a_ca_bundle_gives_a_configuration_without_client_auth() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (cert, _) = write_certified_key(dir.path(), 0o600);
    let config = CassandraTlsConfig {
        ca_path: Some(cert),
        ..section()
    }
    .client_config()
    .expect("a client configuration");
    assert!(!config.client_auth_cert_resolver.has_certs());
}

/// A client certificate and an owner-only key give a configuration that
/// sends the certificate.
#[test]
fn an_owner_only_client_key_is_accepted() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (cert, key) = write_certified_key(dir.path(), 0o600);
    let config = CassandraTlsConfig {
        ca_path: Some(cert.clone()),
        client_cert_path: Some(cert),
        client_key_path: Some(key),
        ..section()
    }
    .client_config()
    .expect("a client configuration");
    assert!(config.client_auth_cert_resolver.has_certs());
}

/// The refusals, each with the setting named: a client key other users can
/// read, a missing file, a file with no certificate, a client certificate
/// without its key, and a server name that is neither a DNS name nor an IP
/// address.
#[cfg(unix)]
#[test]
fn a_bad_section_is_refused_with_the_setting_named() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (cert, key) = write_certified_key(dir.path(), 0o640);
    let missing = path_string(&dir.path().join("missing.pem"));
    let empty = dir.path().join("empty.pem");
    std::fs::write(&empty, "not a certificate\n").expect("write");
    let empty = path_string(&empty);
    let rows: [(CassandraTlsConfig, &str); 5] = [
        (
            CassandraTlsConfig {
                ca_path: Some(cert.clone()),
                client_cert_path: Some(cert.clone()),
                client_key_path: Some(key.clone()),
                ..section()
            },
            "has permissions 0640, which let other users read it. Make it readable by its owner \
             only: `chmod 600` on the file.",
        ),
        (
            CassandraTlsConfig {
                ca_path: Some(missing.clone()),
                ..section()
            },
            "cannot read ca_path",
        ),
        (
            CassandraTlsConfig {
                ca_path: Some(empty.clone()),
                ..section()
            },
            "holds no certificate",
        ),
        (
            CassandraTlsConfig {
                ca_path: Some(cert.clone()),
                client_cert_path: Some(cert.clone()),
                ..section()
            },
            "client_cert_path and client_key_path are set together or not at all",
        ),
        (
            CassandraTlsConfig {
                ca_path: Some(cert.clone()),
                server_name: Some("not a name".to_owned()),
                ..section()
            },
            "server_name \"not a name\" is not a DNS name or an IP address",
        ),
    ];
    for (section, expected) in rows {
        let err = match &section.server_name {
            Some(_) => section.server_name(&[]).map(|_| ()).expect_err(expected),
            None => section.client_config().map(|_| ()).expect_err(expected),
        }
        .to_string();
        assert!(err.contains("[storage.cassandra.tls]"), "{err}");
        assert!(err.contains(expected), "{err}");
    }
}

/// The server name is `server_name`, or the host of the first contact
/// point: `host:port`, `[v6]:port` or a bare host, a DNS name or an IP
/// address.
#[test]
fn the_server_name_defaults_to_the_first_contact_point_host() {
    let rows = [
        ("cass1.internal:9042", "cass1.internal"),
        ("cass1.internal", "cass1.internal"),
        ("10.0.0.5:9042", "10.0.0.5"),
        ("[::1]:9042", "::1"),
    ];
    for (point, host) in rows {
        assert_eq!(contact_host(point), host, "{point}");
        let name = section()
            .server_name(&[point.to_owned()])
            .expect("a server name");
        assert_eq!(name.to_str(), host, "{point}");
    }
    let named = CassandraTlsConfig {
        server_name: Some("cluster.internal".to_owned()),
        ..section()
    }
    .server_name(&["10.0.0.5:9042".to_owned()])
    .expect("a server name");
    assert_eq!(named.to_str(), "cluster.internal");
}

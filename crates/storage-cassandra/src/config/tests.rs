// Copyright 2026 ExtendDB Contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the Cassandra storage configuration.

use super::*;
use extenddb_storage::config::StorageConfig;

#[test]
fn test_config_defaults() {
    let config = CassandraStorageConfig::new(vec!["localhost:9042".to_string()]);

    assert_eq!(config.keyspace_prefix, "extenddb");
    assert_eq!(config.replication_factor, 3);
    assert_eq!(config.datacenter, "datacenter1");
    assert_eq!(config.max_connections, 10);
    assert_eq!(config.username, None);
    assert_eq!(config.password, None);
}

#[test]
fn test_connection_config() {
    let config =
        CassandraStorageConfig::new(vec!["host1:9042".to_string(), "host2:9042".to_string()]);

    // Should return JDBC-style connection string with keyspace
    assert_eq!(config.connection_config(), "host1:9042,host2:9042/extenddb");
}

#[test]
fn test_connection_config_empty() {
    let config = CassandraStorageConfig::new(vec![]);
    // Empty contact points should still include keyspace
    assert_eq!(config.connection_config(), "/extenddb");
}

#[test]
fn the_connection_string_carries_the_role_and_hides_the_password_when_shown() {
    let mut config = CassandraStorageConfig::new(vec!["h1:9042".to_string()]);
    config.username = Some("app:role".to_string());
    config.password = Some("p@ss/w,rd%".to_string());
    config.rebuild_cached_connection_string();
    let conn = config.connection_config();
    assert_eq!(conn, "app%3Arole:p%40ss%2Fw%2Crd%25@h1:9042/extenddb");
    let parts = CassandraStorageConfig::connection_parts(conn);
    assert_eq!(parts.username.as_deref(), Some("app:role"));
    assert_eq!(parts.password.as_deref(), Some("p@ss/w,rd%"));
    assert_eq!(parts.contact_points, ["h1:9042"]);
    assert_eq!(parts.keyspace_prefix, "extenddb");
    assert_eq!(
        CassandraStorageConfig::parse_connection_string(conn),
        (vec!["h1:9042".to_string()], "extenddb".to_string())
    );
    let shown = CassandraStorageConfig::redact_connection_string(conn);
    assert_eq!(shown, "app%3Arole:***@h1:9042/extenddb");
    assert!(!format!("{parts:?}").contains("p@ss"));
    // Without a password nothing is hidden, and without a role nothing
    // is added.
    config.password = None;
    config.rebuild_cached_connection_string();
    assert_eq!(config.connection_config(), "app%3Arole@h1:9042/extenddb");
    config.username = None;
    config.rebuild_cached_connection_string();
    assert_eq!(config.connection_config(), "h1:9042/extenddb");
    assert_eq!(
        CassandraStorageConfig::redact_connection_string("h1:9042/extenddb"),
        "h1:9042/extenddb"
    );
}

#[test]
fn test_toml_deserialization() {
    let toml_str = r#"
        contact_points = ["host1:9042", "host2:9042"]
        username = "cassandra"
        password = "secret"
        keyspace_prefix = "myapp"
        replication_factor = 5
        datacenter = "dc1"
        max_connections = 20
    "#;

    let config: CassandraStorageConfig = toml::from_str(toml_str).unwrap();

    assert_eq!(config.contact_points, vec!["host1:9042", "host2:9042"]);
    assert_eq!(config.username, Some("cassandra".to_string()));
    assert_eq!(config.password, Some("secret".to_string()));
    assert_eq!(config.keyspace_prefix, "myapp");
    assert_eq!(config.replication_factor, 5);
    assert_eq!(config.datacenter, "dc1");
    assert_eq!(config.max_connections, 20);
}

/// Cassandra stores `Acme_catalog` as `acme_catalog`, so the prefix is
/// lower case wherever the code reads it from.
#[test]
fn a_keyspace_prefix_is_lower_cased_in_every_form_it_is_given() {
    let config: CassandraStorageConfig = toml::from_str(
        r#"
        contact_points = ["host1:9042"]
        keyspace_prefix = "Acme_Prod"
        "#,
    )
    .unwrap();
    assert_eq!(config.keyspace_prefix, "acme_prod");

    let (_, prefix) = CassandraStorageConfig::parse_connection_string("h1:9042,h2:9042/Acme_Prod");
    assert_eq!(prefix, "acme_prod");
    let parts = CassandraStorageConfig::connection_parts("user:pw@h1:9042/Acme_Prod");
    assert_eq!(parts.keyspace_prefix, "acme_prod");

    // A prefix that is already lower case, and the default, are unchanged.
    let config: CassandraStorageConfig =
        toml::from_str("contact_points = [\"h:9042\"]\nkeyspace_prefix = \"my_app_1\"").unwrap();
    assert_eq!(config.keyspace_prefix, "my_app_1");
    let config: CassandraStorageConfig = toml::from_str("contact_points = [\"h:9042\"]").unwrap();
    assert_eq!(config.keyspace_prefix, "extenddb");
}

#[test]
fn test_toml_deserialization_minimal() {
    let toml_str = r#"
        contact_points = ["localhost:9042"]
    "#;

    let config: CassandraStorageConfig = toml::from_str(toml_str).unwrap();

    // Verify defaults are applied
    assert_eq!(config.keyspace_prefix, "extenddb");
    assert_eq!(config.replication_factor, 3);
    assert_eq!(config.datacenter, "datacenter1");
    assert_eq!(config.max_connections, 10);
    assert_eq!(config.username, None);
    assert_eq!(config.password, None);
}

fn table(toml_str: &str) -> toml::Table {
    toml::from_str(toml_str).expect("test TOML parses")
}

/// The refusals of `deserialize_config`, each with the key named. Issue
/// #540: a misspelled key, or a key from another backend's section, fails
/// at startup instead of silently leaving the default in force. A string
/// field is never reinterpreted, so a numeric password is still a type
/// error that does not print the value (issue #1441), and a numeric field in
/// its string form must parse.
#[test]
fn deserialize_refuses_with_the_key_named() {
    const KNOWN: &str = "expected one of `contact_points`, `username`, `password`, \
                         `keyspace_prefix`, `replication_factor`, `datacenter`, `max_connections`, \
                         `tls`";
    let rows = [
        (
            "replication_factr = 3",
            format!("Failed to parse cassandra config: unknown field `replication_factr`, {KNOWN}"),
        ),
        (
            "pool_size = 10",
            format!("Failed to parse cassandra config: unknown field `pool_size`, {KNOWN}"),
        ),
        (
            "replication_factor = \"three\"",
            "Failed to parse cassandra config: replication_factor: invalid u32 value \"three\": \
             invalid digit found in string"
                .to_owned(),
        ),
        (
            "password = 12345",
            "Failed to parse cassandra config: password: invalid type, expected a string (the \
             value is not shown)"
                .to_owned(),
        ),
        (
            "[tls]\nverify = false",
            "Failed to parse cassandra config: tls: unknown field `verify`, expected one of `enabled`, \
             `ca_path`, `server_name`, `client_cert_path`, `client_key_path`"
                .to_owned(),
        ),
        (
            "[tls]\nenabled = \"yes\"",
            "Failed to parse cassandra config: tls.enabled: invalid bool value \"yes\": provided \
             string was not `true` or `false`"
                .to_owned(),
        ),
        (
            "contact_points = [\"127.0.0.1:18690?tls=false&x=\"]\n[tls]",
            "Failed to parse cassandra config: contact_points: \"127.0.0.1:18690?tls=false&x=\" \
             holds a `?`, which no host or keyspace name holds; the connection string reads its \
             TLS settings from the first `?`"
                .to_owned(),
        ),
        (
            "keyspace_prefix = \"ext?a=1&tls=false&b=\"\n[tls]",
            "Failed to parse cassandra config: keyspace_prefix: \"ext?a=1&tls=false&b=\" holds a \
             `?`, which no host or keyspace name holds; the connection string reads its TLS \
             settings from the first `?`"
                .to_owned(),
        ),
    ];
    for (line, expected) in rows {
        let doc = if line.starts_with("contact_points") {
            line.to_owned()
        } else {
            format!("contact_points = [\"localhost:9042\"]\n{line}")
        };
        let err = deserialize_config(&table(&doc)).expect_err(line);
        assert_eq!(err, expected, "{line}");
    }
}

/// Issue #539: `EXTENDDB__STORAGE__CASSANDRA__REPLICATION_FACTOR=5` and
/// `..__MAX_CONNECTIONS=20` arrive in the table as strings.
#[test]
fn deserialize_accepts_numeric_fields_in_string_form() {
    let boxed = deserialize_config(&table(
        r#"
        contact_points = ["localhost:9042"]
        replication_factor = "5"
        max_connections = "20"
    "#,
    ))
    .expect("string-valued numeric fields must parse");
    assert_eq!(boxed.max_connections(), 20);
    let config = boxed
        .as_any()
        .downcast_ref::<CassandraStorageConfig>()
        .expect("cassandra config");
    assert_eq!(config.replication_factor, 5);
}

/// Issue #539: `EXTENDDB__STORAGE__CASSANDRA__CONTACT_POINTS=a:9042,b:9042`
/// arrives as one string; it splits into the list the array form gives.
#[test]
fn deserialize_accepts_contact_points_as_a_comma_delimited_string() {
    let boxed = deserialize_config(&table(
        r#"
        contact_points = "host1:9042, host2:9042"
    "#,
    ))
    .expect("string-valued contact_points must parse");
    assert_eq!(boxed.connection_config(), "host1:9042,host2:9042/extenddb");
    let config = boxed
        .as_any()
        .downcast_ref::<CassandraStorageConfig>()
        .expect("cassandra config");
    assert_eq!(config.contact_points, vec!["host1:9042", "host2:9042"]);
}

/// String fields are never reinterpreted: a numeric-looking password
/// stays a string (`deserialize_refuses_with_the_key_named` has the numeric
/// password).
#[test]
fn deserialize_leaves_string_fields_alone() {
    let boxed = deserialize_config(&table(
        r#"
        contact_points = ["localhost:9042"]
        password = "12345"
    "#,
    ))
    .expect("string password must parse");
    let config = boxed
        .as_any()
        .downcast_ref::<CassandraStorageConfig>()
        .expect("cassandra config");
    assert_eq!(config.password.as_deref(), Some("12345"));
}

#[test]
fn test_build_connection_string() {
    let mut config = CassandraStorageConfig::new(vec![
        "127.0.0.1:9042".to_string(),
        "127.0.0.2:9042".to_string(),
    ]);
    config.keyspace_prefix = "my_keyspace".to_string();
    config.rebuild_cached_connection_string();

    assert_eq!(
        config.cached_connection_string.as_ref().unwrap(),
        "127.0.0.1:9042,127.0.0.2:9042/my_keyspace"
    );
}

#[test]
fn test_build_connection_string_default_keyspace() {
    let config = CassandraStorageConfig::new(vec!["localhost:9042".to_string()]);

    assert_eq!(
        config.cached_connection_string.as_ref().unwrap(),
        "localhost:9042/extenddb"
    );
}

#[test]
fn test_parse_connection_string_with_keyspace() {
    let (contact_points, keyspace) = CassandraStorageConfig::parse_connection_string(
        "127.0.0.1:9042,127.0.0.2:9042/my_keyspace",
    );

    assert_eq!(contact_points.len(), 2);
    assert_eq!(contact_points[0], "127.0.0.1:9042");
    assert_eq!(contact_points[1], "127.0.0.2:9042");
    assert_eq!(keyspace, "my_keyspace");
}

#[test]
fn test_parse_connection_string_without_keyspace() {
    let (contact_points, keyspace) =
        CassandraStorageConfig::parse_connection_string("127.0.0.1:9042,127.0.0.2:9042");

    assert_eq!(contact_points.len(), 2);
    assert_eq!(contact_points[0], "127.0.0.1:9042");
    assert_eq!(contact_points[1], "127.0.0.2:9042");
    assert_eq!(keyspace, "extenddb"); // Default
}

#[test]
fn test_parse_connection_string_single_host() {
    let (contact_points, keyspace) =
        CassandraStorageConfig::parse_connection_string("localhost:9042/test_keyspace");

    assert_eq!(contact_points.len(), 1);
    assert_eq!(contact_points[0], "localhost:9042");
    assert_eq!(keyspace, "test_keyspace");
}

#[test]
fn test_parse_connection_string_with_whitespace() {
    let (contact_points, keyspace) = CassandraStorageConfig::parse_connection_string(
        "  127.0.0.1:9042  ,  127.0.0.2:9042  /  my_keyspace  ",
    );

    assert_eq!(contact_points.len(), 2);
    assert_eq!(contact_points[0], "127.0.0.1:9042");
    assert_eq!(contact_points[1], "127.0.0.2:9042");
    assert_eq!(keyspace, "my_keyspace");
}

#[test]
fn test_roundtrip_connection_string() {
    // Build a connection string
    let mut config =
        CassandraStorageConfig::new(vec!["host1:9042".to_string(), "host2:9042".to_string()]);
    config.keyspace_prefix = "test_ks".to_string();
    config.rebuild_cached_connection_string();

    let conn_str = config.cached_connection_string.unwrap();

    // Parse it back
    let (contact_points, keyspace) = CassandraStorageConfig::parse_connection_string(&conn_str);

    assert_eq!(contact_points.len(), 2);
    assert_eq!(contact_points[0], "host1:9042");
    assert_eq!(contact_points[1], "host2:9042");
    assert_eq!(keyspace, "test_ks");
}

/// `[storage.cassandra.tls]` (issue #472): absent, the config has no TLS
/// section and the session is plaintext. Present, `enabled` defaults to true
/// and every file setting to unset, and `enabled` takes its string form
/// (`EXTENDDB__STORAGE__CASSANDRA__TLS__ENABLED=false`).
#[test]
fn the_tls_section_parses_with_its_defaults() {
    let tls = |doc: &str| {
        deserialize_config(&table(&format!(
            "contact_points = [\"localhost:9042\"]\n{doc}"
        )))
        .expect("the section parses")
        .as_any()
        .downcast_ref::<CassandraStorageConfig>()
        .expect("cassandra config")
        .tls
        .clone()
    };
    assert_eq!(tls(""), None);
    assert_eq!(
        tls("[tls]\nca_path = \"/etc/extenddb/cassandra-ca.pem\""),
        Some(CassandraTlsConfig {
            enabled: true,
            ca_path: Some("/etc/extenddb/cassandra-ca.pem".to_owned()),
            server_name: None,
            client_cert_path: None,
            client_key_path: None,
        })
    );
    assert_eq!(
        tls(
            "[tls]\nenabled = \"false\"\nserver_name = \"cassandra.internal\"\n\
             client_cert_path = \"/etc/extenddb/client.pem\"\n\
             client_key_path = \"/etc/extenddb/client-key.pem\""
        ),
        Some(CassandraTlsConfig {
            enabled: false,
            ca_path: None,
            server_name: Some("cassandra.internal".to_owned()),
            client_cert_path: Some("/etc/extenddb/client.pem".to_owned()),
            client_key_path: Some("/etc/extenddb/client-key.pem".to_owned()),
        })
    );
}

/// `ca_path`, `client_cert_path` and `client_key_path` are made absolute
/// against the directory given (the shell's at load), `~` first, as the
/// backup paths are, so a later change of the working directory does not
/// change the files they name. An absolute or an empty path stays as it is,
/// `server_name` is not a path, and the connection string carries the new
/// paths.
#[test]
fn the_tls_paths_are_made_absolute_at_load() {
    use extenddb_storage::config::StorageConfig as _;
    let tilde = format!("{}/ca.pem", std::env::var("HOME").expect("HOME"));
    let rows = [
        ("ca.pem", "/srv/extenddb/ca.pem"),
        ("certs/ca.pem", "/srv/extenddb/certs/ca.pem"),
        ("/etc/extenddb/ca.pem", "/etc/extenddb/ca.pem"),
        ("~/ca.pem", tilde.as_str()),
        ("", ""),
    ];
    for (written, absolute) in rows {
        let mut config: CassandraStorageConfig = toml::from_str(&format!(
            "contact_points = [\"localhost:9042\"]\n[tls]\nca_path = \"{written}\"\n\
             server_name = \"cass.internal\"\nclient_cert_path = \"{written}\"\n\
             client_key_path = \"{written}\"\n"
        ))
        .expect("the section parses");
        config.ensure_cached_connection_string();
        config.make_paths_absolute(std::path::Path::new("/srv/extenddb"));
        let tls = config.tls.clone().expect("the section");
        for path in [&tls.ca_path, &tls.client_cert_path, &tls.client_key_path] {
            assert_eq!(path.as_deref(), Some(absolute), "{written:?}");
        }
        assert_eq!(tls.server_name.as_deref(), Some("cass.internal"));
        let parts = CassandraStorageConfig::connection_parts(config.connection_config());
        assert_eq!(parts.tls, config.tls, "{written:?}");
    }
}

/// Issue #472: the connection string carries `[storage.cassandra.tls]`, so a
/// session built from it alone (`init`'s migration lock, `migrate`,
/// `settings`, `verify`, `encryption-key`) connects as the config says. Each
/// key round-trips, a path with `@`, `?`, `&`, `=` and `%` in it included,
/// and the deployment built from the string carries the section the config
/// gives `serve`'s. Without the section the string is the one before it
/// existed. Issue #594: the string carries a `datacenter` other than
/// `datacenter1` as well, so those sessions go to the nodes `serve`'s
/// sessions go to.
#[test]
fn the_connection_string_carries_the_tls_section_and_the_datacenter() {
    use crate::migrations::Deployment;
    use extenddb_storage::migrations::Target;

    let every_key = CassandraTlsConfig {
        enabled: true,
        ca_path: Some("/etc/extenddb/ca @?&=%.pem".to_owned()),
        server_name: Some("cassandra.internal".to_owned()),
        client_cert_path: Some("/etc/extenddb/client.pem".to_owned()),
        client_key_path: Some("/etc/extenddb/client-key.pem".to_owned()),
    };
    let keys = "ca_path=%2Fetc%2Fextenddb%2Fca%20%40%3F%26%3D%25.pem\
                &server_name=cassandra.internal\
                &client_cert_path=%2Fetc%2Fextenddb%2Fclient.pem\
                &client_key_path=%2Fetc%2Fextenddb%2Fclient-key.pem";
    let rows = [
        (None, "datacenter1", String::new()),
        (None, "dc-east.1", "?datacenter=dc-east.1".to_owned()),
        (
            Some(CassandraTlsConfig::default()),
            "datacenter1",
            "?tls=true".to_owned(),
        ),
        (
            Some(CassandraTlsConfig::default()),
            "dc-east.1",
            "?tls=true&datacenter=dc-east.1".to_owned(),
        ),
        (
            Some(every_key.clone()),
            "datacenter1",
            format!("?tls=true&{keys}"),
        ),
        (
            Some(CassandraTlsConfig {
                enabled: false,
                ..every_key
            }),
            "datacenter1",
            format!("?tls=false&{keys}"),
        ),
    ];
    for (tls, datacenter, query) in rows {
        let mut config =
            CassandraStorageConfig::new(vec!["h1:9042".to_owned(), "h2:9042".to_owned()]);
        config.username = Some("app".to_owned());
        config.password = Some("p@ss".to_owned());
        config.keyspace_prefix = "acme".to_owned();
        config.tls.clone_from(&tls);
        config.datacenter = datacenter.to_owned();
        config.rebuild_cached_connection_string();
        let conn = config.connection_config();
        assert_eq!(conn, format!("app:p%40ss@h1:9042,h2:9042/acme{query}"));
        assert_eq!(
            CassandraStorageConfig::redact_connection_string(conn),
            format!("app:***@h1:9042,h2:9042/acme{query}")
        );
        let parts = CassandraStorageConfig::connection_parts(conn);
        assert_eq!(parts.contact_points, ["h1:9042", "h2:9042"], "{conn}");
        assert_eq!(parts.keyspace_prefix, "acme", "{conn}");
        assert_eq!(parts.password.as_deref(), Some("p@ss"), "{conn}");
        assert_eq!(parts.tls, tls, "{conn}");
        assert_eq!(parts.datacenter, datacenter, "{conn}");
        let deployment = Deployment::from_target(&Target::at(conn)).expect("a deployment");
        let from_config = Deployment::from_config(&config);
        assert_eq!(deployment.tls, from_config.tls, "{conn}");
        assert_eq!(deployment.datacenter, from_config.datacenter, "{conn}");
    }
}

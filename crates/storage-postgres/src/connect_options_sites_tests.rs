// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The errors of the sites that read a connection string, for a string
//! that sqlx refuses: each names the refused part and quotes no value.
//! None of these needs a server, since the string is refused before any
//! connection opens.

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

/// The issue's string: a raw `&` in the password parameter makes `RETPW`
/// the value of `sslmode`.
const REFUSED: &str =
    "postgresql://extenddb@127.0.0.1:1/extenddb_catalog?password=SEC&sslmode=RETPW";

/// `text` names `sslmode` and quotes no part of the password.
fn assert_names_sslmode_only(site: &str, text: &str) {
    assert!(text.contains("sslmode parameter"), "{site}: {text}");
    assert!(!text.contains("RETPW"), "{site}: {text}");
    assert!(!text.contains("SEC"), "{site}: {text}");
    assert!(!text.contains("password="), "{site}: {text}");
}

#[tokio::test]
async fn the_backend_store_factories_name_the_refused_parameter() {
    let backend = crate::backend();
    let settings = (backend.settings_store)(REFUSED).await.err();
    let text = settings.expect("refused").to_string();
    assert_names_sslmode_only("settings_store", &text);
    let management = (backend.management_store)(REFUSED).await.err();
    let text = management.expect("refused").to_string();
    assert_names_sslmode_only("management_store", &text);
    let diagnostics = (backend.diagnostics_store)(REFUSED).await.err();
    let text = diagnostics.expect("refused").to_string();
    assert_names_sslmode_only("diagnostics_store", &text);
}

#[tokio::test]
async fn the_engine_names_the_refused_parameter() {
    let config = crate::PostgresConfig {
        connection_string: REFUSED.to_owned(),
        pool_size: 2,
        max_item_size_bytes: 400 * 1024,
    };
    let refused = crate::PostgresEngine::new(&config, "us-east-1").await.err();
    let text = refused.expect("refused").to_string();
    assert_names_sslmode_only("PostgresEngine::new", &text);
}

#[tokio::test]
async fn the_data_database_check_names_the_refused_parameter() {
    let refused = crate::catalog_store::connect_data(REFUSED).await.err();
    let text = refused.expect("refused").to_string();
    assert_names_sslmode_only("connect_data", &text);
}

#[tokio::test]
async fn setting_the_data_connection_names_the_refused_parameter() {
    // A lazy pool opens no connection; the string is refused first.
    let pool = PgPoolOptions::new().connect_lazy_with(PgConnectOptions::new());
    let store = crate::catalog_store::PostgresCatalogStore::new(pool);
    let refused = store
        .set_data_connection_impl(&[0; 32], REFUSED)
        .await
        .err();
    let Some(extenddb_storage::management_store::OpError::Validation(text)) = refused else {
        panic!("refused as invalid input");
    };
    assert_names_sslmode_only("set_data_connection", &text);
}

/// A raw `&` in the password parameter makes `RETPW` the user name, which
/// the server quotes when it refuses the login.
const TAIL: &str = "postgresql://extenddb@127.0.0.1:1/extenddb_catalog?password=SEC&user=RETPW";

/// `text` names the `user` parameter and quotes no part of the password.
fn assert_names_user_after_password(site: &str, text: &str) {
    assert!(
        text.contains("the user parameter comes after the password parameter"),
        "{site}: {text}"
    );
    assert!(!text.contains("RETPW"), "{site}: {text}");
    assert!(!text.contains("SEC"), "{site}: {text}");
}

#[tokio::test]
async fn every_site_refuses_a_user_after_the_password() {
    let backend = crate::backend();
    let text = (backend.settings_store)(TAIL).await.err().expect("refused");
    assert_names_user_after_password("settings_store", &text.to_string());
    let text = (backend.management_store)(TAIL)
        .await
        .err()
        .expect("refused");
    assert_names_user_after_password("management_store", &text.to_string());
    let text = (backend.diagnostics_store)(TAIL)
        .await
        .err()
        .expect("refused");
    assert_names_user_after_password("diagnostics_store", &text.to_string());

    let config = crate::PostgresConfig {
        connection_string: TAIL.to_owned(),
        pool_size: 2,
        max_item_size_bytes: 400 * 1024,
    };
    let refused = crate::PostgresEngine::new(&config, "us-east-1").await.err();
    let text = refused.expect("refused").to_string();
    assert_names_user_after_password("PostgresEngine::new", &text);

    let refused = crate::catalog_store::connect_data(TAIL).await.err();
    let text = refused.expect("refused").to_string();
    assert_names_user_after_password("connect_data", &text);

    let pool = PgPoolOptions::new().connect_lazy_with(PgConnectOptions::new());
    let store = crate::catalog_store::PostgresCatalogStore::new(pool);
    let refused = store.set_data_connection_impl(&[0; 32], TAIL).await.err();
    let Some(extenddb_storage::management_store::OpError::Validation(text)) = refused else {
        panic!("refused as invalid input");
    };
    assert_names_user_after_password("set_data_connection", &text);

    // `verify` prints the catalog database it reads here before it connects.
    for tail in [TAIL, &TAIL.replace("&user=", "&dbname=")] {
        let Err(refused) = crate::config::parse_connection_string(tail) else {
            panic!("parse_connection_string refuses {tail}");
        };
        let text = refused.to_string();
        assert!(
            text.contains("comes after the password parameter"),
            "{text}"
        );
        assert!(!text.contains("RETPW") && !text.contains("SEC"), "{text}");
    }
}

/// `init` and `destroy` with a host or port in the query after the
/// password: neither the conflict with a flag nor the failed connection
/// shows it. `.invalid` never resolves, so the connection fails at once.
#[tokio::test]
async fn the_bootstrapper_names_a_host_or_port_after_the_password_without_its_value() {
    use crate::bootstrapper::PostgresBootstrapper;
    let dir = tempfile::tempdir().expect("a scratch directory");
    let open = |conn: &str, args: &[&str]| {
        let path = dir.path().join("extenddb.toml");
        let toml = format!("[storage.postgres]\nconnection_string = \"{conn}\"\n");
        std::fs::write(&path, toml).expect("write the config");
        let path = path.to_str().expect("a UTF-8 path").to_owned();
        let args: Vec<String> = args.iter().map(|a| (*a).to_owned()).collect();
        async move { PostgresBootstrapper::from_config(&path, &args).await.err() }
    };
    // Nothing listens on port 1, so the connection with it is refused.
    let base = "postgresql://extenddb@127.0.0.7:2/c_catalog?password=SEC";
    let host = format!("{base}&host=RETPW.invalid");
    let port = format!("{base}&port=1");
    let both = format!("{base}&host=RETPW.invalid&port=1");
    // The flag gives the same host or port as before the password, so it
    // does not conflict, and the text shows it. A name that never
    // resolves fails at once, where a refused port waits for the pool.
    let port_h = "postgresql://extenddb@h.invalid:2/c_catalog?password=SEC&port=1";
    let host_p = "postgresql://extenddb@127.0.0.7:1/c_catalog?password=SEC&host=RETPW.invalid";
    let cases: [(&str, &[&str], &str); 7] = [
        (
            &host,
            &["init", "--pg-host", "127.0.0.1"],
            "--pg-host conflicts",
        ),
        (&port, &["init", "--pg-port", "3"], "--pg-port conflicts"),
        (
            &host,
            &["init"],
            "at the host of the connection string (not shown",
        ),
        (
            &port,
            &["init"],
            "at host 127.0.0.7 and the port of the connection string (not",
        ),
        // The host given on the command line is shown, the port is not.
        (
            port_h,
            &["init", "--pg-host", "h.invalid"],
            "at host h.invalid and the port of",
        ),
        (
            host_p,
            &["init", "--pg-port", "1"],
            "the connection string (not shown, since the query of the connection string gives it after the password parameter) and port 1",
        ),
        (
            &both,
            &["init"],
            "at the host and port of the connection string (not shown",
        ),
    ];
    for (conn, args, says) in cases {
        let text = open(conn, args).await.expect("refused").to_string();
        assert!(text.contains(says), "{conn} {args:?}: {text}");
        assert!(!text.contains("RETPW"), "{conn}: {text}");
        assert!(!text.contains("SEC"), "{conn}: {text}");
        if args.len() == 1 && conn.contains("&port=") {
            assert!(
                !text.contains(":1") && !text.contains("port 1"),
                "{conn}: {text}"
            );
        }
    }
    // Before the password the host is shown, as before.
    let conn = "postgresql://extenddb@127.0.0.1:1/c_catalog?host=h.invalid&password=SEC";
    let text = open(conn, &["init", "--pg-host", "127.0.0.1"])
        .await
        .expect("refused");
    assert!(text.to_string().contains("'h.invalid'"), "{text}");
}

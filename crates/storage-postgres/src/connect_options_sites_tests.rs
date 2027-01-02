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

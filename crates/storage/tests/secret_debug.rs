// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The bootstrap and connection structs that hold a password do not print it
//! with `{:?}` (issue #1441).

use extenddb_storage::bootstrapper::{AdminBootstrapResult, BootstrapConfig};
use extenddb_storage::operations::ConnectionParts;

const SECRET: &str = "sentinel-secret-1441";

#[test]
fn bootstrap_config_debug_has_no_password() {
    let config = BootstrapConfig {
        host: "h".to_owned(),
        port: 5432,
        admin_user: "admin".to_owned(),
        admin_password: Some(format!("{SECRET}-admin")),
        app_user: "app".to_owned(),
        app_password: format!("{SECRET}-app"),
        catalog_db: "catalog".to_owned(),
        data_db: "data".to_owned(),
    };
    let shown = format!("{config:?} {config:#?}");
    assert!(!shown.contains(SECRET), "{shown}");
    assert!(
        shown.contains("admin_user") && shown.contains("catalog"),
        "{shown}"
    );
}

#[test]
fn admin_bootstrap_result_debug_has_no_password() {
    let result = AdminBootstrapResult {
        username: "admin".to_owned(),
        generated_password: Some(SECRET.to_owned()),
        already_existed: false,
        from_env: false,
    };
    let shown = format!("{result:?} {result:#?}");
    assert!(!shown.contains(SECRET), "{shown}");
    assert!(shown.contains("admin"), "{shown}");
}

#[test]
fn connection_parts_debug_has_no_password() {
    let parts = ConnectionParts {
        host: "h".to_owned(),
        port: 5432,
        user: "u".to_owned(),
        password: SECRET.to_owned(),
        database: "d".to_owned(),
    };
    let shown = format!("{parts:?} {parts:#?}");
    assert!(!shown.contains(SECRET), "{shown}");
    assert!(shown.contains("database"), "{shown}");
}

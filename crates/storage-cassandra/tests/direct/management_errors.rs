// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A management operation whose statement the node refuses (#2335). The
//! driver's error names the node, the keyspace and the server's message.
//! The error is an `OpError::Database`, whose text the console shows as
//! "Database error" and the management API does not show, and its message
//! keeps the driver's text for the log and the operator's commands.

#[cfg(test)]
mod tests {
    use crate::helpers::{create_catalog_store, setup_engine, test_config, unique_test_id};
    use extenddb_storage::management_store::{ManagementStore, OpError};

    #[tokio::test]
    async fn a_refused_management_statement_is_a_database_error() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let engine = setup_engine().await;
        let mut config = test_config();
        config.keyspace_prefix = format!("no_catalog_2335_{}", &unique_test_id()[..10]);
        let missing = format!("{}_catalog", config.keyspace_prefix);
        let store = create_catalog_store(&engine, &config);
        let account = "123456789012";

        let failures = [
            ("list_users", store.list_users(account).await.map(|_| ())),
            (
                "list_access_keys",
                store.list_access_keys(account, "u").await.map(|_| ()),
            ),
            (
                "delete_access_key",
                store
                    .delete_access_key(account, "u", "AKIAEXAMPLE2335")
                    .await,
            ),
        ];
        for (what, result) in failures {
            let error = result.expect_err(what);
            assert!(
                matches!(&error, OpError::Database { .. }),
                "{what}: {error:?}"
            );
            assert!(
                error.message().starts_with(&format!("{what}: ")),
                "{what}: {error:?}"
            );
            assert!(error.message().contains(&missing), "{what}: {error:?}");
            assert_eq!(error.sqlstate(), None, "{what}");
        }
    }
}

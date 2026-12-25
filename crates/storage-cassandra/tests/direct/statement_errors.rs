// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The error of a statement that `execute` or `apply_lwt` sends and the node
//! refuses. As a `StorageError` it carries the statement's context and the
//! driver's error, so the engine's log line and a failed test name the
//! cause (#2085). The engine answers the client with its own text. As an
//! `OpError`, whose text the console can show, it keeps "Database error".

#[cfg(test)]
mod tests {
    use cdrs_tokio::query::QueryValues;
    use extenddb_storage::error::StorageError;
    use extenddb_storage::management_store::OpError;
    use extenddb_storage_cassandra::cassandra_util;

    #[tokio::test]
    async fn a_refused_statement_names_its_context_and_the_driver_error() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let engine = crate::helpers::setup_engine().await;
        let session = engine.session_arc();
        let table = format!("{}.no_table_2085", engine.catalog_keyspace());
        let none = || QueryValues::SimpleValues(vec![]);

        let execute = cassandra_util::execute::<StorageError>(
            &session,
            &format!("INSERT INTO {table} (pk) VALUES (1)"),
            none(),
            "write the row",
        )
        .await
        .expect_err("an insert into a missing table");
        let lwt = cassandra_util::apply_lwt::<StorageError>(
            &session,
            &format!("INSERT INTO {table} (pk) VALUES (1) IF NOT EXISTS"),
            none(),
            "claim the row",
        )
        .await
        .expect_err("an LWT on a missing table");

        for (context, error) in [("write the row", execute), ("claim the row", lwt)] {
            let StorageError::Internal(text) = error else {
                panic!("{context}: {error:?}");
            };
            assert!(
                text.starts_with(&format!("{context}: Server ")),
                "{context}: {text}"
            );
            assert!(text.contains("no_table_2085"), "{context}: {text}");
        }

        let execute = cassandra_util::execute::<OpError>(
            &session,
            &format!("INSERT INTO {table} (pk) VALUES (1)"),
            none(),
            "write the row",
        )
        .await
        .expect_err("an insert into a missing table");
        let lwt = cassandra_util::apply_lwt::<OpError>(
            &session,
            &format!("INSERT INTO {table} (pk) VALUES (1) IF NOT EXISTS"),
            none(),
            "claim the row",
        )
        .await
        .expect_err("an LWT on a missing table");
        for (context, error) in [("write the row", execute), ("claim the row", lwt)] {
            assert!(
                matches!(&error, OpError::Internal(text) if text == "Database error"),
                "{context}: {error:?}"
            );
        }
    }
}

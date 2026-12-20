// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Direct integration test for the login attempt records of RateLimitStore
//! on a catalog keyspace that has run every migration:
//! `extenddb_storage::login_attempts_conformance`, the form of the principal
//! in the rows, and the reads of the limiter's counts.

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use cdrs_tokio::frame::message_response::ResponseBody;
    use cdrs_tokio::types::IntoRustByName;
    use cdrs_tokio::types::rows::Row;
    use extenddb_storage::login_principal::stored_principal;
    use extenddb_storage::management_store::RateLimitStore;
    use extenddb_storage::secret_keys::SecretKeys;
    use extenddb_storage_cassandra::engine::CassandraEngine;

    use crate::helpers::{
        create_catalog_store, is_one_node_cluster, isolated_engine, setup_engine, test_config,
    };

    async fn rows(engine: &CassandraEngine, query: String) -> Vec<Row> {
        engine
            .session_arc()
            .query(query)
            .await
            .ok()
            .and_then(|f| f.response_body().ok())
            .and_then(ResponseBody::into_rows)
            .expect("read the rows")
    }

    /// A cleanup sweep deletes the records past its age and keeps the
    /// others, which the limiter still counts. Each failure is a row in both
    /// tables, and the rows hold the keyed form of the principal, never its
    /// text.
    #[tokio::test]
    async fn a_cleanup_sweep_deletes_the_login_attempts_past_its_age() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let engine = setup_engine().await;
        let keys = Arc::new(SecretKeys::dek_for_tests([9; 32], 1, "catalog"));
        let store =
            create_catalog_store(&engine, &test_config()).with_secret_keys(Some(keys.clone()));
        let ran = extenddb_storage::login_attempts_conformance::run(&store).await;

        let stored = stored_principal(Some(&keys), &ran.principal);
        for table in ["login_attempts_by_principal", "login_attempts_by_source"] {
            let query = format!(
                "SELECT principal, source_ip FROM {}.{table}",
                engine.catalog_keyspace()
            );
            let mut of_source = 0;
            for row in rows(&engine, query).await {
                let principal: String = row.get_r_by_name("principal").expect("a principal");
                assert!(
                    !principal.contains(&ran.principal),
                    "no row of {table} holds the principal's text"
                );
                let source: Option<String> = row.get_by_name("source_ip").expect("a source");
                if source.as_deref() == Some(ran.source.as_str()) {
                    assert_eq!(principal, stored, "the row of {table} holds the keyed form");
                    of_source += 1;
                }
            }
            assert_eq!(of_source, 3, "{table}");
        }
    }

    /// The range reads this node coordinated on the tables of failed logins
    /// in `keyspace`. Cassandra counts them in
    /// `system_views.coordinator_scan_latency`, a view of this node only.
    async fn range_reads(engine: &CassandraEngine, keyspace: &str) -> i64 {
        let query = format!(
            "SELECT table_name, count FROM system_views.coordinator_scan_latency \
             WHERE keyspace_name = '{keyspace}' ALLOW FILTERING"
        );
        rows(engine, query)
            .await
            .iter()
            .filter(|row| {
                let table: String = row.get_r_by_name("table_name").expect("a table");
                table.starts_with("login_attempts")
            })
            .map(|row| -> i64 { row.get_r_by_name("count").expect("a count") })
            .sum()
    }

    /// The limiter's two counts each read one partition (#696). A read of
    /// every partition runs under the node's range read timeout, and on a
    /// loaded node it timed out where a read of one partition did not, so
    /// the management API answered 500. The catalog is the test's own, so
    /// no other test reads its tables.
    #[tokio::test]
    async fn the_limiters_counts_read_no_range() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let isolated = isolated_engine("login_reads").await;
        if !is_one_node_cluster(&isolated.engine).await {
            eprintln!("skipped: the range read counter is a view of one node");
            return;
        }
        let store = create_catalog_store(&isolated.engine, &isolated.config);
        store
            .record_failed_login("someone", Some("192.0.2.7"))
            .await;
        let keyspace = isolated.engine.catalog_keyspace();
        let before = range_reads(&isolated.engine, &keyspace).await;
        for _ in 0..3 {
            let pair = store
                .count_principal_failures("someone", "192.0.2.7", 900)
                .await
                .expect("count the pair");
            let source = store
                .count_ip_failures("192.0.2.7", 900)
                .await
                .expect("count the source");
            assert_eq!((pair, source), (1, 1));
        }
        assert_eq!(range_reads(&isolated.engine, &keyspace).await, before);
    }
}

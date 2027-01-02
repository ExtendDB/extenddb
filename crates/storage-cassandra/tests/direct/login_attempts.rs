// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Direct integration test for the login attempt records of RateLimitStore
//! on a catalog keyspace that has run every migration:
//! `extenddb_storage::login_attempts_conformance`, the form of the principal
//! in the rows, the rows of a failure without a source address, and the
//! reads of the limiter's counts.

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use cdrs_tokio::frame::message_response::ResponseBody;
    use cdrs_tokio::types::IntoRustByName;
    use cdrs_tokio::types::rows::Row;
    use extenddb_storage::login_attempts_conformance::SERVER_AGE_SECONDS;
    use extenddb_storage::login_principal::stored_principal;
    use extenddb_storage::management_store::{ManagementStore, RateLimitStore};
    use extenddb_storage::secret_keys::SecretKeys;
    use extenddb_storage_cassandra::engine::CassandraEngine;
    use futures::StreamExt;

    use crate::helpers::{
        create_catalog_store, is_one_node_cluster, isolated_engine, table_metric,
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
    /// text. The sweep deletes the old records of every principal in its
    /// catalog, so the catalog is the test's own. On the shared one it
    /// deleted a failure that the iam leftovers test counts (#3237).
    #[tokio::test]
    async fn a_cleanup_sweep_deletes_the_login_attempts_past_its_age() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let isolated = isolated_engine("login_age").await;
        let engine = &isolated.engine;
        let keys = Arc::new(SecretKeys::dek_for_tests([9; 32], 1, "catalog"));
        let store =
            create_catalog_store(engine, &isolated.config).with_secret_keys(Some(keys.clone()));
        let ran = extenddb_storage::login_attempts_conformance::run(&store).await;

        let stored = stored_principal(Some(&keys), &ran.principal);
        for table in ["login_attempts_by_principal", "login_attempts_by_source"] {
            let query = format!(
                "SELECT principal, source_ip FROM {}.{table}",
                engine.catalog_keyspace()
            );
            let mut of_source = 0;
            for row in rows(engine, query).await {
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

    /// A failure without a source address is a row of
    /// `login_attempts_by_principal` with no `source_ip`, and no row of
    /// `login_attempts_by_source`. The catalog is the test's own, so no
    /// other test writes its tables.
    #[tokio::test]
    async fn a_failure_without_a_source_is_a_row_of_the_principal_table_only() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let isolated = isolated_engine("login_nosource").await;
        let engine = &isolated.engine;
        let keyspace = engine.catalog_keyspace();
        let store = create_catalog_store(engine, &isolated.config);
        store.record_failed_login("no-source", None).await;

        let of_principal = rows(
            engine,
            format!("SELECT principal, source_ip FROM {keyspace}.login_attempts_by_principal"),
        )
        .await;
        let [row] = of_principal.as_slice() else {
            panic!(
                "one row of login_attempts_by_principal, found {}",
                of_principal.len()
            );
        };
        let principal: String = row.get_r_by_name("principal").expect("a principal");
        let source: Option<String> = row.get_by_name("source_ip").expect("a source");
        assert_eq!(principal, stored_principal(None, "no-source"));
        assert_eq!(source, None);
        let of_source = rows(
            engine,
            format!("SELECT source_ip FROM {keyspace}.login_attempts_by_source"),
        )
        .await;
        assert!(
            of_source.is_empty(),
            "rows of login_attempts_by_source: {}",
            of_source.len()
        );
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

    /// The sweep reads the partition keys of each table, and that read
    /// counts each tombstone younger than the table's `gc_grace_seconds`. A
    /// delete of a principal leaves one in `login_attempts_by_source` for
    /// each failure it clears. Past 100,000, Cassandra's
    /// `tombstone_failure_threshold`, the read fails and the sweep deletes
    /// nothing, so migration 17 gives both tables 960 s, the server's sweep
    /// age, in place of the default 10 days. The test cannot wait 960 s:
    /// after the delete it sets its own catalog's tables to 1 s, which
    /// Cassandra applies to the tombstones already written, as the passing of
    /// the 960 s would. The sweep then deletes a failure an hour old, and its
    /// read of the source table counts fewer tombstones than
    /// `tombstone_warn_threshold` (1,000).
    #[tokio::test]
    async fn a_sweep_after_a_delete_of_many_failures_deletes_an_old_failure() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let isolated = isolated_engine("login_sweep").await;
        if !is_one_node_cluster(&isolated.engine).await {
            eprintln!("skipped: tombstones_per_read is a view of one node");
            return;
        }
        let engine = &isolated.engine;
        let keyspace = engine.catalog_keyspace();
        let tables = ["login_attempts_by_principal", "login_attempts_by_source"];
        for table in tables {
            let query = format!(
                "SELECT gc_grace_seconds FROM system_schema.tables \
                 WHERE keyspace_name = '{keyspace}' AND table_name = '{table}'"
            );
            let grace: i32 = rows(engine, query).await[0]
                .get_r_by_name("gc_grace_seconds")
                .expect("gc_grace_seconds");
            assert_eq!(grace, 960, "gc_grace_seconds of {table}");
        }

        let store = create_catalog_store(engine, &isolated.config);
        let account = "123456789012";
        store
            .create_account(account, "login-sweep")
            .await
            .expect("create the account");
        let principal = format!("{account}/many-failures");
        futures::stream::iter(0..1_002)
            .for_each_concurrent(16, |i| {
                let (store, principal) = (&store, &principal);
                async move {
                    let source = format!("sweep-source-{i}");
                    store
                        .record_failed_login(principal, Some(source.as_str()))
                        .await;
                }
            })
            .await;
        store
            .delete_account(account)
            .await
            .expect("delete the account");
        for table in tables {
            engine
                .session_arc()
                .query(format!(
                    "ALTER TABLE {keyspace}.{table} WITH gc_grace_seconds = 1"
                ))
                .await
                .expect("shorten the grace");
        }
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;

        let old = chrono::Utc::now().timestamp_millis() - 3_600_000;
        let id = "6f0c1f44-8b55-4a63-9d2c-6a1a3b5e0f01";
        for (table, key, other) in [
            ("login_attempts_by_principal", "principal", "source_ip"),
            ("login_attempts_by_source", "source_ip", "principal"),
        ] {
            engine
                .session_arc()
                .query(format!(
                    "INSERT INTO {keyspace}.{table} ({key}, attempted_at, attempt_id, {other}) \
                     VALUES ('old', {old}, {id}, 'old')"
                ))
                .await
                .expect("write a failure an hour old");
        }
        store.cleanup_old_attempts(SERVER_AGE_SECONDS).await;
        let max = table_metric::<f64>(
            engine,
            &keyspace,
            "login_attempts_by_source",
            "tombstones_per_read",
            "max",
        )
        .await
        .expect("the sweep read login_attempts_by_source");
        assert!(max < 1_000.0, "one read counted {max} tombstones");
        for (table, key) in [
            ("login_attempts_by_principal", "principal"),
            ("login_attempts_by_source", "source_ip"),
        ] {
            let query = format!("SELECT attempt_id FROM {keyspace}.{table} WHERE {key} = 'old'");
            assert!(
                rows(engine, query).await.is_empty(),
                "the sweep deleted the old failure from {table}"
            );
        }
    }
}

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Direct integration test for the login attempt records of RateLimitStore
//! on a catalog keyspace that has run every migration:
//! `extenddb_storage::login_attempts_conformance`, and the form of the
//! principal in the rows.

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use cdrs_tokio::frame::message_response::ResponseBody;
    use cdrs_tokio::types::IntoRustByName;
    use cdrs_tokio::types::rows::Row;
    use extenddb_storage::login_principal::stored_principal;
    use extenddb_storage::secret_keys::SecretKeys;

    use crate::helpers::{create_catalog_store, setup_engine, test_config};

    /// A cleanup sweep deletes the records past its age and keeps the
    /// others, which the limiter still counts. The rows hold the keyed form
    /// of the principal, never its text.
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

        let query = format!(
            "SELECT principal, source_ip FROM {}.login_attempts",
            engine.catalog_keyspace()
        );
        let rows: Vec<Row> = engine
            .session_arc()
            .query(query)
            .await
            .ok()
            .and_then(|f| f.response_body().ok())
            .and_then(ResponseBody::into_rows)
            .expect("read the rows");
        let stored = stored_principal(Some(&keys), &ran.principal);
        let mut of_source = 0;
        for row in rows {
            let principal: String = row.get_r_by_name("principal").expect("a principal");
            assert!(
                !principal.contains(&ran.principal),
                "no row holds the principal's text"
            );
            let source: Option<String> = row.get_by_name("source_ip").expect("a source");
            if source.as_deref() == Some(ran.source.as_str()) {
                assert_eq!(principal, stored, "the row holds the keyed form");
                of_source += 1;
            }
        }
        assert_eq!(of_source, 3);
    }
}

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The login attempt records on a migrated catalog:
//! `extenddb_storage::login_attempts_conformance`, and the form of the
//! principal in the rows.

use std::sync::Arc;

use extenddb_storage::login_principal::stored_principal;
use extenddb_storage::secret_keys::SecretKeys;
use sqlx::sqlite::SqlitePoolOptions;

use crate::SqliteCatalogStore;

/// A cleanup sweep deletes the records past its age and keeps the others,
/// which the limiter still counts. The rows hold the keyed form of the
/// principal, never its text.
#[tokio::test]
async fn a_cleanup_sweep_deletes_the_login_attempts_past_its_age() {
    // One connection keeps the in-memory database alive for the test.
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .expect("open in-memory sqlite");
    crate::migrations::apply_for_tests(&pool).await;
    let keys = Arc::new(SecretKeys::dek_for_tests([9; 32], 1, "catalog"));
    let store = SqliteCatalogStore::with_secret_keys(
        pool.clone(),
        Some(keys.clone()),
        Arc::new(tokio::sync::Mutex::new(())),
    );
    let ran = extenddb_storage::login_attempts_conformance::run(&store).await;

    let rows: Vec<(String,)> =
        sqlx::query_as("SELECT principal FROM login_attempts WHERE source_ip = ?")
            .bind(&ran.source)
            .fetch_all(&pool)
            .await
            .expect("read the rows");
    let stored = stored_principal(Some(&keys), &ran.principal);
    assert_eq!(rows.len(), 3);
    for (principal,) in rows {
        assert_eq!(principal, stored, "the row holds the keyed form");
    }
    let (text,): (i64,) =
        sqlx::query_as("SELECT COUNT(*) FROM login_attempts WHERE instr(principal, ?) > 0")
            .bind(&ran.principal)
            .fetch_one(&pool)
            .await
            .expect("search the rows");
    assert_eq!(text, 0, "no row holds the principal's text");
}

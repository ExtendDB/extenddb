// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! The login attempt records on a catalog that has run every migration:
//! `extenddb_storage::login_attempts_conformance`, and the form of the
//! principal in the rows. See `migrations_support` for the database these
//! tests need.

mod migrations_support;

use std::sync::Arc;

use extenddb_storage::login_principal::stored_principal;
use extenddb_storage::migrations::MigrationId;
use extenddb_storage::secret_keys::SecretKeys;
use extenddb_storage_postgres::PostgresCatalogStore;
use migrations_support::{Scratch, base_conn, skip};

/// A cleanup sweep deletes the records past its age and keeps the others,
/// which the limiter still counts. The rows hold the keyed form of the
/// principal, never its text.
#[tokio::test]
async fn a_cleanup_sweep_deletes_the_login_attempts_past_its_age() {
    let Some(base) = base_conn() else {
        return skip("login attempts");
    };
    let s = Scratch::new(&base, "pgm_login_attempts").await;
    s.migrate_through(MigrationId::LATEST).await;
    let catalog = s.catalog().await;
    let keys = Arc::new(SecretKeys::dek_for_tests([9; 32], 1, "catalog"));
    let store = PostgresCatalogStore::with_secret_keys(catalog.clone(), Some(keys.clone()));
    let ran = extenddb_storage::login_attempts_conformance::run(&store).await;

    let rows: Vec<(String,)> =
        sqlx::query_as("SELECT principal FROM login_attempts WHERE source_ip = $1")
            .bind(&ran.source)
            .fetch_all(&catalog)
            .await
            .expect("read the rows");
    let stored = stored_principal(Some(&keys), &ran.principal);
    assert_eq!(rows.len(), 3);
    for (principal,) in rows {
        assert_eq!(principal, stored, "the row holds the keyed form");
    }
    let (text,): (i64,) =
        sqlx::query_as("SELECT COUNT(*) FROM login_attempts WHERE strpos(principal, $1) > 0")
            .bind(&ran.principal)
            .fetch_one(&catalog)
            .await
            .expect("search the rows");
    assert_eq!(text, 0, "no row holds the principal's text");
    catalog.close().await;
}

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! The login attempt records on a catalog that has run every migration:
//! `extenddb_storage::login_attempts_conformance`, and the form of the
//! principal in the documents. It needs a replica set named by
//! `EXTENDDB_TEST_MONGODB_URI`, and skips without one.

mod migrations_support;

use std::sync::Arc;

use bson::{Document, doc};
use extenddb_storage::login_principal::stored_principal;
use extenddb_storage::secret_keys::SecretKeys;
use extenddb_storage_mongodb::MongoCatalogStore;
use futures::TryStreamExt;
use migrations_support::{Deployment, server};

/// A cleanup sweep deletes the records past its age and keeps the others,
/// which the limiter still counts. The documents hold the keyed form of the
/// principal, never its text.
#[tokio::test(flavor = "multi_thread")]
async fn a_cleanup_sweep_deletes_the_login_attempts_past_its_age() {
    let Some(uri) = server() else { return };
    let d = Deployment::new(&uri, "login_attempts").await;
    d.create().await;
    let keys = Arc::new(SecretKeys::dek_for_tests([9; 32], 1, "catalog"));
    let store = MongoCatalogStore::on_database_for_tests(d.client.clone(), d.catalog())
        .with_secret_keys(Some(keys.clone()));
    let ran = extenddb_storage::login_attempts_conformance::run(&store).await;

    let documents: Vec<Document> = d
        .catalog()
        .collection::<Document>("failed_logins")
        .find(doc! { "source_ip": &ran.source })
        .await
        .expect("read the documents")
        .try_collect()
        .await
        .expect("read the documents");
    let stored = stored_principal(Some(&keys), &ran.principal);
    assert_eq!(documents.len(), 3);
    for document in &documents {
        assert_eq!(
            document.get_str("principal").expect("a principal"),
            stored,
            "the document holds the keyed form"
        );
        assert!(
            !document.to_string().contains(&ran.principal),
            "no document holds the principal's text: {document}"
        );
    }
    d.drop_databases().await;
}

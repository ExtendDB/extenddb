// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The lookups of one IAM user by account and name read an index (#841).
//!
//! The catalog's only index on `iam_users` is the unique one on `user_arn`, so
//! a filter on `account_id` and `user_name` alone scans the collection. The
//! test turns the database profiler on, calls each store method that reads
//! one user, and checks the plan the server recorded for every command that
//! touched `iam_users`. It needs a live replica set named by
//! `EXTENDDB_TEST_MONGODB_URI` and skips without it.

mod migrations_support;

use bson::{Document, doc};
use extenddb_storage::authorization_store::AuthorizationStore;
use extenddb_storage::management_store::{ManagementStore, PasswordHashStore};
use extenddb_storage_mongodb::MongoCatalogStore;
use futures::TryStreamExt;
use migrations_support::{Deployment, server};

#[tokio::test]
async fn single_user_lookups_use_an_index() {
    const ACCOUNT: &str = "123456789012";
    let Some(uri) = server() else {
        return;
    };
    let deployment = Deployment::new(&uri, "user_plan").await;
    deployment.create().await;
    let store =
        MongoCatalogStore::on_database_for_tests(deployment.client.clone(), deployment.catalog());
    store.create_account(ACCOUNT, "acct").await.unwrap();
    // Generated, not written in the source.
    let password = uuid::Uuid::new_v4().to_string();
    let hash = bcrypt::hash(&password, 4).unwrap();
    store
        .create_user(ACCOUNT, "alice", Some(&hash))
        .await
        .unwrap();

    let catalog = deployment.catalog();
    catalog.run_command(doc! { "profile": 2 }).await.unwrap();
    // A user that exists and one that does not: the second reads the whole
    // collection when no index serves the filter.
    for name in ["alice", "nobody"] {
        store.get_user_detail(ACCOUNT, name).await.unwrap();
        store
            .verify_iam_user_password(ACCOUNT, name, &password)
            .await
            .unwrap();
        store.change_user_password(ACCOUNT, name, &hash).await.ok();
        store.get_user_password_hash(ACCOUNT, name).await.unwrap();
        store.fetch_user_created_at(ACCOUNT, name).await.unwrap();
        store.create_access_key(ACCOUNT, name).await.ok();
    }
    catalog.run_command(doc! { "profile": 0 }).await.unwrap();

    let entries: Vec<Document> = catalog
        .collection::<Document>("system.profile")
        .find(doc! { "ns": format!("{}.iam_users", catalog.name()), "planSummary": { "$exists": true } })
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    // Six methods, two names each.
    assert!(entries.len() >= 12, "{entries:?}");
    for entry in &entries {
        let plan = entry.get_str("planSummary").unwrap();
        assert!(plan.starts_with("IXSCAN"), "{plan}: {entry}");
    }
    deployment.drop_databases().await;
}

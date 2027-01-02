// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The lookups of one IAM user by account and name read an index (#841).
//!
//! The catalog's only index on `iam_users` is the unique one on `user_arn`, so
//! a filter on `account_id` and `user_name` alone scans the collection. The
//! test turns the database profiler on, calls each store method that reads,
//! updates or deletes one user, and checks the plan the server recorded for every command that
//! touched `iam_users`. It needs a live replica set named by
//! `EXTENDDB_TEST_MONGODB_URI` and skips without it.

mod migrations_support;

use bson::{Document, doc};
use extenddb_storage::authorization_store::AuthorizationStore;
use extenddb_storage::management_store::{ManagementStore, PasswordHashStore};
use extenddb_storage_mongodb::MongoCatalogStore;
use futures::TryStreamExt;
use migrations_support::{Deployment, server};

const ACCOUNT: &str = "123456789012";

/// The profiled commands on `iam_users` so far, oldest first.
async fn iam_users_plans(catalog: &mongodb::Database) -> Vec<Document> {
    catalog
        .collection::<Document>("system.profile")
        .find(doc! { "ns": format!("{}.iam_users", catalog.name()), "planSummary": { "$exists": true } })
        .sort(doc! { "ts": 1 })
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap()
}

/// Every command the call `label` sent to `iam_users`, of which there is at
/// least one, read an index. `seen` counts the entries of earlier calls.
async fn expect_index(catalog: &mongodb::Database, seen: &mut usize, label: &str) {
    let entries = iam_users_plans(catalog).await;
    let new = &entries[*seen..];
    assert!(!new.is_empty(), "{label} sent nothing to iam_users");
    for entry in new {
        let plan = entry.get_str("planSummary").unwrap();
        assert!(plan.starts_with("IXSCAN"), "{label}: {plan}: {entry}");
    }
    *seen = entries.len();
}

#[tokio::test]
async fn single_user_operations_use_an_index() {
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
    // A user as every release since 0.1.4 stored it.
    let catalog = deployment.catalog();
    catalog
        .collection::<Document>("iam_users")
        .insert_one(doc! {
            "account_id": ACCOUNT,
            "user_name": "legacy",
            "user_arn": format!("arn:aws:iam::{ACCOUNT}:user/legacy"),
            "password_hash": &hash,
            "created_at": bson::DateTime::now(),
        })
        .await
        .unwrap();

    catalog.run_command(doc! { "profile": 2 }).await.unwrap();
    let mut seen = 0;
    // A user that exists and one that does not: the second reads the whole
    // collection when no index serves the filter. Each call must reach
    // `iam_users` and read an index, and the existing user must be found.
    for name in ["alice", "legacy", "nobody"] {
        let exists = name != "nobody";
        let detail = store.get_user_detail(ACCOUNT, name).await.unwrap();
        assert_eq!(detail.is_some(), exists, "{name}");
        expect_index(&catalog, &mut seen, "get_user_detail").await;

        let ok = store
            .verify_iam_user_password(ACCOUNT, name, &password)
            .await
            .unwrap();
        assert_eq!(ok, exists, "{name}");
        expect_index(&catalog, &mut seen, "verify_iam_user_password").await;

        let changed = store.change_user_password(ACCOUNT, name, &hash).await;
        // Only the outcome is printed: the call carries a password hash.
        assert_eq!(changed.is_ok(), exists, "{name}: change_user_password");
        expect_index(&catalog, &mut seen, "change_user_password").await;

        let stored = store.get_user_password_hash(ACCOUNT, name).await.unwrap();
        assert_eq!(stored.is_some(), exists, "{name}");
        expect_index(&catalog, &mut seen, "get_user_password_hash").await;

        let created = store.fetch_user_created_at(ACCOUNT, name).await.unwrap();
        assert_eq!(created.is_some(), exists, "{name}");
        expect_index(&catalog, &mut seen, "fetch_user_created_at").await;

        // The store has no encryption key, so this refuses after the user
        // lookup, the part under test.
        store.create_access_key(ACCOUNT, name).await.ok();
        expect_index(&catalog, &mut seen, "create_access_key").await;

        let deleted = store.delete_user(ACCOUNT, name).await;
        assert_eq!(deleted.is_ok(), exists, "{name}: {deleted:?}");
        expect_index(&catalog, &mut seen, "delete_user").await;
    }
    catalog.run_command(doc! { "profile": 0 }).await.unwrap();
    deployment.drop_databases().await;
}

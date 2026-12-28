// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The trust policy of an `AssumeRole` call whose caller ARN is a role
//! session's STS ARN sees the role's ARN in `aws:PrincipalArn`, as a request
//! signed by that session does (`crate::authorization`).

use std::collections::HashMap;

use serde_json::{Value, json};

use super::evaluate_trust_policy;

const ACCOUNT: &str = "123456789012";
const SESSION: &str = "arn:aws:sts::123456789012:assumed-role/first/s-1";
const ROLE: &str = "arn:aws:iam::123456789012:role/first";
const USER: &str = "arn:aws:iam::123456789012:user/alice";

/// An empty, migrated in-memory SQLite catalog: the caller has no tags and no
/// creation time.
async fn catalog() -> extenddb_storage_sqlite::SqliteCatalogStore {
    // One connection keeps the in-memory database alive for the test.
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .expect("open in-memory sqlite");
    let migrations =
        extenddb_storage_sqlite::migrations::SqliteMigrations::on_pool(pool.clone(), ":memory:")
            .expect("one connection");
    extenddb_storage::migrations::Runner::new(&migrations, "test")
        .migrate()
        .await
        .expect("migrate the catalog");
    extenddb_storage_sqlite::SqliteCatalogStore::new(pool)
}

/// A trust policy that trusts the account under `op` on `aws:PrincipalArn`.
fn trust_on(op: &str, value: &str) -> Value {
    json!({"Version": "2012-10-17", "Statement": [{
        "Effect": "Allow", "Principal": {"AWS": ACCOUNT}, "Action": "sts:AssumeRole",
        "Condition": {op: {"aws:PrincipalArn": value}}}]})
}

async fn allows(trust: &Value, caller_arn: &str) -> bool {
    let store = catalog().await;
    evaluate_trust_policy(
        trust,
        caller_arn,
        None,
        "chained",
        false,
        HashMap::new(),
        "us-east-1",
        true,
        Some("127.0.0.1"),
        None,
        ACCOUNT,
        &store,
    )
    .await
}

#[tokio::test]
async fn a_session_caller_is_matched_by_its_role_arn() {
    assert!(allows(&trust_on("ArnEquals", ROLE), SESSION).await);
    assert!(
        allows(
            &trust_on("ArnLike", "arn:aws:iam::123456789012:role/fi*"),
            SESSION
        )
        .await
    );
    assert!(allows(&trust_on("StringEquals", ROLE), SESSION).await);
}

#[tokio::test]
async fn a_session_caller_is_not_matched_by_its_sts_arn() {
    assert!(!allows(&trust_on("ArnEquals", SESSION), SESSION).await);
    let sts = "arn:aws:sts::123456789012:assumed-role/first/*";
    assert!(!allows(&trust_on("ArnLike", sts), SESSION).await);
}

#[tokio::test]
async fn a_user_caller_keeps_its_user_arn() {
    assert!(allows(&trust_on("ArnEquals", USER), USER).await);
    assert!(!allows(&trust_on("ArnEquals", ROLE), USER).await);
}

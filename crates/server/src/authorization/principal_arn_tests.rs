// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `aws:PrincipalArn` value a request is evaluated with. For a role
//! session it is the role's ARN, not the session's STS ARN, in the identity
//! policy, the permissions boundary and the session policy alike; for an IAM
//! user it is the user's ARN.
//!
//! Measured on Amazon DynamoDB in us-east-1 on 2026-12-24, two samples each:
//! a role session calling `GetItem` on a table whose resource-based policy
//! denies the action under `ArnEquals` `aws:PrincipalArn` is refused with the
//! role's ARN as the value, and answered 200 with the session's STS ARN or
//! another role's ARN as the value. The denial still names the session.

use extenddb_auth::policy::context::RequestParams;
use extenddb_core::error::DynamoDbError;
use serde_json::{Value, json};

use super::{check_role_authorization, check_user_authorization};
use crate::authz_cache::CachedAuthzStore;
use crate::authz_cache::tests::{CountingAuthzStore, fast_authz_cfg};
use crate::authz_resource::AuthzTarget;

const ACCOUNT: &str = "123456789012";
const TABLE: &str = "arn:aws:dynamodb:us-east-1:123456789012:table/t";
const KEY: &str = "ASIAEXAMPLEKEY";
const ROLE: &str = "arn:aws:iam::123456789012:role/app-role";
const OTHER_ROLE: &str = "arn:aws:iam::123456789012:role/other-role";
const SESSION: &str = "arn:aws:sts::123456789012:assumed-role/app-role/s-1";
const USER: &str = "arn:aws:iam::123456789012:user/alice";

fn doc(statements: Value) -> String {
    json!({"Version": "2012-10-17", "Statement": statements}).to_string()
}

fn allow_all() -> Value {
    json!({"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"})
}

/// A statement on `dynamodb:GetItem` under `op` on `aws:PrincipalArn`.
fn get_on(effect: &str, op: &str, value: &str) -> Value {
    json!({"Effect": effect, "Action": "dynamodb:GetItem", "Resource": "*",
        "Condition": {op: {"aws:PrincipalArn": value}}})
}

/// Allow everything, and deny `GetItem` when `aws:PrincipalArn` matches.
fn deny_get_for(op: &str, value: &str) -> String {
    doc(json!([allow_all(), get_on("Deny", op, value)]))
}

/// Allow `GetItem` only when `aws:PrincipalArn` matches.
fn allow_get_for(op: &str, value: &str) -> String {
    doc(json!([get_on("Allow", op, value)]))
}

/// Role `app-role` and user `alice` each hold `identity` and `boundary`; the
/// session of the role signed with `KEY` holds `session`.
fn cache(identity: &str, boundary: Option<String>, session: Option<String>) -> CachedAuthzStore {
    let s = CountingAuthzStore::default();
    let key = (ACCOUNT.to_owned(), "alice".to_owned());
    s.user_policies
        .lock()
        .unwrap()
        .insert(key.clone(), vec![identity.to_owned()]);
    s.user_boundary
        .lock()
        .unwrap()
        .insert(key, boundary.clone());
    let key = (ACCOUNT.to_owned(), "app-role".to_owned());
    s.role_policies
        .lock()
        .unwrap()
        .insert(key.clone(), vec![identity.to_owned()]);
    s.role_boundary.lock().unwrap().insert(key, boundary);
    s.session_data.lock().unwrap().insert(
        KEY.to_owned(),
        Some(extenddb_storage::authorization_store::SessionData {
            session_policy: session,
            session_tags: Vec::new(),
            created_at: None,
        }),
    );
    CachedAuthzStore::new(std::sync::Arc::new(s), fast_authz_cfg())
}

async fn role_get(cache: &CachedAuthzStore) -> Result<(), DynamoDbError> {
    let target = AuthzTarget::new("GetItem", TABLE.to_owned());
    check_role_authorization(
        cache,
        ACCOUNT,
        "app-role",
        "s-1",
        KEY,
        &target,
        false,
        RequestParams::default(),
    )
    .await
}

async fn user_get(cache: &CachedAuthzStore) -> Result<(), DynamoDbError> {
    let target = AuthzTarget::new("GetItem", TABLE.to_owned());
    check_user_authorization(
        cache,
        ACCOUNT,
        "alice",
        &target,
        false,
        RequestParams::default(),
    )
    .await
}

fn denied(result: Result<(), DynamoDbError>) -> String {
    match result {
        Err(DynamoDbError::AccessDeniedException(m)) => m,
        other => panic!("expected AccessDeniedException, got {other:?}"),
    }
}

#[tokio::test]
async fn an_identity_deny_on_the_role_arn_applies_to_the_session() {
    for op in ["ArnEquals", "ArnLike", "StringEquals"] {
        let c = cache(&deny_get_for(op, ROLE), None, None);
        let m = denied(role_get(&c).await);
        // The denial still names the session by its STS ARN.
        assert_eq!(
            m,
            format!(
                "User: {SESSION} is not authorized to perform: dynamodb:GetItem on resource: \
                 {TABLE} with an explicit deny in an identity-based policy"
            ),
            "{op}"
        );
    }
}

#[tokio::test]
async fn an_identity_deny_on_the_session_arn_or_another_role_does_not_apply() {
    for value in [SESSION, OTHER_ROLE] {
        let c = cache(&deny_get_for("ArnEquals", value), None, None);
        assert!(role_get(&c).await.is_ok(), "{value}");
    }
    // ArnNotEquals on the session ARN holds for the role ARN, so it applies.
    let c = cache(&deny_get_for("ArnNotEquals", SESSION), None, None);
    denied(role_get(&c).await);
}

#[tokio::test]
async fn an_identity_allow_on_the_role_arn_grants_and_on_the_session_arn_does_not() {
    let c = cache(&allow_get_for("ArnEquals", ROLE), None, None);
    assert!(role_get(&c).await.is_ok());
    let c = cache(&allow_get_for("ArnEquals", SESSION), None, None);
    denied(role_get(&c).await);
}

#[tokio::test]
async fn a_role_wildcard_matches_the_session() {
    let wildcard = "arn:aws:iam::123456789012:role/app-*";
    let c = cache(&deny_get_for("ArnLike", wildcard), None, None);
    denied(role_get(&c).await);
    let c = cache(&allow_get_for("ArnLike", wildcard), None, None);
    assert!(role_get(&c).await.is_ok());
    // A pattern for the STS form matches nothing.
    let sts = "arn:aws:sts::123456789012:assumed-role/app-role/*";
    let c = cache(&deny_get_for("ArnLike", sts), None, None);
    assert!(role_get(&c).await.is_ok());
}

#[tokio::test]
async fn the_boundary_and_the_session_policy_see_the_role_arn() {
    let identity = doc(json!([allow_all()]));
    let c = cache(&identity, Some(allow_get_for("ArnEquals", ROLE)), None);
    assert!(role_get(&c).await.is_ok());
    let c = cache(&identity, Some(allow_get_for("ArnEquals", SESSION)), None);
    denied(role_get(&c).await);
    let c = cache(&identity, None, Some(allow_get_for("ArnEquals", ROLE)));
    assert!(role_get(&c).await.is_ok());
    let c = cache(&identity, None, Some(allow_get_for("ArnEquals", SESSION)));
    denied(role_get(&c).await);
    let c = cache(&identity, None, Some(deny_get_for("ArnEquals", ROLE)));
    denied(role_get(&c).await);
}

#[tokio::test]
async fn an_iam_user_keeps_its_user_arn() {
    let c = cache(&deny_get_for("ArnEquals", USER), None, None);
    denied(user_get(&c).await);
    let c = cache(&allow_get_for("ArnEquals", USER), None, None);
    assert!(user_get(&c).await.is_ok());
    let c = cache(
        &allow_get_for("ArnLike", "arn:aws:iam::123456789012:user/*"),
        None,
        None,
    );
    assert!(user_get(&c).await.is_ok());
    // The role's policies do not reach the user.
    let c = cache(&deny_get_for("ArnEquals", ROLE), None, None);
    assert!(user_get(&c).await.is_ok());
}

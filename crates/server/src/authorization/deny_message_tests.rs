// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The AccessDenied message of a refused user or role session request: the
//! principal it names and the policy type that refused the request.
//!
//! Measured against Amazon DynamoDB in us-east-1 on 18 December 2026 with
//! `GetItem`, two samples each, in sessions of a role whose identity policy
//! allows the action on one table only: the STS principal form, a session
//! policy with no Allow (identity Allow present or absent) and a session
//! policy Deny (identity Allow present or absent). Derived, not measured,
//! because IAM writes are not available to the oracle: a permissions
//! boundary (text and its order before the session policy), an identity Deny
//! (alone or beside a session Deny) and the user boundary rows. The identity
//! Deny text rests on one PartiQL row from 3 November 2026.

use extenddb_auth::policy::context::RequestParams;
use extenddb_core::error::DynamoDbError;
use serde_json::{Value, json};

use super::{check_role_authorization, check_user_authorization};
use crate::authz_cache::CachedAuthzStore;
use crate::authz_cache::tests::{CountingAuthzStore, fast_authz_cfg};
use crate::authz_resource::AuthzTarget;

const ACCOUNT: &str = "123456789012";
const ALLOWED: &str = "arn:aws:dynamodb:us-east-1:123456789012:table/allowed";
const OTHER: &str = "arn:aws:dynamodb:us-east-1:123456789012:table/other";
const KEY: &str = "ASIAEXAMPLEKEY";

fn doc(statements: Value) -> String {
    json!({"Version": "2012-10-17", "Statement": statements}).to_string()
}

fn allow(resource: &str) -> Value {
    json!({"Effect": "Allow", "Action": "dynamodb:*", "Resource": resource})
}

fn deny_get() -> Value {
    json!({"Effect": "Deny", "Action": "dynamodb:GetItem", "Resource": "*"})
}

/// User `u` and role `r` each hold `identity` and `boundary`; the session of
/// `r` signed with `KEY` holds `session`.
fn cache(identity: &str, boundary: Option<String>, session: Option<String>) -> CachedAuthzStore {
    let s = CountingAuthzStore::default();
    let key = (ACCOUNT.to_owned(), "u".to_owned());
    s.user_policies
        .lock()
        .unwrap()
        .insert(key.clone(), vec![identity.to_owned()]);
    s.user_boundary
        .lock()
        .unwrap()
        .insert(key, boundary.clone());
    let key = (ACCOUNT.to_owned(), "r".to_owned());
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

fn message(result: Result<(), DynamoDbError>) -> String {
    match result {
        Err(DynamoDbError::AccessDeniedException(m)) => m,
        other => panic!("expected AccessDeniedException, got {other:?}"),
    }
}

async fn role_get(cache: &CachedAuthzStore, table: &str) -> Result<(), DynamoDbError> {
    let target = AuthzTarget::new("GetItem", table.to_owned());
    check_role_authorization(
        cache,
        ACCOUNT,
        "r",
        "s",
        KEY,
        &target,
        false,
        RequestParams::default(),
    )
    .await
}

async fn user_get(cache: &CachedAuthzStore, table: &str) -> Result<(), DynamoDbError> {
    let target = AuthzTarget::new("GetItem", table.to_owned());
    check_user_authorization(
        cache,
        ACCOUNT,
        "u",
        &target,
        false,
        RequestParams::default(),
    )
    .await
}

fn expected(principal: &str, table: &str, tail: &str) -> String {
    format!(
        "User: {principal} is not authorized to perform: dynamodb:GetItem on resource: {table} {tail}"
    )
}

const SESSION: &str = "arn:aws:sts::123456789012:assumed-role/r/s";
const USER: &str = "arn:aws:iam::123456789012:user/u";
const NO_IDENTITY: &str = "because no identity-based policy allows the dynamodb:GetItem action";
const DENY_IDENTITY: &str = "with an explicit deny in an identity-based policy";
const NO_SESSION: &str = "because no session policy allows the dynamodb:GetItem action";
const DENY_SESSION: &str = "with an explicit deny in a session policy";
const NO_BOUNDARY: &str = "because no permissions boundary allows the dynamodb:GetItem action";
const DENY_BOUNDARY: &str = "with an explicit deny in a permissions boundary";

#[tokio::test]
async fn a_session_policy_refusal_names_the_sts_session_and_the_session_policy() {
    let identity = doc(json!([allow(ALLOWED)]));
    let describe_only =
        doc(json!([{"Effect": "Allow", "Action": "dynamodb:DescribeTable", "Resource": "*"}]));
    let c = cache(&identity, None, Some(describe_only));
    assert_eq!(
        message(role_get(&c, ALLOWED).await),
        expected(SESSION, ALLOWED, NO_SESSION)
    );
    // Neither the identity policy nor the session policy allows: the
    // identity policy is named.
    assert_eq!(
        message(role_get(&c, OTHER).await),
        expected(SESSION, OTHER, NO_IDENTITY)
    );

    let c = cache(&identity, None, Some(doc(json!([allow("*"), deny_get()]))));
    assert_eq!(
        message(role_get(&c, ALLOWED).await),
        expected(SESSION, ALLOWED, DENY_SESSION)
    );
    // The identity policy has no Allow and the session policy denies: the
    // service still names the identity policy.
    assert_eq!(
        message(role_get(&c, OTHER).await),
        expected(SESSION, OTHER, NO_IDENTITY)
    );

    // A session policy with only a Deny.
    let c = cache(&identity, None, Some(doc(json!([deny_get()]))));
    assert_eq!(
        message(role_get(&c, ALLOWED).await),
        expected(SESSION, ALLOWED, DENY_SESSION)
    );
}

#[tokio::test]
async fn an_identity_policy_refusal_of_a_session_names_the_sts_session() {
    let c = cache(&doc(json!([allow(ALLOWED)])), None, None);
    assert!(role_get(&c, ALLOWED).await.is_ok());
    assert_eq!(
        message(role_get(&c, OTHER).await),
        expected(SESSION, OTHER, NO_IDENTITY)
    );
    let c = cache(&doc(json!([allow("*"), deny_get()])), None, None);
    assert_eq!(
        message(role_get(&c, ALLOWED).await),
        expected(SESSION, ALLOWED, DENY_IDENTITY)
    );
    // An identity Deny is named before a session policy Deny.
    let c = cache(
        &doc(json!([allow("*"), deny_get()])),
        None,
        Some(doc(json!([deny_get()]))),
    );
    assert_eq!(
        message(role_get(&c, ALLOWED).await),
        expected(SESSION, ALLOWED, DENY_IDENTITY)
    );
}

#[tokio::test]
async fn a_permissions_boundary_refusal_names_the_boundary() {
    let identity = doc(json!([allow("*")]));
    let boundary_allows_other = doc(json!([allow(OTHER)]));
    let boundary_denies = doc(json!([allow("*"), deny_get()]));
    for (principal, role) in [(SESSION, true), (USER, false)] {
        let get = |c: CachedAuthzStore| async move {
            if role {
                role_get(&c, ALLOWED).await
            } else {
                user_get(&c, ALLOWED).await
            }
        };
        let c = cache(&identity, Some(boundary_allows_other.clone()), None);
        assert_eq!(
            message(get(c).await),
            expected(principal, ALLOWED, NO_BOUNDARY)
        );
        let c = cache(&identity, Some(boundary_denies.clone()), None);
        assert_eq!(
            message(get(c).await),
            expected(principal, ALLOWED, DENY_BOUNDARY)
        );
        // The identity policy is named before the boundary.
        let c = cache(
            &doc(json!([allow(OTHER)])),
            Some(boundary_denies.clone()),
            None,
        );
        assert_eq!(
            message(get(c).await),
            expected(principal, ALLOWED, NO_IDENTITY)
        );
    }
    // The boundary is named before the session policy.
    let c = cache(
        &identity,
        Some(boundary_allows_other),
        Some(doc(json!([deny_get()]))),
    );
    assert_eq!(
        message(role_get(&c, ALLOWED).await),
        expected(SESSION, ALLOWED, NO_BOUNDARY)
    );
}

#[tokio::test]
async fn an_identity_policy_refusal_of_a_user_names_the_user() {
    let c = cache(&doc(json!([allow(ALLOWED)])), None, None);
    assert!(user_get(&c, ALLOWED).await.is_ok());
    assert_eq!(
        message(user_get(&c, OTHER).await),
        expected(USER, OTHER, NO_IDENTITY)
    );
    let c = cache(&doc(json!([allow("*"), deny_get()])), None, None);
    assert_eq!(
        message(user_get(&c, ALLOWED).await),
        expected(USER, ALLOWED, DENY_IDENTITY)
    );
}

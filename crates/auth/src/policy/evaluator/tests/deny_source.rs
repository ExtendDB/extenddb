// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `deny_source_arc`: which policy type a denial names. Identity policies are
//! named first, then the permissions boundary, then the session policy, and a
//! matching Deny makes the denial explicit.

use super::*;
use std::sync::Arc;

const T: &str = "arn:aws:dynamodb:us-east-1:123:table/T";
const GET: &str = "dynamodb:GetItem";

fn allow_all() -> PolicyDocument {
    parse(
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"dynamodb:*","Resource":"*"}]}"#,
    )
}

fn allow_put() -> PolicyDocument {
    parse(
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"dynamodb:PutItem","Resource":"*"}]}"#,
    )
}

fn deny_get() -> PolicyDocument {
    parse(
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"dynamodb:GetItem","Resource":"*"}]}"#,
    )
}

fn source(
    identity: Vec<PolicyDocument>,
    boundary: Option<PolicyDocument>,
    session: Option<PolicyDocument>,
) -> (PolicyKind, bool) {
    let identity: Vec<Arc<PolicyDocument>> = identity.into_iter().map(Arc::new).collect();
    let s = deny_source_arc(
        &identity,
        boundary.as_ref(),
        session.as_ref(),
        GET,
        T,
        &Ctx::empty(),
    );
    (s.kind, s.explicit)
}

use PolicyKind::{Identity, PermissionsBoundary, Session};

#[test]
fn identity_policies_are_named_first() {
    assert_eq!(source(vec![], None, None), (Identity, false));
    assert_eq!(source(vec![allow_put()], None, None), (Identity, false));
    assert_eq!(
        source(vec![allow_all(), deny_get()], None, None),
        (Identity, true)
    );
    // A Deny alone, with no Allow, is explicit.
    assert_eq!(source(vec![deny_get()], None, None), (Identity, true));
    // No identity Allow outranks a session or boundary Deny.
    assert_eq!(
        source(vec![allow_put()], Some(deny_get()), Some(deny_get())),
        (Identity, false)
    );
}

#[test]
fn the_boundary_is_named_before_the_session_policy() {
    assert_eq!(
        source(vec![allow_all()], Some(allow_put()), None),
        (PermissionsBoundary, false)
    );
    assert_eq!(
        source(vec![allow_all()], Some(deny_get()), Some(deny_get())),
        (PermissionsBoundary, true)
    );
    assert_eq!(
        source(vec![allow_all()], Some(allow_put()), Some(deny_get())),
        (PermissionsBoundary, false)
    );
}

#[test]
fn the_session_policy_is_named_when_the_others_grant() {
    assert_eq!(
        source(vec![allow_all()], Some(allow_all()), Some(allow_put())),
        (Session, false)
    );
    assert_eq!(
        source(vec![allow_all()], None, Some(deny_get())),
        (Session, true)
    );
}

fn allow_all_if(condition: &str) -> PolicyDocument {
    parse(&format!(
        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":"dynamodb:*","Resource":"*","Condition":{condition}}}]}}"#
    ))
}

#[test]
fn an_identity_allow_grants_only_when_its_condition_holds() {
    // The empty context has no aws:username: StringEquals fails, Null holds.
    let fails = r#"{"StringEquals":{"aws:username":"u"}}"#;
    let holds = r#"{"Null":{"aws:username":"true"}}"#;
    assert_eq!(
        source(vec![allow_all_if(fails)], None, Some(deny_get())),
        (Identity, false)
    );
    assert_eq!(
        source(vec![allow_all_if(holds)], None, Some(deny_get())),
        (Session, true)
    );
}

#[test]
fn an_identity_allow_in_a_later_policy_or_statement_grants() {
    // Allow in the second policy.
    assert_eq!(
        source(vec![allow_put(), allow_all()], None, Some(deny_get())),
        (Session, true)
    );
    // Allow in the second statement of one policy.
    let two = parse(
        r#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":"dynamodb:PutItem","Resource":"*"},
            {"Effect":"Allow","Action":"dynamodb:GetItem","Resource":"*"}]}"#,
    );
    assert_eq!(source(vec![two], None, Some(deny_get())), (Session, true));
}

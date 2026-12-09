// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A user or role created through the console gets the `aws:userid` of its
//! own creation time on its first request, also when the authorization cache
//! holds a "no such user" or "no such role" for the name. The management API
//! has the same tests, in `management::create_cached_created_at_tests`.

use std::sync::Arc;

use axum::Form;
use axum::extract::{Path, State};
use axum::http::header::{COOKIE, LOCATION};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use extenddb_core::metrics::MetricsCollector;
use serde_json::json;

use super::{create_role, create_user};
use crate::console::ConsoleState;
use crate::console::session::{CredentialStamp, SessionStore};
use crate::management::CallerIdentity;
use crate::management::create_cached_created_at_tests::{
    ACCOUNT, ADMIN, Fixture, trust_policy_text,
};

/// A console over the fixture's catalog and cache, the cookie header of an
/// admin session in it, and that session's CSRF value.
async fn console(f: &Fixture) -> (Arc<ConsoleState>, HeaderMap, String) {
    let state = Arc::new(ConsoleState {
        sessions: SessionStore::new(),
        version_info: Arc::from("test-version"),
        listen_url: "https://127.0.0.1:8000".to_owned(),
        config_entries: Vec::new(),
        catalog_store: f.catalog.clone(),
        docs_store: None,
        auth_cache: f.auth_cache.clone(),
        metrics: Arc::new(MetricsCollector::new()),
        secure_cookies: false,
    });
    let (token, csrf) = state
        .sessions
        .create(
            CallerIdentity::Admin(ADMIN.to_owned()),
            CredentialStamp::of(&f.admin_hash),
        )
        .await;
    let mut headers = HeaderMap::new();
    let cookie = HeaderValue::from_str(&format!("extenddb_session={token}")).expect("cookie");
    headers.insert(COOKIE, cookie);
    (state, headers, csrf)
}

fn assert_redirects_to(response: &axum::response::Response, location: &str) {
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        response
            .headers()
            .get(LOCATION)
            .and_then(|v| v.to_str().ok()),
        Some(location)
    );
}

#[tokio::test]
async fn console_create_user_drops_the_cached_missing_creation_time() {
    let f = Fixture::new().await;
    f.seed_missing_user("dave").await;
    let (state, headers, csrf) = console(&f).await;

    let form = serde_json::from_value(json!({"_csrf": csrf, "user_name": "dave"})).expect("form");
    let response = create_user(
        State(state),
        headers,
        Path(ACCOUNT.to_owned()),
        Form(form),
    )
    .await;
    assert_redirects_to(&response, &format!("/console/accounts/{ACCOUNT}/users/dave"));

    let served = f
        .authz
        .fetch_user_created_at(ACCOUNT, "dave")
        .await
        .expect("read the creation time");
    let created_at = f.stored_user_created_at("dave").await;
    assert_eq!(
        served.as_deref().map(String::as_str),
        Some(created_at.as_str()),
        "the cache serves a creation time that is not the new user's own"
    );
}

#[tokio::test]
async fn console_create_role_drops_the_cached_missing_creation_time() {
    let f = Fixture::new().await;
    f.seed_missing_role("app").await;
    let (state, headers, csrf) = console(&f).await;

    let form = serde_json::from_value(
        json!({"_csrf": csrf, "role_name": "app", "trust_policy": trust_policy_text()}),
    )
    .expect("form");
    let response = create_role(
        State(state),
        headers,
        Path(ACCOUNT.to_owned()),
        Form(form),
    )
    .await;
    assert_redirects_to(&response, &format!("/console/accounts/{ACCOUNT}/roles/app"));

    let served = f
        .authz
        .fetch_role_created_at(ACCOUNT, "app")
        .await
        .expect("read the creation time");
    let created_at = f.stored_role_created_at("app").await;
    assert_eq!(
        served.as_deref().map(String::as_str),
        Some(created_at.as_str()),
        "the cache serves a creation time that is not the new role's own"
    );
}

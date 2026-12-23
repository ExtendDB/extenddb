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
use extenddb_auth::policy::principal_id::user_unique_id;
use extenddb_core::metrics::MetricsCollector;
use extenddb_storage::CatalogStore;
use serde_json::json;

use super::{create_role, create_user};
use crate::console::ConsoleState;
use crate::console::session::{CredentialStamp, SessionStore};
use crate::management::CallerIdentity;
use crate::management::create_cached_created_at_tests::{
    ACCOUNT, ADMIN, Fixture, trust_policy_text,
};
use crate::management::hooked_catalog_tests::HookedCatalog;

/// A console over the fixture's catalog and cache, the cookie header of an
/// admin session in it, and that session's CSRF value.
async fn console(f: &Fixture) -> (Arc<ConsoleState>, HeaderMap, String) {
    console_over(f, f.catalog.clone()).await
}

/// The same, over a catalog that forwards to the fixture's.
async fn console_over(
    f: &Fixture,
    catalog: Arc<dyn CatalogStore>,
) -> (Arc<ConsoleState>, HeaderMap, String) {
    let state = Arc::new(ConsoleState {
        sessions: SessionStore::new(),
        tabs: Arc::from(Vec::new()),
        version_info: Arc::from("test-version"),
        listen_url: "https://127.0.0.1:8000".to_owned(),
        config_entries: Vec::new(),
        catalog_store: catalog,
        docs_store: None,
        auth_cache: f.auth_cache.clone(),
        metrics: Arc::new(MetricsCollector::new()),
        max_policy_document_bytes: extenddb_core::limits::DEFAULT_MAX_POLICY_DOCUMENT_BYTES,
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
    let response = create_user(State(state), headers, Path(ACCOUNT.to_owned()), Form(form)).await;
    assert_redirects_to(
        &response,
        &format!("/console/accounts/{ACCOUNT}/users/dave"),
    );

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
    let response = create_role(State(state), headers, Path(ACCOUNT.to_owned()), Form(form)).await;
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
    assert!(
        f.role_session_may_get_item("app", "s1").await,
        "the first request of a session of the new role was judged by an aws:userid that is not its own"
    );
}

fn user_form<T: serde::de::DeserializeOwned>(csrf: &str, name: &str) -> Form<T> {
    Form(serde_json::from_value(json!({"_csrf": csrf, "user_name": name})).expect("form"))
}

fn role_form<T: serde::de::DeserializeOwned>(csrf: &str, name: &str) -> Form<T> {
    Form(
        serde_json::from_value(
            json!({"_csrf": csrf, "role_name": name, "trust_policy": trust_policy_text()}),
        )
        .expect("form"),
    )
}

/// A create that fails after the store committed the row still drops the
/// cached "no such user", so the next request reads the creation time of the
/// user the failed create left behind (#1841).
#[tokio::test]
async fn console_create_user_that_failed_after_commit_gives_the_next_request_its_own_userid() {
    let f = Fixture::new().await;
    f.seed_missing_user("frank").await;
    let (state, headers, csrf) =
        console_over(&f, HookedCatalog::failing_after_commit(f.catalog.clone())).await;

    let response = create_user(
        State(state),
        headers,
        Path(ACCOUNT.to_owned()),
        user_form(&csrf, "frank"),
    )
    .await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "the console shows the error on the form"
    );

    let created_at = f.stored_user_created_at("frank").await;
    f.allow_get_item_for_userid("frank", &user_unique_id(ACCOUNT, "frank", &created_at))
        .await;
    assert!(
        f.user_may_get_item("frank").await,
        "the request after a failed create was judged by an aws:userid that is not the user's own"
    );
}

/// The same for a role.
#[tokio::test]
async fn console_create_role_that_failed_after_commit_gives_the_next_session_its_own_userid() {
    let f = Fixture::new().await;
    f.seed_missing_role("app").await;
    let (state, headers, csrf) =
        console_over(&f, HookedCatalog::failing_after_commit(f.catalog.clone())).await;

    let response = create_role(
        State(state),
        headers,
        Path(ACCOUNT.to_owned()),
        role_form(&csrf, "app"),
    )
    .await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "the console shows the error on the form"
    );

    assert!(
        f.role_session_may_get_item("app", "s1").await,
        "the session after a failed create was judged by an aws:userid that is not the role's own"
    );
}

/// The drop runs after the store call returns. A read made while the create
/// is in flight caches a "no such user"; a drop made before the create would
/// leave that entry in place.
#[tokio::test]
async fn console_create_user_drops_the_cached_time_after_the_store_call() {
    let f = Fixture::new().await;
    let hooked = HookedCatalog::with_hook_before_create(
        f.catalog.clone(),
        f.read_user_during_create("gina"),
    );
    let (state, headers, csrf) = console_over(&f, hooked).await;

    let response = create_user(
        State(state),
        headers,
        Path(ACCOUNT.to_owned()),
        user_form(&csrf, "gina"),
    )
    .await;
    assert_redirects_to(
        &response,
        &format!("/console/accounts/{ACCOUNT}/users/gina"),
    );

    let created_at = f.stored_user_created_at("gina").await;
    f.allow_get_item_for_userid("gina", &user_unique_id(ACCOUNT, "gina", &created_at))
        .await;
    assert!(
        f.user_may_get_item("gina").await,
        "a read made while the create was in flight left a cached missing creation time"
    );
}

/// The same for a role.
#[tokio::test]
async fn console_create_role_drops_the_cached_time_after_the_store_call() {
    let f = Fixture::new().await;
    let hooked =
        HookedCatalog::with_hook_before_create(f.catalog.clone(), f.read_role_during_create("app"));
    let (state, headers, csrf) = console_over(&f, hooked).await;

    let response = create_role(
        State(state),
        headers,
        Path(ACCOUNT.to_owned()),
        role_form(&csrf, "app"),
    )
    .await;
    assert_redirects_to(&response, &format!("/console/accounts/{ACCOUNT}/roles/app"));

    assert!(
        f.role_session_may_get_item("app", "s1").await,
        "a read made while the create was in flight left a cached missing creation time"
    );
}

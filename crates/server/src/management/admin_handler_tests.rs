// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The admin handlers refuse a bad admin name or password with a 400 and the
//! message of the check, and write nothing. A valid request is still served.

use axum::extract::{ConnectInfo, Path, State};
use axum::http::StatusCode;
use axum::response::Response;
use extenddb_storage::management_store::AdminStore;

use super::admin::{change_admin_password, create_admin};
use super::create_cached_created_at_tests::{ADMIN, Fixture};
use crate::rate_limit::tests::peer;

const NAME_RULE: &str = "admin_name must be 1-64 characters, alphanumeric, hyphens, or underscores";
const PASSWORD_LIMIT: &str = "password must not exceed 72 bytes (bcrypt limit)";

async fn create(ip: &str, name: &str, password: &str) -> (Response, Fixture) {
    let f = Fixture::new().await;
    let state = f.management_state_over(f.catalog.clone()).await;
    let request = serde_json::from_value(serde_json::json!({
        "admin_name": name,
        "password": password,
    }))
    .expect("request");
    let response = create_admin(
        State(state),
        Fixture::admin_headers(),
        ConnectInfo(peer(ip)),
        axum::Json(request),
    )
    .await;
    (response, f)
}

async fn change(ip: &str, name: &str, password: &str) -> Response {
    let f = Fixture::new().await;
    let state = f.management_state_over(f.catalog.clone()).await;
    let request =
        serde_json::from_value(serde_json::json!({ "password": password })).expect("request");
    change_admin_password(
        State(state),
        Fixture::admin_headers(),
        ConnectInfo(peer(ip)),
        Path(name.to_owned()),
        axum::Json(request),
    )
    .await
}

async fn text(response: Response) -> String {
    let bytes = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .expect("body");
    String::from_utf8(bytes.to_vec()).expect("text")
}

async fn admin_names(f: &Fixture) -> Vec<String> {
    let mut names: Vec<String> = f
        .catalog
        .list_admins()
        .await
        .expect("list")
        .into_iter()
        .map(|a| a.admin_name)
        .collect();
    names.sort();
    names
}

/// An empty password, built at run time.
fn empty() -> String {
    "p".repeat(0)
}

fn password() -> String {
    ["Made", "up", "pw", "1"].join("-")
}

#[tokio::test]
async fn create_admin_refuses_a_bad_name_with_the_name_message() {
    let long = "a".repeat(65);
    for (n, name) in ["ops admin", "ops.admin", long.as_str()]
        .into_iter()
        .enumerate()
    {
        let ip = format!("198.51.100.{}", 200 + n);
        let (response, f) = create(&ip, name, &password()).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{name}");
        assert_eq!(text(response).await, NAME_RULE, "{name}");
        assert_eq!(admin_names(&f).await, vec![ADMIN.to_owned()], "{name}");
    }
    let (response, _f) = create("198.51.100.203", "", &password()).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(text(response).await, "admin_name must not be empty");
}

#[tokio::test]
async fn create_admin_refuses_a_bad_password_with_the_password_message() {
    let (response, f) = create("198.51.100.204", "ops_1", &"p".repeat(73)).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(text(response).await, PASSWORD_LIMIT);
    assert_eq!(admin_names(&f).await, vec![ADMIN.to_owned()]);

    let (response, _f) = create("198.51.100.205", "ops_1", &empty()).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(text(response).await, "password must not be empty");
}

/// With a bad name and a bad password the name is refused first.
#[tokio::test]
async fn create_admin_checks_the_name_before_the_password() {
    let (response, _f) = create("198.51.100.206", "ops admin", &"p".repeat(73)).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(text(response).await, NAME_RULE);
}

#[tokio::test]
async fn create_admin_still_serves_a_valid_request() {
    let (response, f) = create("198.51.100.207", "ops_1", &"p".repeat(72)).await;
    assert_eq!(response.status(), StatusCode::CREATED);
    assert_eq!(
        admin_names(&f).await,
        vec!["ops_1".to_owned(), ADMIN.to_owned()]
    );
}

#[tokio::test]
async fn change_admin_password_refuses_a_bad_password_with_the_password_message() {
    let response = change("198.51.100.208", ADMIN, &"p".repeat(73)).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(text(response).await, PASSWORD_LIMIT);

    let response = change("198.51.100.209", ADMIN, &empty()).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(text(response).await, "password must not be empty");
}

#[tokio::test]
async fn change_admin_password_still_serves_a_valid_request() {
    let response = change("198.51.100.210", ADMIN, &"p".repeat(72)).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
}

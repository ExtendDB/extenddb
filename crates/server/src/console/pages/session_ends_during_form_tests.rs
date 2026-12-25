// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A session that ends while its form is arriving is refused once the form
//! is read, as it was when the session check ran after the form.
//!
//! Each request carries an admin session, the session's CSRF value and a
//! form of the route's own shape. Its body ends the session when the server
//! first polls it: a logout of the session, or a change of the admin's
//! password. The request gets the redirect to the login page, and the
//! account and group the forms would create do not exist.

use std::net::SocketAddr;

use axum::body::{Body, Bytes};
use axum::extract::ConnectInfo;
use axum::http::header::{CONTENT_TYPE, COOKIE, LOCATION};
use axum::http::{Request, StatusCode};
use extenddb_storage::management_store::{AdminStore, ManagementStore};
use futures::future::BoxFuture;
use tower::ServiceExt;

use super::form_after_session_tests::{
    ACCESS_KEYS, ACCOUNTS, CACHE, Console, FORM, GROUPS, POLICIES, ROLES, Route, USERS, console,
};
use crate::management::create_cached_created_at_tests::{ACCOUNT, ADMIN, Fixture};

/// How the session ends while the body arrives.
#[derive(Clone, Copy, Debug)]
enum End {
    Logout,
    PasswordChange,
}

/// A body that runs `end` when the server first polls it, then yields
/// `text`.
fn ending(text: String, end: BoxFuture<'static, ()>) -> Body {
    Body::from_stream(futures::stream::once(async move {
        end.await;
        Ok::<_, std::io::Error>(Bytes::from(text))
    }))
}

/// POST the route's form with the admin session's CSRF value, ending the
/// session as the body is read. Returns the status and `Location`.
async fn post_ending(
    f: &Fixture,
    console: &Console,
    route: &Route,
    end: End,
) -> (StatusCode, Option<String>) {
    let path = route.path.replace("{a}", ACCOUNT);
    let csrf = format!("_csrf={}", console.admin_csrf);
    let form = if route.valid.is_empty() {
        csrf
    } else {
        format!("{}&{csrf}", route.valid)
    };
    let token = console
        .admin
        .strip_prefix("extenddb_session=")
        .expect("cookie")
        .to_owned();
    let ends: BoxFuture<'static, ()> = match end {
        End::Logout => {
            let state = console.state.clone();
            Box::pin(async move { state.sessions.remove(&token).await })
        }
        End::PasswordChange => {
            let catalog = f.catalog.clone();
            Box::pin(async move {
                catalog
                    .change_admin_password(ADMIN, "a hash of another password")
                    .await
                    .expect("change the password");
            })
        }
    };
    let mut request = Request::builder()
        .method("POST")
        .uri(&path)
        .header(COOKIE, &console.admin)
        .header(CONTENT_TYPE, FORM)
        .body(ending(form, ends))
        .expect("request");
    let addr: SocketAddr = "198.51.100.51:40000".parse().expect("address");
    request.extensions_mut().insert(ConnectInfo(addr));
    let response = crate::console::router()
        .with_state(console.state.clone())
        .oneshot(request)
        .await
        .expect("response");
    let location = response
        .headers()
        .get(LOCATION)
        .map(|v| v.to_str().expect("ascii").to_owned());
    (response.status(), location)
}

async fn check(end: End) {
    for family in [ACCOUNTS, USERS, ACCESS_KEYS, GROUPS, ROLES, POLICIES, CACHE] {
        for route in family {
            // A fresh catalog for each request: a write that went through
            // would change what the next one finds.
            let f = Fixture::new().await;
            let console = console(&f).await;
            let got = post_ending(&f, &console, route, end).await;
            let case = format!("POST {} with a session ended by {end:?}", route.path);
            assert_eq!(
                got,
                (StatusCode::SEE_OTHER, Some("/console/login".to_owned())),
                "{case}"
            );
            let accounts = f.catalog.list_all_accounts_full().await.expect("accounts");
            assert_eq!(
                accounts.len(),
                1,
                "{case}: an account was created or deleted"
            );
            let group = f
                .catalog
                .get_group_detail(ACCOUNT, "nobody")
                .await
                .expect("group");
            assert!(group.is_none(), "{case}: the group was created");
        }
    }
}

#[tokio::test]
async fn a_session_logged_out_during_the_form_is_refused() {
    check(End::Logout).await;
}

#[tokio::test]
async fn a_session_ended_by_a_password_change_during_the_form_is_refused() {
    check(End::PasswordChange).await;
}

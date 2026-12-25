// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Console page handlers.
//!
//! Each handler queries the catalog DB directly and renders server-side HTML.
//! Authentication is via session cookies validated against the in-memory store
//! and, on every request, against the principal's password hash in the catalog.
//! All state-changing POST forms include a CSRF token validated on submission.

mod access_key_pages;
mod account_pages;
mod account_scope;
mod auth_pages;
mod cache_pages;
mod docs_page;
mod group_pages;
mod metrics_content;
mod metrics_pages;
mod policy_pages;
mod role_pages;
mod settings_pages;
mod user_pages;

pub use access_key_pages::{create_access_key, delete_access_key};
pub use account_pages::{
    account_detail, create_account, dashboard, delete_account, list_accounts, new_account_form,
};
pub use auth_pages::{login_page, login_submit, logout};
pub use cache_pages::{cache_page, invalidate_cache};
pub use docs_page::{docs_page, docs_pdf, docs_view};
pub use group_pages::{
    add_group_member, create_group, delete_group, group_detail, new_group_form, remove_group_member,
};
pub use metrics_pages::{metrics_data, metrics_page};
pub use policy_pages::{
    delete_group_policy, delete_role_policy, delete_user_policy, new_group_policy_form,
    new_role_policy_form, new_user_policy_form, put_group_policy, put_role_policy, put_user_policy,
};
pub use role_pages::{create_role, delete_role, new_role_form, role_detail};
pub use settings_pages::settings_page;
pub use user_pages::{create_user, delete_user, new_user_form, user_detail};

use std::sync::Arc;

use axum::Form;
use axum::body::{Body, Bytes};
use axum::extract::{FromRequest, Request};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use serde::de::DeserializeOwned;

use crate::console::ConsoleState;
use crate::console::html;
use crate::console::session::SessionCheck;
use crate::management::CallerIdentity;

/// The Delete cell of an inline policy row on the page of a user, group or
/// role. `kind` is `user`, `group` or `role`; `eid` and `en` are the escaped
/// account ID and principal name. A policy named `.` or `..` (made before the
/// API refused them) gets a note instead of a form: a browser resolves the
/// form's `policies/../delete` to the principal's own delete.
fn policy_delete_form(kind: &str, eid: &str, en: &str, policy: &str) -> String {
    let ep = html::escape(policy);
    if !crate::management::is_valid_path_name(policy) {
        return format!("Use <code>extenddb manage delete-{kind}-policy</code>");
    }
    format!(
        r#"<form class="inline" method="post" action="/console/accounts/{eid}/{kind}s/{en}/policies/{ep}/delete"
                      data-confirm="Delete policy {ep}?">
<button class="btn btn-danger btn-sm" type="submit">Delete</button>
</form>"#
    )
}

/// Session data returned by `require_session`: identity, CSRF token and the
/// extension tabs for the navigation bar.
pub struct SessionData {
    pub identity: CallerIdentity,
    pub csrf_token: String,
    pub tabs: Arc<[(String, String)]>,
}

impl SessionData {
    /// The navigation bar of a console page for this session: the built-in
    /// links its identity may open, then the extension tabs. Every built-in
    /// page builds its bar here, so no page passes a tab list of its own.
    pub(super) fn nav_bar(&self) -> String {
        html::nav_bar(&identity_label(&self.identity), &self.tabs)
    }
}

/// Extract the session from the cookie header and check it against the
/// catalog. Returns the session data; a redirect to the login page when there
/// is no session, it expired, or its principal was deleted or had its
/// password changed; or 503 when the catalog cannot be read.
#[allow(clippy::result_large_err)]
pub(super) async fn require_session(
    headers: &HeaderMap,
    state: &Arc<ConsoleState>,
) -> Result<SessionData, Response> {
    let Some(token) = extract_session_token(headers) else {
        return Err(Redirect::to("/console/login").into_response());
    };
    session_response(
        state.sessions.validate(&token, &*state.catalog_store).await,
        &state.tabs,
    )
}

/// The session check, then the form of the request body, then the session
/// check again.
///
/// A request that fails the first check gets its answer without the body
/// being parsed: the body is read and dropped (`form::discard`). A request
/// with a session gets the answer of `axum::Form` for a body that is not a
/// form of type `T`. The second check refuses a session that ended while the
/// body arrived, as the check did when it ran after the form, and only it
/// refreshes the session's last-active time.
#[allow(clippy::result_large_err)]
async fn require_session_form<T: DeserializeOwned>(
    headers: &HeaderMap,
    state: &Arc<ConsoleState>,
    request: Request,
) -> Result<(SessionData, T), Response> {
    let check = match extract_session_token(headers) {
        Some(token) => state.sessions.peek(&token, &*state.catalog_store).await,
        None => SessionCheck::Invalid,
    };
    if let Err(refusal) = session_response(check, &state.tabs) {
        crate::console::form::discard(request).await;
        return Err(refusal);
    }
    let form = crate::console::form::read(request)
        .await
        .map_err(IntoResponse::into_response)?;
    let session = require_session(headers, state).await?;
    Ok((session, form))
}

/// The session data for a session that passed its check, or the response a
/// console request gets when it did not.
#[allow(clippy::result_large_err)]
fn session_response(
    check: SessionCheck,
    tabs: &Arc<[(String, String)]>,
) -> Result<SessionData, Response> {
    match check {
        SessionCheck::Valid {
            identity,
            csrf_token,
        } => Ok(SessionData {
            identity,
            csrf_token,
            tabs: Arc::clone(tabs),
        }),
        SessionCheck::Invalid => Err(Redirect::to("/console/login").into_response()),
        SessionCheck::Unavailable => Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "The catalog is unavailable. Try again.",
        )
            .into_response()),
    }
}

/// Validate a CSRF token from a form submission against the session's token.
/// Uses constant-time comparison to prevent timing attacks.
fn validate_csrf(submitted: &str, expected: &str) -> bool {
    if submitted.len() != expected.len() {
        return false;
    }
    submitted
        .bytes()
        .zip(expected.bytes())
        .fold(0u8, |acc, (a, b)| acc | (a ^ b))
        == 0
}

/// Validate the `_csrf` field from a form body against the session CSRF token.
/// Returns `Err(Response)` with HTTP 403 if the token is missing or invalid.
#[allow(clippy::result_large_err)]
fn require_csrf(csrf_field: &str, session: &SessionData) -> Result<(), Response> {
    if validate_csrf(csrf_field, &session.csrf_token) {
        Ok(())
    } else {
        Err((axum::http::StatusCode::FORBIDDEN, "CSRF token mismatch").into_response())
    }
}

/// Check the `_csrf` field of a request's form body as [`require_csrf`]
/// checks a built-in page's form, and hand the request on with its body. The
/// body is read up to axum's 2 MB default; a longer one gets axum's 413. A
/// body that is not an `application/x-www-form-urlencoded` form has no
/// `_csrf` field, so it gets the 403.
#[allow(clippy::result_large_err)]
pub(super) async fn require_form_csrf(
    req: Request,
    session: &SessionData,
) -> Result<Request, Response> {
    let (parts, body) = req.into_parts();
    let bytes = Bytes::from_request(Request::from_parts(parts.clone(), body), &())
        .await
        .map_err(IntoResponse::into_response)?;
    let form = Request::from_parts(parts.clone(), Body::from(bytes.clone()));
    let csrf = Form::<CsrfOnly>::from_request(form, &())
        .await
        .map_or_else(|_| String::new(), |Form(form)| form.csrf);
    require_csrf(&csrf, session)?;
    Ok(Request::from_parts(parts, Body::from(bytes)))
}

/// Form struct for POST handlers that only need CSRF validation (e.g. delete).
#[derive(serde::Deserialize)]
pub struct CsrfOnly {
    #[serde(rename = "_csrf", default)]
    pub csrf: String,
}

/// Extract the session token from the `Cookie` header.
fn extract_session_token(headers: &HeaderMap) -> Option<String> {
    let cookie_header = headers.get("cookie")?.to_str().ok()?;
    for part in cookie_header.split(';') {
        let part = part.trim();
        if let Some(value) = part.strip_prefix("extenddb_session=")
            && !value.is_empty()
        {
            return Some(value.to_owned());
        }
    }
    None
}

/// Describe a `CallerIdentity` for the nav bar: its display label, and
/// whether it is an admin, which decides the admin-only links.
pub(super) fn identity_label(identity: &CallerIdentity) -> html::NavIdentity {
    let label = match identity {
        CallerIdentity::Admin(name) => format!("Admin: {name}"),
        CallerIdentity::IamUser {
            account_id,
            user_name,
        } => {
            format!("{account_id}/{user_name}")
        }
    };
    html::NavIdentity {
        label,
        is_admin: is_admin(identity),
    }
}

/// Check if the caller is an admin. Returns true for admins, false for IAM users.
fn is_admin(identity: &CallerIdentity) -> bool {
    matches!(identity, CallerIdentity::Admin(_))
}

/// Let an admin session through to an admin-only page: Metrics, Settings and
/// Cache. An IAM-user session gets a redirect to the console dashboard.
#[allow(clippy::result_large_err)]
fn require_admin(session: &SessionData) -> Result<(), Response> {
    if is_admin(&session.identity) {
        Ok(())
    } else {
        Err(Redirect::to("/console").into_response())
    }
}

/// Extract the user-facing message from a storage `OpError`.
fn op_error_message(e: extenddb_storage::management_store::OpError) -> String {
    use extenddb_storage::management_store::OpError;
    match e {
        OpError::Validation(m)
        | OpError::AlreadyExists(m)
        | OpError::HasDependents(m)
        | OpError::NotFound(m)
        | OpError::Internal(m) => m,
        // The driver's text stays out of the page.
        OpError::Database { .. } => "Database error".to_owned(),
    }
}

#[cfg(test)]
mod create_cached_created_at_tests;

#[cfg(test)]
mod form_after_session_tests;

#[cfg(test)]
mod refused_body_tests;

#[cfg(test)]
mod session_ends_during_form_tests;

#[cfg(test)]
mod tests {
    use axum::http::header::LOCATION;

    use super::*;

    #[test]
    fn a_passed_check_returns_the_session() {
        let tabs: Arc<[(String, String)]> =
            Arc::from(vec![("T".to_owned(), "/console/t".to_owned())]);
        let Ok(session) = session_response(
            SessionCheck::Valid {
                identity: CallerIdentity::Admin("alice".to_owned()),
                csrf_token: "csrf".to_owned(),
            },
            &tabs,
        ) else {
            panic!("a session that passed its check was refused");
        };
        assert!(matches!(session.identity, CallerIdentity::Admin(ref n) if n == "alice"));
        assert_eq!(session.csrf_token, "csrf");
        assert_eq!(&*session.tabs, &*tabs);
    }

    #[test]
    fn an_ended_session_gets_the_login_redirect() {
        let Err(response) = session_response(SessionCheck::Invalid, &Arc::from(Vec::new())) else {
            panic!("an ended session was accepted");
        };
        assert_eq!(response.status(), StatusCode::SEE_OTHER);
        assert_eq!(
            response.headers().get(LOCATION).map(|v| v.as_bytes()),
            Some(&b"/console/login"[..])
        );
    }

    #[test]
    fn an_unreadable_catalog_gets_503() {
        let Err(response) = session_response(SessionCheck::Unavailable, &Arc::from(Vec::new()))
        else {
            panic!("a request was accepted while the catalog could not be read");
        };
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(response.headers().get(LOCATION).is_none());
    }
}

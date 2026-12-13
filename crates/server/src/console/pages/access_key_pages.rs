// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Access key management pages: create and delete access keys for IAM users.

use std::sync::Arc;

use axum::extract::{Path, Request, State};
use axum::http::HeaderMap;
use axum::response::{Html, IntoResponse, Redirect, Response};

use crate::console::ConsoleState;
use crate::console::html;

use super::account_scope::require_user_form;
use super::user_pages::user_breadcrumb;
use super::{CsrfOnly, identity_label, op_error_message, require_csrf};

/// POST /console/accounts/{id}/users/{name}/access-keys/new
pub async fn create_access_key(
    State(state): State<Arc<ConsoleState>>,
    headers: HeaderMap,
    Path((account_id, user_name)): Path<(String, String)>,
    request: Request,
) -> Response {
    // Self-service (the session's own user) or admin.
    let (session, form) =
        match require_user_form::<CsrfOnly>(&headers, &state, &account_id, &user_name, request)
            .await
        {
            Ok(s) => s,
            Err(r) => return r,
        };
    if let Err(r) = require_csrf(&form.csrf, &session) {
        return r;
    }

    let nav = html::nav_bar(&identity_label(&session.identity));
    let eid = html::escape(&account_id);
    let eun = html::escape(&user_name);

    let crumbs = user_breadcrumb(
        &session.identity,
        &account_id,
        &user_name,
        Some("New Access Key"),
    );

    match state
        .catalog_store
        .create_access_key(&account_id, &user_name)
        .await
    {
        Ok(key) => {
            // Drop any negative cache entry for this newly-issued key id —
            // mirrors management::iam_user_self::create_access_key.
            state
                .auth_cache
                .invalidate_credential(&key.access_key_id)
                .await;
            let content = format!(
                r#"{crumbs}<h1>Access Key Created</h1>
{}
<div class="card">
<p><strong>Access Key ID:</strong></p>
<div class="secret-box">{}</div>
<p><strong>Secret Access Key:</strong></p>
<div class="secret-box">{}</div>
<p class="con-key-warning">
Save the secret key now. It cannot be retrieved later.
</p>
</div>
<a href="/console/accounts/{eid}/users/{eun}" class="btn btn-primary">Back to User</a>"#,
                html::alert_success("Access key created successfully"),
                html::escape(&key.access_key_id),
                html::escape(&key.secret_access_key),
            );
            Html(html::layout_csrf(
                "Access Key Created",
                &nav,
                &content,
                &session.csrf_token,
            ))
            .into_response()
        }
        Err(e) => {
            let content = format!(
                "{crumbs}<h1>Error</h1>{}",
                html::alert_error(&op_error_message(e))
            );
            Html(html::layout_csrf(
                "Error",
                &nav,
                &content,
                &session.csrf_token,
            ))
            .into_response()
        }
    }
}

/// POST /console/accounts/{id}/users/{name}/access-keys/{key_id}/delete
pub async fn delete_access_key(
    State(state): State<Arc<ConsoleState>>,
    headers: HeaderMap,
    Path((account_id, user_name, key_id)): Path<(String, String, String)>,
    request: Request,
) -> Response {
    // Self-service (the session's own user) or admin.
    let (session, form) =
        match require_user_form::<CsrfOnly>(&headers, &state, &account_id, &user_name, request)
            .await
        {
            Ok(s) => s,
            Err(r) => return r,
        };
    if let Err(r) = require_csrf(&form.csrf, &session) {
        return r;
    }

    match state
        .catalog_store
        .delete_access_key(&account_id, &user_name, &key_id)
        .await
    {
        Ok(()) => {
            // Mirror management::iam_user_self::delete_access_key.
            state.auth_cache.invalidate_credential(&key_id).await;
            Redirect::to(&format!("/console/accounts/{account_id}/users/{user_name}"))
                .into_response()
        }
        Err(e) => {
            let nav = html::nav_bar(&identity_label(&session.identity));
            let content = format!("<h1>Error</h1>{}", html::alert_error(&op_error_message(e)));
            Html(html::layout_csrf(
                "Error",
                &nav,
                &content,
                &session.csrf_token,
            ))
            .into_response()
        }
    }
}

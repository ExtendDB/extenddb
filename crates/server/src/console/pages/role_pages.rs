// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! IAM role pages: create, detail, delete.

use std::fmt::Write;
use std::sync::Arc;

use axum::extract::{Path, Request, State};
use axum::http::HeaderMap;
use axum::response::{Html, IntoResponse, Redirect, Response};
use serde::Deserialize;

use crate::console::ConsoleState;
use crate::console::html;

use super::account_scope::{require_account_form, require_account_session};
use super::{CsrfOnly, identity_label, is_admin, op_error_message, require_csrf};

/// GET /console/accounts/{id}/new-role
pub async fn new_role_form(
    State(state): State<Arc<ConsoleState>>,
    headers: HeaderMap,
    Path(account_id): Path<String>,
) -> Response {
    let session = match require_account_session(&headers, &state, &account_id).await {
        Ok(s) => s,
        Err(r) => return r,
    };
    if !is_admin(&session.identity) {
        return Redirect::to("/console").into_response();
    }

    let nav = html::nav_bar(&identity_label(&session.identity));
    let eid = html::escape(&account_id);
    let crumbs = html::breadcrumb(&[
        ("Dashboard", Some("/console")),
        ("Accounts", Some("/console/accounts")),
        (&account_id, Some(&format!("/console/accounts/{eid}"))),
        ("New Role", None),
    ]);
    // The default principal is the account's root, which every principal of
    // the account matches. `create_role` refuses a principal ARN that holds a
    // wildcard, so the default must not carry one.
    let root_principal = html::escape(
        &serde_json::Value::String(format!("arn:aws:iam::{account_id}:root")).to_string(),
    );

    let content = format!(
        r#"{crumbs}<h1>Create Role</h1>
<div class="card">
<form method="post" action="/console/accounts/{eid}/new-role">
<label for="role_name">Role Name</label>
<input id="role_name" name="role_name" type="text" required>
<label for="trust_policy">Trust Policy (JSON)</label>
<textarea id="trust_policy" name="trust_policy" required>{{
  "Version": "2012-10-17",
  "Statement": [{{
    "Effect": "Allow",
    "Principal": {{"AWS": {root_principal}}},
    "Action": "sts:AssumeRole"
  }}]
}}</textarea>
<div class="con-mt-1">
<button class="btn btn-primary" type="submit">Create</button>
<a href="/console/accounts/{eid}" class="btn">Cancel</a>
</div>
</form>
</div>"#
    );

    Html(html::layout_csrf(
        "New Role",
        &nav,
        &content,
        &session.csrf_token,
    ))
    .into_response()
}

/// POST /console/accounts/{id}/new-role
#[derive(Deserialize)]
pub struct CreateRoleForm {
    #[serde(rename = "_csrf", default)]
    csrf: String,
    role_name: String,
    trust_policy: String,
}

pub async fn create_role(
    State(state): State<Arc<ConsoleState>>,
    headers: HeaderMap,
    Path(account_id): Path<String>,
    request: Request,
) -> Response {
    let (session, form) = match require_account_form::<CreateRoleForm>(
        &headers,
        &state,
        &account_id,
        request,
    )
    .await
    {
        Ok(s) => s,
        Err(r) => return r,
    };
    if !is_admin(&session.identity) {
        return Redirect::to("/console").into_response();
    }
    if let Err(r) = require_csrf(&form.csrf, &session) {
        return r;
    }

    // Same name rule as the management API (`management::iam_role::create_role`).
    if !crate::management::is_valid_path_name(&form.role_name) {
        let nav = html::nav_bar(&identity_label(&session.identity));
        let content = format!(
            "<h1>Create Role</h1>{}",
            html::alert_error(
                "role_name must be 1-128 characters: alphanumeric, hyphens, underscores, dots, plus, equals, at, and not . or .."
            )
        );
        return Html(html::layout_csrf(
            "New Role",
            &nav,
            &content,
            &session.csrf_token,
        ))
        .into_response();
    }

    // Validate trust policy is valid JSON.
    let tp: Result<serde_json::Value, _> = serde_json::from_str(&form.trust_policy);
    let Ok(tp) = tp else {
        let nav = html::nav_bar(&identity_label(&session.identity));
        let content = format!(
            "<h1>Create Role</h1>{}",
            html::alert_error("Trust policy is not valid JSON")
        );
        return Html(html::layout_csrf(
            "New Role",
            &nav,
            &content,
            &session.csrf_token,
        ))
        .into_response();
    };

    // Apply the same trust-policy validation as the management API, so the
    // console cannot store a trust policy that the service, and the
    // management API, refuse.
    let invalid = if tp.get("Statement").is_none() {
        Some("Trust policy must contain a Statement".to_owned())
    } else {
        crate::management::validate_trust_policy(&tp)
            .err()
            .map(|msg| format!("Invalid trust policy: {msg}"))
    };
    if let Some(msg) = invalid {
        let nav = html::nav_bar(&identity_label(&session.identity));
        let content = format!("<h1>Create Role</h1>{}", html::alert_error(&msg));
        return Html(html::layout_csrf(
            "New Role",
            &nav,
            &content,
            &session.csrf_token,
        ))
        .into_response();
    }

    let result = state
        .catalog_store
        .create_role(&account_id, &form.role_name, &tp)
        .await;
    // Drop the cached creation time on every outcome, after the store call
    // returns. A cached "no such role" left by a request signed before a
    // delete would otherwise hide the new role's creation time in
    // `aws:userid`. The store can answer an error after the row is committed
    // (#1841 measured it on MongoDB), so an `Err` must drop it too.
    // The drop must come after the create: a read that lands between a
    // drop above the create and the commit would cache the miss again.
    state
        .auth_cache
        .invalidate_role_created_at(&account_id, &form.role_name)
        .await;
    match result {
        Ok(()) => Redirect::to(&format!(
            "/console/accounts/{}/roles/{}",
            account_id, form.role_name
        ))
        .into_response(),
        Err(e) => {
            let nav = html::nav_bar(&identity_label(&session.identity));
            let content = format!(
                "<h1>Create Role</h1>{}",
                html::alert_error(&op_error_message(e))
            );
            Html(html::layout_csrf(
                "New Role",
                &nav,
                &content,
                &session.csrf_token,
            ))
            .into_response()
        }
    }
}

/// GET /console/accounts/{id}/roles/{name}
pub async fn role_detail(
    State(state): State<Arc<ConsoleState>>,
    headers: HeaderMap,
    Path((account_id, role_name)): Path<(String, String)>,
) -> Response {
    let session = match require_account_session(&headers, &state, &account_id).await {
        Ok(s) => s,
        Err(r) => return r,
    };
    // The page shows the role's trust policy, policies and tags, which the
    // management API gives admins only.
    if !is_admin(&session.identity) {
        return Redirect::to("/console").into_response();
    }

    let nav = html::nav_bar(&identity_label(&session.identity));
    let eid = html::escape(&account_id);
    let ern = html::escape(&role_name);
    let crumbs = html::breadcrumb(&[
        ("Dashboard", Some("/console")),
        ("Accounts", Some("/console/accounts")),
        (&account_id, Some(&format!("/console/accounts/{eid}"))),
        (&role_name, None),
    ]);

    // Fetch role detail via catalog store trait.
    let detail = state
        .catalog_store
        .get_role_detail(&account_id, &role_name)
        .await
        .unwrap_or(None);

    let Some(detail) = detail else {
        let content = format!("{crumbs}{}", html::alert_error("Role not found"));
        return Html(html::layout_csrf(
            "Role",
            &nav,
            &content,
            &session.csrf_token,
        ))
        .into_response();
    };

    let mut content = format!("{crumbs}<h1>Role: {ern}</h1>");

    if is_admin(&session.identity) {
        let _ = write!(
            content,
            r#"<form class="inline" method="post" action="/console/accounts/{eid}/roles/{ern}/delete"
                data-confirm="Delete role {ern}?">
<button class="btn btn-danger btn-sm" type="submit">Delete Role</button>
</form>"#
        );
    }

    // Trust policy.
    let tp_pretty = serde_json::to_string_pretty(&detail.trust_policy).unwrap_or_default();
    let _ = write!(
        content,
        r#"<h2>Trust Policy</h2>
<div class="card"><pre class="con-pre-wrap">{}</pre></div>"#,
        html::escape(&tp_pretty)
    );

    // Policies section.
    let _ = write!(content, "<h2>Policies ({})</h2>", detail.policies.len());
    if is_admin(&session.identity) {
        let _ = write!(
            content,
            r#"<a href="/console/accounts/{eid}/roles/{ern}/policies/new" class="btn btn-primary btn-sm con-btn-add">Add Policy</a>"#
        );
    }
    content.push_str(r"<table><thead><tr><th>Policy Name</th><th></th></tr></thead><tbody>");
    for pname in &detail.policies {
        let ep = html::escape(pname);
        let delete_btn = if is_admin(&session.identity) {
            super::policy_delete_form("role", &eid, &ern, pname)
        } else {
            String::new()
        };
        let _ = write!(content, "<tr><td>{ep}</td><td>{delete_btn}</td></tr>");
    }
    content.push_str("</tbody></table>");

    // Tags section.
    let _ = write!(content, "<h2>Tags ({})</h2>", detail.tags.len());
    content.push_str(r"<table><thead><tr><th>Key</th><th>Value</th></tr></thead><tbody>");
    for (k, v) in &detail.tags {
        let _ = write!(
            content,
            "<tr><td>{}</td><td>{}</td></tr>",
            html::escape(k),
            html::escape(v)
        );
    }
    content.push_str("</tbody></table>");

    Html(html::layout_csrf(
        &format!("Role {role_name}"),
        &nav,
        &content,
        &session.csrf_token,
    ))
    .into_response()
}

/// POST /console/accounts/{id}/roles/{name}/delete
pub async fn delete_role(
    State(state): State<Arc<ConsoleState>>,
    headers: HeaderMap,
    Path((account_id, role_name)): Path<(String, String)>,
    request: Request,
) -> Response {
    let (session, form) =
        match require_account_form::<CsrfOnly>(&headers, &state, &account_id, request).await {
            Ok(s) => s,
            Err(r) => return r,
        };
    if !is_admin(&session.identity) {
        return Redirect::to("/console").into_response();
    }
    if let Err(r) = require_csrf(&form.csrf, &session) {
        return r;
    }

    match state
        .catalog_store
        .delete_role(&account_id, &role_name)
        .await
    {
        Ok(()) => {
            // Mirror management::iam_role::delete_role: cascade invalidate
            // session credentials, role-level authz, and any cached
            // session_data entries for this role.
            state
                .auth_cache
                .invalidate_principal_credentials(&account_id, &role_name)
                .await;
            state
                .auth_cache
                .invalidate_role_policies(&account_id, &role_name)
                .await;
            state
                .auth_cache
                .invalidate_role_boundary(&account_id, &role_name)
                .await;
            state
                .auth_cache
                .invalidate_role_tags(&account_id, &role_name)
                .await;
            state
                .auth_cache
                .invalidate_role_sessions(&account_id, &role_name)
                .await;
            // The creation time is an input to the role's aws:userid (#787),
            // as in management::iam_role::delete_role.
            state
                .auth_cache
                .invalidate_role_created_at(&account_id, &role_name)
                .await;
            Redirect::to(&format!("/console/accounts/{account_id}")).into_response()
        }
        Err(e) => {
            let nav = html::nav_bar(&identity_label(&session.identity));
            let content = format!(
                "<h1>Delete Role</h1>{}",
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

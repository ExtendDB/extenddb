// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! IAM policy management endpoints (admin only).

use std::sync::Arc;

use axum::extract::{ConnectInfo, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use serde_json::Value;

use super::ManagementState;
use super::auth::{authenticate_admin, authenticate_admin_verified};
use super::is_valid_path_name;
use super::ops::{OpError, op_err_to_response};

#[derive(Serialize)]
struct PolicyEntry {
    policy_name: String,
    policy_document: Value,
    created_at: String,
}

/// `NotFound` unless the principal exists, as IAM answers `NoSuchEntity` for a
/// policy or boundary put on a principal it does not have.
///
/// Inline policies and boundaries are stored by principal name, so a put on a
/// name with no principal would wait there and belong to the next principal
/// created with that name. Its create removes such rows too, which covers a
/// put that races a delete.
pub(crate) async fn require_principal(
    store: &dyn extenddb_storage::CatalogStore,
    account_id: &str,
    principal_type: &str,
    principal_name: &str,
) -> Result<(), extenddb_storage::management_store::OpError> {
    let exists = match principal_type {
        "user" => store
            .get_user_detail(account_id, principal_name)
            .await?
            .is_some(),
        "group" => store
            .get_group_detail(account_id, principal_name)
            .await?
            .is_some(),
        "role" => store
            .get_role_detail(account_id, principal_name)
            .await?
            .is_some(),
        other => unreachable!("principal type {other}"),
    };
    if exists {
        Ok(())
    } else {
        Err(extenddb_storage::management_store::OpError::NotFound(
            format!("IAM {principal_type} not found"),
        ))
    }
}

pub async fn put_user_policy(
    State(state): State<Arc<ManagementState>>,
    headers: HeaderMap,
    ConnectInfo(addr): ConnectInfo<std::net::SocketAddr>,
    Path((account_id, user_name, policy_name)): Path<(String, String, String)>,
    request: axum::extract::Request,
) -> Response {
    put_policy(
        &state,
        &headers,
        addr,
        &account_id,
        "user",
        &user_name,
        &policy_name,
        request,
    )
    .await
}

pub async fn list_user_policies(
    State(state): State<Arc<ManagementState>>,
    headers: HeaderMap,
    ConnectInfo(addr): ConnectInfo<std::net::SocketAddr>,
    Path((account_id, user_name)): Path<(String, String)>,
) -> Response {
    list_policies(&state, &headers, addr, &account_id, "user", &user_name).await
}

pub async fn delete_user_policy(
    State(state): State<Arc<ManagementState>>,
    headers: HeaderMap,
    ConnectInfo(addr): ConnectInfo<std::net::SocketAddr>,
    Path((account_id, user_name, policy_name)): Path<(String, String, String)>,
) -> Response {
    delete_policy(
        &state,
        &headers,
        addr,
        &account_id,
        "user",
        &user_name,
        &policy_name,
    )
    .await
}

pub async fn put_group_policy(
    State(state): State<Arc<ManagementState>>,
    headers: HeaderMap,
    ConnectInfo(addr): ConnectInfo<std::net::SocketAddr>,
    Path((account_id, group_name, policy_name)): Path<(String, String, String)>,
    request: axum::extract::Request,
) -> Response {
    put_policy(
        &state,
        &headers,
        addr,
        &account_id,
        "group",
        &group_name,
        &policy_name,
        request,
    )
    .await
}

pub async fn list_group_policies(
    State(state): State<Arc<ManagementState>>,
    headers: HeaderMap,
    ConnectInfo(addr): ConnectInfo<std::net::SocketAddr>,
    Path((account_id, group_name)): Path<(String, String)>,
) -> Response {
    list_policies(&state, &headers, addr, &account_id, "group", &group_name).await
}

pub async fn delete_group_policy(
    State(state): State<Arc<ManagementState>>,
    headers: HeaderMap,
    ConnectInfo(addr): ConnectInfo<std::net::SocketAddr>,
    Path((account_id, group_name, policy_name)): Path<(String, String, String)>,
) -> Response {
    delete_policy(
        &state,
        &headers,
        addr,
        &account_id,
        "group",
        &group_name,
        &policy_name,
    )
    .await
}

pub async fn put_role_policy(
    State(state): State<Arc<ManagementState>>,
    headers: HeaderMap,
    ConnectInfo(addr): ConnectInfo<std::net::SocketAddr>,
    Path((account_id, role_name, policy_name)): Path<(String, String, String)>,
    request: axum::extract::Request,
) -> Response {
    put_policy(
        &state,
        &headers,
        addr,
        &account_id,
        "role",
        &role_name,
        &policy_name,
        request,
    )
    .await
}

pub async fn list_role_policies(
    State(state): State<Arc<ManagementState>>,
    headers: HeaderMap,
    ConnectInfo(addr): ConnectInfo<std::net::SocketAddr>,
    Path((account_id, role_name)): Path<(String, String)>,
) -> Response {
    list_policies(&state, &headers, addr, &account_id, "role", &role_name).await
}

pub async fn delete_role_policy(
    State(state): State<Arc<ManagementState>>,
    headers: HeaderMap,
    ConnectInfo(addr): ConnectInfo<std::net::SocketAddr>,
    Path((account_id, role_name, policy_name)): Path<(String, String, String)>,
) -> Response {
    delete_policy(
        &state,
        &headers,
        addr,
        &account_id,
        "role",
        &role_name,
        &policy_name,
    )
    .await
}

// ---------------------------------------------------------------------------
// Shared implementation
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
async fn put_policy(
    state: &ManagementState,
    headers: &HeaderMap,
    peer: std::net::SocketAddr,
    account_id: &str,
    principal_type: &str,
    principal_name: &str,
    policy_name: &str,
    request: axum::extract::Request,
) -> Response {
    let verified = match authenticate_admin_verified(
        headers,
        &*state.catalog_store,
        &*state.catalog_store,
        peer,
    )
    .await
    {
        Ok((_, verified)) => verified,
        Err(e) => return e,
    };
    let document: Value = match super::body::json(&*state.catalog_store, &verified, request).await {
        Ok(document) => document,
        Err(rejection) => return rejection.into_response(),
    };

    if !is_valid_path_name(policy_name) {
        return op_err_to_response(OpError::Validation(
            "policy_name must be 1-128 characters: alphanumeric, hyphens, underscores, dots, plus, equals, at, and not . or ..".to_owned(),
        ));
    }

    if document.get("Version").is_none() || document.get("Statement").is_none() {
        return op_err_to_response(OpError::Validation(
            "Policy document must contain Version and Statement".to_owned(),
        ));
    }

    // Strict parse-on-write: reject documents the policy evaluator cannot parse.
    {
        let json_str = document.to_string();
        if let Err(e) = extenddb_auth::policy::document::PolicyDocument::from_json_for_write(
            &json_str,
            state.max_policy_document_bytes,
        ) {
            return (
                StatusCode::BAD_REQUEST,
                format!("Invalid policy document: {e}"),
            )
                .into_response();
        }
    }

    if let Err(e) = require_principal(
        &*state.catalog_store,
        account_id,
        principal_type,
        principal_name,
    )
    .await
    {
        return op_err_to_response(OpError::from_storage(e));
    }

    match state
        .catalog_store
        .put_policy(
            account_id,
            principal_type,
            principal_name,
            policy_name,
            &document,
        )
        .await
    {
        Ok(()) => {
            invalidate_policy_caches(state, account_id, principal_type, principal_name).await;
            StatusCode::NO_CONTENT.into_response()
        }
        Err(e) => op_err_to_response(OpError::from_storage(e)),
    }
}

async fn list_policies(
    state: &ManagementState,
    headers: &HeaderMap,
    peer: std::net::SocketAddr,
    account_id: &str,
    principal_type: &str,
    principal_name: &str,
) -> Response {
    if let Err(e) =
        authenticate_admin(headers, &*state.catalog_store, &*state.catalog_store, peer).await
    {
        return e;
    }

    match state
        .catalog_store
        .list_policies(account_id, principal_type, principal_name)
        .await
    {
        Ok(rows) => {
            let entries: Vec<PolicyEntry> = rows
                .into_iter()
                .map(|(policy_name, policy_document, created_at)| PolicyEntry {
                    policy_name,
                    policy_document,
                    created_at: created_at
                        .format(&time::format_description::well_known::Rfc3339)
                        .unwrap_or_default(),
                })
                .collect();
            axum::Json(entries).into_response()
        }
        Err(e) => {
            tracing::error!("Management API: list {principal_type} policies failed: {e:?}");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

async fn delete_policy(
    state: &ManagementState,
    headers: &HeaderMap,
    peer: std::net::SocketAddr,
    account_id: &str,
    principal_type: &str,
    principal_name: &str,
    policy_name: &str,
) -> Response {
    if let Err(e) =
        authenticate_admin(headers, &*state.catalog_store, &*state.catalog_store, peer).await
    {
        return e;
    }

    match state
        .catalog_store
        .delete_policy(account_id, principal_type, principal_name, policy_name)
        .await
    {
        Ok(()) => {
            invalidate_policy_caches(state, account_id, principal_type, principal_name).await;
            StatusCode::NO_CONTENT.into_response()
        }
        Err(e) => op_err_to_response(OpError::from_storage(e)),
    }
}

/// Drop the cache entries affected by a policy mutation on the given principal.
///
/// - **user**: invalidates `user_policies` for that user.
/// - **role**: invalidates `role_policies` for that role.
/// - **group**: invalidates `user_group_policies` for **every member** of the
///   group (the cache key is per-user, since membership is flattened during the
///   loader fetch). A failed member listing leaves stale entries that age out
///   at the configured TTL.
async fn invalidate_policy_caches(
    state: &ManagementState,
    account_id: &str,
    principal_type: &str,
    principal_name: &str,
) {
    match principal_type {
        "user" => {
            state
                .auth_cache
                .invalidate_user_policies(account_id, principal_name)
                .await;
        }
        "role" => {
            state
                .auth_cache
                .invalidate_role_policies(account_id, principal_name)
                .await;
        }
        "group" => {
            let members = match state
                .catalog_store
                .get_group_detail(account_id, principal_name)
                .await
            {
                Ok(Some(detail)) => detail.members,
                Ok(None) => Vec::new(),
                Err(e) => {
                    tracing::warn!(
                        "invalidate_policy_caches: get_group_detail failed for {principal_name}: {e:?}; \
                         members' cached group policies will age out at TTL"
                    );
                    Vec::new()
                }
            };
            state
                .auth_cache
                .invalidate_users_group_policies(account_id, &members)
                .await;
        }
        _ => {}
    }
}

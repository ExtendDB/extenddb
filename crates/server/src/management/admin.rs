// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Admin user management endpoints.

use std::sync::Arc;

use axum::extract::{ConnectInfo, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};

use super::auth::authenticate_admin;
use super::{ManagementState, is_valid_admin_name};

#[derive(Deserialize)]
pub struct CreateAdminRequest {
    admin_name: String,
    password: String,
}

#[derive(Serialize)]
struct AdminEntry {
    admin_name: String,
    created_at: String,
}

#[derive(Deserialize)]
pub struct ChangePasswordRequest {
    password: String,
}

/// Check an admin name: 1 to 64 letters, digits, hyphens or underscores. The
/// error is the message the management API returns. `extenddb init` applies
/// the same check to `EXTENDDB_ADMIN_USER`.
///
/// # Errors
///
/// The name is empty or has a character outside that set.
pub fn validate_admin_name(name: &str) -> Result<(), &'static str> {
    if name.is_empty() {
        return Err("admin_name must not be empty");
    }
    if !is_valid_admin_name(name) {
        return Err("admin_name must be 1-64 characters, alphanumeric, hyphens, or underscores");
    }
    Ok(())
}

/// Check an admin password: not empty and at most 72 bytes, the bcrypt limit
/// (bcrypt uses only the first 72 bytes of a longer password). The error is
/// the message the management API returns. `extenddb init` applies the same
/// check to `EXTENDDB_ADMIN_PASSWORD`.
///
/// # Errors
///
/// The password is empty or longer than 72 bytes.
pub fn validate_admin_password(password: &str) -> Result<(), &'static str> {
    if password.is_empty() {
        return Err("password must not be empty");
    }
    if password.len() > 72 {
        return Err("password must not exceed 72 bytes (bcrypt limit)");
    }
    Ok(())
}

/// `POST /management/admins` — create a new admin user.
pub async fn create_admin(
    State(state): State<Arc<ManagementState>>,
    headers: HeaderMap,
    ConnectInfo(addr): ConnectInfo<std::net::SocketAddr>,
    axum::Json(body): axum::Json<CreateAdminRequest>,
) -> Response {
    if let Err(e) =
        authenticate_admin(&headers, &*state.catalog_store, &*state.catalog_store, addr).await
    {
        return e;
    }

    if let Err(message) = validate_admin_name(&body.admin_name) {
        return (StatusCode::BAD_REQUEST, message).into_response();
    }
    if let Err(message) = validate_admin_password(&body.password) {
        return (StatusCode::BAD_REQUEST, message).into_response();
    }

    let hash = match super::password::hash_password(body.password.clone()).await {
        Ok(h) => h,
        Err(e) => {
            tracing::error!("Management API: bcrypt hash failed: {e}");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };

    match state
        .catalog_store
        .create_admin(&body.admin_name, &hash)
        .await
    {
        Ok(()) => (StatusCode::CREATED, "Admin user created").into_response(),
        Err(extenddb_storage::management_store::OpError::AlreadyExists(_)) => {
            (StatusCode::CONFLICT, "Admin user already exists").into_response()
        }
        Err(e) => {
            tracing::error!("Management API: create admin failed: {e:?}");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// `GET /management/admins` — list all admin users.
pub async fn list_admins(
    State(state): State<Arc<ManagementState>>,
    headers: HeaderMap,
    ConnectInfo(addr): ConnectInfo<std::net::SocketAddr>,
) -> Response {
    if let Err(e) =
        authenticate_admin(&headers, &*state.catalog_store, &*state.catalog_store, addr).await
    {
        return e;
    }

    match state.catalog_store.list_admins().await {
        Ok(entries) => {
            let entries: Vec<AdminEntry> = entries
                .into_iter()
                .map(|e| AdminEntry {
                    admin_name: e.admin_name,
                    created_at: e
                        .created_at
                        .format(&time::format_description::well_known::Rfc3339)
                        .unwrap_or_default(),
                })
                .collect();
            axum::Json(entries).into_response()
        }
        Err(e) => {
            tracing::error!("Management API: list admins failed: {e:?}");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// `DELETE /management/admins/{name}` — delete an admin user.
pub async fn delete_admin(
    State(state): State<Arc<ManagementState>>,
    headers: HeaderMap,
    ConnectInfo(addr): ConnectInfo<std::net::SocketAddr>,
    Path(name): Path<String>,
) -> Response {
    let caller = match authenticate_admin(
        &headers,
        &*state.catalog_store,
        &*state.catalog_store,
        addr,
    )
    .await
    {
        Ok(c) => c,
        Err(e) => return e,
    };

    if caller == name {
        return (StatusCode::BAD_REQUEST, "Cannot delete yourself").into_response();
    }

    match state.catalog_store.delete_admin(&name).await {
        Ok(()) => {
            tracing::warn!(
                target: "extenddb::audit::manage",
                "delete-admin: admin_name={}, caller={}",
                name, caller,
            );
            StatusCode::NO_CONTENT.into_response()
        }
        Err(extenddb_storage::management_store::OpError::NotFound(_)) => {
            (StatusCode::NOT_FOUND, "Admin user not found").into_response()
        }
        Err(e) => {
            tracing::error!("Management API: delete admin failed: {e:?}");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// `PUT /management/admins/{name}/password` — change an admin user's password.
pub async fn change_admin_password(
    State(state): State<Arc<ManagementState>>,
    headers: HeaderMap,
    ConnectInfo(addr): ConnectInfo<std::net::SocketAddr>,
    Path(name): Path<String>,
    axum::Json(body): axum::Json<ChangePasswordRequest>,
) -> Response {
    if let Err(e) =
        authenticate_admin(&headers, &*state.catalog_store, &*state.catalog_store, addr).await
    {
        return e;
    }

    if let Err(message) = validate_admin_password(&body.password) {
        return (StatusCode::BAD_REQUEST, message).into_response();
    }

    let hash = match super::password::hash_password(body.password.clone()).await {
        Ok(h) => h,
        Err(e) => {
            tracing::error!("Management API: bcrypt hash failed: {e}");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };

    match state
        .catalog_store
        .change_admin_password(&name, &hash)
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(extenddb_storage::management_store::OpError::NotFound(_)) => {
            (StatusCode::NOT_FOUND, "Admin user not found").into_response()
        }
        Err(e) => {
            tracing::error!("Management API: change password failed: {e:?}");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

#[cfg(test)]
mod credential_check_tests {
    use super::{validate_admin_name, validate_admin_password};

    #[test]
    fn the_name_check_keeps_the_messages_of_the_api() {
        assert_eq!(validate_admin_name(""), Err("admin_name must not be empty"));
        assert_eq!(
            validate_admin_name("a b"),
            Err("admin_name must be 1-64 characters, alphanumeric, hyphens, or underscores")
        );
        assert_eq!(validate_admin_name("a-b_9"), Ok(()));
    }

    #[test]
    fn the_password_check_keeps_the_messages_of_the_api() {
        assert_eq!(
            validate_admin_password(""),
            Err("password must not be empty")
        );
        assert_eq!(
            validate_admin_password(&"p".repeat(73)),
            Err("password must not exceed 72 bytes (bcrypt limit)")
        );
        assert_eq!(validate_admin_password(&"p".repeat(72)), Ok(()));
    }
}

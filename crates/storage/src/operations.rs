// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Backend operations for ddbo CLI commands.
//!
//! The `OperationsEngine` trait provides backend-specific operations needed
//! by ddbo CLI commands (init, serve, destroy, verify, etc.). These operations
//! support the ddbo platform lifecycle, runtime operations, and diagnostics.
//!
//! This is distinct from:
//! - Data plane operations (`PutItem`, Query) — handled by `DataEngine`
//! - Control plane operations (`CreateTable`) — handled by `TableEngine`
//! - Management operations (IAM, accounts) — handled by `ManagementStore`

use crate::error::StorageError;

/// Backend-specific operations for ddbo CLI commands.
pub trait OperationsEngine: Send + Sync {
    /// Parse a backend-specific connection string into components.
    fn parse_connection_string(&self, s: &str) -> Result<ConnectionParts, StorageError>;

    /// Redact sensitive information from a connection string for logging.
    fn redact_connection_string(&self, s: &str) -> String;

    /// Validate an identifier (database name, table name, etc.) for DDL safety.
    ///
    /// This is used when constructing DDL statements with `format!` where
    /// parameterized queries are not possible (e.g., CREATE DATABASE, DROP DATABASE).
    fn validate_identifier(&self, name: &str, label: &str) -> Result<(), StorageError>;

    /// Check if a configuration key contains sensitive data that should be redacted.
    fn is_sensitive_key(&self, key: &str) -> bool;

    /// The value this backend's engine uses for the runtime setting `key`
    /// when the catalog has no row for it, or `None` for a key the engine
    /// does not read. Displays that print a default read it here: no
    /// catalog baseline seeds these rows.
    fn setting_default(&self, key: &str) -> Option<String>;

    /// Log at WARN, with no secret, what the backend's driver reports about
    /// `connection_string` when it connects and the binary does not print.
    /// For a command that connects through its own driver pool rather than
    /// a store of this backend. The default logs nothing.
    fn warn_before_connect(&self, _connection_string: &str) {}
}

/// Parsed connection string components (backend-agnostic). `Debug` prints no
/// password.
#[derive(Clone)]
pub struct ConnectionParts {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub database: String,
}

impl std::fmt::Debug for ConnectionParts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionParts")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("database", &self.database)
            .finish()
    }
}

/// Get the operations engine of the installed backend.
///
/// # Errors
///
/// Returns an error if no backend has been installed.
pub fn get_operations_engine() -> Result<&'static dyn OperationsEngine, StorageError> {
    crate::backend::try_backend()
        .map(|b| b.operations)
        .ok_or_else(|| {
            StorageError::Internal(
                "no storage backend installed (set_backend was not called)".into(),
            )
        })
}

// Convenience functions that delegate to the operations engine

/// The installed backend's default for the runtime setting `key`
/// ([`OperationsEngine::setting_default`]); `None` when no backend is
/// installed or its engine does not read the key.
#[must_use]
pub fn setting_default(key: &str) -> Option<String> {
    get_operations_engine()
        .ok()
        .and_then(|ops| ops.setting_default(key))
}

/// [`OperationsEngine::warn_before_connect`] of the installed backend; no
/// backend installed logs nothing.
pub fn warn_before_connect(connection_string: &str) {
    if let Ok(ops) = get_operations_engine() {
        ops.warn_before_connect(connection_string);
    }
}

/// Redact sensitive information from a connection string.
pub fn redact_connection_string(s: &str) -> Result<String, StorageError> {
    get_operations_engine().map(|ops| ops.redact_connection_string(s))
}

/// Parse a connection string into components.
pub fn parse_connection_string(s: &str) -> Result<ConnectionParts, StorageError> {
    get_operations_engine()?.parse_connection_string(s)
}

/// Validate an identifier for DDL safety.
pub fn validate_identifier(name: &str, label: &str) -> Result<(), StorageError> {
    get_operations_engine()?.validate_identifier(name, label)
}

/// Check if a configuration key contains sensitive data.
pub fn is_sensitive_key(key: &str) -> Result<bool, StorageError> {
    get_operations_engine().map(|ops| ops.is_sensitive_key(key))
}

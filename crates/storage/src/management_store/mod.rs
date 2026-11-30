// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Trait definitions for non-DynamoDB storage subsystems.
//!
//! These traits abstract the IAM management, settings, metrics, rate limiting,
//! admin user, and authorization storage that currently uses `sqlx::PgPool`
//! directly. A new storage backend must implement these traits alongside the
//! existing `TableEngine`, `DataEngine`, `MetadataEngine`, and `StreamEngine`
//! traits in `lib.rs`.
//!
//! # Design decisions
//!
//! - **RPITIT** (return-position `impl Trait` in traits) for async methods,
//!   matching the existing storage traits.
//! - **`OpError` / `OpResult`** live in the `types` submodule so both the
//!   storage implementation and the server crate can use them without circular
//!   dependencies.
//! - **Detail structs** (`AccountDetail`, `UserDetail`, etc.) live in `types`
//!   so the trait methods can return them without the server crate defining them.
//! - **Validation stays in the caller.** These traits are pure data access.
//!   Input validation (name format, password length, policy document parsing)
//!   remains in the engine/server layer. The storage layer trusts validated input.

mod types;

pub use types::{
    AccessKeyCreated, AccountDetail, AdminEntry, GroupDetail, MetricsFilter, MetricsRow, OpError,
    OpResult, RoleDetail, SecretPage, SecretWrite, SessionPolicyEntry, StoredSecretRow, UserDetail,
};

use futures::future::BoxFuture;

use crate::secret_keys::SecretTable;

// Type aliases for complex return types in management traits.
/// User info: `(account_id, user_name, user_arn, has_password, created_at)`.
pub type UserListEntry = (String, String, String, bool, time::OffsetDateTime);
/// Group info: `(account_id, group_name, group_arn, created_at)`.
pub type GroupListEntry = (String, String, String, time::OffsetDateTime);
/// Role info: `(account_id, role_name, role_arn, assume_role_policy, created_at)`.
pub type RoleListEntry = (
    String,
    String,
    String,
    serde_json::Value,
    time::OffsetDateTime,
);
/// A stored policy document as the resource-tag migration reads it: the
/// decoded document, or the text of the error the store met decoding it.
pub type StoredDocument = Result<serde_json::Value, String>;

// ── Settings store ─────────────────────────────────────────────────────

/// Runtime settings storage (e.g. `control_plane_delay_seconds`, `log_level`).
pub trait SettingsStore: Send + Sync {
    /// Get a single setting value. Returns `None` if the key does not exist.
    fn get_setting(&self, key: &str) -> BoxFuture<'_, OpResult<Option<String>>>;

    /// Get a single setting value for a data-plane request, which must not
    /// wait on the store without bound. The default is
    /// [`SettingsStore::get_setting`]; a store whose read can wait on a lock
    /// overrides it with a read bounded in the store.
    fn get_setting_bounded(&self, key: &str) -> BoxFuture<'_, OpResult<Option<String>>> {
        self.get_setting(key)
    }

    /// Set a setting value (upsert).
    fn set_setting(&self, key: &str, value: &str) -> BoxFuture<'_, OpResult<()>>;

    /// Set the row `key` to `value` only while it holds `expected`: `true`
    /// when it held `expected` and now holds `value`, `false` when it held
    /// anything else or no row. The encryption-key commands write the key
    /// ring with it, because `rewrap` runs outside the migration lock.
    ///
    /// The default refuses: only the backends' catalog stores hold a ring.
    fn replace_setting(
        &self,
        key: &str,
        expected: &str,
        value: &str,
    ) -> BoxFuture<'_, OpResult<bool>> {
        let _ = (key, expected, value);
        Box::pin(async {
            Err(OpError::Internal(
                "replace_setting is not supported by this store".to_owned(),
            ))
        })
    }

    /// List all settings as `(key, value)` pairs, ordered by key.
    fn list_settings(&self) -> BoxFuture<'_, OpResult<Vec<(String, String)>>>;

    /// `encryption-key set-data-connection` (RFC-0000 section 8.7): in one
    /// transaction, read the key ring `FOR SHARE`, open its DEK with `kek`
    /// ([`crate::key_commands::data_connection_key`]), parse
    /// `connection_string` as a PostgreSQL connection string, encrypt it with
    /// section 12's AAD and write the `data_database_connection_string` row.
    /// Refuses a catalog without a ring, a ring with `switch_from_catalog_key`
    /// true, and a ring with two DEKs.
    ///
    /// The default refuses: only PostgreSQL stores this row.
    fn set_data_connection(
        &self,
        kek: &[u8; 32],
        connection_string: &str,
    ) -> BoxFuture<'_, OpResult<()>> {
        let _ = (kek, connection_string);
        Box::pin(async {
            Err(OpError::Validation(
                "set-data-connection is for PostgreSQL catalogs".to_owned(),
            ))
        })
    }
}

// ── Metrics store ──────────────────────────────────────────────────────

/// Historical metrics persistence and query.
pub trait MetricsStore: Send + Sync {
    /// Insert a batch of metrics rows (periodic flush from in-memory collector).
    fn insert_metrics(&self, rows: &[MetricsRow]) -> BoxFuture<'_, OpResult<()>>;

    /// Query metrics rows within a time range, with optional filters.
    ///
    /// A filter that is `None` matches every row; `filter.account_id` set
    /// returns only the rows recorded for that account, never a row of the
    /// whole deployment (which has no account).
    fn query_metrics(
        &self,
        start: time::OffsetDateTime,
        end: time::OffsetDateTime,
        filter: &MetricsFilter,
    ) -> BoxFuture<'_, OpResult<Vec<MetricsRow>>>;

    /// Delete metrics rows older than the retention period.
    fn prune_metrics(&self, retention: std::time::Duration) -> BoxFuture<'_, OpResult<()>>;
}

// ── Rate limit store ───────────────────────────────────────────────────

/// Storage for login rate limiting per user and source address.
pub trait RateLimitStore: Send + Sync {
    /// Count failed login attempts for a principal from one source IP within
    /// the lookback window. Failures from other sources do not count, so a
    /// third party cannot lock the principal out of its own address.
    fn count_principal_failures(
        &self,
        principal: &str,
        source_ip: &str,
        window_seconds: i64,
    ) -> BoxFuture<'_, OpResult<i64>>;

    /// Count failed login attempts from a source IP within the lookback window.
    fn count_ip_failures(
        &self,
        source_ip: &str,
        window_seconds: i64,
    ) -> BoxFuture<'_, OpResult<i64>>;

    /// Record a failed login attempt.
    fn record_failed_login(&self, principal: &str, source_ip: Option<&str>) -> BoxFuture<'_, ()>;

    /// Delete login attempt records older than `max_age_seconds`.
    fn cleanup_old_attempts(&self, max_age_seconds: i64) -> BoxFuture<'_, ()>;
}

// ── Admin store ────────────────────────────────────────────────────────

/// Admin user management (separate from IAM users).
pub trait AdminStore: Send + Sync {
    /// Create an admin user with a pre-hashed password.
    fn create_admin(&self, admin_name: &str, password_hash: &str) -> BoxFuture<'_, OpResult<()>>;

    /// List all admin users.
    fn list_admins(&self) -> BoxFuture<'_, OpResult<Vec<AdminEntry>>>;

    /// Delete an admin user. Returns `NotFound` if the admin does not exist.
    fn delete_admin(&self, admin_name: &str) -> BoxFuture<'_, OpResult<()>>;

    /// Update an admin user's password hash. Returns `NotFound` if not found.
    fn change_admin_password(
        &self,
        admin_name: &str,
        password_hash: &str,
    ) -> BoxFuture<'_, OpResult<()>>;

    /// Verify an admin password. Returns `None` if the admin does not exist,
    /// `Some(true)` if the password matches, `Some(false)` if it does not.
    /// An unknown name returns `None` without a bcrypt check. Every login
    /// path then runs the IAM user step, which runs one bcrypt check for any
    /// name, so a login runs one check whether or not an admin has the name.
    fn verify_admin_password(
        &self,
        admin_name: &str,
        password: &str,
    ) -> BoxFuture<'_, OpResult<Option<bool>>>;
}

// ── Password hashes ────────────────────────────────────────────────────

/// Reads the stored password hash of a console principal.
///
/// The console reads the hash once at login, verifies the password against
/// it, and binds the session to that hash. Every later console request reads
/// the hash again and ends the session when the principal is gone or its hash
/// differs. Implementations must return the latest acknowledged value: the
/// read must see any password change or deletion that has already returned
/// to its caller, on any server sharing the catalog.
pub trait PasswordHashStore: Send + Sync {
    /// The stored password hash of an admin, or `None` if the admin does not exist.
    fn get_admin_password_hash(&self, admin_name: &str) -> BoxFuture<'_, OpResult<Option<String>>>;

    /// The stored console password hash of an IAM user, or `None` if the user
    /// does not exist or has no console password.
    fn get_user_password_hash(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> BoxFuture<'_, OpResult<Option<String>>>;
}

// ── Management store (IAM) ─────────────────────────────────────────────

/// IAM entity CRUD: accounts, users, groups, roles, policies, access keys.
///
/// This is the largest trait because it covers the full IAM surface area.
/// Validation (name format, policy document parsing) is the caller's
/// responsibility — these methods are pure data access.
pub trait ManagementStore: Send + Sync {
    // ── Accounts ───────────────────────────────────────────────────

    fn create_account(&self, account_id: &str, account_name: &str) -> BoxFuture<'_, OpResult<()>>;

    /// Delete an account. Must fail with `HasDependents` if the account owns tables.
    fn delete_account(&self, account_id: &str) -> BoxFuture<'_, OpResult<()>>;

    /// List all accounts as `(account_id, account_name)`.
    fn list_all_accounts(&self) -> BoxFuture<'_, OpResult<Vec<(String, String)>>>;

    /// Return the deployment's canonical default account id, recorded at
    /// bootstrap. Callers must use this rather than inferring the default from
    /// `list_all_accounts` ordering. Returns `None` if not recorded (catalog
    /// not bootstrapped by a version that records it).
    fn default_account_id(&self) -> BoxFuture<'_, OpResult<Option<String>>>;

    /// List all accounts with `created_at` as `(account_id, account_name, created_at)`.
    fn list_all_accounts_full(
        &self,
    ) -> BoxFuture<'_, OpResult<Vec<(String, String, time::OffsetDateTime)>>>;

    /// List accounts visible to a specific account.
    fn list_accounts_for(&self, account_id: &str)
    -> BoxFuture<'_, OpResult<Vec<(String, String)>>>;

    fn get_account_detail(
        &self,
        account_id: &str,
    ) -> BoxFuture<'_, OpResult<Option<AccountDetail>>>;

    /// Dashboard counts: `(account_count, admin_count)`.
    fn dashboard_counts(&self) -> BoxFuture<'_, OpResult<(i64, i64)>>;

    // ── Users ──────────────────────────────────────────────────────

    fn create_user(
        &self,
        account_id: &str,
        user_name: &str,
        password_hash: Option<&str>,
    ) -> BoxFuture<'_, OpResult<()>>;

    fn delete_user(&self, account_id: &str, user_name: &str) -> BoxFuture<'_, OpResult<()>>;

    /// List users in an account as `(account_id, user_name, user_arn, has_password, created_at)`.
    fn list_users(&self, account_id: &str) -> BoxFuture<'_, OpResult<Vec<UserListEntry>>>;

    fn get_user_detail(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> BoxFuture<'_, OpResult<Option<UserDetail>>>;

    /// Verify an IAM user's console password. Returns `false` for a wrong
    /// password, an unknown user and a user without a console password.
    /// Implementations check through
    /// [`crate::password::verify_stored_password`] in all three cases, so
    /// that they run the same bcrypt work.
    fn verify_iam_user_password(
        &self,
        account_id: &str,
        user_name: &str,
        password: &str,
    ) -> BoxFuture<'_, OpResult<bool>>;

    /// Change an IAM user's console password (pre-hashed).
    fn change_user_password(
        &self,
        account_id: &str,
        user_name: &str,
        password_hash: &str,
    ) -> BoxFuture<'_, OpResult<()>>;

    // ── User tags ──────────────────────────────────────────────────

    /// Set tags on a user (upsert). All tags are applied atomically.
    fn tag_user(
        &self,
        account_id: &str,
        user_name: &str,
        tags: &[(String, String)],
    ) -> BoxFuture<'_, OpResult<()>>;

    /// Remove tags from a user by key.
    fn untag_user(
        &self,
        account_id: &str,
        user_name: &str,
        tag_keys: &[String],
    ) -> BoxFuture<'_, OpResult<()>>;

    /// List tags for a user as `(tag_key, tag_value)`.
    fn list_user_tags(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> BoxFuture<'_, OpResult<Vec<(String, String)>>>;

    // ── Groups ─────────────────────────────────────────────────────

    fn create_group(&self, account_id: &str, group_name: &str) -> BoxFuture<'_, OpResult<()>>;

    fn delete_group(&self, account_id: &str, group_name: &str) -> BoxFuture<'_, OpResult<()>>;

    /// List groups in an account as `(account_id, group_name, group_arn, created_at)`.
    fn list_groups(&self, account_id: &str) -> BoxFuture<'_, OpResult<Vec<GroupListEntry>>>;

    fn get_group_detail(
        &self,
        account_id: &str,
        group_name: &str,
    ) -> BoxFuture<'_, OpResult<Option<GroupDetail>>>;

    fn add_group_member(
        &self,
        account_id: &str,
        group_name: &str,
        user_name: &str,
    ) -> BoxFuture<'_, OpResult<()>>;

    fn remove_group_member(
        &self,
        account_id: &str,
        group_name: &str,
        user_name: &str,
    ) -> BoxFuture<'_, OpResult<()>>;

    // ── Roles ──────────────────────────────────────────────────────

    fn create_role(
        &self,
        account_id: &str,
        role_name: &str,
        trust_policy: &serde_json::Value,
    ) -> BoxFuture<'_, OpResult<()>>;

    fn delete_role(&self, account_id: &str, role_name: &str) -> BoxFuture<'_, OpResult<()>>;

    /// List roles in an account as `(account_id, role_name, role_arn, trust_policy, created_at)`.
    fn list_roles(&self, account_id: &str) -> BoxFuture<'_, OpResult<Vec<RoleListEntry>>>;

    fn get_role_detail(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> BoxFuture<'_, OpResult<Option<RoleDetail>>>;

    /// Fetch a role's trust policy. Returns `None` if the role does not exist.
    fn get_role_trust_policy(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> BoxFuture<'_, OpResult<Option<serde_json::Value>>>;

    // ── Role tags ──────────────────────────────────────────────────

    /// Set tags on a role (upsert). All tags are applied atomically.
    fn tag_role(
        &self,
        account_id: &str,
        role_name: &str,
        tags: &[(String, String)],
    ) -> BoxFuture<'_, OpResult<()>>;

    /// Remove tags from a role by key.
    fn untag_role(
        &self,
        account_id: &str,
        role_name: &str,
        tag_keys: &[String],
    ) -> BoxFuture<'_, OpResult<()>>;

    /// List tags for a role as `(tag_key, tag_value)`.
    fn list_role_tags(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> BoxFuture<'_, OpResult<Vec<(String, String)>>>;

    // ── Policies ───────────────────────────────────────────────────

    /// Put (create or replace) a policy attached to a principal.
    fn put_policy(
        &self,
        account_id: &str,
        principal_type: &str,
        principal_name: &str,
        policy_name: &str,
        document: &serde_json::Value,
    ) -> BoxFuture<'_, OpResult<()>>;

    fn delete_policy(
        &self,
        account_id: &str,
        principal_type: &str,
        principal_name: &str,
        policy_name: &str,
    ) -> BoxFuture<'_, OpResult<()>>;

    /// List policies for a principal as `(policy_name, policy_document, created_at)`.
    fn list_policies(
        &self,
        account_id: &str,
        principal_type: &str,
        principal_name: &str,
    ) -> BoxFuture<'_, OpResult<Vec<(String, serde_json::Value, time::OffsetDateTime)>>>;

    /// List a principal's policies for the resource-tag migration as
    /// `(policy_name, document)`, decoding each document on its own: a
    /// document the store cannot decode comes back as its decode error, and
    /// the principal's other policies are still read.
    ///
    /// The default reads [`list_policies`](Self::list_policies), which fails
    /// the whole list on a document it cannot decode. A backend that stores
    /// documents as text overrides this.
    fn list_policy_documents(
        &self,
        account_id: &str,
        principal_type: &str,
        principal_name: &str,
    ) -> BoxFuture<'_, OpResult<Vec<(String, StoredDocument)>>> {
        let (account_id, principal_type, principal_name) = (
            account_id.to_owned(),
            principal_type.to_owned(),
            principal_name.to_owned(),
        );
        Box::pin(async move {
            let policies = self
                .list_policies(&account_id, &principal_type, &principal_name)
                .await?;
            Ok(policies
                .into_iter()
                .map(|(name, document, _created)| (name, Ok(document)))
                .collect())
        })
    }

    // ── Permissions boundaries ─────────────────────────────────────

    /// Set (upsert) a permissions boundary on a user.
    fn set_user_boundary(
        &self,
        account_id: &str,
        user_name: &str,
        document: &serde_json::Value,
    ) -> BoxFuture<'_, OpResult<()>>;

    /// Get the permissions boundary for a user. Returns `None` if not set.
    fn get_user_boundary(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> BoxFuture<'_, OpResult<Option<serde_json::Value>>>;

    /// Delete the permissions boundary for a user.
    fn delete_user_boundary(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> BoxFuture<'_, OpResult<()>>;

    /// Set (upsert) a permissions boundary on a role.
    fn set_role_boundary(
        &self,
        account_id: &str,
        role_name: &str,
        document: &serde_json::Value,
    ) -> BoxFuture<'_, OpResult<()>>;

    /// Get the permissions boundary for a role. Returns `None` if not set.
    fn get_role_boundary(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> BoxFuture<'_, OpResult<Option<serde_json::Value>>>;

    /// Delete the permissions boundary for a role.
    fn delete_role_boundary(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> BoxFuture<'_, OpResult<()>>;

    /// The permissions boundary of a user or a role (`principal_type`
    /// `user` or `role`) for the resource-tag migration: `None` when it has
    /// none, else the decoded document or the text of the error the store
    /// met decoding it.
    ///
    /// The default reads [`get_user_boundary`](Self::get_user_boundary) or
    /// [`get_role_boundary`](Self::get_role_boundary), which fail on a
    /// document they cannot decode. A backend that stores documents as text
    /// overrides this.
    fn boundary_document(
        &self,
        account_id: &str,
        principal_type: &str,
        principal_name: &str,
    ) -> BoxFuture<'_, OpResult<Option<StoredDocument>>> {
        let (account_id, principal_type, principal_name) = (
            account_id.to_owned(),
            principal_type.to_owned(),
            principal_name.to_owned(),
        );
        Box::pin(async move {
            let boundary = match principal_type.as_str() {
                "user" => self.get_user_boundary(&account_id, &principal_name).await,
                "role" => self.get_role_boundary(&account_id, &principal_name).await,
                other => Err(OpError::Validation(format!(
                    "a permissions boundary belongs to a user or a role, not a {other}"
                ))),
            }?;
            Ok(boundary.map(Ok))
        })
    }

    // ── Access keys ────────────────────────────────────────────────

    /// Create an access key for an IAM user. The implementation handles
    /// key generation and encryption internally.
    fn create_access_key(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> BoxFuture<'_, OpResult<AccessKeyCreated>>;

    fn delete_access_key(
        &self,
        account_id: &str,
        user_name: &str,
        key_id: &str,
    ) -> BoxFuture<'_, OpResult<()>>;

    /// List access keys for a user as `(access_key_id, is_active, created_at)`.
    fn list_access_keys(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> BoxFuture<'_, OpResult<Vec<(String, bool, time::OffsetDateTime)>>>;

    /// Import an externally-generated access key. The implementation handles
    /// encryption internally using the stored encryption key.
    fn import_access_key(
        &self,
        account_id: &str,
        user_name: &str,
        access_key_id: &str,
        secret_access_key: &str,
    ) -> BoxFuture<'_, OpResult<()>>;

    // ── Sessions (`AssumeRole`) ────────────────────────────────────

    /// Store a temporary session credential from `AssumeRole`.
    #[allow(clippy::too_many_arguments)]
    fn store_session(
        &self,
        session_token: &str,
        access_key_id: &str,
        secret_key_encrypted: &[u8],
        account_id: &str,
        role_name: &str,
        session_name: &str,
        session_tags: &Option<serde_json::Value>,
        session_policy: &Option<serde_json::Value>,
        expires_at: time::OffsetDateTime,
    ) -> BoxFuture<'_, OpResult<()>>;

    /// List every stored session that carries a session policy, for the
    /// resource-tag policy migration.
    ///
    /// The default returns an empty list, which is correct for a store that
    /// keeps no session policies. Backends that store session policies
    /// override this so the migration can rewrite them.
    fn list_session_policies(&self) -> BoxFuture<'_, OpResult<Vec<SessionPolicyEntry>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// Replace a stored session's policy document, keyed by `session_token`.
    /// Used only by the resource-tag policy migration. The default is a no-op
    /// for a store that keeps no session policies.
    fn update_session_policy(
        &self,
        session_token: &str,
        document: &serde_json::Value,
    ) -> BoxFuture<'_, OpResult<()>> {
        let _ = (session_token, document);
        Box::pin(async { Ok(()) })
    }

    // ── Caller tags (for trust policy evaluation) ──────────────────

    /// Fetch tags for a caller principal identified by ARN.
    /// Returns `(tag_key, tag_value)` pairs.
    fn fetch_caller_tags(
        &self,
        account_id: &str,
        resource: &str,
    ) -> BoxFuture<'_, OpResult<Vec<(String, String)>>>;

    // ── Encryption-key commands (RFC-0000 section 8.4) ─────────────

    /// Read one page of the rows of `table` (`access_keys` or
    /// `iam_sessions`), expired sessions included, in the backend's primary
    /// key order. `page` is `None` for the first page, else the
    /// [`SecretPage::next`] of the previous page. `page_size` is the most
    /// rows a page holds. Cassandra reads at `ALL` and selects
    /// `WRITETIME(secret_key_encrypted)`.
    fn read_secret_page(
        &self,
        table: SecretTable,
        page: Option<&str>,
        page_size: usize,
    ) -> BoxFuture<'_, OpResult<SecretPage>>;

    /// Write each ciphertext of `rows` into the row of `table` with that
    /// primary key, as one batch: one transaction of single-row updates on
    /// SQLite, one `UPDATE ... FROM (VALUES ...)` on PostgreSQL, one
    /// `update_one` per row with no upsert on MongoDB, and one `UPDATE` per
    /// row at `ALL` with `USING TIMESTAMP` above the row's write time on
    /// Cassandra. A row that is gone stays gone, and is not an error.
    fn write_secrets(
        &self,
        table: SecretTable,
        rows: &[SecretWrite],
    ) -> BoxFuture<'_, OpResult<()>>;

    /// Delete the rows of `table` with the primary keys `keys`, as one batch
    /// (`encryption-key reset`, section 8.6). A row that is gone is not an
    /// error.
    fn delete_secrets(&self, table: SecretTable, keys: &[String]) -> BoxFuture<'_, OpResult<()>>;

    /// Delete the settings row `key`. A row that is absent is not an error.
    /// SQLite runs it under `PRAGMA secure_delete = ON`; Cassandra at `ALL`.
    fn delete_setting(&self, key: &str) -> BoxFuture<'_, OpResult<()>>;

    /// Rewrite the catalog's files so that their free space holds no old
    /// copy of a row that a command replaced or deleted. `switch`, `rotate`
    /// and `reset` call it after their last write. SQLite runs `VACUUM`
    /// under `PRAGMA secure_delete = ON`; the default does nothing.
    fn erase_free_space(&self) -> BoxFuture<'_, OpResult<()>> {
        Box::pin(async { Ok(()) })
    }
}

// ── Shared IAM & credential helpers ────────────────────────────────────

/// Catalog setting key holding the deployment's default 12-digit account ID.
pub const DEFAULT_ACCOUNT_SETTING: &str = "default_account_id";

/// Default inline IAM self-service policy attached to newly created IAM users
/// so each user can manage its own access keys and password.
#[must_use]
pub fn self_service_policy(user_arn: &str) -> serde_json::Value {
    serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Action": [
                "iam:CreateAccessKey",
                "iam:DeleteAccessKey",
                "iam:ListAccessKeys",
                "iam:ChangePassword"
            ],
            "Resource": user_arn
        }]
    })
}

/// Generate a 20-character long-term access key ID branded with the
/// `AKIAEXTENDDB` prefix (`AKIAEXTENDDB` + 8 uppercase alphanumeric chars).
#[must_use]
pub fn generate_access_key_id() -> String {
    use rand::Rng;
    const CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    let mut rng = rand::rng();
    let suffix: String = (0..8)
        .map(|_| CHARSET[rng.random_range(0..CHARSET.len())] as char)
        .collect();
    format!("AKIAEXTENDDB{suffix}")
}

/// Generate a 40-character secret access key branded with the `extenddb`
/// prefix (`extenddb` + 32 random base64-alphabet chars).
#[must_use]
pub fn generate_secret_key() -> String {
    use rand::Rng;
    const CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut rng = rand::rng();
    let suffix: String = (0..32)
        .map(|_| CHARSET[rng.random_range(0..CHARSET.len())] as char)
        .collect();
    format!("extenddb{suffix}")
}

/// Generate a 20-character temporary session access key ID branded with the
/// `ASIAEXTENDDB` prefix (`ASIAEXTENDDB` + 8 uppercase alphanumeric chars).
#[must_use]
pub fn generate_session_key_id() -> String {
    use rand::Rng;
    const CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    let mut rng = rand::rng();
    let suffix: String = (0..8)
        .map(|_| CHARSET[rng.random_range(0..CHARSET.len())] as char)
        .collect();
    format!("ASIAEXTENDDB{suffix}")
}

/// Generate a 64-character random session token for `AssumeRole`.
#[must_use]
pub fn generate_session_token() -> String {
    use rand::Rng;
    const CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut rng = rand::rng();
    (0..64)
        .map(|_| CHARSET[rng.random_range(0..CHARSET.len())] as char)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_key_generators_match_documented_prefixes_and_lengths() {
        let ak = generate_access_key_id();
        assert!(ak.starts_with("AKIAEXTENDDB"), "got {ak}");
        assert_eq!(ak.len(), 20);
        assert!(
            ak.chars()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
        );

        let sk = generate_secret_key();
        assert!(sk.starts_with("extenddb"), "got {sk}");
        assert_eq!(sk.len(), 40);

        let sk_id = generate_session_key_id();
        assert!(sk_id.starts_with("ASIAEXTENDDB"), "got {sk_id}");
        assert_eq!(sk_id.len(), 20);

        let tok = generate_session_token();
        assert_eq!(tok.len(), 64);
    }

    #[test]
    fn self_service_policy_grants_expected_iam_actions_on_user_arn() {
        let arn = "arn:aws:iam::123456789012:user/alice";
        let doc = self_service_policy(arn);
        assert_eq!(doc["Version"], "2012-10-17");
        assert_eq!(doc["Statement"][0]["Effect"], "Allow");
        assert_eq!(doc["Statement"][0]["Resource"], arn);
        assert_eq!(
            doc["Statement"][0]["Action"],
            serde_json::json!([
                "iam:CreateAccessKey",
                "iam:DeleteAccessKey",
                "iam:ListAccessKeys",
                "iam:ChangePassword"
            ])
        );
    }
}

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A catalog store for tests that forwards every call to a SQLite catalog and
//! can change what `create_user` and `create_role` do around the real create.
//!
//! Two things a real store can do cannot be reached with SQLite alone:
//!
//! - `fail_after_commit`: the create commits the row and then answers an
//!   error. MongoDB does this when a step after the insert fails (#1841);
//!   Cassandra is not measured.
//! - `before_create`: a hook that runs before the create commits, as a
//!   request that reads the catalog while the create is in flight.
//! - `failing_hash_reads`: the password hash reads fail once a switch is
//!   set, as a store that fails while a request's body arrives.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use extenddb_storage::CatalogStore;
use extenddb_storage::authorization_store::{AuthorizationStore, SessionData as RoleSession};
use extenddb_storage::management_store::{
    AccessKeyCreated, AccountDetail, AdminEntry, AdminStore, GroupDetail, GroupListEntry,
    ManagementStore, MetricsFilter, MetricsRow, MetricsStore, OpError, OpResult, PasswordHashStore,
    RateLimitStore, RoleDetail, RoleListEntry, SecretPage, SecretWrite, SettingsStore, UserDetail,
    UserListEntry,
};
use extenddb_storage::secret_keys::SecretTable;
use extenddb_storage_sqlite::SqliteCatalogStore;
use futures::future::BoxFuture;
use serde_json::Value;
use time::OffsetDateTime;

/// A hook that runs before a create commits.
pub(crate) type BeforeCreate = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

pub(crate) struct HookedCatalog {
    inner: Arc<SqliteCatalogStore>,
    before_create: Option<BeforeCreate>,
    fail_after_commit: bool,
    failing_hash_reads: Option<Arc<AtomicBool>>,
}

impl HookedCatalog {
    /// A store that commits the row and then answers an error.
    pub(crate) fn failing_after_commit(inner: Arc<SqliteCatalogStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            before_create: None,
            fail_after_commit: true,
            failing_hash_reads: None,
        })
    }

    /// A store that runs `hook` before each create commits.
    pub(crate) fn with_hook_before_create(
        inner: Arc<SqliteCatalogStore>,
        hook: BeforeCreate,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner,
            before_create: Some(hook),
            fail_after_commit: false,
            failing_hash_reads: None,
        })
    }

    /// A store whose password hash reads fail with `OpError::Internal` while
    /// `failing` is set.
    pub(crate) fn failing_hash_reads(
        inner: Arc<SqliteCatalogStore>,
        failing: Arc<AtomicBool>,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner,
            before_create: None,
            fail_after_commit: false,
            failing_hash_reads: Some(failing),
        })
    }

    /// The error of a password hash read, when the switch is set.
    fn hash_read_error(&self) -> Option<OpError> {
        let failing = self.failing_hash_reads.as_ref()?;
        failing
            .load(Ordering::SeqCst)
            .then(|| OpError::Internal("injected: the password hash read failed".to_owned()))
    }

    /// Run the hook, the real create, and then fail if told to.
    async fn around_create(&self, create: BoxFuture<'_, OpResult<()>>) -> OpResult<()> {
        if let Some(hook) = &self.before_create {
            hook().await;
        }
        let result = create.await;
        if self.fail_after_commit {
            result?;
            return Err(OpError::Internal(
                "injected: the store failed after it committed the row".to_owned(),
            ));
        }
        result
    }
}

/// Forwards each listed method to the inner store.
/// `name(arg: type, ...) -> output;` stands for
/// `fn name(&self, arg: type, ...) -> BoxFuture<'_, output>`.
macro_rules! forward {
    ($($name:ident($($arg:ident: $ty:ty),*) -> $out:ty;)*) => {
        $(
            fn $name(&self, $($arg: $ty),*) -> BoxFuture<'_, $out> {
                self.inner.$name($($arg),*)
            }
        )*
    };
}

impl ManagementStore for HookedCatalog {
    fn create_user(
        &self,
        account_id: &str,
        user_name: &str,
        password_hash: Option<&str>,
    ) -> BoxFuture<'_, OpResult<()>> {
        let create = self.inner.create_user(account_id, user_name, password_hash);
        Box::pin(self.around_create(create))
    }

    fn create_role(
        &self,
        account_id: &str,
        role_name: &str,
        trust_policy: &Value,
    ) -> BoxFuture<'_, OpResult<()>> {
        let create = self.inner.create_role(account_id, role_name, trust_policy);
        Box::pin(self.around_create(create))
    }

    forward! {
        create_account(a: &str, b: &str) -> OpResult<()>;
        delete_account(a: &str) -> OpResult<()>;
        list_all_accounts() -> OpResult<Vec<(String, String)>>;
        default_account_id() -> OpResult<Option<String>>;
        list_all_accounts_full() -> OpResult<Vec<(String, String, OffsetDateTime)>>;
        list_accounts_for(a: &str) -> OpResult<Vec<(String, String)>>;
        get_account_detail(a: &str) -> OpResult<Option<AccountDetail>>;
        dashboard_counts() -> OpResult<(i64, i64)>;
        delete_user(a: &str, b: &str) -> OpResult<()>;
        list_users(a: &str) -> OpResult<Vec<UserListEntry>>;
        get_user_detail(a: &str, b: &str) -> OpResult<Option<UserDetail>>;
        verify_iam_user_password(a: &str, b: &str, c: &str) -> OpResult<bool>;
        change_user_password(a: &str, b: &str, c: &str) -> OpResult<()>;
        tag_user(a: &str, b: &str, c: &[(String, String)]) -> OpResult<()>;
        untag_user(a: &str, b: &str, c: &[String]) -> OpResult<()>;
        list_user_tags(a: &str, b: &str) -> OpResult<Vec<(String, String)>>;
        create_group(a: &str, b: &str) -> OpResult<()>;
        delete_group(a: &str, b: &str) -> OpResult<()>;
        list_groups(a: &str) -> OpResult<Vec<GroupListEntry>>;
        get_group_detail(a: &str, b: &str) -> OpResult<Option<GroupDetail>>;
        add_group_member(a: &str, b: &str, c: &str) -> OpResult<()>;
        remove_group_member(a: &str, b: &str, c: &str) -> OpResult<()>;
        delete_role(a: &str, b: &str) -> OpResult<()>;
        list_roles(a: &str) -> OpResult<Vec<RoleListEntry>>;
        get_role_detail(a: &str, b: &str) -> OpResult<Option<RoleDetail>>;
        get_role_trust_policy(a: &str, b: &str) -> OpResult<Option<Value>>;
        tag_role(a: &str, b: &str, c: &[(String, String)]) -> OpResult<()>;
        untag_role(a: &str, b: &str, c: &[String]) -> OpResult<()>;
        list_role_tags(a: &str, b: &str) -> OpResult<Vec<(String, String)>>;
        put_policy(a: &str, b: &str, c: &str, d: &str, e: &Value) -> OpResult<()>;
        delete_policy(a: &str, b: &str, c: &str, d: &str) -> OpResult<()>;
        list_policies(a: &str, b: &str, c: &str) -> OpResult<Vec<(String, Value, OffsetDateTime)>>;
        set_user_boundary(a: &str, b: &str, c: &Value) -> OpResult<()>;
        get_user_boundary(a: &str, b: &str) -> OpResult<Option<Value>>;
        delete_user_boundary(a: &str, b: &str) -> OpResult<()>;
        set_role_boundary(a: &str, b: &str, c: &Value) -> OpResult<()>;
        get_role_boundary(a: &str, b: &str) -> OpResult<Option<Value>>;
        delete_role_boundary(a: &str, b: &str) -> OpResult<()>;
        create_access_key(a: &str, b: &str) -> OpResult<AccessKeyCreated>;
        delete_access_key(a: &str, b: &str, c: &str) -> OpResult<()>;
        list_access_keys(a: &str, b: &str) -> OpResult<Vec<(String, bool, OffsetDateTime)>>;
        import_access_key(a: &str, b: &str, c: &str, d: &str) -> OpResult<()>;
        store_session(
            a: &str, b: &str, c: &[u8], d: &str, e: &str, f: &str, g: &Option<Value>,
            h: &Option<Value>, i: OffsetDateTime
        ) -> OpResult<()>;
        fetch_caller_tags(a: &str, b: &str) -> OpResult<Vec<(String, String)>>;
        read_secret_page(a: SecretTable, b: Option<&str>, c: usize) -> OpResult<SecretPage>;
        write_secrets(a: SecretTable, b: &[SecretWrite]) -> OpResult<()>;
        delete_secrets(a: SecretTable, b: &[String]) -> OpResult<()>;
        delete_setting(a: &str) -> OpResult<()>;
    }
}

impl AdminStore for HookedCatalog {
    forward! {
        create_admin(a: &str, b: &str) -> OpResult<()>;
        list_admins() -> OpResult<Vec<AdminEntry>>;
        delete_admin(a: &str) -> OpResult<()>;
        change_admin_password(a: &str, b: &str) -> OpResult<()>;
        verify_admin_password(a: &str, b: &str) -> OpResult<Option<bool>>;
    }
}

impl SettingsStore for HookedCatalog {
    forward! {
        get_setting(a: &str) -> OpResult<Option<String>>;
        set_setting(a: &str, b: &str) -> OpResult<()>;
        list_settings() -> OpResult<Vec<(String, String)>>;
    }
}

impl MetricsStore for HookedCatalog {
    forward! {
        insert_metrics(a: &[MetricsRow]) -> OpResult<()>;
        query_metrics(a: OffsetDateTime, b: OffsetDateTime, c: &MetricsFilter)
            -> OpResult<Vec<MetricsRow>>;
        prune_metrics(a: Duration) -> OpResult<()>;
    }
}

impl RateLimitStore for HookedCatalog {
    forward! {
        count_principal_failures(a: &str, b: &str, c: i64) -> OpResult<i64>;
        count_ip_failures(a: &str, b: i64) -> OpResult<i64>;
        record_failed_login(a: &str, b: Option<&str>) -> ();
        cleanup_old_attempts(a: i64) -> ();
    }
}

impl AuthorizationStore for HookedCatalog {
    forward! {
        fetch_user_policies(a: &str, b: &str) -> OpResult<Vec<String>>;
        fetch_user_group_policies(a: &str, b: &str) -> OpResult<Vec<(String, String)>>;
        fetch_user_boundary(a: &str, b: &str) -> OpResult<Option<String>>;
        fetch_role_policies(a: &str, b: &str) -> OpResult<Vec<String>>;
        fetch_role_boundary(a: &str, b: &str) -> OpResult<Option<String>>;
        fetch_session_data(a: &str) -> OpResult<Option<RoleSession>>;
        fetch_user_tags(a: &str, b: &str) -> OpResult<Vec<(String, String)>>;
        fetch_role_tags(a: &str, b: &str) -> OpResult<Vec<(String, String)>>;
        fetch_resource_tags(a: &str) -> OpResult<Vec<(String, String)>>;
        fetch_user_created_at(a: &str, b: &str) -> OpResult<Option<String>>;
        fetch_role_created_at(a: &str, b: &str) -> OpResult<Option<String>>;
    }
}

impl PasswordHashStore for HookedCatalog {
    fn get_admin_password_hash(&self, name: &str) -> BoxFuture<'_, OpResult<Option<String>>> {
        match self.hash_read_error() {
            Some(error) => Box::pin(async move { Err(error) }),
            None => self.inner.get_admin_password_hash(name),
        }
    }

    fn get_user_password_hash(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> BoxFuture<'_, OpResult<Option<String>>> {
        match self.hash_read_error() {
            Some(error) => Box::pin(async move { Err(error) }),
            None => self.inner.get_user_password_hash(account_id, user_name),
        }
    }
}

impl CatalogStore for HookedCatalog {
    fn secret_keys(&self) -> Option<&extenddb_storage::secret_keys::SecretKeys> {
        self.inner.secret_keys()
    }
}

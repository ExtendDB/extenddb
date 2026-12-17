// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A user or role created through the management API gets the `aws:userid` of
//! its own creation time on its first request, also when the authorization
//! cache holds a "no such user" or "no such role" for the name.
//!
//! The cache keeps such a missing creation time for `negative_ttl_seconds`. A
//! request that authenticated just before a delete can leave one, and the
//! create that follows must drop it. These tests leave one on purpose by
//! reading the creation time of a name that has no user or role yet, then
//! create the user or role through the handler and read what the cache
//! serves.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::{ConnectInfo, Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use base64::Engine as _;
use extenddb_auth::policy::context::RequestParams;
use extenddb_auth::policy::principal_id::{role_session_userid, user_unique_id};
use extenddb_auth::{AuthCacheRegistry, AuthIdentity, AuthzCacheInvalidator};
use extenddb_cache::SwrCacheConfig;
use extenddb_core::error::DynamoDbError;
use extenddb_storage::authorization_store::AuthorizationStore;
use extenddb_storage::management_store::{AdminStore, ManagementStore};
use extenddb_storage::{CatalogStore, StorageEngine};
use extenddb_storage_sqlite::{SqliteCatalogStore, SqliteEngine};
use serde_json::{Value, json};

use super::ManagementState;
use super::hooked_catalog_tests::{BeforeCreate, HookedCatalog};
use super::{iam_role, iam_user};
use crate::authorization::check_authorization;
use crate::authz_cache::CachedAuthzStore;
use crate::authz_cache::tests::fast_authz_cfg;
use crate::authz_resource::AuthzTarget;
use crate::rate_limit::tests::peer;

// Each test calls a handler from its own peer address. The login limit counts
// attempts in flight per address and principal across the whole test process,
// so tests that share an address can be answered 429 when they run together.
pub(crate) const ACCOUNT: &str = "123456789012";
pub(crate) const ADMIN: &str = "root";
const PASSWORD: &str = "correct horse";
/// bcrypt's lowest cost, to keep the admin hash fast.
const TEST_COST: u32 = 4;
const TABLE: &str = "arn:aws:dynamodb:us-east-1:123456789012:table/t";

/// A SQLite catalog with one admin and one account, and an authorization
/// cache over it that keeps a missing creation time far longer than a test
/// runs.
pub(crate) struct Fixture {
    pub(crate) catalog: Arc<SqliteCatalogStore>,
    pub(crate) authz: Arc<CachedAuthzStore>,
    pub(crate) auth_cache: AuthCacheRegistry,
    pub(crate) admin_hash: String,
}

impl Fixture {
    pub(crate) async fn new() -> Self {
        // One connection keeps the in-memory database alive for the test.
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("open in-memory sqlite");
        let migrations = extenddb_storage_sqlite::migrations::SqliteMigrations::on_pool(
            pool.clone(),
            ":memory:",
        )
        .expect("one connection");
        extenddb_storage::migrations::Runner::new(&migrations, "test")
            .migrate()
            .await
            .expect("migrate the catalog");
        // The store writes the role session `role_session_may_get_item` needs
        // only with a key holder.
        let key = extenddb_storage::bootstrapper::helpers::generate_encryption_key()
            .expect("a catalog key");
        let keys =
            extenddb_storage::secret_keys::SecretKeys::catalog_key(&key).expect("key holder");
        let catalog = Arc::new(SqliteCatalogStore::with_secret_keys(
            pool,
            Some(Arc::new(keys)),
            Arc::new(tokio::sync::Mutex::new(())),
        ));
        let admin_hash = bcrypt::hash(PASSWORD, TEST_COST).expect("hash the password");
        catalog
            .create_admin(ADMIN, &admin_hash)
            .await
            .expect("create the admin");
        catalog
            .create_account(ACCOUNT, "creates")
            .await
            .expect("create the account");

        let mut cfg = fast_authz_cfg();
        cfg.principal_tags = SwrCacheConfig {
            ttl: Duration::from_mins(2),
            soft_ttl: Duration::from_mins(1),
            negative_ttl: Duration::from_mins(2),
            ..cfg.principal_tags
        };
        let authz = Arc::new(CachedAuthzStore::new(catalog.clone(), cfg));
        let auth_cache = AuthCacheRegistry::empty()
            .with_authz_invalidator(authz.clone() as Arc<dyn AuthzCacheInvalidator>);
        Self {
            catalog,
            authz,
            auth_cache,
            admin_hash,
        }
    }

    async fn management_state(&self) -> Arc<ManagementState> {
        self.management_state_over(self.catalog.clone()).await
    }

    /// A management state whose handlers call `catalog`, which must forward
    /// to this fixture's catalog.
    pub(crate) async fn management_state_over(
        &self,
        catalog: Arc<dyn CatalogStore>,
    ) -> Arc<ManagementState> {
        let storage: Arc<dyn StorageEngine> = Arc::new(
            SqliteEngine::new(":memory:", 1, "us-east-1", 409_600)
                .await
                .expect("an in-memory database opens"),
        );
        let key_info_cfg = SwrCacheConfig {
            name: "table_key_info",
            ..SwrCacheConfig::default()
        };
        Arc::new(ManagementState {
            catalog_store: catalog,
            auth_cache: self.auth_cache.clone(),
            authz_cache: self.authz.clone(),
            table_key_info_cache: Arc::new(crate::CachedTableKeyInfoStore::new(
                storage,
                key_info_cfg,
            )),
            region: Arc::from("us-east-1"),
            secure_transport: false,
            max_policy_document_bytes: extenddb_core::limits::DEFAULT_MAX_POLICY_DOCUMENT_BYTES,
        })
    }

    pub(crate) fn admin_headers() -> HeaderMap {
        let encoded =
            base64::engine::general_purpose::STANDARD.encode(format!("{ADMIN}:{PASSWORD}"));
        let mut headers = HeaderMap::new();
        headers.insert(
            axum::http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Basic {encoded}")).expect("header value"),
        );
        headers
    }

    /// Leave the cache a "no such user" for `name`, as a request that
    /// authenticated before a delete does.
    pub(crate) async fn seed_missing_user(&self, name: &str) {
        let seeded = self
            .authz
            .fetch_user_created_at(ACCOUNT, name)
            .await
            .expect("read the creation time");
        assert!(seeded.is_none(), "{name} must not exist yet");
    }

    /// Leave the cache a "no such role" for `name`.
    pub(crate) async fn seed_missing_role(&self, name: &str) {
        let seeded = self
            .authz
            .fetch_role_created_at(ACCOUNT, name)
            .await
            .expect("read the creation time");
        assert!(seeded.is_none(), "{name} must not exist yet");
    }

    /// The creation time of the user as the catalog holds it.
    pub(crate) async fn stored_user_created_at(&self, name: &str) -> String {
        AuthorizationStore::fetch_user_created_at(&*self.catalog, ACCOUNT, name)
            .await
            .expect("read the catalog")
            .expect("the user exists")
    }

    /// The creation time of the role as the catalog holds it.
    pub(crate) async fn stored_role_created_at(&self, name: &str) -> String {
        AuthorizationStore::fetch_role_created_at(&*self.catalog, ACCOUNT, name)
            .await
            .expect("read the catalog")
            .expect("the role exists")
    }

    /// Give the user a policy that allows `GetItem` only to the caller whose
    /// `aws:userid` is `userid`.
    pub(crate) async fn allow_get_item_for_userid(&self, user: &str, userid: &str) {
        let doc = json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": "dynamodb:GetItem",
                "Resource": "*",
                "Condition": {"StringEquals": {"aws:userid": userid}},
            }],
        });
        self.catalog
            .put_policy(ACCOUNT, "user", user, "by-userid", &doc)
            .await
            .expect("attach the policy");
    }

    /// A hook for [`HookedCatalog::with_hook_before_create`] that reads the
    /// creation time of `name` while the create is in flight, so the cache
    /// takes a "no such user" from the catalog.
    pub(crate) fn read_user_during_create(&self, name: &'static str) -> BeforeCreate {
        let authz = self.authz.clone();
        Arc::new(move || {
            let authz = authz.clone();
            Box::pin(async move {
                let seen = authz
                    .fetch_user_created_at(ACCOUNT, name)
                    .await
                    .expect("read the creation time");
                assert!(seen.is_none(), "{name} must not be committed yet");
            })
        })
    }

    /// The same for a role.
    pub(crate) fn read_role_during_create(&self, name: &'static str) -> BeforeCreate {
        let authz = self.authz.clone();
        Arc::new(move || {
            let authz = authz.clone();
            Box::pin(async move {
                let seen = authz
                    .fetch_role_created_at(ACCOUNT, name)
                    .await
                    .expect("read the creation time");
                assert!(seen.is_none(), "{name} must not be committed yet");
            })
        })
    }

    /// Give the role a policy that allows `GetItem` only to the session whose
    /// `aws:userid` is built from the role's stored creation time, and check
    /// whether a session of the role named `session` is allowed.
    pub(crate) async fn role_session_may_get_item(&self, role: &str, session: &str) -> bool {
        let created_at = self.stored_role_created_at(role).await;
        let userid = role_session_userid(ACCOUNT, role, session, &created_at);
        let doc = json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": "dynamodb:GetItem",
                "Resource": "*",
                "Condition": {"StringEquals": {"aws:userid": userid}},
            }],
        });
        self.catalog
            .put_policy(ACCOUNT, "role", role, "by-userid", &doc)
            .await
            .expect("attach the policy");
        // A request of a role session is authorized only while the session is
        // stored, so store one for this role and name, under its own key.
        let access_key_id = format!("ASIATEST{role}{session}");
        let expires_at = time::OffsetDateTime::now_utc() + time::Duration::hours(1);
        self.catalog
            .store_session(
                &format!("{access_key_id}-token"),
                &access_key_id,
                b"placeholder for an encrypted secret",
                ACCOUNT,
                role,
                session,
                &None,
                &None,
                expires_at.replace_nanosecond(0).unwrap_or(expires_at),
            )
            .await
            .expect("store the session");
        let identity = AuthIdentity::RoleSession {
            account_id: ACCOUNT.to_owned(),
            role_name: role.to_owned(),
            session_name: session.to_owned(),
            access_key_id,
        };
        match check_authorization(
            &self.authz,
            &identity,
            &AuthzTarget::new("GetItem", TABLE.to_owned()),
            false,
            RequestParams::default(),
        )
        .await
        {
            Ok(()) => true,
            Err(DynamoDbError::AccessDeniedException(_)) => false,
            Err(e) => panic!("GetItem by a session of {role}: {e:?}"),
        }
    }

    /// Whether `GetItem` by the user is allowed.
    pub(crate) async fn user_may_get_item(&self, user: &str) -> bool {
        let identity = AuthIdentity::User {
            account_id: ACCOUNT.to_owned(),
            user_name: user.to_owned(),
        };
        match check_authorization(
            &self.authz,
            &identity,
            &AuthzTarget::new("GetItem", TABLE.to_owned()),
            false,
            RequestParams::default(),
        )
        .await
        {
            Ok(()) => true,
            Err(DynamoDbError::AccessDeniedException(_)) => false,
            Err(e) => panic!("GetItem by {user}: {e:?}"),
        }
    }
}

fn trust_policy() -> Value {
    json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": format!("arn:aws:iam::{ACCOUNT}:root")},
            "Action": "sts:AssumeRole",
        }],
    })
}

pub(crate) fn trust_policy_text() -> String {
    trust_policy().to_string()
}

/// The first request of a user created through the management API is judged
/// by the `aws:userid` of its own creation time.
#[tokio::test]
async fn management_create_user_gives_the_first_request_its_own_userid() {
    let f = Fixture::new().await;
    f.seed_missing_user("dave").await;

    let response = iam_user::create_user(
        State(f.management_state().await),
        Fixture::admin_headers(),
        ConnectInfo(peer("203.0.113.11")),
        Path(ACCOUNT.to_owned()),
        axum::Json(serde_json::from_value(json!({"user_name": "dave"})).expect("request")),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);

    let created_at = f.stored_user_created_at("dave").await;
    f.allow_get_item_for_userid("dave", &user_unique_id(ACCOUNT, "dave", &created_at))
        .await;
    assert!(
        f.user_may_get_item("dave").await,
        "the first request of the new user was judged by an aws:userid that is not its own"
    );
}

/// The creation time the cache serves for a role created through the
/// management API is the role's own.
#[tokio::test]
async fn management_create_role_gives_the_role_its_own_creation_time() {
    let f = Fixture::new().await;
    f.seed_missing_role("app").await;

    let response = iam_role::create_role(
        State(f.management_state().await),
        Fixture::admin_headers(),
        ConnectInfo(peer("203.0.113.12")),
        Path(ACCOUNT.to_owned()),
        axum::Json(
            serde_json::from_value(json!({"role_name": "app", "trust_policy": trust_policy()}))
                .expect("request"),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);

    let served = f
        .authz
        .fetch_role_created_at(ACCOUNT, "app")
        .await
        .expect("read the creation time");
    let created_at = f.stored_role_created_at("app").await;
    assert_eq!(
        served.as_deref().map(String::as_str),
        Some(created_at.as_str()),
        "the cache serves a creation time that is not the new role's own"
    );
    assert!(
        f.role_session_may_get_item("app", "s1").await,
        "the first request of a session of the new role was judged by an aws:userid that is not its own"
    );
}

/// The request body of a `create_user` call for `name`.
fn user_body(name: &str) -> axum::Json<iam_user::CreateUserRequest> {
    axum::Json(serde_json::from_value(json!({"user_name": name})).expect("request"))
}

/// The request body of a `create_role` call for `name`.
fn role_body(name: &str) -> axum::Json<iam_role::CreateRoleRequest> {
    axum::Json(
        serde_json::from_value(json!({"role_name": name, "trust_policy": trust_policy()}))
            .expect("request"),
    )
}

/// A create that fails after the store committed the row still drops the
/// cached "no such user", so the next request reads the creation time of the
/// user the failed create left behind.
///
/// On MongoDB the store can answer an error after the user row is committed
/// (#1841). The store here does the same.
#[tokio::test]
async fn management_create_user_that_failed_after_commit_gives_the_next_request_its_own_userid() {
    let f = Fixture::new().await;
    f.seed_missing_user("frank").await;
    let state = f
        .management_state_over(HookedCatalog::failing_after_commit(f.catalog.clone()))
        .await;

    let response = iam_user::create_user(
        State(state),
        Fixture::admin_headers(),
        ConnectInfo(peer("203.0.113.13")),
        Path(ACCOUNT.to_owned()),
        user_body("frank"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

    let created_at = f.stored_user_created_at("frank").await;
    f.allow_get_item_for_userid("frank", &user_unique_id(ACCOUNT, "frank", &created_at))
        .await;
    assert!(
        f.user_may_get_item("frank").await,
        "the request after a failed create was judged by an aws:userid that is not the user's own"
    );
}

/// The same for a role.
#[tokio::test]
async fn management_create_role_that_failed_after_commit_gives_the_next_session_its_own_userid() {
    let f = Fixture::new().await;
    f.seed_missing_role("app").await;
    let state = f
        .management_state_over(HookedCatalog::failing_after_commit(f.catalog.clone()))
        .await;

    let response = iam_role::create_role(
        State(state),
        Fixture::admin_headers(),
        ConnectInfo(peer("203.0.113.14")),
        Path(ACCOUNT.to_owned()),
        role_body("app"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

    assert!(
        f.role_session_may_get_item("app", "s1").await,
        "the session after a failed create was judged by an aws:userid that is not the role's own"
    );
}

/// The drop runs after the store call returns. A request that reads the
/// catalog while the create is in flight caches a "no such user"; a drop made
/// before the create would leave that entry in place.
#[tokio::test]
async fn management_create_user_drops_the_cached_time_after_the_store_call() {
    let f = Fixture::new().await;
    let hooked = HookedCatalog::with_hook_before_create(
        f.catalog.clone(),
        f.read_user_during_create("gina"),
    );
    let state = f.management_state_over(hooked).await;

    let response = iam_user::create_user(
        State(state),
        Fixture::admin_headers(),
        ConnectInfo(peer("203.0.113.15")),
        Path(ACCOUNT.to_owned()),
        user_body("gina"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);

    let created_at = f.stored_user_created_at("gina").await;
    f.allow_get_item_for_userid("gina", &user_unique_id(ACCOUNT, "gina", &created_at))
        .await;
    assert!(
        f.user_may_get_item("gina").await,
        "a read made while the create was in flight left a cached missing creation time"
    );
}

/// The same for a role.
#[tokio::test]
async fn management_create_role_drops_the_cached_time_after_the_store_call() {
    let f = Fixture::new().await;
    let hooked =
        HookedCatalog::with_hook_before_create(f.catalog.clone(), f.read_role_during_create("app"));
    let state = f.management_state_over(hooked).await;

    let response = iam_role::create_role(
        State(state),
        Fixture::admin_headers(),
        ConnectInfo(peer("203.0.113.16")),
        Path(ACCOUNT.to_owned()),
        role_body("app"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);

    assert!(
        f.role_session_may_get_item("app", "s1").await,
        "a read made while the create was in flight left a cached missing creation time"
    );
}

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Authorization storage trait for IAM policy lookups.
//!
//! [`AuthorizationStore`] is the read-only counterpart to
//! [`super::management_store::ManagementStore`]. It fetches IAM policies,
//! permissions boundaries, session data, and tags needed by the policy
//! evaluator on every `DynamoDB` request that requires authorization.

use futures::future::BoxFuture;

use super::management_store::OpResult;

/// Policy lookups for authorization decisions.
///
/// These methods fetch IAM policies, permissions boundaries, session data,
/// and tags needed by the policy evaluator. They are read-only and called
/// on every `DynamoDB` request that requires authorization.
pub trait AuthorizationStore: Send + Sync {
    /// Fetch all policy documents for a user (directly attached).
    fn fetch_user_policies(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> BoxFuture<'_, OpResult<Vec<String>>>;

    /// Fetch all policy documents from groups the user belongs to, each as
    /// `(group_name, policy_document)`, so a caller can name the group a
    /// document came from.
    fn fetch_user_group_policies(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> BoxFuture<'_, OpResult<Vec<(String, String)>>>;

    /// Fetch the permissions boundary policy document for a user, if any.
    fn fetch_user_boundary(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> BoxFuture<'_, OpResult<Option<String>>>;

    /// Fetch all policy documents for a role (directly attached).
    fn fetch_role_policies(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> BoxFuture<'_, OpResult<Vec<String>>>;

    /// Fetch the permissions boundary policy document for a role, if any.
    fn fetch_role_boundary(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> BoxFuture<'_, OpResult<Option<String>>>;

    /// Fetch the session data (session policy, session tags, issue time) of
    /// the role session whose access key ID is `access_key_id`, or `None`
    /// when no stored session has that key.
    ///
    /// `AssumeRole` stores a new session, with a new access key, for every
    /// call, so a role can hold several sessions with one session name; the
    /// access key is what tells them apart. The session is returned whether
    /// or not it has expired: authentication refuses a request signed with an
    /// expired session's key before authorization reads the session's data,
    /// so this read does not check the expiry again. Authentication answers
    /// `ExpiredTokenException` for an expired session that presents a token,
    /// or `UnrecognizedClientException` when the request presents no token
    /// header or an empty or ASCII-whitespace-only one, or when it finds the
    /// key in neither the credential cache nor the store (the `MongoDB`
    /// store's TTL index on `iam_sessions.expires_at` deletes expired
    /// sessions). A key that authentication accepted and that this
    /// read finds no session for (the session was removed in between) is
    /// refused by authorization, not judged without the session's data.
    fn fetch_session_data(
        &self,
        access_key_id: &str,
    ) -> BoxFuture<'_, OpResult<Option<SessionData>>>;

    /// Fetch tags for a user (for condition key evaluation).
    fn fetch_user_tags(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> BoxFuture<'_, OpResult<Vec<(String, String)>>>;

    /// Fetch tags for a role (for condition key evaluation in role sessions).
    fn fetch_role_tags(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> BoxFuture<'_, OpResult<Vec<(String, String)>>>;

    /// Fetch tags for a resource ARN (for condition key evaluation).
    fn fetch_resource_tags(&self, arn: &str) -> BoxFuture<'_, OpResult<Vec<(String, String)>>>;

    /// Fetch a user's creation time (`iam_users.created_at`) as RFC 3339 UTC.
    ///
    /// Returns `None` if the user does not exist. The value is a stable part of
    /// the user's `aws:userid` derivation, so a user deleted and recreated with
    /// the same name (a new creation time) gets a new id, as IAM does.
    fn fetch_user_created_at(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> BoxFuture<'_, OpResult<Option<String>>>;

    /// Fetch a role's creation time (`iam_roles.created_at`) as RFC 3339 UTC.
    ///
    /// Returns `None` if the role does not exist. Used the same way as
    /// [`AuthorizationStore::fetch_user_created_at`] for a role's `aws:userid`.
    fn fetch_role_created_at(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> BoxFuture<'_, OpResult<Option<String>>>;
}

/// Session data returned by [`AuthorizationStore::fetch_session_data`].
#[derive(Debug, Clone)]
pub struct SessionData {
    /// The inline session policy document, if any.
    pub session_policy: Option<String>,
    /// Session tags as `(key, value)` pairs.
    pub session_tags: Vec<(String, String)>,
    /// The session issue time (`iam_sessions.created_at`) formatted as RFC 3339
    /// UTC, which is the value of `aws:TokenIssueTime` for the role session.
    /// `None` only if the stored value could not be read or parsed.
    pub created_at: Option<String>,
}

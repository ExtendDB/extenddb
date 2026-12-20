// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Guards around the SigV4 credential lookup ([`crate::credentials`]).
//!
//! The access-key id reaches the store before the request is authenticated,
//! so it is attacker-chosen. [`GuardedCredentialStore`] wraps the lookup:
//!
//! * an id no key can have (over 128 bytes, or not word characters) is
//!   unknown without a lookup — 400 UnrecognizedClient, never a 500 that
//!   carries Couchbase KV text and that every SDK retries (NE-16);
//! * a lookup error answers the fixed "Internal error during authentication"
//!   and is logged here, never returned with backend text;
//! * a key whose account was deleted, or a session whose role was deleted, is
//!   unknown: a cascade that loses a race with a concurrent CreateAccessKey or
//!   AssumeRole cannot leave a working credential behind (AU-35, AU-38);
//! * every unknown id is logged with the id, since upstream's request handler
//!   records neither a metric nor a log line for an authentication failure
//!   (AD-26). Key ids are identifiers, not secrets.
//!
//! The existence checks are KV reads, so they do not depend on the query
//! service.

use extenddb_auth::{CredentialStore, StoredCredential};
use extenddb_core::error::DynamoDbError;

use crate::conn::{CATALOG_SCOPE, CouchbaseConn};
use crate::credentials::CouchbaseCredentialStore;

/// IAM's `AccessKeyId` is at most 128 word characters (`[\w]+`).
const MAX_ACCESS_KEY_ID_LEN: usize = 128;

/// Whether `id` could be an access-key id at all: 1–128 ASCII word characters.
pub(crate) fn is_plausible_access_key_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_ACCESS_KEY_ID_LEN
        && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn auth_internal() -> DynamoDbError {
    DynamoDbError::InternalServerError("Internal error during authentication".into())
}

/// [`CouchbaseCredentialStore`] behind the checks in the module docs.
#[derive(Debug, Clone)]
pub struct GuardedCredentialStore {
    inner: CouchbaseCredentialStore,
    conn: CouchbaseConn,
}

impl GuardedCredentialStore {
    pub fn new(conn: CouchbaseConn) -> Self {
        Self {
            inner: CouchbaseCredentialStore::new(conn.clone()),
            conn,
        }
    }

    /// The same store opening secrets with `keys`.
    #[must_use]
    pub fn with_keys(
        mut self,
        keys: Option<std::sync::Arc<extenddb_storage::secret_keys::SecretKeys>>,
    ) -> Self {
        self.inner = self.inner.with_keys(keys);
        self
    }

    async fn exists(&self, collection: &str, key: &str) -> Result<bool, DynamoDbError> {
        if !is_plausible_catalog_key(key) {
            return Ok(false);
        }
        self.conn
            .kv_get_auth(CATALOG_SCOPE, collection, key)
            .await
            .map(|d| d.is_some())
            .map_err(|e| {
                tracing::error!("authentication: {collection} lookup of {key}: {e}");
                auth_internal()
            })
    }

    /// API-created accounts are keyed by id; the bootstrap's default account
    /// is keyed `default` and carries its id as a field.
    async fn account_exists(&self, account_id: &str) -> Result<bool, DynamoDbError> {
        if self.exists("accounts", account_id).await? {
            return Ok(true);
        }
        let default = self
            .conn
            .kv_get_auth(CATALOG_SCOPE, "accounts", "default")
            .await
            .map_err(|e| {
                tracing::error!("authentication: default account lookup: {e}");
                auth_internal()
            })?;
        Ok(default
            .is_some_and(|d| d.get("account_id").and_then(|v| v.as_str()) == Some(account_id)))
    }

    /// Whether the account (key) or role (session) a credential belongs to
    /// still exists.
    async fn owner_exists(&self, cred: &StoredCredential) -> Result<bool, DynamoDbError> {
        if cred.is_session {
            self.exists(
                "roles",
                &format!("{}#{}", cred.account_id, cred.principal_name),
            )
            .await
        } else {
            self.account_exists(&cred.account_id).await
        }
    }
}

/// A catalog key built from stored ids that a KV read accepts; anything else
/// cannot name an existing doc.
fn is_plausible_catalog_key(key: &str) -> bool {
    !key.is_empty() && key.len() <= crate::engine::MAX_RAW_KEY_LEN
}

#[async_trait::async_trait]
impl CredentialStore for GuardedCredentialStore {
    async fn lookup_credential(
        &self,
        access_key_id: &str,
    ) -> Result<Option<StoredCredential>, DynamoDbError> {
        if !is_plausible_access_key_id(access_key_id) {
            tracing::warn!(
                "authentication failed: malformed access key id ({} bytes)",
                access_key_id.len()
            );
            return Ok(None);
        }
        let cred = match self.inner.lookup_credential(access_key_id).await {
            Ok(Some(cred)) => cred,
            Ok(None) => {
                tracing::warn!(
                    "authentication failed: unknown access key id {}",
                    crate::credentials::key_prefix(access_key_id)
                );
                return Ok(None);
            }
            Err(DynamoDbError::InternalServerError(msg)) => {
                tracing::error!(
                    "authentication: lookup of {} failed: {msg}",
                    crate::credentials::key_prefix(access_key_id)
                );
                return Err(auth_internal());
            }
            Err(e) => return Err(e),
        };
        if !self.owner_exists(&cred).await? {
            let owner = if cred.is_session { "role" } else { "account" };
            tracing::warn!(
                "authentication failed: access key id {} belongs to a deleted {owner} \
                 ({}/{})",
                crate::credentials::key_prefix(access_key_id),
                cred.account_id,
                cred.principal_name
            );
            return Ok(None);
        }
        Ok(Some(cred))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn implausible_access_key_ids_are_unknown_without_a_lookup() {
        for id in [
            "AKIADEMO00000000DEMO",
            "ASIAEXTENDDB0123ABCD",
            "AKIA_x",
            &"A".repeat(128),
        ] {
            assert!(is_plausible_access_key_id(id), "{id}");
        }
        // NE-16: over the KV key limit, quotes and backslashes, separators, non-ASCII.
        for id in [
            "",
            &"A".repeat(129),
            &format!("AKIA{}", "Q".repeat(243)),
            "AKIA'Q\\QQQQQQQQQQQQQQ",
            "AKIA QQQQ",
            "AKIA#QQQQ",
            "AKIA/QQQQ",
            "AKIAÉQQQ",
        ] {
            assert!(!is_plausible_access_key_id(id), "{id:?}");
        }
        assert!(is_plausible_catalog_key("123456789012#role"));
        assert!(!is_plausible_catalog_key(""));
        assert!(!is_plausible_catalog_key(&"r".repeat(247)));
    }
}

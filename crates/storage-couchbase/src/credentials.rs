// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! SigV4 credential lookup.
//!
//! Access keys live in `catalog.access_keys`, keyed by access key id. The auth
//! layer caches lookups itself (with an operator-configured TTL), so nothing is
//! cached here — upstream forbids in-process caching of database state.
//!
//! Inactive keys are returned rather than hidden, so the auth layer can produce
//! DynamoDB's own error for a disabled key instead of "not found".

use std::future::Future;
use std::pin::Pin;

use extenddb_auth::{CredentialStore, StoredCredential};
use extenddb_core::error::DynamoDbError;

use crate::conn::CouchbaseConn;

/// The non-secret leading bytes of an access-key id, for safe logging (#83). The
/// access key id is not the secret, but we still log only a prefix so a full id
/// never lands in logs. Access-key ids are ASCII, so slicing the first 8 bytes is
/// always on a char boundary.
pub(crate) fn key_prefix(id: &str) -> &str {
    &id[..id.len().min(8)]
}

/// The answer to an unauthenticated caller when the key lookup itself fails
/// (CB-82): the fixed string every other authentication failure uses. The
/// storage error (node addresses, statement text) goes to the log with the key
/// prefix only.
fn lookup_failure(e: &extenddb_storage::error::StorageError, key: &str) -> DynamoDbError {
    tracing::warn!(
        "auth: access key lookup failed for {}***: {e}",
        key_prefix(key)
    );
    DynamoDbError::InternalServerError("Internal error during authentication".into())
}

#[derive(Debug, Clone)]
pub struct CouchbaseCredentialStore {
    conn: CouchbaseConn,
    /// Opens the stored secrets (the catalog key or a ring's data key).
    keys: Option<std::sync::Arc<extenddb_storage::secret_keys::SecretKeys>>,
}

impl CouchbaseCredentialStore {
    pub fn new(conn: CouchbaseConn) -> Self {
        Self { conn, keys: None }
    }

    /// The same store opening secrets with `keys`.
    #[must_use]
    pub fn with_keys(
        mut self,
        keys: Option<std::sync::Arc<extenddb_storage::secret_keys::SecretKeys>>,
    ) -> Self {
        self.keys = keys;
        self
    }
}

impl CredentialStore for CouchbaseCredentialStore {
    fn lookup_credential<'life0, 'life1, 'async_trait>(
        &'life0 self,
        access_key_id: &'life1 str,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<Option<StoredCredential>, DynamoDbError>>
                + Send
                + 'async_trait,
        >,
    >
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        let conn = self.conn.clone();
        let key = access_key_id.to_string();
        let keys = self.keys.clone();
        Box::pin(async move {
            // Temporary AssumeRole credentials carry the ASIA prefix and live
            // in the sessions collection; long-lived keys are AKIA and live in
            // access_keys. Both store their secret AES-256-GCM-encrypted.
            if key.starts_with("ASIA") {
                return lookup_session(&conn, &key, keys.as_deref()).await;
            }
            // KV point read, not a N1QL `USE KEYS` query: the authN path must not
            // depend on the query service, which returns 500 under saturation (#88).
            let doc = conn
                .kv_get_auth_doc(crate::conn::CATALOG_SCOPE, "access_keys", &key)
                .await
                .map_err(|e| lookup_failure(&e, &key))?;

            let Some((doc, cas)) = doc else {
                // #83: log auth-lookup misses (prefix only — never the full id/secret).
                tracing::warn!("auth: unknown access key id {}***", key_prefix(&key));
                return Ok(None);
            };

            let field = |name: &str| -> String {
                doc.get(name)
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_string()
            };

            let secret_key = {
                let _ = cas;
                access_key_secret_main(keys.as_deref(), &key, &doc)?
            };

            // Inactive keys are returned (not hidden) so the auth layer emits
            // DynamoDB's disabled-key error rather than "not found"; log the attempt (#83).
            let is_active = doc
                .get("is_active")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            if !is_active {
                tracing::warn!("auth: disabled access key id {}*** used", key_prefix(&key));
            }

            Ok(Some(StoredCredential {
                secret_key,
                account_id: field("account_id"),
                principal_name: field("principal_name"),
                session_name: None,
                is_session: false,
                session_token: None,
                is_active,
                expires_at: None,
            }))
        })
    }
}

/// The 4xx answer for an access key whose secret is stored in a legacy form
/// and the deployment has not allowed that. The caller gets DynamoDB's own
/// message for a credential it does not accept (the same text an unknown or
/// invalid key gets), so the answer does not disclose the deployment's
/// migration state or a server setting to an unauthenticated caller. The
/// operator text (the migrate hint) goes to the log only, with the key id
/// prefix, never the full id or the secret.
pub(crate) fn legacy_refused(access_key_id: &str) -> DynamoDbError {
    tracing::warn!(
        "access key {}***: secret stored in a legacy form and refused; run `migrate --yes` \
         (or set {} temporarily)",
        key_prefix(access_key_id),
        crate::conn::ALLOW_LEGACY_ACCESS_KEYS
    );
    DynamoDbError::UnrecognizedClientException(
        "The security token included in the request is invalid.".to_string(),
    )
}

/// Look up an AssumeRole session credential by its ASIA key id.
///
/// The session secret was AES-256-GCM-encrypted by the server before storage
/// (AAD = the access key id); the auth layer needs it back in plaintext, and
/// compares the caller's session token against the stored one — which is what
/// makes a spoofed token fail even with a valid key id and secret.
async fn lookup_session(
    conn: &CouchbaseConn,
    access_key_id: &str,
    keys: Option<&extenddb_storage::secret_keys::SecretKeys>,
) -> Result<Option<StoredCredential>, DynamoDbError> {
    use base64::Engine as _;
    let internal =
        |_: &str| DynamoDbError::InternalServerError("Internal error during authentication".into());
    let key = key_prefix(access_key_id);

    // KV point read, not N1QL, so authN does not depend on the query service (#88).
    // A deployment that never ran AssumeRole has no `sessions` collection; kv_get
    // maps that (CollectionNotFound) to `None` — "unknown key", not an outage.
    let doc = conn
        .kv_get_auth(crate::conn::CATALOG_SCOPE, "sessions", access_key_id)
        .await
        .map_err(|e| {
            tracing::error!("session lookup failed for {key}***: {e}");
            internal("")
        })?;
    let Some(doc) = doc else {
        // #83: log the miss (prefix only).
        tracing::warn!(
            "auth: unknown session key id {}***",
            key_prefix(access_key_id)
        );
        return Ok(None);
    };

    let s = |name: &str| {
        doc.get(name)
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string()
    };

    let expires_ts = doc
        .get("expires_at")
        .and_then(|v| v.as_f64())
        .unwrap_or(0.0);
    let expires = time::OffsetDateTime::from_unix_timestamp(expires_ts as i64).map_err(|e| {
        tracing::error!("session expiry parse: {e}");
        internal("")
    })?;
    if expires < time::OffsetDateTime::now_utc() {
        tracing::warn!(
            "auth: expired session key id {}***",
            key_prefix(access_key_id)
        );
        return Err(DynamoDbError::ExpiredTokenException(
            "The security token included in the request is expired".to_string(),
        ));
    }

    let secret_key = {
        let sealed = base64::engine::general_purpose::STANDARD
            .decode(s("secret_b64"))
            .map_err(|e| {
                tracing::error!("session secret decode: {e}");
                internal("")
            })?;
        let (account, role, session_name) = (s("account_id"), s("role_name"), s("session_name"));
        let row = extenddb_storage::secret_keys::SecretRow::session(
            access_key_id,
            &account,
            &role,
            &session_name,
            expires_ts as i64,
        );
        let keys = keys.ok_or_else(|| {
            tracing::error!("session lookup: the store was opened without an encryption key");
            internal("")
        })?;
        keys.decrypt(&row, &sealed)
            .map(|z| z.to_string())
            .map_err(|e| {
                tracing::error!("session secret decrypt for {key}***: {e}");
                internal("")
            })?
    };

    Ok(Some(StoredCredential {
        secret_key,
        account_id: s("account_id"),
        principal_name: s("role_name"),
        session_name: Some(s("session_name")),
        is_session: true,
        session_token: Some(s("session_token")),
        is_active: true,
        expires_at: Some(expires),
    }))
}

/// An access key's secret opened with the shared key holder, which binds it the
/// way its mode does (the catalog key: the key id; a ring's data key: the row).
fn access_key_secret_main(
    keys: Option<&extenddb_storage::secret_keys::SecretKeys>,
    access_key_id: &str,
    doc: &serde_json::Value,
) -> Result<String, DynamoDbError> {
    use base64::Engine as _;
    let internal =
        || DynamoDbError::InternalServerError("Internal error during authentication".into());
    let text = |name: &str| doc.get(name).and_then(|v| v.as_str()).unwrap_or_default();
    let prefix = key_prefix(access_key_id);
    let Some(keys) = keys else {
        tracing::error!("access key {prefix}***: the store was opened without an encryption key");
        return Err(internal());
    };
    let Some(sealed) = doc
        .get("secret_enc")
        .and_then(|v| v.as_str())
        .and_then(|b| base64::engine::general_purpose::STANDARD.decode(b).ok())
    else {
        // A document in a form this release no longer reads (plaintext or an
        // older ciphertext): migration 1 re-encrypts it.
        return Err(legacy_refused(access_key_id));
    };
    let row = extenddb_storage::secret_keys::SecretRow::access_key(
        access_key_id,
        text("account_id"),
        text("principal_name"),
    );
    keys.decrypt(&row, &sealed)
        .map(|z| z.to_string())
        .map_err(|e| {
            tracing::error!("access key secret decrypt for {prefix}***: {e}");
            internal()
        })
}

#[cfg(test)]
mod tests {
    use super::{key_prefix, legacy_refused, lookup_failure};
    use extenddb_core::error::DynamoDbError;

    #[test]
    fn a_refused_legacy_key_is_a_4xx_auth_error_with_dynamodbs_message() {
        let e = legacy_refused("AKIADEMO00000000DEMO");
        assert!(
            matches!(
                e,
                extenddb_core::error::DynamoDbError::UnrecognizedClientException(_)
            ),
            "{e:?}"
        );
        assert_eq!(e.status_code(), 400);
        let m = e.to_string();
        assert_eq!(m, "The security token included in the request is invalid.");
        assert!(
            !m.contains("migrate") && !m.contains("EXTENDDB_") && !m.contains("legacy"),
            "operator text must stay out of the answer: {m}"
        );
    }

    #[test]
    fn no_log_line_formats_the_full_access_key_id() {
        // The file's rule (#83): log `key_prefix(id)`, never the id. A `{access_key_id}`
        // placeholder outside this test module would print the whole id.
        let placeholder = ["{access_key", "_id}"].concat();
        for (name, src) in [
            ("credentials.rs", include_str!("credentials.rs")),
            ("authn.rs", include_str!("authn.rs")),
        ] {
            let production = &src[..src.find("#[cfg(test)]").unwrap_or(src.len())];
            assert!(
                !production.contains(&placeholder),
                "{name} formats the full access key id"
            );
        }
    }

    #[test]
    fn a_failed_key_lookup_answers_a_fixed_string_with_no_storage_text() {
        // CB-82: the caller is unauthenticated; the storage error carries node
        // addresses and statement text and must not reach it.
        let e = extenddb_storage::error::StorageError::Internal(
            "kv get failed on 10.1.2.3:11210 for catalog.access_keys/AKIADEMO00000000DEMO".into(),
        );
        match lookup_failure(&e, "AKIADEMO00000000DEMO") {
            DynamoDbError::InternalServerError(m) => {
                assert_eq!(m, "Internal error during authentication");
                assert!(!m.contains("10.1.2.3") && !m.contains("AKIADEMO"));
            }
            other => panic!("expected InternalServerError, got {other:?}"),
        }
    }

    /// Only the authentication reads may use a replica; pin the sources.
    #[test]
    fn the_authentication_reads_use_the_replica_capable_get() {
        let creds = include_str!("credentials.rs");
        assert!(creds.contains(".kv_get_auth_doc(crate::conn::CATALOG_SCOPE, \"access_keys\""));
        assert!(creds.contains(".kv_get_auth(crate::conn::CATALOG_SCOPE, \"sessions\""));
        assert!(include_str!("authn.rs").contains(".kv_get_auth(CATALOG_SCOPE, collection, key)"));
        assert!(
            include_str!("catalog.rs")
                .contains(".kv_get_auth(crate::conn::CATALOG_SCOPE, \"policies\", key)")
        );
    }

    #[test]
    fn key_prefix_is_bounded_and_never_the_full_id() {
        // Full AKIA/ASIA ids are 20 chars; we log at most the leading 8.
        assert_eq!(key_prefix("AKIADEMO00000000DEMO"), "AKIADEMO");
        assert_eq!(key_prefix("ASIAABCDEFGH12345678"), "ASIAABCD");
        assert!(key_prefix("AKIADEMO00000000DEMO").len() <= 8);
        assert!(!key_prefix("AKIADEMO00000000DEMO").contains("DEMO0"));
        // Shorter-than-8 and empty ids don't panic.
        assert_eq!(key_prefix("short"), "short");
        assert_eq!(key_prefix(""), "");
    }
}

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Authentication and authorization for extenddb.
//!
//! Defines the `AuthProvider` trait for pluggable auth backends. Ships with
//! `BuiltinAuthProvider` (full `SigV4` verification over the signing-key
//! cache of a local credential store), the locked key store (`secmem`) and
//! the rule for a file that holds a secret (`secret_file`).

pub mod cache_registry;
pub mod credential_cache;
pub mod policy;
pub mod secmem;
pub mod secret_file;
pub mod sigv4;

pub use cache_registry::{AuthCacheRegistry, AuthzCacheInvalidator, TableKeyInfoCacheInvalidator};
pub use credential_cache::{CachedCredential, CachedCredentialStore, ResolvedCredential};

use extenddb_core::error::DynamoDbError;
use http::HeaderMap;
use zeroize::{Zeroize, ZeroizeOnDrop};

/// Auth provider trait: pluggable authentication.
///
/// `BuiltinAuthProvider` performs `SigV4` verification.
/// Fix #11: Accept `&HeaderMap` directly to avoid per-request `HashMap` allocation.
#[async_trait::async_trait]
pub trait AuthProvider: Send + Sync {
    async fn authenticate(
        &self,
        headers: &HeaderMap,
        body: &[u8],
    ) -> Result<AuthIdentity, DynamoDbError>;
}

/// The resolved identity after successful authentication.
#[derive(Debug, Clone)]
pub enum AuthIdentity {
    /// Authenticated IAM user via long-lived access key (AKIA*).
    User {
        account_id: String,
        user_name: String,
    },
    /// Authenticated role session via temporary credentials (ASIA*).
    RoleSession {
        account_id: String,
        role_name: String,
        session_name: String,
        /// The access key ID the request was signed with. A role can hold
        /// several sessions with one session name, and this key is what
        /// identifies the session: authorization reads the session's policy,
        /// tags and issue time by it.
        access_key_id: String,
    },
}

/// A stored credential retrieved from the database.
///
/// Implemented by the server crate to bridge the auth crate (no DB dependency)
/// with the storage layer. The `secret_key` and `session_token` fields are
/// zeroed from memory on drop to limit exposure of sensitive material.
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct StoredCredential {
    /// The plaintext secret access key (already decrypted).
    pub secret_key: String,
    /// The account ID that owns this credential.
    #[zeroize(skip)]
    pub account_id: String,
    /// The user name (for AKIA* keys) or role name (for ASIA* session keys).
    #[zeroize(skip)]
    pub principal_name: String,
    /// For session credentials: the session name.
    #[zeroize(skip)]
    pub session_name: Option<String>,
    /// Whether this is a session credential (ASIA*).
    #[zeroize(skip)]
    pub is_session: bool,
    /// For session credentials: the session token value for validation.
    pub session_token: Option<String>,
    /// Whether the credential is active. Inactive keys are returned from
    /// storage so the auth layer can produce the correct error response.
    #[zeroize(skip)]
    pub is_active: bool,
    /// For session credentials: the absolute expiry time. Long-lived AKIA*
    /// credentials set this to `None`. Auth checks this on every cache hit
    /// so cached sessions don't outlive their `expires_at` window — the
    /// storage layer's expiry check only fires on the cache-miss path.
    #[zeroize(skip)]
    pub expires_at: Option<time::OffsetDateTime>,
}

/// Trait for looking up credentials from storage.
///
/// The auth crate defines this trait; the server crate implements it with
/// database access. This keeps the auth crate free of storage dependencies.
#[async_trait::async_trait]
pub trait CredentialStore: Send + Sync {
    /// Look up a credential by access key ID.
    ///
    /// Returns `Ok(None)` if the key doesn't exist.
    /// Returns `Ok(Some(...))` with the decrypted credential on success.
    /// Returns `Err(...)` on database or decryption errors.
    ///
    /// Inactive keys are returned as `Ok(Some(...))` with `is_active = false`.
    /// The auth layer decides the error response.
    async fn lookup_credential(
        &self,
        access_key_id: &str,
    ) -> Result<Option<StoredCredential>, DynamoDbError>;
}

/// `SigV4` auth provider over the signing-key cache.
///
/// Parses the `Authorization` header, validates the request timestamp, checks
/// the credential scope, looks the access key up in the cache and verifies the
/// `SigV4` signature under the cached signing key, in that order (the
/// service's order). Handles both long-lived (AKIA*) and temporary (ASIA* +
/// X-Amz-Security-Token) credentials. The credential scope must name the
/// cache's region, which is this server's region.
pub struct BuiltinAuthProvider {
    credentials: CachedCredentialStore,
    ignore_clock_skew: bool,
}

impl BuiltinAuthProvider {
    /// Create a new `BuiltinAuthProvider` over `credentials`. A request whose
    /// credential scope names a region other than the cache's is rejected, as
    /// the service rejects a scope for a region other than the endpoint's.
    #[must_use]
    pub fn new(credentials: CachedCredentialStore) -> Self {
        Self {
            credentials,
            ignore_clock_skew: false,
        }
    }

    /// Skip the ±15 minute `X-Amz-Date` check; the signature is still verified.
    /// A captured request can then be replayed at any time: dev-mode only.
    #[must_use]
    pub fn with_ignore_clock_skew(mut self, ignore_clock_skew: bool) -> Self {
        self.ignore_clock_skew = ignore_clock_skew;
        self
    }
}

#[async_trait::async_trait]
impl AuthProvider for BuiltinAuthProvider {
    async fn authenticate(
        &self,
        headers: &HeaderMap,
        body: &[u8],
    ) -> Result<AuthIdentity, DynamoDbError> {
        // Extract Authorization header. An absent header reads as an empty
        // value, which the parse answers as a request with no header.
        let auth_header = headers
            .get("authorization")
            .map_or(&b""[..], |value| value.as_bytes());

        // Parse Authorization header. Measured 2026-12-02 and 2026-12-03:
        // DynamoDB reads the parts by position on these operations when the
        // body is a valid request for the operation, and by key otherwise and
        // on the other operations. The body is not checked here, so these
        // operations read the parts by position whatever the body holds (see
        // docs/differences-from-dynamodb.md).
        let by_position = sigv4::parse::reads_parts_by_position(headers);
        let has_date = headers.contains_key("x-amz-date") || headers.contains_key("date");
        let parsed = sigv4::parse::parse_authorization(auth_header, has_date, by_position)?;

        // The service checks the request timestamp, then the credential
        // scope, then looks the key up (measured 2026-10-23: an unknown key
        // with a stale date answers the timestamp error, an unknown key with
        // a wrong region answers the scope message, an unknown key with a
        // scope date of the previous day answers the scope date message, and
        // a stale date with a wrong region answers the timestamp error).
        // Neither check reads the stored credential, so running them first
        // leaves the S-5 timing argument below unchanged.
        //
        // Validate timestamp (within 15 minutes). The X-Amz-Date value it
        // returns is what the scope date is compared against.
        let timestamp = sigv4::verify::validate_timestamp(headers, self.ignore_clock_skew)?;

        // The credential scope must name this server's region, the dynamodb
        // service and the date of X-Amz-Date; the service reports every
        // complaint in one message when more than one is wrong.
        sigv4::verify::check_scope(&parsed, self.credentials.region(), &timestamp)?;

        // A session key that presents no token gets UnrecognizedClientException
        // whether or not the session has expired: the service answers
        // ExpiredTokenException only when a token is presented (measured
        // 2026-12-19, see #2586). An empty or whitespace-only token header is
        // not a token either (measured 2026-12-28, #2586): the service answers
        // the no-period invalid-token message, like the unexpired path does
        // for a token that does not match. The lookup answers
        // ExpiredTokenException for an expired session, so these requests are
        // turned into the invalid-token answer here.
        let resolved = match self
            .credentials
            .lookup(&parsed.access_key_id, &parsed.date)
            .await
        {
            Ok(Some(resolved)) => resolved,
            Ok(None) => {
                return Err(DynamoDbError::UnrecognizedClientException(
                    "The security token included in the request is invalid.".to_owned(),
                ));
            }
            Err(DynamoDbError::ExpiredTokenException(msg)) => {
                let presented_any = headers.contains_key("x-amz-security-token");
                let presented_value = headers
                    .get("x-amz-security-token")
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|token| !token.trim().is_empty());
                if !presented_any {
                    return Err(DynamoDbError::UnrecognizedClientException(
                        "The security token included in the request is invalid.".to_owned(),
                    ));
                }
                if !presented_value {
                    return Err(DynamoDbError::UnrecognizedClientException(
                        "The security token included in the request is invalid".to_owned(),
                    ));
                }
                return Err(DynamoDbError::ExpiredTokenException(msg));
            }
            Err(error) => return Err(error),
        };
        let credential = resolved.credential();

        // S-5: Track inactive status but do NOT return early. Continue through
        // signature verification to ensure constant-time failure paths: no
        // timing difference between inactive, invalid, and absent keys.
        let is_inactive = !credential.is_active;

        // Session tokens. For a session credential the presented token must
        // match the stored one. For a long-term key no token may be presented:
        // the service validates any presented token and a long-term key has
        // none, so the request fails as an invalid token.
        // CB-12: Session expiration is enforced at the credential store layer (fail-closed).
        // Expired sessions are never returned: the storage layer returns
        // ExpiredTokenException on the cache-miss path, and CachedCredentialStore
        // re-validates `expires_at` on every cache hit before returning so cached
        // entries cannot survive past their issued lifetime.
        // S-5: Compare the token's hash in constant time and defer the
        // rejection until after signature verification, so neither the token's
        // byte contents nor its presence changes the failure-path timing.
        // A header value that is not visible ASCII cannot be compared with
        // the stored token, and it is still a token the client presented, so
        // presence is read from the header map and the value from its text.
        let token_header_present = headers.contains_key("x-amz-security-token");
        let presented_token = headers
            .get("x-amz-security-token")
            .and_then(|v| v.to_str().ok());
        let session_token_ok = if credential.is_session {
            credential.session_token_matches(presented_token.unwrap_or(""))
        } else {
            !token_header_present
        };

        // Verify the SigV4 signature, always, even for inactive keys (S-5).
        sigv4::verify::verify_signature(
            &parsed,
            resolved.signing_key(),
            "POST", // DynamoDB is always POST
            "/",    // DynamoDB is always /
            "",     // DynamoDB has no query string
            headers,
            body,
        )?;

        // S-5: Reject inactive keys or a mismatched session token only after
        // full signature verification, to prevent timing side-channels.
        // The service's message for a presented token that does not resolve
        // has no trailing period; its message for an unknown key or a missing
        // token does (both measured 2026-09-16).
        if is_inactive || (credential.is_session && presented_token.is_none()) {
            return Err(DynamoDbError::UnrecognizedClientException(
                "The security token included in the request is invalid.".to_owned(),
            ));
        }
        if !session_token_ok {
            return Err(DynamoDbError::UnrecognizedClientException(
                "The security token included in the request is invalid".to_owned(),
            ));
        }

        // Build identity from the cached fields.
        if credential.is_session {
            Ok(AuthIdentity::RoleSession {
                account_id: credential.account_id.clone(),
                role_name: credential.principal_name.clone(),
                session_name: credential.session_name.clone().unwrap_or_default(),
                access_key_id: parsed.access_key_id.clone(),
            })
        } else {
            Ok(AuthIdentity::User {
                account_id: credential.account_id.clone(),
                user_name: credential.principal_name.clone(),
            })
        }
    }
}

#[cfg(test)]
mod scope_tests;
#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests;

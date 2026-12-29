// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `BuiltinAuthProvider::authenticate`.

use super::*;
use http::{HeaderMap, HeaderValue};

/// In-memory credential store for unit tests.
pub(super) struct MockCredentialStore {
    /// `Some(credential)` for found credentials, `None` for not found.
    pub(super) credential: Option<StoredCredential>,
    /// If set, `lookup_credential` returns this error instead.
    pub(super) error: Option<&'static str>,
}

#[async_trait::async_trait]
impl CredentialStore for MockCredentialStore {
    async fn lookup_credential(
        &self,
        _access_key_id: &str,
    ) -> Result<Option<StoredCredential>, DynamoDbError> {
        if let Some(msg) = self.error {
            return Err(DynamoDbError::ExpiredTokenException(msg.to_owned()));
        }
        Ok(self.credential.clone())
    }
}

pub(super) fn make_headers_with_auth(access_key: &str, token: Option<&str>) -> HeaderMap {
    let mut headers = HeaderMap::new();
    // Use current time for the date to pass timestamp validation.
    let now = time::OffsetDateTime::now_utc();
    let date_str = format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        now.year(),
        now.month() as u8,
        now.day(),
        now.hour(),
        now.minute(),
        now.second(),
    );
    let date_short = &date_str[..8];
    // Signature is fake — these tests exercise error paths (expired token,
    // unknown key) that trigger before signature verification in
    // authenticate().
    let auth = format!(
        "AWS4-HMAC-SHA256 Credential={}/{}/us-east-1/dynamodb/aws4_request, \
         SignedHeaders=content-type;host;x-amz-date;x-amz-target, \
         Signature=0000000000000000000000000000000000000000000000000000000000000000",
        access_key, date_short
    );
    headers.insert("authorization", HeaderValue::from_str(&auth).unwrap());
    headers.insert("x-amz-date", HeaderValue::from_str(&date_str).unwrap());
    headers.insert("host", HeaderValue::from_static("localhost:18443"));
    headers.insert(
        "content-type",
        HeaderValue::from_static("application/x-amz-json-1.0"),
    );
    headers.insert(
        "x-amz-target",
        HeaderValue::from_static("DynamoDB_20120810.ListTables"),
    );
    if let Some(t) = token {
        headers.insert("x-amz-security-token", HeaderValue::from_str(t).unwrap());
    }
    headers
}

#[tokio::test]
async fn expired_session_returns_expired_token_exception() {
    // CB-12: The credential store returns ExpiredTokenException directly
    // for expired sessions (fail-closed). The auth layer propagates it.
    let store = MockCredentialStore {
        credential: None,
        error: Some("The security token included in the request is expired"),
    };
    let provider = provider_over(store);
    let headers = make_headers_with_auth("ASIAEXTENDDB00000000", Some("test-token-value"));

    let result = provider.authenticate(&headers, b"{}").await;
    match result {
        Err(DynamoDbError::ExpiredTokenException(msg)) => {
            assert!(
                msg.contains("expired"),
                "Expected 'expired' in message: {msg}"
            );
        }
        other => panic!("Expected ExpiredTokenException, got: {other:?}"),
    }
}

/// Measured 2026-12-19: a session key sent without X-Amz-Security-Token gets
/// UnrecognizedClientException from the service even after the session has
/// expired; ExpiredTokenException is the answer only when a token is
/// presented.
#[tokio::test]
async fn expired_session_without_token_returns_unrecognized_client() {
    let store = MockCredentialStore {
        credential: None,
        error: Some("The security token included in the request is expired"),
    };
    let provider = provider_over(store);
    let headers = make_headers_with_auth("ASIAEXTENDDB00000000", None);

    let result = provider.authenticate(&headers, b"{}").await;
    match result {
        Err(DynamoDbError::UnrecognizedClientException(msg)) => {
            assert_eq!(
                msg,
                "The security token included in the request is invalid."
            );
        }
        other => panic!("Expected UnrecognizedClientException, got: {other:?}"),
    }
}

/// Measured 2026-12-28: an empty token header is not a token. An expired
/// session that sends `X-Amz-Security-Token:` with an empty value gets the
/// no-period invalid-token message, as the unexpired path does, not
/// ExpiredTokenException.
#[tokio::test]
async fn expired_session_with_empty_token_header_returns_unrecognized_client() {
    for token in ["", " "] {
        let store = MockCredentialStore {
            credential: None,
            error: Some("The security token included in the request is expired"),
        };
        let provider = provider_over(store);
        let headers = signed_headers("ASIAEXTENDDB00000000", "us-east-1", Some(token), b"{}");

        let result = provider.authenticate(&headers, b"{}").await;
        match result {
            Err(DynamoDbError::UnrecognizedClientException(msg)) => {
                assert_eq!(
                    msg, "The security token included in the request is invalid",
                    "token {token:?}"
                );
            }
            other => {
                panic!("token {token:?}: Expected UnrecognizedClientException, got: {other:?}")
            }
        }
    }
}

/// A non-empty token header that is not visible ASCII is still a presented
/// token: an expired session gets ExpiredTokenException, not the no-token
/// answer. The byte check on the header value keeps that distinction.
#[tokio::test]
async fn expired_session_with_non_ascii_token_header_returns_expired_token_exception() {
    let store = MockCredentialStore {
        credential: None,
        error: Some("The security token included in the request is expired"),
    };
    let provider = provider_over(store);
    let mut headers = signed_headers("ASIAEXTENDDB00000000", "us-east-1", None, b"{}");
    headers.insert(
        "x-amz-security-token",
        HeaderValue::from_bytes(b"tok\xe9").expect("a header value with a byte above 0x7f"),
    );
    assert!(
        headers["x-amz-security-token"].to_str().is_err(),
        "the test header must not be readable as a string"
    );

    match provider.authenticate(&headers, b"{}").await {
        Err(DynamoDbError::ExpiredTokenException(msg)) => {
            assert!(
                msg.contains("expired"),
                "Expected 'expired' in message: {msg}"
            );
        }
        other => panic!("Expected ExpiredTokenException, got: {other:?}"),
    }
}

/// The cache-hit expiry check gives the same answer for an empty header.
#[tokio::test]
async fn expired_cached_session_with_empty_token_header_returns_unrecognized_client() {
    for token in ["", " "] {
        let mut session = credential(true);
        session.expires_at = Some(time::OffsetDateTime::now_utc() - time::Duration::minutes(1));
        let provider = provider_over(MockCredentialStore {
            credential: Some(session),
            error: None,
        });
        let headers = signed_headers("ASIAEXTENDDB00000000", "us-east-1", Some(token), b"{}");

        let result = provider.authenticate(&headers, b"{}").await;
        match result {
            Err(DynamoDbError::UnrecognizedClientException(msg)) => {
                assert_eq!(
                    msg, "The security token included in the request is invalid",
                    "token {token:?}"
                );
            }
            other => {
                panic!("token {token:?}: Expected UnrecognizedClientException, got: {other:?}")
            }
        }
    }
}

/// The cache-hit expiry check also keeps ExpiredTokenException for a
/// non-empty token header that is not visible ASCII.
#[tokio::test]
async fn expired_cached_session_with_non_ascii_token_header_returns_expired_token_exception() {
    let mut session = credential(true);
    session.expires_at = Some(time::OffsetDateTime::now_utc() - time::Duration::minutes(1));
    let provider = provider_over(MockCredentialStore {
        credential: Some(session),
        error: None,
    });
    let mut headers = signed_headers("ASIAEXTENDDB00000000", "us-east-1", None, b"{}");
    headers.insert(
        "x-amz-security-token",
        HeaderValue::from_bytes(b"tok\xe9").expect("a header value with a byte above 0x7f"),
    );
    assert!(
        headers["x-amz-security-token"].to_str().is_err(),
        "the test header must not be readable as a string"
    );

    match provider.authenticate(&headers, b"{}").await {
        Err(DynamoDbError::ExpiredTokenException(msg)) => {
            assert!(
                msg.contains("expired"),
                "Expected 'expired' in message: {msg}"
            );
        }
        other => panic!("Expected ExpiredTokenException, got: {other:?}"),
    }
}

/// The same answer comes from the cache-hit expiry check: a session whose
/// `expires_at` has passed answers UnrecognizedClientException to a request
/// that carries no token header.
#[tokio::test]
async fn expired_cached_session_without_token_returns_unrecognized_client() {
    let mut session = credential(true);
    session.expires_at = Some(time::OffsetDateTime::now_utc() - time::Duration::minutes(1));
    let provider = provider_over(MockCredentialStore {
        credential: Some(session),
        error: None,
    });
    let headers = signed_headers("ASIAEXTENDDB00000000", "us-east-1", None, b"{}");

    let result = provider.authenticate(&headers, b"{}").await;
    match result {
        Err(DynamoDbError::UnrecognizedClientException(msg)) => {
            assert_eq!(
                msg,
                "The security token included in the request is invalid."
            );
        }
        other => panic!("Expected UnrecognizedClientException, got: {other:?}"),
    }
}

#[tokio::test]
async fn nonexistent_key_returns_unrecognized_client() {
    let store = MockCredentialStore {
        credential: None,
        error: None,
    };
    let provider = provider_over(store);
    let headers = make_headers_with_auth("AKIAXXXXXXXXXXXXXXXX", None);

    let result = provider.authenticate(&headers, b"{}").await;
    match result {
        Err(DynamoDbError::UnrecognizedClientException(msg)) => {
            assert!(
                msg.contains("invalid"),
                "Expected 'invalid' in message: {msg}"
            );
        }
        other => panic!("Expected UnrecognizedClientException, got: {other:?}"),
    }
}

pub(super) const SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";

pub(super) fn credential(is_session: bool) -> StoredCredential {
    StoredCredential {
        secret_key: SECRET.to_owned(),
        account_id: "123456789012".to_owned(),
        principal_name: "alice".to_owned(),
        session_name: is_session.then(|| "sess".to_owned()),
        is_session,
        session_token: is_session.then(|| "stored-token".to_owned()),
        is_active: true,
        expires_at: None,
    }
}

/// Headers for a request correctly signed by a client whose credential
/// scope names `region`. `token`, when present, is sent and signed.
pub(super) fn signed_headers(
    access_key: &str,
    region: &str,
    token: Option<&str>,
    body: &[u8],
) -> HeaderMap {
    let headers = make_headers_with_auth(access_key, token);
    sign(headers, access_key, region, token, body, SECRET)
}

/// Add an `Authorization` header signed with `secret`.
fn sign(
    mut headers: HeaderMap,
    access_key: &str,
    region: &str,
    token: Option<&str>,
    body: &[u8],
    secret: &str,
) -> HeaderMap {
    headers.remove("authorization");
    let date_str = headers["x-amz-date"].to_str().unwrap().to_owned();
    let date_short = date_str[..8].to_owned();
    let mut names = vec!["content-type", "host", "x-amz-date", "x-amz-target"];
    if token.is_some() {
        names.push("x-amz-security-token");
    }
    let signed = names.join(";");
    let creq = sigv4::canonical::canonical_request("POST", "/", "", &headers, &signed, body);
    let scope = format!("{date_short}/{region}/dynamodb/aws4_request");
    let sts = sigv4::canonical::string_to_sign(&date_str, &scope, &creq);
    let key = sigv4::signing_key::derive_signing_key(secret, &date_short, region, "dynamodb");
    let sig = sigv4::signing_key::compute_signature(&key, &sts);
    let auth = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed}, Signature={sig}"
    );
    headers.insert("authorization", HeaderValue::from_str(&auth).unwrap());
    headers
}

pub(super) fn provider(is_session: bool) -> BuiltinAuthProvider {
    provider_over(MockCredentialStore {
        credential: Some(credential(is_session)),
        error: None,
    })
}

/// A provider for a server in `us-east-1` whose credential cache passes every
/// lookup through to `store`.
pub(super) fn provider_over(store: MockCredentialStore) -> BuiltinAuthProvider {
    BuiltinAuthProvider::new(CachedCredentialStore::pass_through(
        store,
        extenddb_cache::SwrCacheConfig::default(),
        "us-east-1",
        1,
    ))
}

#[tokio::test]
async fn correctly_signed_long_term_key_authenticates() {
    let headers = signed_headers("AKIAEXTENDDB00000000", "us-east-1", None, b"{}");
    let id = provider(false).authenticate(&headers, b"{}").await.unwrap();
    assert!(matches!(id, AuthIdentity::User { .. }));
}

/// Measured 2026-09-16: a scope for another region is refused with this
/// exact message; the region is not named and the message ends with a space.
#[tokio::test]
async fn scope_for_another_region_is_rejected() {
    let headers = signed_headers("AKIAEXTENDDB00000000", "us-west-2", None, b"{}");
    match provider(false).authenticate(&headers, b"{}").await {
        Err(DynamoDbError::InvalidSignatureException(msg)) => {
            assert_eq!(msg, "Credential should be scoped to a valid region. ");
        }
        other => panic!("Expected InvalidSignatureException, got: {other:?}"),
    }
}

/// A long-term key has no session token; presenting one is an invalid token.
#[tokio::test]
async fn session_token_with_a_long_term_key_is_rejected() {
    let headers = signed_headers(
        "AKIAEXTENDDB00000000",
        "us-east-1",
        Some("any-token"),
        b"{}",
    );
    match provider(false).authenticate(&headers, b"{}").await {
        Err(DynamoDbError::UnrecognizedClientException(msg)) => {
            assert_eq!(msg, "The security token included in the request is invalid");
        }
        other => panic!("Expected UnrecognizedClientException, got: {other:?}"),
    }
}

#[tokio::test]
async fn session_key_with_matching_token_authenticates() {
    let headers = signed_headers(
        "ASIAEXTENDDB00000000",
        "us-east-1",
        Some("stored-token"),
        b"{}",
    );
    let id = provider(true).authenticate(&headers, b"{}").await.unwrap();
    // The identity names the session by the key the request was signed with,
    // which authorization reads the session's data by.
    match id {
        AuthIdentity::RoleSession { access_key_id, .. } => {
            assert_eq!(access_key_id, "ASIAEXTENDDB00000000");
        }
        other @ AuthIdentity::User { .. } => panic!("Expected a role session, got: {other:?}"),
    }
}

/// Measured 2026-09-16: a presented token that does not resolve has no
/// trailing period; a missing token does.
#[tokio::test]
async fn session_key_token_messages_match_the_service() {
    let wrong = signed_headers("ASIAEXTENDDB00000000", "us-east-1", Some("bogus"), b"{}");
    match provider(true).authenticate(&wrong, b"{}").await {
        Err(DynamoDbError::UnrecognizedClientException(msg)) => {
            assert_eq!(msg, "The security token included in the request is invalid");
        }
        other => panic!("Expected UnrecognizedClientException, got: {other:?}"),
    }
    let missing = signed_headers("ASIAEXTENDDB00000000", "us-east-1", None, b"{}");
    match provider(true).authenticate(&missing, b"{}").await {
        Err(DynamoDbError::UnrecognizedClientException(msg)) => {
            assert_eq!(
                msg,
                "The security token included in the request is invalid."
            );
        }
        other => panic!("Expected UnrecognizedClientException, got: {other:?}"),
    }
}

/// The scope region is compared byte for byte: region names are lowercase
/// and the service does not fold case either.
#[tokio::test]
async fn scope_region_comparison_is_exact() {
    for other in ["US-EAST-1", ""] {
        let headers = signed_headers("AKIAEXTENDDB00000000", other, None, b"{}");
        match provider(false).authenticate(&headers, b"{}").await {
            Err(DynamoDbError::InvalidSignatureException(msg)) => {
                assert_eq!(
                    msg, "Credential should be scoped to a valid region. ",
                    "{other:?}"
                );
            }
            other_result => {
                panic!("{other:?}: expected InvalidSignatureException, got {other_result:?}")
            }
        }
    }
}

/// An empty token header on a long-term key is a presented token, and is
/// rejected like any other; only an absent header passes.
#[tokio::test]
async fn empty_session_token_header_with_a_long_term_key_is_rejected() {
    let headers = signed_headers("AKIAEXTENDDB00000000", "us-east-1", Some(""), b"{}");
    match provider(false).authenticate(&headers, b"{}").await {
        Err(DynamoDbError::UnrecognizedClientException(msg)) => {
            assert_eq!(msg, "The security token included in the request is invalid");
        }
        other => panic!("Expected UnrecognizedClientException, got: {other:?}"),
    }
}

/// A token header whose value is not visible ASCII is a presented token
/// too. It cannot be compared with a stored token, and for a long-term key
/// the rule is that only an absent header passes, so the request is
/// rejected rather than served as an unauthenticated-token request.
#[tokio::test]
async fn non_ascii_session_token_header_with_a_long_term_key_is_rejected() {
    // Signed without a token, then the header is added unsigned: SigV4
    // covers the signed headers only, so the signature stays valid.
    let mut headers = signed_headers("AKIAEXTENDDB00000000", "us-east-1", None, b"{}");
    headers.insert(
        "x-amz-security-token",
        HeaderValue::from_bytes(&[0xc3, 0xa9]).expect("a header value with a byte above 0x7f"),
    );
    assert!(
        headers["x-amz-security-token"].to_str().is_err(),
        "the test header must not be readable as a string"
    );
    match provider(false).authenticate(&headers, b"{}").await {
        Err(DynamoDbError::UnrecognizedClientException(msg)) => {
            assert_eq!(msg, "The security token included in the request is invalid");
        }
        other => panic!("Expected UnrecognizedClientException, got: {other:?}"),
    }
}

/// Measured 2026-12-02 and 2026-12-03: with a body that is a valid request,
/// DynamoDB reads the parts of the header by position on the item operations
/// and by key on the others. Each row sends such a body. ExtendDB does not
/// check the body (see docs/differences-from-dynamodb.md).
#[tokio::test]
async fn the_item_operations_read_the_parts_by_position() {
    let base = make_headers_with_auth("AKIAEXTENDDB00000000", None);
    let auth = base["authorization"].to_str().unwrap().to_owned();
    let first = auth.replacen(' ', " garbage, ", 1);
    let last = format!("{auth}, garbage");
    let eq = "Invalid key=value pair (missing equal-sign)";
    let put: &[u8] = br#"{"TableName":"t","Item":{"pk":{"S":"x"}}}"#;
    let list: &[u8] = b"{}";
    let rows = [
        (
            "PutItem",
            put,
            &first,
            "Authorization header requires 'Credential' parameter",
        ),
        ("ListTables", list, &first, eq),
        (
            "PutItem",
            put,
            &last,
            "The request signature we calculated does not match",
        ),
        ("ListTables", list, &last, eq),
    ];
    for (operation, body, value, want) in rows {
        let mut headers = base.clone();
        let target = format!("DynamoDB_20120810.{operation}");
        headers.insert("x-amz-target", HeaderValue::from_str(&target).unwrap());
        headers.insert("authorization", HeaderValue::from_str(value).unwrap());
        let err = provider(false)
            .authenticate(&headers, body)
            .await
            .unwrap_err();
        assert!(
            err.message().starts_with(want),
            "{operation} {value}: {err:?}"
        );
    }
}

/// Headers for a request dated 2021-01-01, signed with `secret`.
fn stale_headers(secret: &str) -> HeaderMap {
    let mut headers = make_headers_with_auth("AKIAEXTENDDB00000000", None);
    headers.insert("x-amz-date", HeaderValue::from_static("20210101T000000Z"));
    sign(
        headers,
        "AKIAEXTENDDB00000000",
        "us-east-1",
        None,
        b"{}",
        secret,
    )
}

#[tokio::test]
async fn a_stale_date_is_refused_by_default() {
    let result = provider(false)
        .authenticate(&stale_headers(SECRET), b"{}")
        .await;
    assert!(
        matches!(result, Err(DynamoDbError::UnrecognizedClientException(ref m)) if m.starts_with("Signature expired")),
        "{result:?}"
    );
}

#[tokio::test]
async fn a_stale_date_is_served_when_clock_skew_is_ignored() {
    let id = provider(false)
        .with_ignore_clock_skew(true)
        .authenticate(&stale_headers(SECRET), b"{}")
        .await
        .unwrap();
    assert!(matches!(id, AuthIdentity::User { .. }));
}

#[tokio::test]
async fn ignoring_clock_skew_still_verifies_the_signature() {
    let result = provider(false)
        .with_ignore_clock_skew(true)
        .authenticate(&stale_headers("not-the-secret"), b"{}")
        .await;
    assert!(
        matches!(result, Err(DynamoDbError::InvalidSignatureException(_))),
        "{result:?}"
    );
}

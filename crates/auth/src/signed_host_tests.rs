// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the `SignedHeaders` host check of
//! `BuiltinAuthProvider::authenticate`: its place among the other checks, the
//! letter case rule and the signature over `:authority`.

use super::tests::{MockCredentialStore, SECRET, make_headers_with_auth, provider, provider_over};
use super::*;
use http::{HeaderMap, HeaderValue};

const HOST_TEXT: &str = "'Host' or ':authority' must be a 'SignedHeader' in the AWS Authorization.";

/// How a request is answered, reduced to what the rows below compare.
#[derive(Debug, PartialEq)]
enum Answer {
    Host,
    Unrecognized,
    Expired,
    Algorithm,
    CredentialForm,
    MissingEqualSign,
    Mismatch,
    Served,
}

fn answer(result: Result<AuthIdentity, DynamoDbError>) -> Answer {
    match result {
        Ok(_) => Answer::Served,
        Err(DynamoDbError::InvalidSignatureException(msg)) if msg == HOST_TEXT => Answer::Host,
        Err(DynamoDbError::InvalidSignatureException(msg)) if msg.contains("does not match") => {
            Answer::Mismatch
        }
        Err(DynamoDbError::UnrecognizedClientException(msg))
            if msg.starts_with("Signature expired") =>
        {
            Answer::Expired
        }
        Err(DynamoDbError::UnrecognizedClientException(_)) => Answer::Unrecognized,
        Err(DynamoDbError::IncompleteSignature(msg)) if msg.starts_with("Unsupported AWS") => {
            Answer::Algorithm
        }
        Err(DynamoDbError::IncompleteSignature(msg)) if msg.starts_with("Credential must") => {
            Answer::CredentialForm
        }
        Err(DynamoDbError::IncompleteSignature(msg)) if msg.contains("missing equal-sign") => {
            Answer::MissingEqualSign
        }
        other => panic!("unexpected answer: {other:?}"),
    }
}

/// Headers of `operation` with an `Authorization` value made from `algorithm`,
/// `credential` (with `{d}` for the scope date) and `signed`, and a zero
/// signature. `stale` moves `X-Amz-Date` one hour back.
fn request(
    operation: &str,
    algorithm: &str,
    credential: &str,
    signed: &[u8],
    stale: bool,
) -> HeaderMap {
    let mut headers = make_headers_with_auth("AKIAIOSFODNN7EXAMPLE", None);
    if stale {
        let then = time::OffsetDateTime::now_utc() - time::Duration::hours(1);
        let value = format!(
            "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
            then.year(),
            then.month() as u8,
            then.day(),
            then.hour(),
            then.minute(),
            then.second(),
        );
        headers.insert("x-amz-date", HeaderValue::from_str(&value).unwrap());
    }
    let date = headers["x-amz-date"].to_str().unwrap()[..8].to_owned();
    let mut auth = format!(
        "{algorithm} Credential={}, SignedHeaders=",
        credential.replace("{d}", &date)
    )
    .into_bytes();
    auth.extend_from_slice(signed);
    auth.extend_from_slice(format!(", Signature={}", "0".repeat(64)).as_bytes());
    headers.insert("authorization", HeaderValue::from_bytes(&auth).unwrap());
    headers.insert(
        "x-amz-target",
        HeaderValue::from_str(&format!("DynamoDB_20120810.{operation}")).unwrap(),
    );
    headers
}

/// Operation, algorithm, credential, `SignedHeaders`, stale date, answer.
type Row = (
    &'static str,
    &'static str,
    &'static str,
    &'static [u8],
    bool,
    Answer,
);

/// Each row was measured on the service on 2026-12-25, 2026-12-29 or
/// 2026-12-30, twice, with an unknown key. The body is valid for the
/// operation, except on the PutItem and BatchWriteItem rows of a name in
/// upper case or followed by A0 or 85, which give the answer to `{}`: with a
/// valid body the service refuses them there.
#[tokio::test]
async fn the_host_check_sits_between_the_date_and_the_other_checks() {
    let alg = "AWS4-HMAC-SHA256";
    let cred = "AKIAIOSFODNN7EXAMPLE/{d}/us-east-1/dynamodb/aws4_request";
    let four = "AKIAIOSFODNN7EXAMPLE/{d}/us-east-1/dynamodb";
    let rows: [Row; 26] = [
        (
            "DescribeTable",
            alg,
            cred,
            b"x-amz-date",
            true,
            Answer::Expired,
        ),
        (
            "DescribeTable",
            alg,
            cred,
            b"x-amz-date",
            false,
            Answer::Host,
        ),
        (
            "DescribeTable",
            "AWS4-HMAC-SHA512",
            cred,
            b"",
            false,
            Answer::Host,
        ),
        (
            "DescribeTable",
            "AWS4-HMAC-SHA512",
            cred,
            b"host",
            false,
            Answer::Algorithm,
        ),
        (
            "ListTables",
            "AWS4-HMAC-SHA512",
            cred,
            b"",
            false,
            Answer::Host,
        ),
        ("DescribeTable", alg, four, b"", false, Answer::Host),
        (
            "DescribeTable",
            alg,
            four,
            b"host",
            false,
            Answer::CredentialForm,
        ),
        (
            "PutItem",
            "AWS4-HMAC-SHA512",
            cred,
            b"",
            false,
            Answer::Algorithm,
        ),
        ("PutItem", alg, four, b"", false, Answer::Host),
        ("PutItem", alg, cred, b"HOST", false, Answer::Unrecognized),
        (
            "PutItem",
            alg,
            cred,
            b":AUTHORITY",
            false,
            Answer::Unrecognized,
        ),
        (
            "PutItem",
            alg,
            cred,
            b":Authority",
            false,
            Answer::Unrecognized,
        ),
        (
            "PutItem",
            alg,
            cred,
            b"host\xa0",
            false,
            Answer::Unrecognized,
        ),
        (
            "PutItem",
            alg,
            cred,
            b"HOST\x85",
            false,
            Answer::Unrecognized,
        ),
        ("PutItem", alg, cred, b"\xa0", false, Answer::Host),
        ("PutItem", alg, cred, b"x-amz-date", false, Answer::Host),
        ("PutItem", alg, cred, b"host", false, Answer::Unrecognized),
        (
            "BatchWriteItem",
            "AWS4-HMAC-SHA512",
            cred,
            b"",
            false,
            Answer::Algorithm,
        ),
        (
            "BatchWriteItem",
            alg,
            cred,
            b":AUTHORITY",
            false,
            Answer::Unrecognized,
        ),
        (
            "BatchWriteItem",
            alg,
            cred,
            b":authority",
            false,
            Answer::Unrecognized,
        ),
        (
            "BatchWriteItem",
            alg,
            cred,
            b"HOST",
            false,
            Answer::Unrecognized,
        ),
        (
            "BatchWriteItem",
            alg,
            cred,
            b"host",
            false,
            Answer::Unrecognized,
        ),
        (
            "DescribeTable",
            alg,
            cred,
            b"HOST",
            false,
            Answer::Unrecognized,
        ),
        (
            "DescribeTable",
            alg,
            cred,
            b"host\xa0",
            false,
            Answer::Unrecognized,
        ),
        (
            "DescribeTable",
            alg,
            cred,
            b"host\x85",
            false,
            Answer::Unrecognized,
        ),
        (
            "DescribeTable",
            alg,
            cred,
            b"\xa0host",
            false,
            Answer::MissingEqualSign,
        ),
    ];
    let store = provider_over(MockCredentialStore {
        credential: None,
        error: None,
    });
    for (operation, algorithm, credential, signed, stale, want) in rows {
        let headers = request(operation, algorithm, credential, signed, stale);
        let got = answer(store.authenticate(&headers, b"{}").await);
        assert_eq!(
            got, want,
            "{operation} {algorithm} {credential} {signed:?} {stale}"
        );
    }
}

/// Sign `headers` over the names `hashed`, in that order, with
/// `canonical_authority` as the `:authority` line, the way a client builds
/// it, not with the server's canonical request, and send `signed` as
/// `SignedHeaders`.
fn sign_with_authority(
    headers: &mut HeaderMap,
    signed: &str,
    hashed: &str,
    canonical_authority: &str,
) {
    let amz = headers["x-amz-date"].to_str().unwrap().to_owned();
    let date = &amz[..8];
    let mut lines = String::new();
    for name in hashed.split(';') {
        let value = if name.eq_ignore_ascii_case(":authority") {
            canonical_authority.to_owned()
        } else {
            headers[name].to_str().unwrap().to_owned()
        };
        lines.push_str(&format!("{}:{value}\n", name.to_ascii_lowercase()));
    }
    let creq = format!(
        "POST\n/\n\n{lines}\n{}\n{}",
        hashed.to_ascii_lowercase(),
        sigv4::canonical::sha256_hex(b"{}")
    );
    let scope = format!("{date}/us-east-1/dynamodb/aws4_request");
    let sts = sigv4::canonical::string_to_sign(&amz, &scope, &creq);
    let key = sigv4::signing_key::derive_signing_key(SECRET, date, "us-east-1", "dynamodb");
    let sig = sigv4::signing_key::compute_signature(&key, &sts);
    let auth = format!(
        "AWS4-HMAC-SHA256 Credential=AKIAEXTENDDB00000000/{scope}, SignedHeaders={signed}, Signature={sig}"
    );
    headers.insert("authorization", HeaderValue::from_str(&auth).unwrap());
}

/// Measured on the service on 2026-12-25 and 2026-12-29, twice: a signed
/// `:authority` carries the Host value. Signed with it the request is served;
/// signed with an empty value it is refused as a mismatch, also beside a
/// signed `host`. The signature covers the names sorted and once each, so one
/// over the names as sent, out of order or repeated, is refused.
#[tokio::test]
async fn a_signed_authority_carries_the_host_value() {
    let host = "localhost:18443";
    let rows = [
        (
            ":authority;x-amz-date",
            ":authority;x-amz-date",
            host,
            Answer::Served,
        ),
        (
            ":AUTHORITY;x-amz-date",
            ":AUTHORITY;x-amz-date",
            host,
            Answer::Served,
        ),
        (
            ":authority;host;x-amz-date",
            ":authority;host;x-amz-date",
            host,
            Answer::Served,
        ),
        (
            ":authority;x-amz-date",
            ":authority;x-amz-date",
            "",
            Answer::Mismatch,
        ),
        (
            ":authority;host;x-amz-date",
            ":authority;host;x-amz-date",
            "",
            Answer::Mismatch,
        ),
        (
            "host;:authority;x-amz-date",
            "host;:authority;x-amz-date",
            host,
            Answer::Mismatch,
        ),
        (
            "host;:authority;x-amz-date",
            ":authority;host;x-amz-date",
            host,
            Answer::Served,
        ),
        (
            "x-amz-date;:authority",
            "x-amz-date;:authority",
            host,
            Answer::Mismatch,
        ),
        (
            "x-amz-date;:authority",
            ":authority;x-amz-date",
            host,
            Answer::Served,
        ),
        (
            ":authority;:authority;x-amz-date",
            ":authority;:authority;x-amz-date",
            host,
            Answer::Mismatch,
        ),
        (
            ":authority;:authority;x-amz-date",
            ":authority;x-amz-date",
            host,
            Answer::Served,
        ),
        (
            ";:authority;x-amz-date;",
            ":authority;x-amz-date",
            host,
            Answer::Served,
        ),
    ];
    for (signed, hashed, value, want) in rows {
        let mut headers = make_headers_with_auth("AKIAEXTENDDB00000000", None);
        sign_with_authority(&mut headers, signed, hashed, value);
        let got = answer(provider(false).authenticate(&headers, b"{}").await);
        assert_eq!(got, want, "{signed} {hashed} {value:?}");
    }
}

/// Measured on the service on 2026-12-30, twice, with a valid body: GetItem
/// and BatchWriteItem sign the names in the order sent, and DescribeTable
/// signs them sorted.
#[tokio::test]
async fn item_operations_sign_the_names_in_the_order_sent() {
    let sent = "x-amz-date;host;x-amz-target";
    let sorted = "host;x-amz-date;x-amz-target";
    let rows = [
        ("GetItem", sent, Answer::Served),
        ("GetItem", sorted, Answer::Mismatch),
        ("BatchWriteItem", sent, Answer::Served),
        ("BatchWriteItem", sorted, Answer::Mismatch),
        ("DescribeTable", sent, Answer::Mismatch),
        ("DescribeTable", sorted, Answer::Served),
    ];
    for (operation, hashed, want) in rows {
        let mut headers = make_headers_with_auth("AKIAEXTENDDB00000000", None);
        headers.insert(
            "x-amz-target",
            HeaderValue::from_str(&format!("DynamoDB_20120810.{operation}")).unwrap(),
        );
        sign_with_authority(&mut headers, sent, hashed, "");
        let got = answer(provider(false).authenticate(&headers, b"{}").await);
        assert_eq!(got, want, "{operation} {hashed}");
    }
}

/// With a known key, a name that is `host` only once cut at A0 or 85 is
/// refused before the signature is compared, since it signs an empty value
/// rather than Host. Read by key, the parse has already cut it, so the zero
/// signature mismatches.
#[tokio::test]
async fn a_known_key_needs_host_as_a_whole_name() {
    let cred = "AKIAEXTENDDB00000000/{d}/us-east-1/dynamodb/aws4_request";
    let alg = "AWS4-HMAC-SHA256";
    let rows: [(&str, &[u8], Answer); 5] = [
        (
            "PutItem",
            b"content-type;host\x85;x-amz-date;x-amz-target",
            Answer::Host,
        ),
        (
            "PutItem",
            b"content-type;host\xa0;x-amz-date;x-amz-target",
            Answer::Host,
        ),
        ("GetItem", b"\x85host;x-amz-date", Answer::Host),
        (
            "PutItem",
            b"content-type;host;x-amz-date;x-amz-target",
            Answer::Mismatch,
        ),
        ("DescribeTable", b"x-amz-date;host\x85", Answer::Mismatch),
    ];
    for (operation, signed, want) in rows {
        let headers = request(operation, alg, cred, signed, false);
        let got = answer(provider(false).authenticate(&headers, b"{}").await);
        assert_eq!(got, want, "{operation} {signed:?}");
    }
}

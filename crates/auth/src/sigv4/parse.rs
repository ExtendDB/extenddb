// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Parse the AWS `SigV4` `Authorization` header.
//!
//! Format:
//! ```text
//! AWS4-HMAC-SHA256 Credential=AKID/20260415/us-east-1/dynamodb/aws4_request,
//!   SignedHeaders=content-type;host;x-amz-date;x-amz-target,
//!   Signature=<hex>
//! ```

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use extenddb_core::error::DynamoDbError;
use sha2::{Digest, Sha256};

/// Parsed components of a `SigV4` `Authorization` header.
#[derive(Debug, PartialEq)]
pub struct ParsedAuthorization {
    /// The access key ID (e.g. `AKIAIOSFODNN7EXAMPLE`).
    pub access_key_id: String,
    /// The credential scope date (e.g. `20260415`).
    pub date: String,
    /// The region (e.g. `us-east-1`).
    pub region: String,
    /// The service (e.g. `dynamodb`).
    pub service: String,
    /// Sorted, semicolon-delimited signed header names.
    pub signed_headers: String,
    /// The hex-encoded signature.
    pub signature: String,
}

/// Parse a `SigV4` `Authorization` header value.
///
/// With `by_position`, the first part is read as `Credential`, the second as
/// `SignedHeaders` and the rest of the value, commas included, as `Signature`,
/// as DynamoDB reads the header of an item operation whose body is a valid
/// request.
///
/// Returns `IncompleteSignature` if the header is malformed.
/// S-2: Rejects headers exceeding 8 KB to prevent heap abuse.
pub fn parse_authorization(
    header: &str,
    by_position: bool,
) -> Result<ParsedAuthorization, DynamoDbError> {
    // S-2: Cap Authorization header length to prevent heap abuse from oversized headers.
    const MAX_AUTH_HEADER_LEN: usize = 8 * 1024;
    if header.len() > MAX_AUTH_HEADER_LEN {
        return Err(incomplete(
            "Authorization header exceeds maximum allowed length",
        ));
    }

    let rest = header
        .strip_prefix("AWS4-HMAC-SHA256 ")
        .ok_or_else(|| incomplete("Authorization header requires 'AWS4-HMAC-SHA256' algorithm"))?;

    // Split into key=value pairs. AWS SDKs use ", " (comma-space) but the
    // spec doesn't mandate exact whitespace, so split on ',' and trim.
    let mut credential = None;
    let mut signed_headers = None;
    let mut signature = None;
    let missing_equal_sign = || {
        incomplete(&format!(
            "Invalid key=value pair (missing equal-sign) in Authorization header \
             (hashed with SHA-256 and encoded with Base64): '{}'.",
            BASE64.encode(Sha256::digest(header))
        ))
    };
    if by_position {
        // Measured 2026-12-02, 2026-12-03, 2026-12-07 and 2026-12-08 on the
        // item operations: DynamoDB skips the leading parts that are empty or
        // hold only whitespace. After them, a space immediately before the
        // first part refuses the request, and a tab there does not. DynamoDB
        // refuses a part with no '=' only when a parameter is missing and the
        // part is the last of the three or starts with a parameter name, except
        // `Credential` after the credential. The third part is the rest of the
        // value, so a part after the signature is part of the signature.
        let mut skipped = rest;
        while let Some(after) = skipped.trim_start().strip_prefix(',') {
            skipped = after;
        }
        let lead = skipped
            .strip_suffix(skipped.trim_start())
            .unwrap_or_default();
        let rest = if lead.ends_with(' ') { rest } else { skipped };
        let slots: Vec<&str> = rest.splitn(3, ',').map(str::trim).collect();
        let slot = |index: usize, key: &str| slots.get(index).and_then(|p| p.strip_prefix(key));
        credential = slot(0, "Credential=");
        signed_headers = slot(1, "SignedHeaders=");
        signature = slot(2, "Signature=");
        let complete = credential.is_some() && signed_headers.is_some() && signature.is_some();
        let last = slots.iter().rfind(|part| !part.is_empty());
        let names =
            &["Credential", "SignedHeaders", "Signature"][usize::from(credential.is_some())..];
        let named =
            |part: &&str| !part.contains('=') && names.iter().any(|name| part.starts_with(name));
        if !complete && (last.is_some_and(|part| !part.contains('=')) || slots.iter().any(named)) {
            return Err(missing_equal_sign());
        }
    } else {
        for part in rest.split(',').map(str::trim) {
            if let Some(val) = part.strip_prefix("Credential=") {
                credential = Some(val);
            } else if let Some(val) = part.strip_prefix("SignedHeaders=") {
                signed_headers = Some(val);
            } else if let Some(val) = part.strip_prefix("Signature=") {
                signature = Some(val);
            } else if !part.is_empty() && !part.contains('=') {
                // Measured 2026-11-20 and 2026-12-02: on the other operations
                // DynamoDB refuses a part with no '=' wherever it sits, before
                // it checks for missing parameters.
                return Err(missing_equal_sign());
            }
        }
    }

    let credential = credential
        .ok_or_else(|| incomplete("Authorization header requires 'Credential' parameter"))?;
    let signed_headers = signed_headers
        .ok_or_else(|| incomplete("Authorization header requires 'SignedHeaders' parameter"))?;
    let signature = signature
        .ok_or_else(|| incomplete("Authorization header requires 'Signature' parameter"))?;

    // Credential = access_key/date/region/service/aws4_request
    let parts: Vec<&str> = credential.splitn(5, '/').collect();
    if parts.len() != 5 || parts[4] != "aws4_request" {
        // Measured 2026-09-16: the service names the rule and echoes the value.
        return Err(incomplete(&format!(
            "Credential must have exactly 5 slash-delimited elements, e.g. keyid/date/region/service/term, got '{credential}'"
        )));
    }

    Ok(ParsedAuthorization {
        access_key_id: parts[0].to_owned(),
        date: parts[1].to_owned(),
        region: parts[2].to_owned(),
        service: parts[3].to_owned(),
        signed_headers: signed_headers.to_owned(),
        signature: signature.to_owned(),
    })
}

/// Whether the request is one of the nine operations whose `Authorization`
/// header parts are read by position: `PutItem`, `GetItem`, `DeleteItem`,
/// `UpdateItem`, `Query`, `Scan`, `BatchGetItem`, `TransactGetItems` and
/// `TransactWriteItems`, named by an `X-Amz-Target` of `DynamoDB_20120810`.
pub(crate) fn reads_parts_by_position(headers: &http::HeaderMap) -> bool {
    headers
        .get("x-amz-target")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("DynamoDB_20120810."))
        .is_some_and(|operation| {
            matches!(
                operation,
                "PutItem"
                    | "GetItem"
                    | "DeleteItem"
                    | "UpdateItem"
                    | "Query"
                    | "Scan"
                    | "BatchGetItem"
                    | "TransactGetItems"
                    | "TransactWriteItems"
            )
        })
}

fn incomplete(msg: &str) -> DynamoDbError {
    DynamoDbError::IncompleteSignature(msg.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_valid_header() {
        let header = "AWS4-HMAC-SHA256 \
            Credential=AKIAIOSFODNN7EXAMPLE/20260415/us-east-1/dynamodb/aws4_request, \
            SignedHeaders=content-type;host;x-amz-date;x-amz-target, \
            Signature=abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890";

        let parsed = parse_authorization(header, false).unwrap();
        assert_eq!(parsed.access_key_id, "AKIAIOSFODNN7EXAMPLE");
        assert_eq!(parsed.date, "20260415");
        assert_eq!(parsed.region, "us-east-1");
        assert_eq!(parsed.service, "dynamodb");
        assert_eq!(
            parsed.signed_headers,
            "content-type;host;x-amz-date;x-amz-target"
        );
        assert_eq!(
            parsed.signature,
            "abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890"
        );
    }

    #[test]
    fn reject_wrong_algorithm() {
        let header = "AWS4-HMAC-SHA512 Credential=AKID/20260415/us-east-1/dynamodb/aws4_request, \
            SignedHeaders=host, Signature=abc";
        assert!(parse_authorization(header, false).is_err());
    }

    #[test]
    fn reject_missing_credential() {
        let header = "AWS4-HMAC-SHA256 SignedHeaders=host, Signature=abc";
        assert!(parse_authorization(header, false).is_err());
    }

    /// The hashes are DynamoDB's answers of 2026-11-20 (scope date 20261120),
    /// 2026-12-02 (scope date 20261202) and 2026-12-07. The rows whose leading
    /// parts are empty or hold only whitespace were measured on 2026-12-07 and
    /// 2026-12-08. `true` marks an item operation, whose parts DynamoDB reads
    /// by position. Where no part lacks '=', or where the parse goes on,
    /// ExtendDB's texts answer.
    #[test]
    fn part_without_equal_sign() {
        let cred = "Credential=AKIAIOSFODNN7EXAMPLE/20261120/us-east-1/dynamodb/aws4_request";
        let cred2 = "Credential=AKIAIOSFODNN7EXAMPLE/20261202/us-east-1/dynamodb/aws4_request";
        let sh = "SignedHeaders=host;x-amz-target";
        let sig = format!("Signature={}", "0".repeat(64));
        let eq = |hash: &str| {
            Some(format!(
                "Invalid key=value pair (missing equal-sign) in Authorization header \
                 (hashed with SHA-256 and encoded with Base64): '{hash}'."
            ))
        };
        let missing =
            |name: &str| Some(format!("Authorization header requires '{name}' parameter"));
        let rows = [
            (
                "garbage".to_owned(),
                false,
                eq("zUZdJX3JKFekvINdpUsyc8qq7W43kESi0fduBwuIskY="),
            ),
            (
                format!("garbage, {cred}, {sh}, {sig}"),
                false,
                eq("qFJwfu14Kuj++dnpZ7SfZHb4qGEFK5qxVeYPABxnecw="),
            ),
            (
                format!("{cred}, {sh}, {sig}, garbage"),
                false,
                eq("vl/+vD+ZxerGScLuXRHUmQHfq+CnlTl4S/imWZQJJJY="),
            ),
            (
                format!("{cred}, garbage, {sig}"),
                false,
                eq("bQeyhzn0vhbh2yagmMjizvaUIkNJ6HgmBYLvWWGOzH0="),
            ),
            (
                "garbage, other".to_owned(),
                false,
                eq("ZA+NpPHMMD/WKwhx2PWZpccIYkMjg0H/pGF/oZm2TQ0="),
            ),
            (
                "Credential".to_owned(),
                false,
                eq("KfSoC26UaBDGXxo5AUFS45c1cmAbyLKDOxOTKcZYWt4="),
            ),
            ("Foo=bar".to_owned(), false, missing("Credential")),
            (format!("{cred}, {sh}, {sig}, "), false, None),
            (
                "garbage".to_owned(),
                true,
                eq("zUZdJX3JKFekvINdpUsyc8qq7W43kESi0fduBwuIskY="),
            ),
            (
                format!("{cred2}, garbage"),
                true,
                eq("raKX9hF1xLUy7XPKMAM0+dmi+qVrXW2d2n+tved57HE="),
            ),
            (
                format!("{cred2}, {sh}, garbage"),
                true,
                eq("qErYEkNA/5iER04RO9L1nwuBpwTS0Al6aU3ZhxUwfjU="),
            ),
            (
                format!("garbage, {cred2}, other"),
                true,
                eq("nV4ediETbyS3nb7oiI1GKaAyNe048olreKS3Mnm4aH0="),
            ),
            (
                format!("garbage, {cred2}, {sh}, {sig}"),
                true,
                missing("Credential"),
            ),
            (
                format!("{cred2}, garbage, {sig}"),
                true,
                missing("SignedHeaders"),
            ),
            (
                format!("{cred2}, {sh}, garbage, {sig}"),
                true,
                missing("Signature"),
            ),
            (
                format!("{cred2}, garbage, {sh}, other"),
                true,
                missing("SignedHeaders"),
            ),
            (format!("{cred2}, {sh}, {sig}, garbage"), true, None),
            (format!(",{cred2}, {sh}, {sig}"), true, None),
            (format!(",,{cred2}, {sh}, {sig}"), true, None),
            (format!(" ,{cred2}, {sh}, {sig}"), true, None),
            (format!(", ,{cred2}, {sh}, {sig}"), true, None),
            (format!(",  ,{cred2}, {sh}, {sig}"), true, None),
            (format!(", , ,{cred2}, {sh}, {sig}"), true, None),
            (format!(" , ,{cred2}, {sh}, {sig}"), true, None),
            (format!(",\t,{cred2}, {sh}, {sig}"), true, None),
            (format!(", ,,{cred2}, {sh}, {sig}"), true, None),
            (format!(", \t{cred2}, {sh}, {sig}"), true, None),
            (format!(", , \t{cred2}, {sh}, {sig}"), true, None),
            (
                format!(", {cred2}, {sh}, {sig}"),
                true,
                missing("Credential"),
            ),
            (
                format!(",\t {cred2}, {sh}, {sig}"),
                true,
                missing("Credential"),
            ),
            (
                format!(", ,\t {cred2}, {sh}, {sig}"),
                true,
                missing("Credential"),
            ),
            (
                format!("Credential, {sh}, {sig}"),
                true,
                eq("Fx9PvRrEUlO9a1hoZAuZt3FLGtmhqrS/pjPVdAxNH9g="),
            ),
            (
                format!("{cred2}, SignedHeaders, {sig}"),
                true,
                eq("AvpDKeQhCHKK2pDO2wEHgTgdYjS0cXnIgFhBQEIibxk="),
            ),
            (
                format!("Signature, {sh}, {sig}"),
                true,
                eq("R+snMvIayLhBPXNVCCsY9ghIeHvrNYtbUX6SjuQmyvM="),
            ),
            (
                format!("CredentialX, {sh}, {sig}"),
                true,
                eq("URsDl9yM6eZetIAkaE/qoqEV85aojjpNZ2xsID606AU="),
            ),
            (
                format!("{sh}, Credential, {sig}"),
                true,
                eq("2XKTJpUISn7gmQng79A7yBoAOo8NvNtrApzvq7qp8TA="),
            ),
            (
                format!("{cred2}, Credential, {sig}"),
                true,
                missing("SignedHeaders"),
            ),
        ];
        for (pairs, by_position, want) in rows {
            let header = format!("AWS4-HMAC-SHA256 {pairs}");
            let got = parse_authorization(&header, by_position)
                .err()
                .map(|e| e.message().to_owned());
            assert_eq!(got, want, "{header} {by_position}");
        }
    }

    /// Measured 2026-12-02 on PutItem: a part after the signature is part of
    /// the signature, which then does not match.
    #[test]
    fn the_signature_of_an_item_operation_is_the_rest_of_the_value() {
        let header = "AWS4-HMAC-SHA256 Credential=AKID/20261202/us-east-1/dynamodb/aws4_request, \
            SignedHeaders=host, Signature=abc, garbage";
        assert_eq!(
            parse_authorization(header, true).unwrap().signature,
            "abc, garbage"
        );
    }

    #[test]
    fn reject_bad_credential_format() {
        let header = "AWS4-HMAC-SHA256 Credential=AKID/20260415/us-east-1, \
            SignedHeaders=host, Signature=abc";
        assert!(parse_authorization(header, false).is_err());
    }

    #[test]
    fn reject_oversized_header() {
        // S-2: Headers exceeding 8 KB must be rejected.
        let header = "A".repeat(8 * 1024 + 1);
        assert!(parse_authorization(&header, false).is_err());
    }
}

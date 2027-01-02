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
/// `has_date` says whether `request_date` in `verify.rs` finds a date in the
/// request. With `by_position`, a value that starts with `AWS4-` and a key ID
/// that [`names_key_for_position`] finds, the first part is read as `Credential`, the second as
/// `SignedHeaders` and the rest of the value, commas included, as
/// `Signature`, as DynamoDB reads the header of an item operation whose body
/// is a valid request.
///
/// Returns `MissingAuthenticationToken` if the value starts with neither
/// `AWS4-` nor `Bearer` and a space, ignoring ASCII case, or if it is a
/// well-formed `Bearer` value. Returns `IncompleteSignature` if it is otherwise
/// malformed.
/// S-2: Rejects headers exceeding 8 KB to prevent heap abuse.
pub fn parse_authorization(
    header: &[u8],
    has_date: bool,
    by_position: bool,
) -> Result<ParsedAuthorization, DynamoDbError> {
    parse_authorization_with_date_check(header, has_date, by_position, || Ok(()))
        .map(|(parsed, ())| parsed)
}

/// [`parse_authorization`], running `check_date` where the service checks the
/// request date: after the missing parameters, before the `Bearer` answer,
/// the algorithm and the credential (measured 2026-11-21). A read by position
/// checks the algorithm before the parts, so before the date (measured
/// 2027-01-02 on GetItem). Returns the parsed header and the value
/// `check_date` returns.
pub fn parse_authorization_with_date_check<T>(
    header: &[u8],
    has_date: bool,
    by_position: bool,
    check_date: impl FnOnce() -> Result<T, DynamoDbError>,
) -> Result<(ParsedAuthorization, T), DynamoDbError> {
    // S-2: Cap Authorization header length to prevent heap abuse from oversized headers.
    const MAX_AUTH_HEADER_LEN: usize = 8 * 1024;
    if header.len() > MAX_AUTH_HEADER_LEN {
        return Err(incomplete(
            "Authorization header exceeds maximum allowed length",
        ));
    }

    // Measured 2026-11-21: DynamoDB reads each byte as a Latin-1 character,
    // and hashes the value without the spaces and tabs at its ends.
    let header = latin1(header);
    let header = header.trim_matches([' ', '\t']);
    let hash = || BASE64.encode(Sha256::digest(header));

    // Measured 2026-11-21: DynamoDB answers a value that starts with neither
    // `AWS4-` nor `Bearer` and a space, ignoring ASCII case, as a request with
    // no Authorization header. It refuses `AWS4-` in another case before any
    // other check.
    let starts_with = |prefix: &str| {
        header
            .get(..prefix.len())
            .is_some_and(|start| start.eq_ignore_ascii_case(prefix))
    };
    let aws4 = starts_with("AWS4-");
    if !aws4 && !starts_with("Bearer ") {
        return Err(DynamoDbError::missing_authentication_token());
    }
    if aws4 && !header.starts_with("AWS4-") {
        return Err(incomplete(&format!(
            "Algorithm must start with 'AWS4-'; got '{header}'"
        )));
    }

    // Measured 2026-11-21 and 2026-12-31: a comma, a tab or the byte A0 or 85
    // after the algorithm ends it as a space does, on every operation.
    let (algorithm, rest) = header
        .split_once([' ', '\t', '\u{a0}', '\u{85}', ','])
        .unwrap_or((header, ""));

    let mut credential = None;
    let mut signed_headers = None;
    let mut signature = None;
    let invalid_pair = |fault: &str| {
        incomplete(&format!(
            "Invalid key=value pair ({fault}) in Authorization header \
             (hashed with SHA-256 and encoded with Base64): '{}'.",
            hash()
        ))
    };

    if by_position && aws4 && names_key_for_position(header) {
        // Measured 2026-12-29 on GetItem and PutItem: DynamoDB refuses another
        // algorithm before it reads the parts. It reads a `Bearer` value by key.
        if algorithm != "AWS4-HMAC-SHA256" {
            return Err(unsupported_algorithm(algorithm));
        }
        // Measured 2026-12-02 to 2026-12-08 and 2026-12-29 on the item
        // operations: DynamoDB reads the parts by position from the start of
        // the value. It refuses a part with no key wherever it sits, and a part
        // with no '=' only when a parameter is missing and the part is the last
        // non-empty one of the three, the first one and starts with `C`, or the
        // second one and starts with `S`. The third part is the rest of the
        // value, so a part after the signature is part of the signature.
        // Measured 2027-01-01 on PutItem: a tab right after a comma that ends
        // the algorithm leaves the first part empty.
        let (first, after) = if header[algorithm.len()..].starts_with(",\t") {
            ("", rest)
        } else {
            next_part(rest)
        };
        let (second, after) = next_part(after);
        let slots = [first, second, after.trim_start_matches([' ', '\t'])];
        if slots.iter().any(|slot| slot.starts_with('=')) {
            return Err(invalid_pair("missing key"));
        }
        credential = slots[0].strip_prefix("Credential=");
        signed_headers = slots[1].strip_prefix("SignedHeaders=");
        signature = slots[2].strip_prefix("Signature=");
        let complete = credential.is_some() && signed_headers.is_some() && signature.is_some();
        let last = slots.iter().rfind(|slot| !slot.is_empty());
        let bare = |slot: &str, initial: char| slot.starts_with(initial) && !slot.contains('=');
        if !complete
            && (last.is_some_and(|slot| !slot.contains('='))
                || bare(slots[0], 'C')
                || bare(slots[1], 'S'))
        {
            return Err(invalid_pair("missing equal-sign"));
        }
    } else {
        // Measured 2026-11-21 and 2026-12-29: DynamoDB splits the pairs at
        // commas, spaces, tabs and the bytes A0 and 85, on every operation.
        for part in rest
            .split([',', ' ', '\t', '\u{a0}', '\u{85}'])
            .filter(|part| !part.is_empty())
        {
            match part.split_once('=') {
                Some(("Credential", val)) => credential = Some(val),
                Some(("SignedHeaders", val)) => signed_headers = Some(val),
                Some(("Signature", val)) => signature = Some(val),
                Some((key, _)) if !key.is_empty() => {}
                // Measured 2026-11-20 and 2026-11-21: on the other operations
                // DynamoDB refuses a part with no '=' or no key wherever it
                // sits, before it checks for missing parameters.
                Some(_) => return Err(invalid_pair("missing key")),
                None => return Err(invalid_pair("missing equal-sign")),
            }
        }
    }

    // Measured 2026-12-02: DynamoDB names an empty `Credential` or `Signature`
    // as missing, and goes on with an empty `SignedHeaders`.
    let credential = credential.filter(|val| !val.is_empty());
    let signature = signature.filter(|val| !val.is_empty());

    // Measured 2026-11-21: DynamoDB names every missing parameter and a
    // missing date header in one message, then the hash of the value.
    let (Some(credential), Some(signed_headers), Some(signature), true) =
        (credential, signed_headers, signature, has_date)
    else {
        let mut sentences: Vec<String> = [
            ("Credential", credential),
            ("Signature", signature),
            ("SignedHeaders", signed_headers),
        ]
        .into_iter()
        .filter(|(_, val)| val.is_none())
        .map(|(name, _)| format!("Authorization header requires '{name}' parameter."))
        .collect();
        if !has_date {
            sentences.push(
                "Authorization header requires existence of either a 'X-Amz-Date' or a 'Date' header."
                    .to_owned(),
            );
        }
        return Err(incomplete(&format!(
            "{} (Hashed with SHA-256 and encoded with Base64) Authorization={}",
            sentences.join(" "),
            hash()
        )));
    };

    let checked = check_date()?;

    // Measured 2026-11-21 and 2026-12-02: DynamoDB answers a `Bearer` value
    // that passes the checks above with this text, and not with the text for
    // a request with no Authorization header.
    if !aws4 {
        return Err(DynamoDbError::MissingAuthenticationToken(
            "Missing Authentication Token".to_owned(),
        ));
    }
    // Measured 2026-11-21: then another algorithm is refused.
    if algorithm != "AWS4-HMAC-SHA256" {
        return Err(unsupported_algorithm(algorithm));
    }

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
    .map(|parsed| (parsed, checked))
}

/// Whether the request is one of the ten operations whose `Authorization`
/// header parts are read by position: `PutItem`, `GetItem`, `DeleteItem`,
/// `UpdateItem`, `Query`, `Scan`, `BatchGetItem`, `BatchWriteItem`,
/// `TransactGetItems` and `TransactWriteItems`, named by an `X-Amz-Target` of
/// `DynamoDB_20120810`. `BatchWriteItem` measured 2026-12-31, each request
/// twice: it answers as `PutItem` does.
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
                    | "BatchWriteItem"
                    | "TransactGetItems"
                    | "TransactWriteItems"
            )
        })
}

/// Whether an item operation reads the parts of `header` by position.
///
/// Measured 2026-12-29 on PutItem and GetItem, each request twice: DynamoDB
/// reads them by position when the first `Credential=` that follows a space
/// is followed by a key ID and a `/`. The key ID is 20 characters: `AKIA`,
/// `ASIA` or `APKA`, then a letter `A` to `Z` or a digit `2` to `7`, then any
/// 15 characters. Otherwise it reads them by key, as the other operations do.
/// So a `Credential=` after a comma, a tab or another character is not
/// looked at, and neither is a later one.
pub(crate) fn names_key_for_position(header: &str) -> bool {
    header.find(" Credential=").is_some_and(|at| {
        let key: Vec<char> = header[at + " Credential=".len()..]
            .chars()
            .take(21)
            .collect();
        key.len() == 21
            && matches!(
                key[..4],
                ['A', 'K', 'I', 'A'] | ['A', 'S', 'I', 'A'] | ['A', 'P', 'K', 'A']
            )
            && matches!(key[4], 'A'..='Z' | '2'..='7')
            && key[20] == '/'
    })
}

fn unsupported_algorithm(algorithm: &str) -> DynamoDbError {
    incomplete(&format!("Unsupported AWS 'algorithm': '{algorithm}'. "))
}

fn incomplete(msg: &str) -> DynamoDbError {
    DynamoDbError::IncompleteSignature(msg.to_owned())
}

/// A header value with each byte read as a Latin-1 character, as DynamoDB
/// reads the `Authorization` and date headers.
pub(crate) fn latin1(value: &[u8]) -> String {
    value.iter().copied().map(char::from).collect()
}

/// Split the first part off `value` as DynamoDB splits the header of an item
/// operation: a part ends at a comma, a space or a tab, and a comma with the
/// spaces and tabs around it ends one part.
fn next_part(value: &str) -> (&str, &str) {
    let value = value.trim_start_matches([' ', '\t']);
    let (part, rest) = value.split_at(value.find([',', ' ', '\t']).unwrap_or(value.len()));
    let rest = rest.trim_start_matches([' ', '\t']);
    (part, rest.strip_prefix(',').unwrap_or(rest))
}

#[cfg(test)]
#[path = "parse_position_tests.rs"]
mod position_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_valid_header() {
        let header = "AWS4-HMAC-SHA256 \
            Credential=AKIAIOSFODNN7EXAMPLE/20260415/us-east-1/dynamodb/aws4_request, \
            SignedHeaders=content-type;host;x-amz-date;x-amz-target, \
            Signature=abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890";

        let parsed = parse_authorization(header.as_bytes(), true, false).unwrap();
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
        assert!(parse_authorization(header.as_bytes(), true, false).is_err());
    }

    #[test]
    fn reject_missing_credential() {
        let header = "AWS4-HMAC-SHA256 SignedHeaders=host, Signature=abc";
        assert!(parse_authorization(header.as_bytes(), true, false).is_err());
    }

    /// DynamoDB's text for a part with no '=' (`fault` "missing equal-sign")
    /// or with no key (`fault` "missing key").
    fn invalid_pair(fault: &str, hash: &str) -> String {
        format!(
            "Invalid key=value pair ({fault}) in Authorization header \
             (hashed with SHA-256 and encoded with Base64): '{hash}'."
        )
    }

    /// The hashes are DynamoDB's answers of 2026-11-20, and of 2026-12-03 for
    /// the space inside the credential.
    #[test]
    fn part_without_equal_sign() {
        let cred = "Credential=AKIAIOSFODNN7EXAMPLE/20261120/us-east-1/dynamodb/aws4_request";
        let sh = "SignedHeaders=host;x-amz-target";
        let sig = format!("Signature={}", "0".repeat(64));
        let eq = |hash: &str| Some(invalid_pair("missing equal-sign", hash));
        let rows = [
            (
                "garbage".to_owned(),
                eq("zUZdJX3JKFekvINdpUsyc8qq7W43kESi0fduBwuIskY="),
            ),
            (
                format!("garbage, {cred}, {sh}, {sig}"),
                eq("qFJwfu14Kuj++dnpZ7SfZHb4qGEFK5qxVeYPABxnecw="),
            ),
            (
                format!("{cred}, {sh}, {sig}, garbage"),
                eq("vl/+vD+ZxerGScLuXRHUmQHfq+CnlTl4S/imWZQJJJY="),
            ),
            (
                format!("{cred}, garbage, {sig}"),
                eq("bQeyhzn0vhbh2yagmMjizvaUIkNJ6HgmBYLvWWGOzH0="),
            ),
            (
                "garbage, other".to_owned(),
                eq("ZA+NpPHMMD/WKwhx2PWZpccIYkMjg0H/pGF/oZm2TQ0="),
            ),
            (
                "Credential".to_owned(),
                eq("KfSoC26UaBDGXxo5AUFS45c1cmAbyLKDOxOTKcZYWt4="),
            ),
            (
                format!(
                    "Credential=AKIAIOSFODNN7EXAMPLE/20261203/us-east-1 /dynamodb/aws4_request, \
                     {sh}, {sig}"
                ),
                eq("RdFRS5L11VyiQMfE3NCK3P3KSqciZYbqGpq42bWMU0M="),
            ),
        ];
        for (pairs, want) in rows {
            let header = format!("AWS4-HMAC-SHA256 {pairs}");
            let got = parse_authorization(header.as_bytes(), false, false)
                .err()
                .map(|e| e.message().to_owned());
            assert_eq!(got, want, "{header}");
        }
    }

    /// DynamoDB's answers of 2026-11-21, one row per check of the parse, in
    /// DynamoDB's order. The empty value stands for a request with no
    /// Authorization header, and the rows with empty parameters (scope date
    /// 20261202) were measured on 2026-12-02. `Basic abc` was measured on
    /// 2026-12-03. Each header is written one character per byte, as DynamoDB
    /// reads it. `true` marks a request with an `X-Amz-Date` header. `None`
    /// marks a value the parse accepts.
    #[test]
    fn malformed_authorization_header() {
        let alg = "AWS4-HMAC-SHA256";
        let cred = "Credential=AKIAIOSFODNN7EXAMPLE/20261121/us-east-1/dynamodb/aws4_request";
        let cred2 = "Credential=AKIAIOSFODNN7EXAMPLE/20261202/us-east-1/dynamodb/aws4_request";
        let sh = "SignedHeaders=host;x-amz-target";
        let sig = format!("Signature={}", "0".repeat(64));
        let c = "Authorization header requires 'Credential' parameter.";
        let s = "Authorization header requires 'Signature' parameter.";
        let h = "Authorization header requires 'SignedHeaders' parameter.";
        let d =
            "Authorization header requires existence of either a 'X-Amz-Date' or a 'Date' header.";
        let hashed = |sentences: &[&str], hash: &str| {
            Some(incomplete(&format!(
                "{} (Hashed with SHA-256 and encoded with Base64) Authorization={hash}",
                sentences.join(" ")
            )))
        };
        let pair = |fault: &str, hash: &str| Some(incomplete(&invalid_pair(fault, hash)));
        let (eq, key) = ("missing equal-sign", "missing key");
        let token = |text: &str| Some(DynamoDbError::MissingAuthenticationToken(text.to_owned()));
        let rows = [
            (
                String::new(),
                false,
                Some(DynamoDbError::missing_authentication_token()),
            ),
            (
                "Basic abc".to_owned(),
                true,
                Some(DynamoDbError::missing_authentication_token()),
            ),
            (
                "aws4-x garbage".to_owned(),
                true,
                Some(incomplete(
                    "Algorithm must start with 'AWS4-'; got 'aws4-x garbage'",
                )),
            ),
            (
                "AWS4-X garbage".to_owned(),
                true,
                pair(eq, "GaxqElqQnrpBIz9pP0gKuSPKFVtB4MQg837n12gG5rk="),
            ),
            (
                format!("{alg} =x"),
                false,
                pair(key, "ZzAuviaOfeYu2+eCrfxsQ3Yn14mlJRh9b9MgRol8IVU="),
            ),
            (
                "AWS4-X".to_owned(),
                false,
                hashed(
                    &[c, s, h, d],
                    "stDJ5LzKjj3bBOLg8vQ9eVG2tWagrg6XrWkxF70MkSQ=",
                ),
            ),
            (
                "Bearer a=b".to_owned(),
                true,
                hashed(&[c, s, h], "trGvSpXeM6ZOst7PNaJ8ft/DE0LSIIrpOipbnukyQvA="),
            ),
            (
                format!("AWS4-HMAC-SHA512 {cred}, {sh}, {sig}"),
                false,
                hashed(&[d], "6itMs6xuHrY8yzHCXnl+ZI6wa5kemPWEH3R8yt0ruZ4="),
            ),
            (
                format!("AWS4-HMAC-SHA512 {cred}, {sh}, {sig}"),
                true,
                Some(incomplete(
                    "Unsupported AWS 'algorithm': 'AWS4-HMAC-SHA512'. ",
                )),
            ),
            (
                format!("Bearer {cred}, {sh}, {sig}"),
                true,
                token("Missing Authentication Token"),
            ),
            (
                format!("{alg} Credential=, {sh}, {sig}"),
                true,
                hashed(&[c], "XaHs7MwiVkNo988iy+AVjkmUhMPsyMvTOFqVAWPjvl4="),
            ),
            (
                format!("{alg} {cred2}, {sh}, Signature="),
                true,
                hashed(&[s], "PHb3kT6fm9ehBzQUytVfXlGGJ+/4uY4vEoQ9dPRuLvg="),
            ),
            (format!("{alg} {cred2}, SignedHeaders=, {sig}"), true, None),
            (
                format!("{alg} Credential=x, {sh}, {sig}"),
                true,
                Some(incomplete(
                    "Credential must have exactly 5 slash-delimited elements, \
                     e.g. keyid/date/region/service/term, got 'x'",
                )),
            ),
            (
                format!("{alg} garbag\u{e9}"),
                false,
                pair(eq, "a681Q7aqGyGXvf2VZ32NNzRb0Uq2DkrheM40R3meh9s="),
            ),
            (
                format!("{alg}\tgarbage"),
                false,
                pair(eq, "XUinbQeSOqQmlK+0Rlsvau5dUqd+5nD9Uuw1MpQxMDE="),
            ),
            (
                format!("{alg},{cred}, {sh}, {sig}"),
                false,
                hashed(&[d], "k9ZniCm661ym+L0+NfddBO1S3uB45sGroJr9Eyehky4="),
            ),
            (format!("{alg}, {cred2}, {sh}, {sig}"), true, None),
            (format!("{alg},,{cred2}, {sh}, {sig}"), true, None),
            (
                format!("{alg} {cred} {sh} {sig}"),
                false,
                hashed(&[d], "W/vVkMb/4skiNtLoi1bF0ceXeHOzLJ6++2unscls6fI="),
            ),
        ];
        let answer = |e: &DynamoDbError| (e.error_type().to_owned(), e.message().to_owned());
        let wrong: Vec<_> = rows
            .into_iter()
            .filter_map(|(header, has_date, want)| {
                let bytes: Vec<u8> = header.chars().map(|ch| u8::try_from(ch).unwrap()).collect();
                let got = parse_authorization(&bytes, has_date, false).err();
                let (got, want) = (got.as_ref().map(answer), want.as_ref().map(answer));
                (got != want).then_some((header, has_date, got, want))
            })
            .collect();
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// DynamoDB's answers on the item operations, measured on 2026-12-02 (scope
    /// date 20261202), 2026-12-03 (scope date 20261203) and 2026-12-07 (scope
    /// dates 20261202 and 20261207), where DynamoDB reads the parts by
    /// position. The rows whose leading parts are empty or hold only
    /// whitespace were measured on 2026-12-07 and 2026-12-08. The two rows with
    /// a tab and a space before the credential, the rows with the byte A0 or
    /// 85 and the four rows after them were measured on 2026-12-19. The rows
    /// that name no key ID take the read by key, which gives the same answer.
    /// Each header is written one character per byte, as DynamoDB reads it.
    /// `true` marks a request with an `X-Amz-Date` header. `None` marks a
    /// value the parse accepts: DynamoDB went on to the key lookup.
    #[test]
    fn item_operation_authorization_header() {
        let cred = "Credential=AKIAIOSFODNN7EXAMPLE/20261202/us-east-1/dynamodb/aws4_request";
        let cred3 = "Credential=AKIAIOSFODNN7EXAMPLE/20261203/us-east-1/dynamodb/aws4_request";
        let cred7 = "Credential=AKIAIOSFODNN7EXAMPLE/20261207/us-east-1/dynamodb/aws4_request";
        let sh = "SignedHeaders=host;x-amz-target";
        let sig = format!("Signature={}", "0".repeat(64));
        let c = "Authorization header requires 'Credential' parameter.";
        let s = "Authorization header requires 'Signature' parameter.";
        let h = "Authorization header requires 'SignedHeaders' parameter.";
        let d =
            "Authorization header requires existence of either a 'X-Amz-Date' or a 'Date' header.";
        let hashed = |sentences: &[&str], hash: &str| {
            Some(format!(
                "{} (Hashed with SHA-256 and encoded with Base64) Authorization={hash}",
                sentences.join(" ")
            ))
        };
        let pair = |fault: &str, hash: &str| Some(invalid_pair(fault, hash));
        let (eq, key) = ("missing equal-sign", "missing key");
        let rows = [
            (
                "garbage".to_owned(),
                true,
                pair(eq, "zUZdJX3JKFekvINdpUsyc8qq7W43kESi0fduBwuIskY="),
            ),
            (
                "garbage".to_owned(),
                false,
                pair(eq, "zUZdJX3JKFekvINdpUsyc8qq7W43kESi0fduBwuIskY="),
            ),
            (
                format!("{cred}, garbage"),
                true,
                pair(eq, "raKX9hF1xLUy7XPKMAM0+dmi+qVrXW2d2n+tved57HE="),
            ),
            (
                format!("{cred}, {sh}, garbage"),
                true,
                pair(eq, "qErYEkNA/5iER04RO9L1nwuBpwTS0Al6aU3ZhxUwfjU="),
            ),
            (
                format!("garbage, {cred}, other"),
                true,
                pair(eq, "nV4ediETbyS3nb7oiI1GKaAyNe048olreKS3Mnm4aH0="),
            ),
            (
                format!("garbage, {cred}, {sh}, {sig}"),
                true,
                hashed(&[c, s, h], "MKpzcER9KN5tEYeGylJzY6gXFkermfCulzFYR9rDoeY="),
            ),
            (
                format!("garbage, {cred}, {sh}, {sig}"),
                false,
                hashed(
                    &[c, s, h, d],
                    "MKpzcER9KN5tEYeGylJzY6gXFkermfCulzFYR9rDoeY=",
                ),
            ),
            (
                format!("{cred}, garbage, {sig}"),
                true,
                hashed(&[h], "XxXP+oTegSH7jW/9qYkypJfgf+QMoNoCSXH3OiI61eo="),
            ),
            (
                format!("{cred}, garbage, {sh}, {sig}"),
                true,
                hashed(&[s, h], "uE2rIgMfqZkcW9sI8WY6XPapoRWz+6JhBT0EMXzBmhY="),
            ),
            (
                format!("{cred}, {sh}, garbage, {sig}"),
                true,
                hashed(&[s], "DDP5alHsYipYOhSJIxIOsodLSYtFTg2dbjE1WzLe/fE="),
            ),
            (
                format!("{cred3}, garbage, {sh}, other"),
                true,
                hashed(&[s, h], "AWgdenNFG450EUn2784N/1sBGXoZbGTs7JyicQdLYSQ="),
            ),
            (
                format!("{cred3},, {sh}, {sig}"),
                true,
                hashed(&[s, h], "95kcPKF8ljMO2he5Vs0+g5Mc2o3Q9UhTxu+FsjsEv0g="),
            ),
            (
                format!(
                    "Credential=AKIAIOSFODNN7EXAMPLE/20261202/us-east-1 /dynamodb/aws4_request, \
                     {sh}, {sig}"
                ),
                true,
                hashed(&[s, h], "Wrpzc23p6hW36/UT3MDIcA+GPYTP5doks0/Wyi3TI9g="),
            ),
            (
                format!("{cred}, {sh},"),
                true,
                hashed(&[s], "opQnYvucyFfZtVssydFy/t1inUJ/vvAnccMZsrcOc9Y="),
            ),
            (
                format!("Credential=, {sh}, {sig}"),
                true,
                hashed(&[c], "XaHs7MwiVkNo988iy+AVjkmUhMPsyMvTOFqVAWPjvl4="),
            ),
            (
                "=x".to_owned(),
                true,
                pair(key, "ZzAuviaOfeYu2+eCrfxsQ3Yn14mlJRh9b9MgRol8IVU="),
            ),
            (
                format!("=x, {cred3}, {sh}, {sig}"),
                true,
                pair(key, "C7/PnEsO9l0Oq4maV22+Z2AEHv9ufcMuLsutg7U1kgA="),
            ),
            (
                format!("{cred3}, {sh}, =x"),
                true,
                pair(key, "XwpNKTtOgt8UKFUEExmm97FRqRd4mvsbZUTuYk/xzeM="),
            ),
            (
                format!("{cred}, {sh}, {sig}, garbage"),
                false,
                hashed(&[d], "U3lyEcUHEwxYlrRXadMfltDncCMb67cWGH43Y+QycAs="),
            ),
            (format!("{cred}, {sh}, {sig}, garbage"), true, None),
            (format!("{cred} {sh} {sig}"), true, None),
            (format!(",{cred}, {sh}, {sig}"), true, None),
            (format!(",,{cred}, {sh}, {sig}"), true, None),
            (format!(" ,{cred}, {sh}, {sig}"), true, None),
            (format!(", ,{cred}, {sh}, {sig}"), true, None),
            (format!(",  ,{cred}, {sh}, {sig}"), true, None),
            (format!(", , ,{cred}, {sh}, {sig}"), true, None),
            (format!(" , ,{cred}, {sh}, {sig}"), true, None),
            (format!(",\t,{cred}, {sh}, {sig}"), true, None),
            (format!(", ,,{cred}, {sh}, {sig}"), true, None),
            (format!(", \t{cred}, {sh}, {sig}"), true, None),
            (format!(", , \t{cred}, {sh}, {sig}"), true, None),
            (format!(",\u{a0},{cred}, {sh}, {sig}"), true, None),
            (format!(",\u{85},{cred}, {sh}, {sig}"), true, None),
            (format!("\u{a0},{cred}, {sh}, {sig}"), true, None),
            (format!("\u{85},{cred}, {sh}, {sig}"), true, None),
            (
                ", , ,".to_owned(),
                true,
                hashed(&[c, s, h], "GjVqH3bKOO+qBr1EykvQrSvhCDaZVGulBxkRH+z/cPU="),
            ),
            (
                ", ,,".to_owned(),
                true,
                hashed(&[c, s, h], "7oaQSJn5VLAQgWC8G3fFIu3adAbMoTYv7iXewBORScc="),
            ),
            (
                " , , , ,".to_owned(),
                true,
                hashed(&[c, s, h], "1GICyoHlCXpK+xO2b62/j5XpY5im9ffbwNKhs4Ee6Mo="),
            ),
            (
                format!(", ,Credential, {sh}, {sig}"),
                true,
                pair(eq, "atSi21bVdkT4TO5DpmOjkJ1EdoGaJW/rd5SCsbKAEGI="),
            ),
            (
                format!(", {cred7}, {sh}, {sig}"),
                true,
                hashed(&[c, s, h], "9XXaBEhISWze2q3Bkv297KZCSFHWbBToM5EY4kqhRuc="),
            ),
            (
                format!(",\t {cred}, {sh}, {sig}"),
                true,
                hashed(&[c, s, h], "KxZOyVi0TwBJkTN6RM7XoZikszkPAQZsltiBE9HU+D4="),
            ),
            (
                format!(", ,\t {cred}, {sh}, {sig}"),
                true,
                hashed(&[c, s, h], "huXzmakJTNKuANrP1+CRcflsqoa8H3ZpwxODbxsZ56I="),
            ),
            (
                format!("Credential, {sh}, {sig}"),
                true,
                pair(eq, "Fx9PvRrEUlO9a1hoZAuZt3FLGtmhqrS/pjPVdAxNH9g="),
            ),
            (
                format!("{cred}, SignedHeaders, {sig}"),
                true,
                pair(eq, "AvpDKeQhCHKK2pDO2wEHgTgdYjS0cXnIgFhBQEIibxk="),
            ),
            (
                format!("Signature, {sh}, {sig}"),
                true,
                pair(eq, "R+snMvIayLhBPXNVCCsY9ghIeHvrNYtbUX6SjuQmyvM="),
            ),
            (
                format!("CredentialX, {sh}, {sig}"),
                true,
                pair(eq, "URsDl9yM6eZetIAkaE/qoqEV85aojjpNZ2xsID606AU="),
            ),
            (
                format!("{sh}, Credential, {sig}"),
                true,
                pair(eq, "2XKTJpUISn7gmQng79A7yBoAOo8NvNtrApzvq7qp8TA="),
            ),
            (
                format!("{cred}, Credential, {sig}"),
                true,
                hashed(&[h], "TQvdAF4t3a3tey/iSMlNKsw2MjjsUEdnTcQa6MklOK0="),
            ),
        ];
        for (pairs, has_date, want) in rows {
            let header = format!("AWS4-HMAC-SHA256 {pairs}");
            let bytes: Vec<u8> = header.chars().map(|ch| u8::try_from(ch).unwrap()).collect();
            let got = parse_authorization(&bytes, has_date, true)
                .err()
                .map(|e| e.message().to_owned());
            assert_eq!(got, want, "{header} {has_date}");
        }
        // Measured 2026-12-03: a comma and a space, or two commas, after the
        // algorithm end it, and DynamoDB went on to the key lookup. Measured
        // 2026-12-08 and 2027-01-01 with PutItem: after a comma, DynamoDB reads
        // the parts after the signature by key. After a space, they are part of
        // the signature. They are also part of it after a comma when the first
        // `Credential=` after a space names a key ID. After two commas, or a
        // comma and a tab, that part leaves all three parameters missing.
        // Measured 2027-01-02 on PutItem: two commas and a space, or a comma
        // and `x`, after the algorithm leave all three parameters missing.
        // With `Signature` before `SignedHeaders`, they leave `Credential` and
        // `SignedHeaders` missing. #1292 records that text on GetItem and
        // PutItem on 2026-12-29. DynamoDB refuses `{alg}, , {parts}` and
        // `{alg},{sig}, {cred3}, {sh}`, and their text here is the parse's
        // own, not measured. `Ok` holds what the signature has after its 64
        // zeros, and `{hash}` stands for the hash of the value.
        let alg = "AWS4-HMAC-SHA256";
        let parts = format!("{cred3}, {sh}, {sig}");
        let later = format!(", {cred3}");
        let other = ", Credential=x/20261203/us-east-1/dynamodb/aws4_request";
        let five = "Credential must have exactly 5 slash-delimited elements, \
                    e.g. keyid/date/region/service/term, got 'x'";
        let missing = hashed(&[c, s, h], "{hash}").unwrap();
        let no_cred = hashed(&[c, h], "{hash}").unwrap();
        let rows = [
            (format!("{alg}, {parts}"), Ok("")),
            (format!("{alg},,{parts}"), Ok("")),
            (format!("{alg},{parts},"), Ok("")),
            (format!("{alg} {parts},"), Ok(",")),
            (format!("{alg}, {parts},"), Ok(",")),
            (format!("{alg},{parts}, Credential=x"), Err(five.to_owned())),
            (format!("{alg} {parts}, Credential=x"), Ok(", Credential=x")),
            (
                format!("{alg}, {parts}, Credential=x"),
                Ok(", Credential=x"),
            ),
            (format!("{alg},{parts} x"), Err(invalid_pair(eq, "{hash}"))),
            (format!("{alg} {parts} x"), Ok(" x")),
            (format!("{alg}, {parts} x"), Ok(" x")),
            (format!("{alg},{parts}{later}"), Ok(later.as_str())),
            (format!("{alg},{parts}{}", &later[1..]), Ok(&later[1..])),
            (format!("{alg},{parts},{}", &later[2..]), Ok("")),
            (format!("{alg},{parts}\t{}", &later[2..]), Ok("")),
            (format!("{alg},{parts}{other}"), Ok("")),
            (format!("{alg},,{parts}{later}"), Err(missing.clone())),
            (format!("{alg},\t{parts}{later}"), Err(missing.clone())),
            (format!("{alg}, , {parts}"), Err(missing.clone())),
            (format!("{alg},, {parts}"), Err(missing.clone())),
            (format!("{alg},x {parts}"), Err(missing.clone())),
            (format!("{alg},{sig}, {cred3}, {sh}"), Err(missing)),
            (
                format!("{alg},, {cred3}, {sig}, {sh}"),
                Err(no_cred.clone()),
            ),
            (format!("{alg},x {cred3}, {sig}, {sh}"), Err(no_cred)),
        ];
        for (header, want) in rows {
            let hash = BASE64.encode(Sha256::digest(&header));
            let want = want
                .map(|tail| format!("{}{tail}", "0".repeat(64)))
                .map_err(|text| text.replace("{hash}", &hash));
            let got = parse_authorization(header.as_bytes(), true, true)
                .map(|parsed| parsed.signature)
                .map_err(|e| e.message().to_owned());
            assert_eq!(got, want, "{header}");
        }
    }

    /// Measured 2026-12-02 on PutItem: a part after the signature is part of
    /// the signature, which then does not match.
    #[test]
    fn the_signature_of_an_item_operation_is_the_rest_of_the_value() {
        let header = "AWS4-HMAC-SHA256 \
            Credential=AKIAIOSFODNN7EXAMPLE/20261202/us-east-1/dynamodb/aws4_request, \
            SignedHeaders=host, Signature=abc, garbage";
        assert_eq!(
            parse_authorization(header.as_bytes(), true, true)
                .unwrap()
                .signature,
            "abc, garbage"
        );
    }

    #[test]
    fn reject_bad_credential_format() {
        let header = "AWS4-HMAC-SHA256 Credential=AKID/20260415/us-east-1, \
            SignedHeaders=host, Signature=abc";
        assert!(parse_authorization(header.as_bytes(), true, false).is_err());
    }

    /// Measured 2026-11-21 with a `Date` value the service refuses: a missing
    /// parameter, a part with no '=' and `AWS4-` in another case come first,
    /// and the date before the `Bearer` answer, another algorithm and the
    /// credential's form.
    #[test]
    fn the_date_check_runs_after_the_missing_parameters() {
        let cred = "Credential=AKID/20260415/us-east-1/dynamodb/aws4_request";
        let rest = format!("{cred}, SignedHeaders=host, Signature=abc");
        let rows = [
            (
                format!("AWS4-HMAC-SHA256 {cred}, SignedHeaders=host"),
                false,
            ),
            (
                "AWS4-HMAC-SHA256 Credential, SignedHeaders=host, Signature=abc".to_owned(),
                false,
            ),
            (format!("aws4-hmac-sha256 {rest}"), false),
            (format!("Bearer {rest}"), true),
            (format!("AWS4-X {rest}"), true),
            (
                "AWS4-HMAC-SHA256 Credential=x, SignedHeaders=host, Signature=abc".to_owned(),
                true,
            ),
            (format!("AWS4-HMAC-SHA256 {rest}"), true),
        ];
        let date = || Err::<(), _>(incomplete("date"));
        for (header, date_first) in rows {
            let got = parse_authorization_with_date_check(header.as_bytes(), true, false, date);
            let is_date = matches!(&got, Err(DynamoDbError::IncompleteSignature(m)) if m == "date");
            assert_eq!(is_date, date_first, "{header}: {got:?}");
        }
    }

    #[test]
    fn reject_oversized_header() {
        // S-2: Headers exceeding 8 KB must be rejected.
        let header = "A".repeat(8 * 1024 + 1);
        assert!(parse_authorization(header.as_bytes(), true, false).is_err());
    }
}

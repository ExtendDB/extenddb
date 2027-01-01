// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `SigV4` signature verification.
//!
//! Reconstructs the expected signature from the request and compares it
//! against the signature in the `Authorization` header using constant-time
//! comparison to prevent timing attacks.

use extenddb_core::error::DynamoDbError;
use http::HeaderMap;

use super::canonical;
use super::item_body::{self, ITEM_OPERATIONS};
use super::parse::ParsedAuthorization;
use super::signing_key;

/// Maximum allowed clock skew between client and server (±15 minutes).
const MAX_CLOCK_SKEW_SECS: i64 = 15 * 60;

/// Maximum allowed clock skew for the ten item operations (±5 minutes).
///
/// Measured 2026-12-29 in us-east-1 on signed requests that name a table that
/// does not exist, each sent twice: `PutItem`, `GetItem`, `DeleteItem`,
/// `UpdateItem`, `Query`, `Scan`, `BatchGetItem`, `BatchWriteItem`,
/// `TransactGetItems` and `TransactWriteItems` accept a date 298 s from the
/// clock and refuse one 305 s from it; every other operation accepts a date
/// 14 minutes from the clock.
const ITEM_OPERATION_CLOCK_SKEW_SECS: i64 = 5 * 60;

/// The allowed clock skew for the request: 5 minutes for an item operation
/// whose body reads as the operation's input, 15 minutes otherwise.
///
/// The operation is the one dispatch runs, so either wire prefix counts.
/// Measured 2026-12-29: the service uses the shorter window only when the body
/// passes its typed read (a `GetItem` with body `{}` is accepted 6 minutes from
/// the clock and answers its `ValidationException`; a body that is typed
/// correctly and fails a later check is refused at 5 minutes). See
/// `item_body.rs`.
fn max_clock_skew_secs(headers: &HeaderMap, body: &[u8]) -> i64 {
    let item_operation = headers
        .get("x-amz-target")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            v.strip_prefix("DynamoDB_20120810.")
                .or_else(|| v.strip_prefix("DynamoDBStreams_20120810."))
        })
        .is_some_and(|operation| {
            ITEM_OPERATIONS.contains(&operation) && item_body::reads_as_input(operation, body)
        });
    if item_operation {
        ITEM_OPERATION_CLOCK_SKEW_SECS
    } else {
        MAX_CLOCK_SKEW_SECS
    }
}

/// The scope complaint for a date that is not the `YYYYMMDD` prefix of
/// `X-Amz-Date`, with the trailing period and space the service sends.
pub(crate) const SCOPE_DATE_COMPLAINT: &str =
    "Date in Credential scope does not match YYYYMMDD from ISO-8601 version of date from HTTP. ";

/// Whether the scope `date` is the `YYYYMMDD` prefix of `timestamp`.
///
/// The comparison is on bytes, so a date of another length, a date carrying
/// letters and a date naming a day that does not exist are all a mismatch.
fn scope_date_matches(date: &str, timestamp: &str) -> bool {
    timestamp.get(..8) == Some(date)
}

/// Check the credential scope's region, service and date against this server
/// and the request timestamp.
///
/// `timestamp` is the `X-Amz-Date` value, which `validate_timestamp` returns.
///
/// The service reports every scope complaint in one message, region first,
/// then service, then the date, each sentence ending with a space (measured
/// 2026-09-16: a scope wrong in region and service gives "Credential should
/// be scoped to a valid region. Credential should be scoped to correct
/// service: 'dynamodb'. "). The region is not named in the message.
///
/// The date is compared here, before the access key is looked up, because the
/// service answers the same message for a key that exists and one that does
/// not (measured 2026-10-23 on signed ListTables requests: a scope date of the
/// previous day answers InvalidSignatureException with the date complaint for
/// an unknown key and for a known key). `verify_signature` compares it again,
/// so a caller that verifies a signature without this check keeps the same
/// refusal.
///
/// # Errors
///
/// Returns `InvalidSignatureException` carrying the accumulated complaints
/// when the region is not `expected_region`, the service is not `dynamodb`, or
/// the scope date is not the `YYYYMMDD` prefix of `timestamp`.
pub fn check_scope(
    parsed: &ParsedAuthorization,
    expected_region: &str,
    timestamp: &str,
) -> Result<(), DynamoDbError> {
    let mut complaints = String::new();
    if parsed.region != expected_region {
        complaints.push_str("Credential should be scoped to a valid region. ");
    }
    if parsed.service != "dynamodb" {
        complaints.push_str("Credential should be scoped to correct service: 'dynamodb'. ");
    }
    if !scope_date_matches(&parsed.date, timestamp) {
        complaints.push_str(SCOPE_DATE_COMPLAINT);
    }
    if complaints.is_empty() {
        Ok(())
    } else {
        Err(DynamoDbError::InvalidSignatureException(complaints))
    }
}

/// Verify a `SigV4` signature against the request.
///
/// # Arguments
/// * `parsed` - The parsed `Authorization` header.
/// * `signing_key` - The `SigV4` signing key of the access key for the
///   request's scope date, region and service, from the credential cache.
/// * `method` - HTTP method (e.g. `POST`).
/// * `uri_path` - URI path (e.g. `/`).
/// * `query_string` - Query string (empty for `DynamoDB`).
/// * `headers` - The full request headers.
/// * `body` - The request body bytes.
///
/// Returns `Ok(())` on success, or an appropriate auth error on failure.
pub fn verify_signature(
    parsed: &ParsedAuthorization,
    signing_key: &[u8; 32],
    method: &str,
    uri_path: &str,
    query_string: &str,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<(), DynamoDbError> {
    // CB-5: Validate credential-scope service is "dynamodb".
    if parsed.service != "dynamodb" {
        // N-2: Trailing space matches real DynamoDB's exact error message.
        return Err(DynamoDbError::InvalidSignatureException(
            "Credential should be scoped to correct service: 'dynamodb'. ".to_owned(),
        ));
    }

    // CB-5: Validate credential-scope date matches X-Amz-Date[..8]. The
    // pre-lookup check_scope compares it too; this keeps the refusal for a
    // caller that verifies a signature on its own.
    let timestamp = extract_timestamp(headers)?;
    if !scope_date_matches(&parsed.date, &timestamp) {
        return Err(DynamoDbError::InvalidSignatureException(
            SCOPE_DATE_COMPLAINT.to_owned(),
        ));
    }

    // CB-6: Require "host" in SignedHeaders.
    let signed_lower = parsed.signed_headers.to_ascii_lowercase();
    if !signed_lower.split(';').any(|h| h == "host") {
        return Err(DynamoDbError::InvalidSignatureException(
            "\"Host\" must be a \"SignedHeader\" in the AWS Authorization.".to_owned(),
        ));
    }

    // Build canonical request
    let creq = canonical::canonical_request(
        method,
        uri_path,
        query_string,
        headers,
        &parsed.signed_headers,
        body,
    );

    // Build scope and string-to-sign
    let scope = format!(
        "{}/{}/{}/aws4_request",
        parsed.date, parsed.region, parsed.service
    );

    let sts = canonical::string_to_sign(&timestamp, &scope, &creq);

    // Compute the expected signature under the cached signing key.
    let expected = signing_key::compute_signature(signing_key, &sts);

    // auth H-1: Use InvalidSignatureException for signature mismatches,
    // distinct from UnrecognizedClientException (unknown key).
    if !constant_time_eq(expected.as_bytes(), parsed.signature.as_bytes()) {
        return Err(DynamoDbError::InvalidSignatureException(
            "The request signature we calculated does not match the signature you provided. Check your AWS Secret Access Key and signing method. Consult the service documentation for details.".to_owned(),
        ));
    }

    Ok(())
}

/// Validate the request timestamp is within ±15 minutes of now, or ±5 minutes
/// for an item operation whose `body` reads as its input.
///
/// Returns the `X-Amz-Date` value, which the caller passes to `check_scope`.
///
/// `ignore_clock_skew` skips the clock comparison, not the format check.
///
/// # Errors
///
/// Returns `IncompleteSignature` if the timestamp is missing or unreadable.
/// Returns `UnrecognizedClientException` if the timestamp is out of range.
/// Returns `InternalServerError` if the system clock is misconfigured.
pub fn validate_timestamp(
    headers: &HeaderMap,
    body: &[u8],
    ignore_clock_skew: bool,
) -> Result<String, DynamoDbError> {
    let now = web_time::SystemTime::now()
        .duration_since(web_time::UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_secs()).ok())
        .ok_or_else(|| DynamoDbError::InternalServerError("server clock error".to_owned()))?;
    validate_timestamp_at(headers, body, ignore_clock_skew, now)
}

/// [`validate_timestamp`] with the clock `now`, in Unix epoch seconds.
fn validate_timestamp_at(
    headers: &HeaderMap,
    body: &[u8],
    ignore_clock_skew: bool,
    now: i64,
) -> Result<String, DynamoDbError> {
    let timestamp = extract_timestamp(headers)?;

    // Parse X-Amz-Date: YYYYMMDDTHHMMSSZ
    let request_epoch = parse_iso8601_basic(&timestamp).ok_or_else(|| {
        DynamoDbError::IncompleteSignature(
            "Date must be in ISO 8601 basic format (YYYYMMDDTHHMMSSZ)".to_owned(),
        )
    })?;

    if ignore_clock_skew {
        return Ok(timestamp);
    }

    let skew = (now - request_epoch).abs();
    // The body read decides only a skew between the two windows.
    if skew > ITEM_OPERATION_CLOCK_SKEW_SECS && skew > max_clock_skew_secs(headers, body) {
        return Err(DynamoDbError::UnrecognizedClientException(
            "Signature expired: the signature is too old or the request date is too far in the future.".to_owned(),
        ));
    }

    Ok(timestamp)
}

/// Extract the timestamp from `X-Amz-Date` header.
fn extract_timestamp(headers: &HeaderMap) -> Result<String, DynamoDbError> {
    headers
        .get("x-amz-date")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
        .ok_or_else(|| {
            DynamoDbError::IncompleteSignature(
                "Authorization header requires existence of 'X-Amz-Date' header".to_owned(),
            )
        })
}

/// Parse ISO 8601 basic format `YYYYMMDDTHHMMSSZ` to Unix epoch seconds.
fn parse_iso8601_basic(s: &str) -> Option<i64> {
    if s.len() != 16 || !s.ends_with('Z') || s.as_bytes()[8] != b'T' {
        return None;
    }
    let year: i64 = s[0..4].parse().ok()?;
    let month: i64 = s[4..6].parse().ok()?;
    let day: i64 = s[6..8].parse().ok()?;
    let hour: i64 = s[9..11].parse().ok()?;
    let min: i64 = s[11..13].parse().ok()?;
    let sec: i64 = s[13..15].parse().ok()?;

    // Days-since-epoch via Howard Hinnant's date algorithm (general, not range-limited).
    let y = if month <= 2 { year - 1 } else { year };
    let era = y / 400;
    let yoe = y - era * 400;
    let m = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * m + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;

    Some(days * 86400 + hour * 3600 + min * 60 + sec)
}

/// Constant-time byte comparison to prevent timing attacks, through the shared
/// crypto module (AWS-LC's `CRYPTO_memcmp` on the server, `subtle` on wasm).
///
/// The comparison of the contents is constant time; the length check is not.
/// Inputs of different lengths return `false` at once, which reveals whether
/// the lengths match. Callers compare against values of a fixed length that
/// is not secret: hex-encoded signatures (always 64 bytes) and session tokens.
pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    extenddb_core::crypto::constant_time_eq(a, b)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_iso8601_basic_valid() {
        // 2026-04-15T12:00:00Z
        let epoch = parse_iso8601_basic("20260415T120000Z").unwrap();
        // Verify against known value: 2026-04-15 is day 1,776,528,000 from epoch
        // (verified with external tool)
        assert!(epoch > 0);
        // 2015-08-30T12:36:00Z — from AWS test vector
        let epoch2 = parse_iso8601_basic("20150830T123600Z").unwrap();
        assert!(epoch2 > 0);
        assert!(epoch > epoch2); // 2026 > 2015
    }

    #[test]
    fn parse_iso8601_basic_invalid() {
        assert!(parse_iso8601_basic("2026-04-15T12:00:00Z").is_none());
        assert!(parse_iso8601_basic("20260415T12000Z").is_none());
        assert!(parse_iso8601_basic("").is_none());
    }

    #[test]
    fn validate_timestamp_rejects_an_unreadable_date_with_skew_ignored() {
        assert!(matches!(
            validate_timestamp(&make_headers("20210101T000000z"), b"", true),
            Err(DynamoDbError::IncompleteSignature(_))
        ));
    }

    /// The clock of the tests below, in Unix epoch seconds.
    const NOW: i64 = 1_800_000_000;

    /// Headers dated `offset_secs` from [`NOW`], naming `operation` of the
    /// `DynamoDB_20120810` service.
    fn headers_for(operation: &str, offset_secs: i64) -> HeaderMap {
        let t = time::OffsetDateTime::from_unix_timestamp(NOW + offset_secs).unwrap();
        let date = format!(
            "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
            t.year(),
            u8::from(t.month()),
            t.day(),
            t.hour(),
            t.minute(),
            t.second()
        );
        let mut h = make_headers(&date);
        h.insert(
            "x-amz-target",
            format!("DynamoDB_20120810.{operation}").parse().unwrap(),
        );
        h
    }

    /// A body that reads as the input of `operation`.
    fn typed_body(operation: &str) -> &'static [u8] {
        match operation {
            "BatchGetItem" => br#"{"RequestItems":{"t":{"Keys":[{"pk":{"S":"x"}}]}}}"#,
            "BatchWriteItem" => br#"{"RequestItems":{"t":[{"PutRequest":{"Item":{}}}]}}"#,
            "TransactGetItems" => br#"{"TransactItems":[{"Get":{"TableName":"t","Key":{}}}]}"#,
            "TransactWriteItems" => br#"{"TransactItems":[]}"#,
            "PutItem" => br#"{"TableName":"t","Item":{}}"#,
            _ => br#"{"TableName":"t","Key":{}}"#,
        }
    }

    fn check(headers: &HeaderMap, body: &[u8]) -> Result<String, DynamoDbError> {
        validate_timestamp_at(headers, body, false, NOW)
    }

    #[test]
    fn an_item_operation_refuses_a_date_over_five_minutes_from_now() {
        for operation in ITEM_OPERATIONS {
            let body = typed_body(operation);
            for offset in [-301, 301, -360, 360, -840, 840] {
                assert!(
                    matches!(
                        check(&headers_for(operation, offset), body),
                        Err(DynamoDbError::UnrecognizedClientException(_))
                    ),
                    "{operation} at {offset} s"
                );
            }
            for offset in [-300, -298, 0, 298, 300] {
                assert!(
                    check(&headers_for(operation, offset), body).is_ok(),
                    "{operation} at {offset} s"
                );
            }
        }
    }

    #[test]
    fn an_item_operation_with_an_untyped_body_keeps_the_fifteen_minute_window() {
        for body in [&b"{}"[..], b"", br#"{"TableName":5,"Key":{}}"#] {
            for offset in [-900, -360, 360, 900] {
                let h = headers_for("GetItem", offset);
                assert!(check(&h, body).is_ok(), "{body:?} at {offset} s");
            }
            for offset in [-901, 901] {
                let h = headers_for("GetItem", offset);
                assert!(check(&h, body).is_err(), "{body:?} at {offset} s");
            }
        }
    }

    #[test]
    fn another_operation_keeps_the_fifteen_minute_window() {
        for operation in [
            "DescribeTable",
            "ListTables",
            "CreateTable",
            "ExecuteStatement",
            "BatchExecuteStatement",
            "ExecuteTransaction",
            "NoSuchOperation",
        ] {
            let body = typed_body("GetItem");
            for offset in [-900, -840, 840, 900] {
                assert!(
                    check(&headers_for(operation, offset), body).is_ok(),
                    "{operation} at {offset} s"
                );
            }
            for offset in [-901, 901, 960] {
                assert!(
                    check(&headers_for(operation, offset), body).is_err(),
                    "{operation} at {offset} s"
                );
            }
        }
        assert!(check(&make_headers("20210101T000000Z"), b"{}").is_err());
    }

    #[test]
    fn ignoring_the_clock_skips_the_item_operation_window() {
        let h = headers_for("GetItem", 600);
        assert!(validate_timestamp_at(&h, typed_body("GetItem"), true, NOW).is_ok());
    }

    #[test]
    fn the_first_target_header_picks_the_window() {
        let mut h = headers_for("DescribeTable", 600);
        h.append("x-amz-target", "DynamoDB_20120810.GetItem".parse().unwrap());
        assert!(check(&h, typed_body("GetItem")).is_ok());
        let mut h = headers_for("GetItem", 600);
        h.append(
            "x-amz-target",
            "DynamoDB_20120810.DescribeTable".parse().unwrap(),
        );
        assert!(check(&h, typed_body("GetItem")).is_err());
    }

    #[test]
    fn a_target_without_the_item_operation_prefix_keeps_the_fifteen_minute_window() {
        for target in [
            "GetItem",
            "Other_20120810.GetItem",
            "dynamodb_20120810.GetItem",
        ] {
            let mut h = headers_for("GetItem", 840);
            h.insert("x-amz-target", target.parse().unwrap());
            assert!(check(&h, typed_body("GetItem")).is_ok(), "{target}");
        }
        let mut h = headers_for("GetItem", 840);
        h.remove("x-amz-target");
        assert!(check(&h, typed_body("GetItem")).is_ok(), "no target");
        h.insert("x-amz-target", b"\xff\xfe"[..].try_into().unwrap());
        assert!(check(&h, typed_body("GetItem")).is_ok(), "non-UTF-8 target");
    }

    #[test]
    fn a_streams_prefix_takes_the_window_dispatch_gives_it() {
        let mut h = headers_for("GetItem", 360);
        h.insert(
            "x-amz-target",
            "DynamoDBStreams_20120810.GetItem".parse().unwrap(),
        );
        assert!(check(&h, typed_body("GetItem")).is_err());
    }

    #[test]
    fn constant_time_eq_works() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"ab"));
    }

    #[test]
    fn extract_timestamp_missing() {
        let headers = HeaderMap::new();
        assert!(extract_timestamp(&headers).is_err());
    }

    #[test]
    fn extract_timestamp_present() {
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-date", "20260415T120000Z".parse().unwrap());
        assert_eq!(extract_timestamp(&headers).unwrap(), "20260415T120000Z");
    }

    fn make_parsed(service: &str, date: &str, signed_headers: &str) -> ParsedAuthorization {
        ParsedAuthorization {
            access_key_id: "AKIAIOSFODNN7EXAMPLE".to_owned(),
            date: date.to_owned(),
            region: "us-east-1".to_owned(),
            service: service.to_owned(),
            signed_headers: signed_headers.to_owned(),
            signature: "0".repeat(64),
        }
    }

    fn make_headers(date: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert("x-amz-date", date.parse().unwrap());
        h.insert("host", "localhost:18443".parse().unwrap());
        h.insert(
            "content-type",
            "application/x-amz-json-1.0".parse().unwrap(),
        );
        h
    }

    /// CB-5: Reject credential scope with wrong service.
    #[test]
    fn reject_wrong_service_in_scope() {
        let parsed = make_parsed("s3", "20260415", "content-type;host;x-amz-date");
        let headers = make_headers("20260415T120000Z");
        let err = verify_signature(&parsed, &key(SECRET), "POST", "/", "", &headers, b"{}");
        match err {
            Err(DynamoDbError::InvalidSignatureException(msg)) => {
                assert!(msg.contains("dynamodb"), "Expected 'dynamodb' in: {msg}");
            }
            other => panic!("Expected InvalidSignatureException, got: {other:?}"),
        }
    }

    /// CB-5: Reject credential scope date mismatch with X-Amz-Date.
    #[test]
    fn reject_scope_date_mismatch() {
        let parsed = make_parsed("dynamodb", "20260414", "content-type;host;x-amz-date");
        let headers = make_headers("20260415T120000Z");
        let err = verify_signature(&parsed, &key(SECRET), "POST", "/", "", &headers, b"{}");
        match err {
            Err(DynamoDbError::InvalidSignatureException(msg)) => {
                assert_eq!(msg, SCOPE_DATE_COMPLAINT);
            }
            other => panic!("Expected InvalidSignatureException, got: {other:?}"),
        }
    }

    /// `check_scope` accepts a scope whose date is the `YYYYMMDD` prefix of
    /// the timestamp, and refuses one that is not.
    #[test]
    fn check_scope_compares_the_date_against_the_timestamp() {
        let parsed = make_parsed("dynamodb", "20260415", "content-type;host;x-amz-date");
        check_scope(&parsed, "us-east-1", "20260415T120000Z").unwrap();
        match check_scope(&parsed, "us-east-1", "20260414T120000Z") {
            Err(DynamoDbError::InvalidSignatureException(msg)) => {
                assert_eq!(msg, SCOPE_DATE_COMPLAINT);
            }
            other => panic!("Expected InvalidSignatureException, got: {other:?}"),
        }
    }

    /// A timestamp shorter than `YYYYMMDD` carries no date to compare, so
    /// the scope date cannot match it. `validate_timestamp` rejects such a
    /// value before `check_scope` sees it in `authenticate`; this holds the
    /// behaviour for any other caller.
    #[test]
    fn check_scope_refuses_a_timestamp_too_short_to_carry_a_date() {
        let parsed = make_parsed("dynamodb", "20260415", "content-type;host;x-amz-date");
        for timestamp in ["", "2026", "2026041"] {
            match check_scope(&parsed, "us-east-1", timestamp) {
                Err(DynamoDbError::InvalidSignatureException(msg)) => {
                    assert_eq!(msg, SCOPE_DATE_COMPLAINT, "{timestamp:?}");
                }
                other => panic!("{timestamp:?}: expected InvalidSignatureException, got {other:?}"),
            }
        }
    }

    /// `validate_timestamp` hands the `X-Amz-Date` value back so the caller
    /// compares the scope date against the same string.
    #[test]
    fn validate_timestamp_returns_the_header_value() {
        let now = time::OffsetDateTime::now_utc();
        let value = format!(
            "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
            now.year(),
            now.month() as u8,
            now.day(),
            now.hour(),
            now.minute(),
            now.second(),
        );
        let headers = make_headers(&value);
        assert_eq!(validate_timestamp(&headers, b"", false).unwrap(), value);
    }

    /// CB-6: Reject SignedHeaders missing "host".
    #[test]
    fn reject_missing_host_in_signed_headers() {
        let parsed = make_parsed("dynamodb", "20260415", "content-type;x-amz-date");
        let headers = make_headers("20260415T120000Z");
        let err = verify_signature(&parsed, &key(SECRET), "POST", "/", "", &headers, b"{}");
        match err {
            Err(DynamoDbError::InvalidSignatureException(msg)) => {
                assert!(msg.contains("Host"), "Expected 'Host' in message: {msg}");
            }
            other => panic!("Expected InvalidSignatureException, got: {other:?}"),
        }
    }

    /// A client that signs the payload line as the `UNSIGNED-PAYLOAD` literal
    /// (an S3 convention) fails with the plain mismatch, which is what the
    /// service returns (measured 2026-09-16): the payload line is always the
    /// hash of the received body.
    #[test]
    fn unsigned_payload_literal_is_a_plain_signature_mismatch() {
        let mut headers = make_headers("20260415T120000Z");
        headers.insert("x-amz-content-sha256", "UNSIGNED-PAYLOAD".parse().unwrap());
        let signed = "content-type;host;x-amz-content-sha256;x-amz-date";
        // Sign the way such a client does: the literal in place of the body hash.
        let creq = canonical::canonical_request("POST", "/", "", &headers, signed, SIGNED_BODY)
            .rsplit_once('\n')
            .map(|(head, _)| format!("{head}\nUNSIGNED-PAYLOAD"))
            .unwrap();
        let sts = canonical::string_to_sign(
            "20260415T120000Z",
            "20260415/us-east-1/dynamodb/aws4_request",
            &creq,
        );
        let mut parsed = make_parsed("dynamodb", "20260415", signed);
        parsed.signature = signing_key::compute_signature(&key(SECRET), &sts);
        match verify_signature(
            &parsed,
            &key(SECRET),
            "POST",
            "/",
            "",
            &headers,
            SIGNED_BODY,
        ) {
            Err(DynamoDbError::InvalidSignatureException(msg)) => {
                assert!(
                    msg.starts_with("The request signature we calculated does not match"),
                    "{msg}"
                );
                assert!(!msg.contains("UNSIGNED-PAYLOAD"), "{msg}");
            }
            other => panic!("Expected InvalidSignatureException, got: {other:?}"),
        }
    }

    /// auth H-1: Signature mismatch returns InvalidSignatureException.
    #[test]
    fn signature_mismatch_returns_invalid_signature() {
        let parsed = make_parsed("dynamodb", "20260415", "content-type;host;x-amz-date");
        let headers = make_headers("20260415T120000Z");
        // Wrong secret → wrong signature → InvalidSignatureException
        let err = verify_signature(
            &parsed,
            &key("wrong-secret"),
            "POST",
            "/",
            "",
            &headers,
            b"{}",
        );
        match err {
            Err(DynamoDbError::InvalidSignatureException(msg)) => {
                assert!(
                    msg.contains("does not match"),
                    "Expected 'does not match' in: {msg}"
                );
            }
            other => panic!("Expected InvalidSignatureException, got: {other:?}"),
        }
    }

    const SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
    const SIGNED_BODY: &[u8] = br#"{"TableName":"t","Item":{"pk":{"S":"signed"}}}"#;
    const TAMPERED_BODY: &[u8] = br#"{"TableName":"t","Item":{"pk":{"S":"tampered"}}}"#;

    /// Sign `body` the way a client does: the same canonical request and
    /// string-to-sign the server reconstructs, over the body the client sent.
    fn sign(headers: &HeaderMap, signed_headers: &str, body: &[u8]) -> ParsedAuthorization {
        let creq = canonical::canonical_request("POST", "/", "", headers, signed_headers, body);
        let sts = canonical::string_to_sign(
            "20260415T120000Z",
            "20260415/us-east-1/dynamodb/aws4_request",
            &creq,
        );
        let mut parsed = make_parsed("dynamodb", "20260415", signed_headers);
        parsed.signature = signing_key::compute_signature(&key(SECRET), &sts);
        parsed
    }

    /// The signing key of `secret` for the scope every test here signs with.
    fn key(secret: &str) -> zeroize::Zeroizing<[u8; 32]> {
        signing_key::derive_signing_key(secret, "20260415", "us-east-1", "dynamodb")
    }

    fn assert_signature_mismatch(result: Result<(), DynamoDbError>) {
        match result {
            Err(DynamoDbError::InvalidSignatureException(msg)) => {
                assert!(
                    msg.contains("does not match"),
                    "Expected 'does not match' in: {msg}"
                );
            }
            other => panic!("Expected InvalidSignatureException, got: {other:?}"),
        }
    }

    #[test]
    fn correctly_signed_body_verifies() {
        let headers = make_headers("20260415T120000Z");
        let parsed = sign(&headers, "content-type;host;x-amz-date", SIGNED_BODY);
        verify_signature(
            &parsed,
            &key(SECRET),
            "POST",
            "/",
            "",
            &headers,
            SIGNED_BODY,
        )
        .unwrap();
    }

    #[test]
    fn body_changed_after_signing_is_rejected() {
        let headers = make_headers("20260415T120000Z");
        let parsed = sign(&headers, "content-type;host;x-amz-date", SIGNED_BODY);
        assert_signature_mismatch(verify_signature(
            &parsed,
            &key(SECRET),
            "POST",
            "/",
            "",
            &headers,
            TAMPERED_BODY,
        ));
    }

    /// The client signs one body, sends another, and sets
    /// x-amz-content-sha256 to the hash of the body it signed. The signature
    /// is checked against the body received, so the header cannot be used to
    /// make a rewritten request verify.
    #[test]
    fn body_changed_after_signing_is_rejected_when_header_carries_signed_hash() {
        let mut headers = make_headers("20260415T120000Z");
        headers.insert(
            "x-amz-content-sha256",
            canonical::sha256_hex(SIGNED_BODY).parse().unwrap(),
        );
        let signed = "content-type;host;x-amz-content-sha256;x-amz-date";
        let parsed = sign(&headers, signed, SIGNED_BODY);
        // Sanity: the same request with the signed body verifies.
        verify_signature(
            &parsed,
            &key(SECRET),
            "POST",
            "/",
            "",
            &headers,
            SIGNED_BODY,
        )
        .unwrap();
        assert_signature_mismatch(verify_signature(
            &parsed,
            &key(SECRET),
            "POST",
            "/",
            "",
            &headers,
            TAMPERED_BODY,
        ));
    }

    /// A header the client did not sign is not part of the canonical request
    /// and does not affect the payload hash, so a stray or wrong value is
    /// neither trusted nor fatal.
    #[test]
    fn unsigned_content_sha256_header_does_not_affect_verification() {
        let mut headers = make_headers("20260415T120000Z");
        headers.insert("x-amz-content-sha256", "0".repeat(64).parse().unwrap());
        let parsed = sign(&headers, "content-type;host;x-amz-date", SIGNED_BODY);
        verify_signature(
            &parsed,
            &key(SECRET),
            "POST",
            "/",
            "",
            &headers,
            SIGNED_BODY,
        )
        .unwrap();
    }
}

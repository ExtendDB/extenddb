// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The refusal of a request signed both in the `Authorization` header and in
//! the query string.
//!
//! DynamoDB refuses a request that carries an `Authorization` header and an
//! `X-Amz-Algorithm` query parameter with HTTP 400 `InvalidSignatureException`
//! before it verifies the header, checks the request date or looks the access
//! key up (measured 2026-12-12 in us-east-1, each request twice). The refusal
//! comes after the operation and the JSON syntax of the body are checked, so
//! a caller runs this check where it would call the authentication provider.

use extenddb_core::error::DynamoDbError;
use http::HeaderMap;

use super::parse::{names_key_for_position, reads_parts_by_position};

/// The message of the refusal on the item operations, when the header names
/// an access key ID the service recognises.
pub const FOUND_BOTH: &str =
    "Found both 'X-Amz-Algorithm' as a query-string param and 'Authorization' as HTTP header.";

/// The query parameter that marks a request signed in the query string.
const ALGORITHM_PARAMETER: &[u8] = b"X-Amz-Algorithm";

/// Refuse a request that carries an `Authorization` header and an
/// `X-Amz-Algorithm` query parameter.
///
/// `query` is the request's query string, without the `?`. The header is
/// present whatever its value, an empty one included. The parameter is found
/// by its name in this letter case, with or without a value: `X-Amz-Algorithm=`
/// and a bare `X-Amz-Algorithm` are refused, and `x-amz-algorithm` and
/// `X-AMZ-ALGORITHM` are not. The other signing parameters alone
/// (`X-Amz-Signature`, `X-Amz-Credential` and the rest) do not get this
/// refusal.
///
/// Where the refusal carries [`FOUND_BOTH`] (one of the operations whose
/// header parts are read by position, with a header that names a key ID
/// for the read by position, see `names_key_for_position`), the name is matched as sent.
/// Elsewhere it is matched after percent-decoding, in upper or lower case hex
/// (`X%2DAmz%2DAlgorithm`, `X%2dAmz%2dAlgorithm`), and the refusal has no
/// message. Measured 2026-12-12: on GetItem and PutItem with a valid body and
/// such a key ID, an encoded name is not the parameter, and the request
/// goes on to authentication (an unknown key answers
/// `UnrecognizedClientException`); on ListTables, DescribeTable, and GetItem
/// with a header that names no key ID for the read by position, it is refused.
///
/// Where the name is matched after percent-decoding, a query string with a
/// `%` that is not followed by two hex digits, in any parameter name or value,
/// is refused with `InvalidQueryStringException` and no message instead.
/// Measured 2026-12-14 on ListTables and DescribeTable with a valid header,
/// and on GetItem with a header that names no key ID for the read by position, each request
/// twice: `X-Amz-Algorithm=x%`, `X-Amz-Algorithm=x%4`, `X-Amz-Algorithm=x%zz`
/// and `foo=%zz&X-Amz-Algorithm=AWS4-HMAC-SHA256` get it, and
/// `X-Amz-Algorithm=%41` gets `InvalidSignatureException`. On GetItem and
/// PutItem with such a key ID, `X-Amz-Algorithm=x%` gets [`FOUND_BOTH`].
///
/// A header whose algorithm starts with `aws4-` in another letter case than
/// `AWS4-` is left to the header parse: the service answers it with
/// `IncompleteSignatureException` whether or not the query carries the
/// parameter (measured 2026-12-12 with `aws4-`, `Aws4-` and `aWS4-`).
///
/// # Errors
///
/// Returns `InvalidSignatureException`, with [`FOUND_BOTH`] or with an empty
/// message, which leaves `message` out of the body, or
/// `InvalidQueryStringException` with an empty message.
pub fn refuse_header_with_presigned_query(
    query: Option<&str>,
    headers: &HeaderMap,
) -> Result<(), DynamoDbError> {
    let (Some(header), Some(query)) = (headers.get("authorization"), query) else {
        return Ok(());
    };
    // The service reads each byte of the header as a Latin-1 character, as
    // `parse_authorization` does, so a byte outside visible ASCII neither
    // hides the algorithm or the key nor shortens the key ID.
    let header: String = header.as_bytes().iter().copied().map(char::from).collect();
    if algorithm_in_another_case(&header) {
        return Ok(());
    }
    // Measured 2026-12-29 on GetItem, PutItem and Scan, each request twice:
    // the refusal carries the message when the value starts with `AWS4`, a
    // dash or not, and names a key ID of the form the read by position takes,
    // so `AIDA` and a fifth character `0` do not.
    if reads_parts_by_position(headers)
        && header.starts_with("AWS4")
        && names_key_for_position(&header)
    {
        if query_names_algorithm(query, false) {
            return Err(DynamoDbError::InvalidSignatureException(
                FOUND_BOTH.to_owned(),
            ));
        }
        return Ok(());
    }
    if query_names_algorithm(query, true) {
        if has_malformed_escape(query.as_bytes()) {
            return Err(DynamoDbError::InvalidQueryStringException(String::new()));
        }
        return Err(DynamoDbError::InvalidSignatureException(String::new()));
    }
    Ok(())
}

/// Whether `bytes` holds a `%` that is not followed by two hex digits.
fn has_malformed_escape(bytes: &[u8]) -> bool {
    bytes.iter().enumerate().any(|(i, &b)| {
        b == b'%'
            && !(bytes.get(i + 1).is_some_and(u8::is_ascii_hexdigit)
                && bytes.get(i + 2).is_some_and(u8::is_ascii_hexdigit))
    })
}

/// Whether one of the `&`-separated parameters of `query` is named
/// `X-Amz-Algorithm`, as sent or, with `percent_decode`, once percent-decoded.
#[must_use]
pub fn query_names_algorithm(query: &str, percent_decode: bool) -> bool {
    query.split('&').any(|parameter| {
        let name = parameter
            .split_once('=')
            .map_or(parameter, |(name, _)| name);
        if percent_decode {
            percent_decoded(name.as_bytes()) == ALGORITHM_PARAMETER
        } else {
            name.as_bytes() == ALGORITHM_PARAMETER
        }
    })
}

/// `bytes` with each `%` followed by two hex digits replaced by the byte they
/// name. Any other `%` stays as it is.
fn percent_decoded(bytes: &[u8]) -> Vec<u8> {
    let hex = |b: u8| {
        char::from(b)
            .to_digit(16)
            .and_then(|d| u8::try_from(d).ok())
    };
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && let (Some(high), Some(low)) = (
                bytes.get(i + 1).copied().and_then(hex),
                bytes.get(i + 2).copied().and_then(hex),
            )
        {
            out.push(high << 4 | low);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    out
}

/// Whether the header starts with `aws4-` in a letter case other than `AWS4-`.
fn algorithm_in_another_case(header: &str) -> bool {
    header
        .get(..5)
        .is_some_and(|start| start.eq_ignore_ascii_case("aws4-") && start != "AWS4-")
}

#[cfg(test)]
mod tests;

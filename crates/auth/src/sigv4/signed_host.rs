// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The check that `SignedHeaders` names the host header.

use extenddb_core::error::DynamoDbError;

/// The service's message for a `SignedHeaders` that names neither `host` nor
/// `:authority` (measured 2026-12-25 in us-east-1, each request twice).
pub const HOST_NOT_SIGNED: &str =
    "'Host' or ':authority' must be a 'SignedHeader' in the AWS Authorization.";

/// Whether one of the `;` separated names is `host` or `:authority`, in any
/// ASCII letter case, or in lower case only with `exact_case`.
fn names_host(signed_headers: &str, exact_case: bool) -> bool {
    let is = |name: &str, want: &str| {
        if exact_case {
            name == want
        } else {
            name.eq_ignore_ascii_case(want)
        }
    };
    signed_headers
        .split(';')
        .any(|name| is(name, "host") || is(name, ":authority"))
}

/// Refuse a `SignedHeaders` that names neither `host` nor `:authority`.
///
/// `exact_case` is true on the operations whose `Authorization` parts are
/// read by position (`reads_parts_by_position`): there the service matches
/// the names in lower case only, and elsewhere in any ASCII letter case
/// (measured 2026-12-25: `HOST` is refused on PutItem and GetItem with a valid
/// body and accepted on DescribeTable). An empty name, as in `host;` or
/// `;host`, is ignored.
///
/// The service runs this check after the request date check and before the
/// `Credential` form check, the credential scope check and the key lookup, and
/// on the operations that read the parts by key also before the algorithm
/// check (measured 2026-12-25 on DescribeTable, ListTables, GetItem and
/// PutItem, with an unknown key and a known key).
///
/// # Errors
///
/// Returns `InvalidSignatureException` with [`HOST_NOT_SIGNED`] when no name
/// is `host` or `:authority`.
pub fn check_signed_host(signed_headers: &str, exact_case: bool) -> Result<(), DynamoDbError> {
    if names_host(signed_headers, exact_case) {
        Ok(())
    } else {
        Err(DynamoDbError::InvalidSignatureException(
            HOST_NOT_SIGNED.to_owned(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Rows measured on the service on 2026-12-25, each twice. `any` is the
    /// answer on DescribeTable, `exact` on PutItem with a valid body: `true`
    /// is accepted (an unknown key answers `UnrecognizedClientException`),
    /// `false` gets the host text.
    #[test]
    fn host_or_authority_is_named() {
        let rows = [
            ("", false, false),
            (";", false, false),
            ("x-amz-date;x-amz-target", false, false),
            ("content-type", false, false),
            ("hosts", false, false),
            ("x-host", false, false),
            ("host:", false, false),
            ("host", true, true),
            ("host;x-amz-date", true, true),
            ("x-amz-date;host", true, true),
            ("host;", true, true),
            (";host", true, true),
            (":authority", true, true),
            (":authority;x-amz-date", true, true),
            ("HOST;x-amz-date", true, false),
            ("x-amz-date;HOST", true, false),
            ("Host", true, false),
            ("hoSt", true, false),
            (":AUTHORITY", true, false),
        ];
        for (signed, any, exact) in rows {
            for (exact_case, named) in [(false, any), (true, exact)] {
                match check_signed_host(signed, exact_case) {
                    Ok(()) => assert!(named, "{signed:?} {exact_case} was accepted"),
                    Err(DynamoDbError::InvalidSignatureException(msg)) => {
                        assert!(!named, "{signed:?} {exact_case} was refused");
                        assert_eq!(
                            msg,
                            "'Host' or ':authority' must be a 'SignedHeader' in the AWS Authorization."
                        );
                    }
                    Err(other) => panic!("{signed:?}: {other:?}"),
                }
            }
        }
    }
}

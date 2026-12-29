// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The check that `SignedHeaders` names the host header.

use extenddb_core::error::DynamoDbError;

/// The service's message for a `SignedHeaders` that names neither `host` nor
/// `:authority` (measured 2026-12-25 in us-east-1, each request twice).
pub const HOST_NOT_SIGNED: &str =
    "'Host' or ':authority' must be a 'SignedHeader' in the AWS Authorization.";

/// Whether one of the `;` separated names is `host` in any ASCII letter case,
/// or `:authority` in any ASCII letter case, or in lower case only with
/// `lower_authority`.
fn names_host(signed_headers: &str, lower_authority: bool) -> bool {
    signed_headers.split(';').any(|name| {
        name.eq_ignore_ascii_case("host")
            || if lower_authority {
                name == ":authority"
            } else {
                name.eq_ignore_ascii_case(":authority")
            }
    })
}

/// Refuse a `SignedHeaders` that names neither `host` nor `:authority`.
///
/// `lower_authority` is true on the operations that read the parts by
/// position for a valid body: the nine of `reads_parts_by_position` and
/// `BatchWriteItem`. For a valid body the service matches both names in lower
/// case only there, and for another body, as on the other operations, in any
/// ASCII letter case (measured 2026-12-25 and 2026-12-29: `HOST` and
/// `:AUTHORITY` are refused on PutItem and BatchWriteItem with a valid body
/// and accepted with `{}`). The body is not checked here, so `host` matches in
/// any case and `:authority` in lower case only: each answer is then the
/// service's for one of the two bodies. An empty name, as in `host;` or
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
pub fn check_signed_host(signed_headers: &str, lower_authority: bool) -> Result<(), DynamoDbError> {
    if names_host(signed_headers, lower_authority) {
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

    /// Rows measured on the service on 2026-12-25 and 2026-12-29, each
    /// twice. `any` is the answer on DescribeTable, `lower` the one this check
    /// gives on PutItem: the service's with a valid body, except `HOST`,
    /// `Host` and `hoSt`, which take its answer with `{}`. `true` is accepted
    /// (an unknown key answers `UnrecognizedClientException`), `false` gets
    /// the host text.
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
            ("HOST;x-amz-date", true, true),
            ("x-amz-date;HOST", true, true),
            ("Host", true, true),
            ("hoSt", true, true),
            (":AUTHORITY", true, false),
        ];
        for (signed, any, lower) in rows {
            for (lower_authority, named) in [(false, any), (true, lower)] {
                match check_signed_host(signed, lower_authority) {
                    Ok(()) => assert!(named, "{signed:?} {lower_authority} was accepted"),
                    Err(DynamoDbError::InvalidSignatureException(msg)) => {
                        assert!(!named, "{signed:?} {lower_authority} was refused");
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

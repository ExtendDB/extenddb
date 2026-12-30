// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The check that `SignedHeaders` names the host header.

use extenddb_core::error::DynamoDbError;

/// The service's message for a `SignedHeaders` that names neither `host` nor
/// `:authority` (measured 2026-12-25 in us-east-1, each request twice).
pub const HOST_NOT_SIGNED: &str =
    "'Host' or ':authority' must be a 'SignedHeader' in the AWS Authorization.";

/// Whether a `;` separated name, or a part of one cut at a space, a tab or
/// the byte A0 or 85, is `host` or `:authority` in any ASCII letter case.
fn names_host(signed_headers: &str) -> bool {
    signed_headers
        .split([';', ' ', '\t', '\u{a0}', '\u{85}'])
        .any(|name| name.eq_ignore_ascii_case("host") || name.eq_ignore_ascii_case(":authority"))
}

/// Refuse a `SignedHeaders` that names neither `host` nor `:authority`.
///
/// Where the parts are read by key, the service matches both names in any
/// ASCII letter case, and the parse has already cut the value at A0 and 85.
/// On the nine operations of `reads_parts_by_position` and on
/// `BatchWriteItem`, the service matches them in lower case only for a valid
/// body, and reads the parts by key for another body (measured 2026-12-25,
/// 2026-12-29 and 2026-12-30: `HOST`, `:AUTHORITY` and `:Authority` are
/// refused on PutItem and BatchWriteItem with a valid body and accepted with
/// `{}`, and `host` followed by A0 or 85 is accepted with `{}`). The body is
/// not checked here, so on those operations a name passes when it passes for
/// either body, and an unknown key gets the answer main gave. An empty name,
/// as in `host;` or `;host`, is ignored.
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
pub fn check_signed_host(signed_headers: &str) -> Result<(), DynamoDbError> {
    if names_host(signed_headers) {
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

    /// Rows measured on the service on 2026-12-25, 2026-12-29 and
    /// 2026-12-30, each twice, on DescribeTable and on PutItem with `{}`.
    /// `true` is accepted (an unknown key answers
    /// `UnrecognizedClientException`), `false` gets the host text.
    #[test]
    fn host_or_authority_is_named() {
        let rows = [
            ("", false),
            (";", false),
            ("x-amz-date;x-amz-target", false),
            ("content-type", false),
            ("hosts", false),
            ("x-host", false),
            ("host:", false),
            ("\u{a0}", false),
            ("host", true),
            ("host;x-amz-date", true),
            ("x-amz-date;host", true),
            ("host;", true),
            (";host", true),
            (":authority", true),
            (":authority;x-amz-date", true),
            ("HOST;x-amz-date", true),
            ("x-amz-date;HOST", true),
            ("Host", true),
            ("hoSt", true),
            (":AUTHORITY", true),
            (":Authority", true),
            ("host\u{a0}", true),
            ("host\u{85}", true),
            ("HOST\u{85}", true),
        ];
        for (signed, named) in rows {
            match check_signed_host(signed) {
                Ok(()) => assert!(named, "{signed:?} was accepted"),
                Err(DynamoDbError::InvalidSignatureException(msg)) => {
                    assert!(!named, "{signed:?} was refused");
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

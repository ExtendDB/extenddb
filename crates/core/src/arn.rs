// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Strict parsing of `DynamoDB` resource ARNs.
//!
//! One parser serves request validation, authorization resource derivation, and
//! the engine resolvers, so they never disagree about the resource an ARN names.
//! When authorization reads a different table, stream, or backup from a field
//! than the engine resolves from the same field, a Deny or a narrow Allow
//! written against the real resource is bypassed. Every entry point that turns
//! an ARN into a resource identity routes through [`parse`] (or [`fields`] for
//! the raw five-field split), so a respelling that one layer accepts and another
//! rejects cannot exist.
//!
//! [`parse`] requires the literal `arn:` prefix and five colon-separated fields.
//! The partition, service, region, and account are captured but not constrained
//! to any value: a caller that pins them to its deployment does so itself
//! ([`ArnFields::in_deployment`]), and a caller that ignores them (authorization canonicalizes every supplied ARN to
//! its own deployment) reads only the table and sub-resource.

/// A table sub-resource: a secondary index, a stream, or a backup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubResource {
    Index(String),
    Stream(String),
    Backup(String),
}

/// The five colon-separated fields of an ARN, with the resource kept whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArnFields<'a> {
    pub partition: &'a str,
    pub service: &'a str,
    pub region: &'a str,
    pub account: &'a str,
    /// Everything after the fifth `:`; keeps any `:` and `/` it contains.
    pub resource: &'a str,
}

/// A parsed `DynamoDB` table resource ARN: its ARN fields, the table name, and
/// an optional sub-resource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableResource {
    pub partition: String,
    pub service: String,
    pub region: String,
    pub account: String,
    pub table: String,
    pub sub: Option<SubResource>,
}

impl ArnFields<'_> {
    /// True when the partition is `aws`, the service `dynamodb` and the region
    /// `region`, each compared exactly. Every ARN the server issues carries
    /// these three values. The server's `StreamArn` scope check and the engine's
    /// tag `ResourceArn` check both refuse an ARN for which this is false; the
    /// account and resource are not compared.
    #[must_use]
    pub fn in_deployment(&self, region: &str) -> bool {
        self.partition == "aws" && self.service == "dynamodb" && self.region == region
    }
}

/// True when `account` is an account id: exactly 12 ASCII digits.
#[must_use]
pub fn is_account_id(account: &str) -> bool {
    account.len() == 12 && account.bytes().all(|b| b.is_ascii_digit())
}

/// Split a string into the five ARN fields after the `arn:` prefix.
///
/// The resource field keeps every `:` and `/` it contains, so a stream ARN's
/// label (`.../stream/2026-10-20T16:17:40.188`) survives intact. Returns `None`
/// unless the string begins with `arn:` and has five colon-separated fields.
#[must_use]
pub fn fields(arn: &str) -> Option<ArnFields<'_>> {
    let rest = arn.strip_prefix("arn:")?;
    let mut it = rest.splitn(5, ':');
    Some(ArnFields {
        partition: it.next()?,
        service: it.next()?,
        region: it.next()?,
        account: it.next()?,
        resource: it.next()?,
    })
}

/// The `ValidationException` text the service gives an `arn:` string with
/// fewer than five fields, or an empty partition or service, read left to right:
/// a missing colon, or an empty field met before it (measured on the tag
/// operations, 2026-12-24 and 2026-12-30). `None` for five non-empty-led
/// fields or no `arn:` prefix.
#[must_use]
pub fn short_arn_fault(arn: &str) -> Option<String> {
    let parts: Vec<&str> = arn.strip_prefix("arn:")?.splitn(5, ':').collect();
    let reason = match parts.as_slice() {
        [_] => "Second colon partition not found",
        ["", ..] => "Partition must be non-empty",
        [_, _] => "Third colon vendor not found",
        [_, "", ..] => "Vendor must be non-empty",
        [_, _, _] => "Fourth colon (region/namespace delimiter) not found",
        [_, _, _, _, _] => return None,
        _ => "Fifth colon (namespace/relative-id delimiter) not found",
    };
    Some(format!(
        "One or more parameter values were invalid: {reason}: {arn}"
    ))
}

/// Parse an ARN that names a `DynamoDB` table resource.
///
/// Returns `Some` only for
/// `arn:<partition>:<service>:<region>:<account>:table/<name>` or
/// `arn:<partition>:<service>:<region>:<account>:table/<name>/<kind>/<id>`
/// with a non-empty table name and, when a sub-resource is present, a known
/// kind (`index`, `stream`, or `backup`). The resource must split into exactly
/// one segment (bare table) or three (table, kind, id); any other shape is
/// `None`. Returns `None` for a missing `arn:` prefix, fewer than five fields,
/// a resource that is not `table/...`, an empty table name, an unknown
/// sub-resource kind, a trailing slash (`table/T/`), an empty sub-resource id
/// (`table/T/stream/`), a repeated `table/` segment
/// (`table/a/stream/table/b`), or an id that itself contains `/`
/// (`table/T/stream/a/b`). Real stream labels, index names, and backup ids
/// carry no `/`, so this is the service's notion of a well-formed resource ARN.
#[must_use]
pub fn parse(arn: &str) -> Option<TableResource> {
    let f = fields(arn)?;
    let tail = f.resource.strip_prefix("table/")?;
    // `tail` is `<table>` or `<table>/<kind>/<id>`. Table names, kinds, and ids
    // contain no `/`, so the resource splits into exactly 1 segment (a bare
    // table) or 3 (table, kind, id). Any other count, including a repeated
    // `table/` segment or an id that itself contains `/`, is not a well-formed
    // DynamoDB resource ARN and is rejected. Real stream labels are timestamps,
    // index names and backup ids carry no `/`, so nothing legitimate is lost,
    // and the engine stream resolver (built on this) rejects exactly what the
    // service treats as malformed.
    let segs: Vec<&str> = tail.split('/').collect();
    match segs.as_slice() {
        [table] if !table.is_empty() => Some(TableResource {
            partition: f.partition.to_owned(),
            service: f.service.to_owned(),
            region: f.region.to_owned(),
            account: f.account.to_owned(),
            table: (*table).to_owned(),
            sub: None,
        }),
        [table, kind, id] if !table.is_empty() && !id.is_empty() => {
            let sub = match *kind {
                "index" => SubResource::Index((*id).to_owned()),
                "stream" => SubResource::Stream((*id).to_owned()),
                "backup" => SubResource::Backup((*id).to_owned()),
                // An unrecognized sub-resource kind is not a nameable resource.
                _ => return None,
            };
            Some(TableResource {
                partition: f.partition.to_owned(),
                service: f.service.to_owned(),
                region: f.region.to_owned(),
                account: f.account.to_owned(),
                table: (*table).to_owned(),
                sub: Some(sub),
            })
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fields_requires_arn_prefix_and_five_fields() {
        assert_eq!(fields("banana"), None);
        // A leading field other than `arn` has no `arn:` prefix.
        assert_eq!(
            fields("xrn:aws:dynamodb:us-east-1:1:table/T/stream/x"),
            None
        );
        // An empty leading field (`:aws:...`) has no `arn:` prefix either.
        assert_eq!(fields(":aws:dynamodb:us-east-1:1:table/T"), None);
        assert_eq!(fields("arn:aws:dynamodb:us-east-1"), None);
        let f = fields("arn:aws:dynamodb:us-east-1:1:table/T").unwrap();
        assert_eq!(f.partition, "aws");
        assert_eq!(f.service, "dynamodb");
        assert_eq!(f.region, "us-east-1");
        assert_eq!(f.account, "1");
        assert_eq!(f.resource, "table/T");
    }

    #[test]
    fn an_account_id_is_twelve_ascii_digits() {
        assert!(is_account_id("123456789012"));
        for account in [
            "",
            "12345678901",
            "1234567890123",
            "12345678901x",
            "1234\u{0}",
            "12345678901\u{0}",
            "\u{661}1234567890",
        ] {
            assert!(!is_account_id(account), "{account:?}");
        }
    }

    #[test]
    fn in_deployment_compares_partition_service_and_region_exactly() {
        let arn = "arn:aws:dynamodb:us-east-1:1:table/T/stream/2026-10-20T16:17:40.188";
        assert!(fields(arn).unwrap().in_deployment("us-east-1"));
        // The account and the resource are not compared.
        assert!(
            fields("arn:aws:dynamodb:us-east-1:2:table/U")
                .unwrap()
                .in_deployment("us-east-1")
        );
        for other in [
            arn.replace("arn:aws:", "arn:aws-cn:"),
            arn.replace("arn:aws:", "arn:aws-us-gov:"),
            arn.replace("arn:aws:", "arn::"),
            arn.replace(":dynamodb:", ":DynamoDB:"),
            arn.replace(":dynamodb:", ":DYNAMODB:"),
            arn.replace(":dynamodb:", ":s3:"),
            arn.replace("us-east-1", "us-west-2"),
            arn.replace("us-east-1", "US-EAST-1"),
            arn.replace("us-east-1", ""),
        ] {
            assert!(
                !fields(&other).unwrap().in_deployment("us-east-1"),
                "{other}"
            );
        }
    }

    #[test]
    fn parses_table_index_stream_backup() {
        assert_eq!(
            parse("arn:aws:dynamodb:us-east-1:1:table/T").unwrap().sub,
            None
        );
        assert_eq!(
            parse("arn:aws:dynamodb:us-east-1:1:table/T/index/gsi1")
                .unwrap()
                .sub,
            Some(SubResource::Index("gsi1".into()))
        );
        assert_eq!(
            parse("arn:aws:dynamodb:us-east-1:1:table/T/stream/2026-10-20T16:17:40.188")
                .unwrap()
                .sub,
            Some(SubResource::Stream("2026-10-20T16:17:40.188".into()))
        );
        assert_eq!(
            parse("arn:aws:dynamodb:us-east-1:1:table/T/backup/01-ab")
                .unwrap()
                .sub,
            Some(SubResource::Backup("01-ab".into()))
        );
    }

    #[test]
    fn captures_all_fields() {
        let r = parse("arn:aws-cn:dynamodb:eu-west-1:111122223333:table/T/index/g").unwrap();
        assert_eq!(r.partition, "aws-cn");
        assert_eq!(r.service, "dynamodb");
        assert_eq!(r.region, "eu-west-1");
        assert_eq!(r.account, "111122223333");
        assert_eq!(r.table, "T");
        assert_eq!(r.sub, Some(SubResource::Index("g".into())));
    }

    #[test]
    fn trailing_slash_empty_id_and_inner_slashes_are_rejected() {
        // A trailing slash, an empty sub-resource id, a repeated table/
        // segment, and an id containing '/' are all malformed: the resource
        // must split into exactly one or three non-empty-table segments.
        assert_eq!(parse("arn:aws:dynamodb:us-east-1:1:table/T/"), None);
        assert_eq!(parse("arn:aws:dynamodb:us-east-1:1:table/T/stream/"), None);
        assert_eq!(
            parse("arn:aws:dynamodb:us-east-1:1:table/T/stream/a/b"),
            None
        );
        assert_eq!(
            parse("arn:aws:dynamodb:us-east-1:1:table/a/stream/table/b"),
            None
        );
        assert_eq!(
            parse("arn:aws:dynamodb:us-east-1:1:table/a/index/table/b"),
            None
        );
    }

    #[test]
    fn rejects_non_table_empty_table_and_unknown_kind() {
        assert_eq!(parse("banana"), None);
        assert_eq!(parse("arn:aws:dynamodb:us-east-1:1:banana/x"), None);
        assert_eq!(parse("arn:aws:dynamodb:us-east-1:1:table/"), None);
        assert_eq!(parse("arn:aws:dynamodb:us-east-1:1:table//index/g"), None);
        assert_eq!(parse("arn:aws:dynamodb:us-east-1:1:table/T/weird/x"), None);
        // No `arn:` prefix: the A2 bypass input is rejected here, so every
        // caller built on this parser rejects it.
        assert_eq!(parse("xrn:aws:dynamodb:us-east-1:1:table/T/stream/x"), None);
    }

    #[test]
    fn short_arn_fault_names_the_first_missing_colon_or_empty_field() {
        let rows = [
            ("arn:", "Second colon partition not found"),
            ("arn:aws", "Second colon partition not found"),
            ("arn::", "Partition must be non-empty"),
            ("arn:::", "Partition must be non-empty"),
            ("arn::dynamodb:us-east-1:1", "Partition must be non-empty"),
            ("arn:aws:", "Third colon vendor not found"),
            ("arn:aws:dynamodb", "Third colon vendor not found"),
            ("arn:aws::", "Vendor must be non-empty"),
            ("arn:aws::us-east-1:1", "Vendor must be non-empty"),
            (
                "arn:aws:dynamodb:",
                "Fourth colon (region/namespace delimiter) not found",
            ),
            (
                "arn:aws:s3:us-east-1/table/t",
                "Fourth colon (region/namespace delimiter) not found",
            ),
            (
                "arn:aws:dynamodb::",
                "Fifth colon (namespace/relative-id delimiter) not found",
            ),
            (
                "arn:aws:dynamodb:us-east-1:",
                "Fifth colon (namespace/relative-id delimiter) not found",
            ),
            ("arn::::1:table/t", "Partition must be non-empty"),
            ("arn:aws:::1:table/t", "Vendor must be non-empty"),
            (
                "arn:aws:dynamodb:us-east-1:1",
                "Fifth colon (namespace/relative-id delimiter) not found",
            ),
        ];
        for (arn, reason) in rows {
            assert_eq!(
                short_arn_fault(arn),
                Some(format!(
                    "One or more parameter values were invalid: {reason}: {arn}"
                )),
                "{arn}"
            );
        }
        for arn in [
            "banana",
            "arn:aws:dynamodb:us-east-1:1:",
            "arn:aws:dynamodb:r:1:table/t",
            "arn:aws:dynamodb:r:1:table/t/stream/2026-10-20T16:17:40.188",
        ] {
            assert_eq!(short_arn_fault(arn), None, "{arn}");
        }
    }
}

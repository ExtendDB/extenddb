// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The ARN shapes `table_name_gate` refuses before any catalog lookup, with the
//! service's sentences (measured 2026-10-24 unless marked derived).
//!
//! A `TableName` may be a table ARN. On the item operations the service checks
//! the shape, the vendor, the region, the table segment's length, its pattern
//! and the account, in that order (measured 2026-11-07, and 2026-11-20 for the
//! length, except the region before the pattern, which is derived). An empty
//! account comes before the length (measured 2026-12-13). For a table segment
//! of 3 to 255 characters outside the pattern, the gate answers the pattern
//! first. The service answers `Invalid subscriber ID` (measured 2026-12-13):
//!
//! | `TableName` | sentence at `'tableName'` |
//! |---|---|
//! | not a plain table ARN (too few fields, a resource without a `/`, an index, stream or backup suffix) | the `Valid ARN format is ...` frame |
//! | a `dynamodb` ARN whose resource has exactly one `/` and a type other than `table` (`backup/`, `import/`, `stream/`, `Table/`) | `Invalid resource type` (measured 2026-12-10 in the caller's account); a region with a bad character, an empty region or, on item operations, an empty account is answered first, in that order, as below |
//! | the same with an empty region (`global-table/`), whatever the account | control plane: `Invalid AWS region in '<arn>'`; item operations: the frame (measured) |
//! | the same with a region and an empty account | `Invalid subscriber ID` on the item operations (measured) |
//! | the same with an empty partition, or a resource with two or more `/` | the frame |
//! | a plain table ARN of another service | `Invalid vendor code` (measured 2026-11-07) |
//! | a bad region segment | `Invalid AWS region` |
//! | a table segment shorter than 3, the empty one included | `Table name of ARN must have length greater than or equal to 3` (measured 2026-11-20) |
//! | a table segment longer than 255 | `Table name of ARN must have length less than or equal to 255` (measured 2026-11-20) |
//! | a table segment that fails the pattern | `Table name of ARN must satisfy regular expression pattern: ...` |
//! | an account segment that is not 12 ASCII digits, the empty one included | `Invalid subscriber ID` |
//!
//! The item operations count the table segment's length in UTF-8 bytes, the
//! control-plane operations in UTF-16 code units (measured 2026-11-20). An
//! empty table segment with an empty partition or region keeps the frame. On
//! CreateBackup and ListBackups, a `TableName` in an ARN of another region
//! whose table segment has a bad length and is inside the pattern, the empty
//! one included, is passed on to the handlers. They answer `Invalid AWS region
//! in '<arn>'` for it, as the service does (measured 2026-12-13). Any other
//! operation, an empty region and a table segment outside the pattern get the
//! length sentence, where the service names the region or gives the frame
//! (measured in the review of 2026-12-14, #794).
//!
//! In `BatchGetItem`, `BatchWriteItem` and `TransactWriteItems`, a
//! `RequestItems` key or a member's `TableName` in the caller's account whose
//! table segment has a bad length and is inside the pattern is passed on too
//! ([`length_left_to_engine`]), and so is such a `TableName` of `Query` and
//! `Scan`. The engine handlers answer its length after the counts of keys and
//! write requests, the `ClientRequestToken`, the single-account rule and a
//! `Limit` of 0, as the service does (measured in the review of 2026-12-14).
//!
//! The control-plane operations in [`CONTROL_PLANE`] check the account first
//! (measured 2026-11-07): an ARN whose account segment is not the caller's
//! gets the cross-account answer, whatever its shape, vendor or region.
//! `authz_resource::cross_account` gives that answer for an ARN `arn::parse`
//! reads, so the gate passes those on. For any other shape the gate gives
//! that layer's answer for an account that does not exist, `Access is denied`
//! (derived for an account the catalog holds). This covers `DescribeTable`
//! with `arn:aws:s3:::<name>`, whose empty account segment is not the
//! caller's (AccessDeniedException, measured 2026-10-24). In the caller's
//! account they answer the shape and the table segment as the item operations
//! do, and a vendor or region fault as `1 validation error detected: Invalid
//! vendor code in '<arn>'` or `... Invalid AWS region in '<arn>'`, with no
//! location (measured 2026-11-06 and 2026-11-07).
//!
//! The other ARN-bearing fields: `SourceTableArn` (`RestoreTableToPointInTime`)
//! and `TableArn` (`ExportTableToPointInTime`) with a bad table segment,
//! `StreamArn` (`DescribeStream`, `GetShardIterator`), `ListStreams`'
//! `ExclusiveStartStreamArn` and a tag operation's
//! stream `ResourceArn` with a bad table segment or U+0000 in the label,
//! `BackupArn` (`DescribeBackup`, `DeleteBackup`, `RestoreTableFromBackup`)
//! with a bad table segment, and a tag operation's table `ResourceArn` with a
//! bad table segment. Each has its own sentence below.

use extenddb_core::arn::{ArnFields, SubResource, fields, parse};
use extenddb_core::error::DynamoDbError;
pub(crate) use extenddb_core::validation::table_name_length::MAP_KEYS_ARN;
use extenddb_core::validation::table_name_length::{ARN_PATTERN_CLAUSE, arn_length_clause};

pub(crate) const PATTERN: &str = "[a-zA-Z0-9_.-]+";

/// The operations whose `TableName` ARN gets the control-plane answers (see
/// the module docs). The account answers were measured 2026-11-07 for each,
/// except `DeleteTable`, which was not sent and takes `UpdateTable`'s
/// answers, and `CreateTable` with a well-formed account of another caller,
/// which was not sent. The region fault was measured 2026-11-06 for each
/// except `CreateBackup`, and the vendor fault and the frame in the caller's
/// account 2026-11-07 for `DescribeTable`, `DescribeTimeToLive`,
/// `DescribeContinuousBackups` and `ListBackups`; the others are derived.
pub(crate) const CONTROL_PLANE: &[&str] = &[
    "CreateTable",
    "DescribeTable",
    "UpdateTable",
    "DeleteTable",
    "DescribeTimeToLive",
    "UpdateTimeToLive",
    "DescribeContinuousBackups",
    "UpdateContinuousBackups",
    "CreateBackup",
    "ListBackups",
];

const FRAME: &str = "Valid ARN format is \
    'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', \
    where Resource name must have length less than or equal to 255, \
    Resource name must have length greater than or equal to 3, \
    Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";

pub(crate) fn in_pattern(name: &str) -> bool {
    name.chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-')
}

fn validation(message: String) -> DynamoDbError {
    DynamoDbError::ValidationException(message)
}

fn one_error(value: &str, location: &str, constraint: &str) -> DynamoDbError {
    validation(format!(
        "1 validation error detected: Value '{value}' at '{location}' failed to satisfy \
         constraint: {constraint}"
    ))
}

/// What is wrong with an `arn:` value read as a table ARN, in the order the
/// service checks it on the item operations.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ArnFault {
    /// Not a plain table ARN and not a `dynamodb` ARN with a foreign resource
    /// type: too few fields, a resource without a `/`, a `table/<name>`
    /// with an index, stream or backup suffix, an ARN of another service whose
    /// resource is not `table/<name>`, or a shape `arn::parse` rejects other
    /// than an empty table segment with a partition and a region.
    NotPlainTable,
    /// A `dynamodb` ARN with a region whose resource type, the part of the
    /// resource before its only `/`, is not `table` (`backup`, `import`,
    /// `stream`, `Table`). The service names the type.
    ResourceType,
    /// The same with an empty region (a `global-table/` ARN). The control-plane
    /// operations name the region; the item operations keep the frame.
    RegionMissing,
    /// A plain table ARN of another service.
    Vendor,
    /// A region segment that carries a character outside `[a-z0-9-]`.
    Region,
    /// A table segment shorter than 3, the empty one included, or longer
    /// than 255, with the clause of `arn_length_clause` for it.
    Length(&'static str),
    /// A table segment that fails the pattern.
    TableSegment,
    /// An account segment that is not 12 ASCII digits, the empty one included.
    Account,
}

/// Inspect an `arn:` value the way the service checks a `TableName` ARN on
/// the item operations. `None` means a well-formed plain table ARN whose
/// segments all pass.
pub(crate) fn table_arn_fault(arn: &str, control_plane: bool) -> Option<ArnFault> {
    let Some(f) = fields(arn) else {
        return Some(ArnFault::NotPlainTable);
    };
    let table = match parse(arn) {
        Some(res) if res.sub.is_none() => res.table,
        // `parse` reads no empty table segment. With an empty partition or
        // region it keeps the frame (measured 2026-12-13).
        None if f.resource == "table/" && !f.partition.is_empty() && !f.region.is_empty() => {
            String::new()
        }
        _ => return Some(foreign_type_fault(arn).unwrap_or(ArnFault::NotPlainTable)),
    };
    if f.service != "dynamodb" {
        return Some(ArnFault::Vendor);
    }
    if !region_chars_ok(f.region) {
        return Some(ArnFault::Region);
    }
    match arn_length_clause(&table, control_plane) {
        None => {}
        // An empty account comes before the length (measured 2026-12-13).
        Some(_) if f.account.is_empty() => return Some(ArnFault::Account),
        Some(clause) => return Some(ArnFault::Length(clause)),
    }
    if !in_pattern(&table) {
        return Some(ArnFault::TableSegment);
    }
    // 11 and 13 digits measured 2026-11-06, the empty account 2026-11-07.
    (!extenddb_core::arn::is_account_id(f.account)).then_some(ArnFault::Account)
}

/// True when a region segment has only `[a-z0-9-]`; the empty one passes.
fn region_chars_ok(region: &str) -> bool {
    region
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// A `dynamodb` ARN whose resource type is not `table`. The resource has a
/// type only when it has exactly one `/` (`backup/<name>`); more or fewer
/// keep the frame, as does an empty partition (measured in the review of
/// #1963). Before the type, the service checks the region characters, then an
/// empty region (the frame), then an empty account (`Invalid subscriber ID`
/// on the item operations; the control plane answers an account of another
/// caller before it gets here). A resource type was measured with `backup/`,
/// `import/`, `stream/`, `Table/` in the caller's account and `global-table/`
/// with an empty region. An account of 11 or 13 digits, letters or U+0000 and
/// a region other than the server's own are not checked and get `Invalid
/// resource type`.
fn foreign_type_fault(arn: &str) -> Option<ArnFault> {
    let f = fields(arn)?;
    if f.service != "dynamodb" || f.partition.is_empty() {
        return None;
    }
    let (kind, name) = f.resource.split_once('/')?;
    if kind == "table" || name.contains('/') {
        return None;
    }
    if !region_chars_ok(f.region) {
        return Some(ArnFault::Region);
    }
    if f.region.is_empty() {
        return Some(ArnFault::RegionMissing);
    }
    if f.account.is_empty() {
        return Some(ArnFault::Account);
    }
    Some(ArnFault::ResourceType)
}

fn arn_constraint(fault: ArnFault) -> &'static str {
    match fault {
        ArnFault::NotPlainTable | ArnFault::RegionMissing => FRAME,
        ArnFault::ResourceType => "Invalid resource type",
        ArnFault::Vendor => "Invalid vendor code",
        ArnFault::Region => "Invalid AWS region",
        ArnFault::Length(clause) => clause,
        ArnFault::TableSegment => ARN_PATTERN_CLAUSE,
        ArnFault::Account => "Invalid subscriber ID",
    }
}

/// A `TableName` that is an ARN, for `operation` called from `account_id` on
/// a server in `region`. `Ok` passes the value on: a well-formed table ARN to
/// the handlers, which resolve it, a table ARN whose table segment has a bad
/// length to the same handlers on Query and Scan when
/// [`length_left_to_engine`] holds and on CreateBackup and ListBackups when
/// the ARN is of another region (see the module docs), and on a control-plane
/// operation an ARN of another account that `arn::parse` reads to
/// `authz_resource::cross_account`.
pub(crate) fn check_table_name_arn(
    operation: &str,
    arn: &str,
    account_id: &str,
    region: &str,
) -> Result<(), DynamoDbError> {
    let control_plane = CONTROL_PLANE.contains(&operation);
    if control_plane && fields(arn).is_some_and(|f| f.account != account_id) {
        if parse(arn).is_some() {
            return Ok(());
        }
        // `cross_account` cannot read this shape: give its answer for an
        // account that does not exist (it names no principal).
        return Err(crate::authz_resource::cross_account::refusal(
            operation, operation, arn, false, "",
        ));
    }
    let Some(fault) = table_arn_fault(arn, control_plane) else {
        return Ok(());
    };
    if matches!(fault, ArnFault::Length(_))
        && ((matches!(operation, "Query" | "Scan") && length_left_to_engine(arn, account_id))
            || (matches!(operation, "CreateBackup" | "ListBackups")
                && fields(arn).is_some_and(|f| {
                    !f.region.is_empty() && f.region != region && table_segment_in_pattern(&f)
                })))
    {
        return Ok(());
    }
    if control_plane {
        let segment = match fault {
            ArnFault::Vendor => Some("vendor code"),
            ArnFault::Region | ArnFault::RegionMissing => Some("AWS region"),
            ArnFault::ResourceType => Some("resource type"),
            _ => None,
        };
        if let Some(segment) = segment {
            return Err(validation(format!(
                "1 validation error detected: Invalid {segment} in '{arn}'"
            )));
        }
    }
    Err(one_error(arn, "tableName", arn_constraint(fault)))
}

/// True when the table segment of `f` is inside the pattern, the empty one
/// included. The gate passes a length fault on only for such a segment, so
/// no name outside the pattern reaches a lookup.
fn table_segment_in_pattern(f: &ArnFields<'_>) -> bool {
    f.resource.strip_prefix("table/").is_some_and(in_pattern)
}

/// True for an ARN in `account_id` whose first fault on the item operations
/// is the length of its table segment, inside the pattern. The gate passes
/// such a `RequestItems` key, `TransactWriteItems` member or `Query` or `Scan`
/// `TableName` on to the engine handlers (see the module docs).
pub(crate) fn length_left_to_engine(arn: &str, account_id: &str) -> bool {
    matches!(table_arn_fault(arn, false), Some(ArnFault::Length(_)))
        && fields(arn).is_some_and(|f| f.account == account_id && table_segment_in_pattern(&f))
}

/// A `TransactItems` member's `TableName` that is an ARN, at `location`
/// (`transactItems.<n>.member.<op>.tableName`). A plain table ARN with a bad
/// table segment is measured; the other faults take the same constraints as a
/// top-level `TableName` (derived).
pub(crate) fn check_transact_member_arn(arn: &str, location: &str) -> Result<(), DynamoDbError> {
    match table_arn_fault(arn, false) {
        None => Ok(()),
        Some(fault) => Err(one_error(arn, location, arn_constraint(fault))),
    }
}

/// `SourceTableArn` of `RestoreTableToPointInTime` and `TableArn` of
/// `ExportTableToPointInTime` with a table segment that fails the pattern.
/// The server refuses every `RestoreTableToPointInTime` before this code runs.
pub(crate) fn check_table_arn_field(operation: &str, arn: &str) -> Result<(), DynamoDbError> {
    let bad = matches!(parse(arn), Some(res) if res.sub.is_none() && !in_pattern(&res.table));
    if !bad {
        return Ok(());
    }
    Err(validation(
        match operation {
            "RestoreTableToPointInTime" => "Invalid Request: Invalid TableArn: Invalid Table ARN",
            _ => "Invalid TableArn: Invalid Table ARN",
        }
        .to_owned(),
    ))
}

/// A stream ARN whose table segment fails the pattern or whose label carries
/// U+0000: `Invalid StreamArn` (measured for `DescribeStream`,
/// `GetShardIterator` and `TagResource`, and on 2026-11-06 for the
/// `ListStreams` `ExclusiveStartStreamArn`, with and without `TableName`).
/// For the `ListStreams` `ExclusiveStartStreamArn`, `table_name_gate` calls
/// this for every non-empty value. Outside 37 to 1024 characters, a refusal
/// from here becomes the length sentence, with the `limit` sentence first
/// when `Limit` is below 1 (measured 2026-11-21 and 2026-12-12).
pub(crate) fn check_stream_arn(arn: &str) -> Result<(), DynamoDbError> {
    match parse(arn) {
        Some(res)
            if matches!(&res.sub, Some(SubResource::Stream(label))
                if !in_pattern(&res.table) || label.contains('\u{0}')) =>
        {
            Err(validation("Invalid StreamArn".to_owned()))
        }
        _ => Ok(()),
    }
}

/// A backup ARN whose table segment fails the pattern, or that starts with
/// whitespace: `Invalid Backup ARN` (measured for `DescribeBackup`,
/// `DeleteBackup` and `RestoreTableFromBackup`, and on 21 Nov 2026 with
/// U+0001 and a space). The service answers the leading whitespace before a
/// bad `TargetTableName` or `BillingModeOverride`, in the caller's account
/// and in another (measured on 2026-11-30 and 2026-12-08), so the gate
/// refuses it before the member checks. U+0000 in the backup id keeps the
/// engine's `Invalid Request: BackupArn is not valid`, as measured.
pub(crate) fn check_backup_arn(arn: &str) -> Result<(), DynamoDbError> {
    let bad_table = matches!(parse(arn),
        Some(res) if matches!(res.sub, Some(SubResource::Backup(_))) && !in_pattern(&res.table));
    if bad_table || arn.starts_with(char::is_whitespace) {
        return Err(validation("Invalid Backup ARN".to_owned()));
    }
    Ok(())
}

/// Whether `arn` is a stream ARN of the account `account_id`.
pub(crate) fn is_stream_of(arn: &str, account_id: &str) -> bool {
    matches!(parse(arn), Some(res)
        if matches!(res.sub, Some(SubResource::Stream(_))) && res.account == account_id)
}

/// A tag operation's `ResourceArn`: a table ARN with a bad table segment is
/// `Invalid TableArn: Invalid ResourceArn provided as input <arn>` (measured
/// for `TagResource`; `UntagResource` and `ListTagsOfResource` the same), a
/// stream ARN with a bad table segment or U+0000 in the label is
/// `Invalid StreamArn`. An index or backup ARN keeps the shape check's verdict.
/// `check_tags` checks the request's tag keys and values, which the service
/// reports before a bad table segment and after a bad stream ARN (measured
/// 2026-11-20 for `TagResource` and `UntagResource`).
pub(crate) fn check_tag_resource_arn(
    arn: &str,
    account_id: &str,
    check_tags: impl FnOnce() -> Result<(), DynamoDbError>,
) -> Result<(), DynamoDbError> {
    check_stream_arn(arn)?;
    match parse(arn) {
        // A table in another account is denied by the cross-account refusal,
        // which the service gives ahead of the tags and the table segment.
        Some(res) if res.sub.is_none() && !in_pattern(&res.table) && res.account == account_id => {
            check_tags()?;
            Err(validation(format!(
                "Invalid TableArn: Invalid ResourceArn provided as input {arn}"
            )))
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ACCT: &str = "123456789012";
    fn table(name: &str) -> String {
        format!("arn:aws:dynamodb:us-east-1:{ACCT}:table/{name}")
    }
    fn message(r: Result<(), DynamoDbError>) -> Option<String> {
        match r {
            Ok(()) => None,
            Err(DynamoDbError::ValidationException(m)) => Some(m),
            Err(other) => panic!("{other:?}"),
        }
    }

    /// The gate's answer for `arn` on `op`, called from `ACCT` in us-east-1.
    fn arn_check(op: &str, arn: &str) -> Result<(), DynamoDbError> {
        check_table_name_arn(op, arn, ACCT, "us-east-1")
    }
    fn access_denied(r: Result<(), DynamoDbError>) -> bool {
        matches!(r, Err(DynamoDbError::AccessDeniedException(m)) if m == "Access is denied")
    }
    fn at_table_name(arn: &str, constraint: &str) -> String {
        format!(
            "1 validation error detected: Value '{arn}' at 'tableName' failed to satisfy \
             constraint: {constraint}"
        )
    }
    const MIN: &str = "Table name of ARN must have length greater than or equal to 3";
    const MAX: &str = "Table name of ARN must have length less than or equal to 255";
    const PAT: &str = "Table name of ARN must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";

    #[test]
    fn a_plain_table_arn_with_a_bad_segment_gets_the_table_name_of_arn_sentence() {
        let arn = table("t367\u{0}name");
        let m = message(arn_check("PutItem", &arn)).expect("refused");
        assert_eq!(
            m,
            at_table_name(
                &arn,
                "Table name of ARN must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
            )
        );
        assert!(arn_check("PutItem", &table("t367name")).is_ok());
    }

    #[test]
    fn region_and_account_faults_name_their_segment() {
        let region = format!("arn:aws:dynamodb:us-ea\u{0}st-1:{ACCT}:table/t367name");
        assert!(
            message(arn_check("PutItem", &region))
                .unwrap()
                .ends_with("failed to satisfy constraint: Invalid AWS region")
        );
        let account = "arn:aws:dynamodb:us-east-1:1234\u{0}56789012:table/t367name";
        assert!(
            message(arn_check("PutItem", account))
                .unwrap()
                .ends_with("failed to satisfy constraint: Invalid subscriber ID")
        );
    }

    #[test]
    fn an_account_segment_of_eleven_or_thirteen_digits_is_an_account_fault() {
        for account in ["12345678901", "1234567890123", "12345678901x", ""] {
            let arn = format!("arn:aws:dynamodb:us-east-1:{account}:table/t367name");
            for op in ["GetItem", "PutItem", "UpdateItem", "Query", "Scan"] {
                assert!(
                    message(arn_check(op, &arn))
                        .unwrap()
                        .ends_with("failed to satisfy constraint: Invalid subscriber ID"),
                    "{op} {arn}"
                );
            }
            let m = message(check_transact_member_arn(
                &arn,
                "transactItems.1.member.get.tableName",
            ))
            .unwrap();
            assert!(m.ends_with("constraint: Invalid subscriber ID"), "{m}");
        }
        assert!(arn_check("PutItem", &table("t367name")).is_ok());
    }

    /// Measured 2026-11-07 with GetItem and TransactGetItems: the shape first,
    /// then the vendor, the region, the table segment and the account.
    #[test]
    fn item_operations_check_the_shape_and_vendor_before_the_segments() {
        let long = format!("arn:aws:dynamodb:us-east-1::table/{}", "x".repeat(256));
        let cases = [
            ("arn:aws:dynamodb:us-east-1:1234\u{0}:tbl", FRAME),
            ("arn:aws:dynamodb:us-east-1:12345678901:table/t/", FRAME),
            (
                "arn:aws:dynamodb:us-east-1:1234567890123:table/t/index/gsi1",
                FRAME,
            ),
            ("arn:aws:dynamodb:us-ea\u{0}st-1:123456789012:tbl", FRAME),
            ("arn:aws:s3:us-east-1:1234567890123:t367name", FRAME),
            (
                "arn:aws:s3:us-east-1:12345678901x:table/t",
                "Invalid vendor code",
            ),
            (
                "arn:aws:s3:us-ea\u{0}st-1:123456789012:table/t",
                "Invalid vendor code",
            ),
            (
                "arn:aws:dynamodb:us-ea\u{0}st-1:1234\u{0}:table/t367name",
                "Invalid AWS region",
            ),
            (
                "arn:aws:dynamodb:us-east-1:12345678901:table/t367\u{0}name",
                "Table name of ARN must satisfy regular expression pattern: [a-zA-Z0-9_.-]+",
            ),
            (
                "arn:aws:dynamodb:us-east-1:1234\u{0}:table/t367\u{0}name",
                "Table name of ARN must satisfy regular expression pattern: [a-zA-Z0-9_.-]+",
            ),
            (
                "arn:aws:dynamodb:us-east-1::table/t367name",
                "Invalid subscriber ID",
            ),
            // Measured 2026-11-20 with GetItem: an empty table segment gets
            // the vendor and region faults, the length comes before an
            // account that is not empty, and a sub-resource keeps the frame.
            (
                "arn:aws:s3:us-east-1:123456789012:table/",
                "Invalid vendor code",
            ),
            (
                "arn:aws:dynamodb:US-EAST-1:123456789012:table/",
                "Invalid AWS region",
            ),
            ("arn:aws:dynamodb:us-east-1:12345:table/", MIN),
            ("arn:aws:dynamodb:us-east-1:12345:table/ab", MIN),
            ("arn:aws:dynamodb:us-east-1:111122223333:table/", MIN),
            (
                "arn:aws:dynamodb:us-east-1:123456789012:table/ab/index/gsi",
                FRAME,
            ),
            // Measured 2026-12-13: an empty account comes before the length,
            // and an empty table segment with an empty partition or region
            // keeps the frame.
            (
                "arn:aws:dynamodb:us-east-1::table/",
                "Invalid subscriber ID",
            ),
            (
                "arn:aws:dynamodb:us-east-1::table/ab",
                "Invalid subscriber ID",
            ),
            (
                "arn:aws:dynamodb:us-east-1::table/a*",
                "Invalid subscriber ID",
            ),
            (long.as_str(), "Invalid subscriber ID"),
            ("arn::dynamodb:us-east-1:123456789012:table/", FRAME),
            ("arn:aws:dynamodb::123456789012:table/", FRAME),
        ];
        for (arn, constraint) in cases {
            assert_eq!(
                message(arn_check("GetItem", arn)).as_deref(),
                Some(at_table_name(arn, constraint).as_str()),
                "{arn:?}"
            );
            let m = message(check_transact_member_arn(
                arn,
                "transactItems.1.member.get.tableName",
            ))
            .unwrap();
            assert!(m.ends_with(&format!("constraint: {constraint}")), "{m}");
        }
    }

    /// Measured 2026-11-20 with `DescribeTable`, `GetItem` and the
    /// `TransactGetItems` member: a table segment outside 3 to 255 gets a
    /// length sentence before the pattern sentence. The control plane counts
    /// the segment in UTF-16 code units and the item operations in UTF-8
    /// bytes. One U+1F600 is 2 code units and 4 bytes.
    #[test]
    fn a_table_segment_outside_3_to_255_gets_a_length_sentence() {
        let emoji = |n: usize| "\u{1F600}".repeat(n);
        let west = |segment: &str| format!("arn:aws:dynamodb:us-west-2:{ACCT}:table/{segment}");
        // (table ARN, control plane, item operations); `None` passes. The
        // ARNs of another region with U+0000 get the length sentence too: the
        // gate passes no segment outside the pattern on to the handlers.
        let rows = [
            (table(""), Some(MIN), Some(MIN)),
            (table("a"), Some(MIN), Some(MIN)),
            (table("ab"), Some(MIN), Some(MIN)),
            (table("a*"), Some(MIN), Some(MIN)),
            (table("a b"), Some(PAT), Some(PAT)),
            (table("abc"), None, None),
            (table(&"x".repeat(255)), None, None),
            (table(&"x".repeat(256)), Some(MAX), Some(MAX)),
            (table(&emoji(1)), Some(MIN), Some(PAT)),
            (table(&emoji(2)), Some(PAT), Some(PAT)),
            (table(&emoji(85)), Some(PAT), Some(MAX)),
            (table(&emoji(128)), Some(MAX), Some(MAX)),
            (west("a\u{0}"), Some(MIN), Some(MIN)),
            (west(&"\u{0}".repeat(256)), Some(MAX), Some(MAX)),
        ];
        let get = "transactItems.1.member.get.tableName";
        for (arn, control, item) in rows {
            let at = |c: Option<&str>| c.map(|c| at_table_name(&arn, c));
            assert_eq!(
                message(arn_check("DescribeTable", &arn)),
                at(control),
                "{arn:?}"
            );
            assert_eq!(message(arn_check("GetItem", &arn)), at(item), "{arn:?}");
            assert_eq!(
                message(check_transact_member_arn(&arn, get)),
                at(item).map(|m| m.replace("'tableName'", &format!("'{get}'"))),
                "{arn:?}"
            );
        }
    }

    /// Measured 2026-12-13 and in the review of 2026-12-14: CreateBackup and
    /// ListBackups answer an ARN of another region with `Invalid AWS region in
    /// '<arn>'` before the length, so the gate passes such an ARN on to them
    /// when its table segment is inside the pattern. Every other row gets the
    /// length sentence (#794).
    #[test]
    fn only_backup_operations_pass_another_region_on_for_a_bad_length() {
        let west = |segment: &str| format!("arn:aws:dynamodb:us-west-2:{ACCT}:table/{segment}");
        let long = "x".repeat(256);
        let e128 = "\u{e9}".repeat(128);
        // (operations, ARN, constraint); `None` passes the ARN on.
        let rows = [
            (&["CreateBackup", "ListBackups"][..], west("ab"), None),
            (&["CreateBackup", "ListBackups"], west(&long), None),
            (&["CreateBackup", "ListBackups"], west(""), None),
            (&["CreateBackup", "ListBackups"], west("a*"), Some(MIN)),
            (&["CreateBackup", "ListBackups"], west("a\u{0}"), Some(MIN)),
            (
                &["CreateBackup", "ListBackups", "GetItem"],
                format!("arn:aws:dynamodb::{ACCT}:table/ab"),
                Some(MIN),
            ),
            (
                &[
                    "GetItem",
                    "Query",
                    "Scan",
                    "UpdateTable",
                    "DescribeContinuousBackups",
                ],
                west("a*"),
                Some(MIN),
            ),
            (&["GetItem", "DescribeTable"], west("ab"), Some(MIN)),
            (&["GetItem"], west(&e128), Some(MAX)),
            (
                &["GetItem"],
                format!("arn:aws:dynamodb::{ACCT}:table/a*"),
                Some(MIN),
            ),
            (
                &["GetItem"],
                "arn:aws:dynamodb:us-west-2:111122223333:table/a*".to_owned(),
                Some(MIN),
            ),
        ];
        for (ops, arn, constraint) in rows {
            for op in ops {
                assert_eq!(
                    message(arn_check(op, &arn)),
                    constraint.map(|c| at_table_name(&arn, c)),
                    "{op} {arn:?}"
                );
            }
        }
    }

    /// Measured 2026-11-07: an ARN of another account gets the cross-account
    /// answer before any other check. An ARN `arn::parse` reads is passed on to
    /// `cross_account`; for any other shape the gate gives its answer.
    #[test]
    fn control_plane_operations_answer_another_account_before_the_shape() {
        for op in CONTROL_PLANE {
            for account in [
                "1234\u{0}",
                "12345678901x",
                "12345678901",
                "1234567890123",
                "999999999999",
            ] {
                for resource in [
                    "table/t367name",
                    "table/t/index/gsi1",
                    "table/t/backup/01-ab",
                ] {
                    let arn = format!("arn:aws:dynamodb:us-east-1:{account}:{resource}");
                    assert!(arn_check(op, &arn).is_ok(), "{op} {arn:?}");
                }
                let s3 = format!("arn:aws:s3:us-east-1:{account}:table/t");
                assert!(arn_check(op, &s3).is_ok(), "{op} {s3:?}");
                for unread in [
                    format!("arn:aws:dynamodb:us-east-1:{account}:tbl"),
                    format!("arn:aws:dynamodb:us-east-1:{account}:table/"),
                    format!("arn:aws:dynamodb:us-east-1:{account}:table/t/"),
                    format!("arn:aws:dynamodb:us-east-1:{account}:table/t/stream/a/b"),
                    format!("arn:aws:dynamodb:us-ea\u{0}st-1:{account}:tbl"),
                    format!("arn:aws:s3:us-east-1:{account}:t"),
                ] {
                    assert!(access_denied(arn_check(op, &unread)), "{op} {unread:?}");
                }
            }
            assert!(
                access_denied(arn_check(op, "arn:aws:s3:::t367\u{0}name")),
                "{op}"
            );
        }
        // The item operations keep their answers for the same shapes.
        let unread = "arn:aws:dynamodb:us-east-1:1234\u{0}:tbl";
        assert_eq!(
            message(arn_check("PutItem", unread)).unwrap(),
            at_table_name(unread, FRAME)
        );
    }

    #[test]
    fn control_plane_operations_word_vendor_and_region_faults_alone() {
        for op in CONTROL_PLANE {
            // The empty table segment was measured 2026-11-20 on DescribeTable.
            for (segment, vendor_segment) in [("t367name", "t367\u{0}name"), ("", "")] {
                let region = format!("arn:aws:dynamodb:us-ea\u{0}st-1:{ACCT}:table/{segment}");
                let vendor = format!("arn:aws:s3:us-ea\u{0}st-1:{ACCT}:table/{vendor_segment}");
                assert_eq!(
                    message(arn_check(op, &region)).unwrap(),
                    format!("1 validation error detected: Invalid AWS region in '{region}'"),
                    "{op}"
                );
                assert_eq!(
                    message(arn_check(op, &vendor)).unwrap(),
                    format!("1 validation error detected: Invalid vendor code in '{vendor}'"),
                    "{op}"
                );
            }
            // The shape and the table segment are the item operations' answers.
            // The empty partition was measured 2026-12-13 on DescribeTable and
            // CreateBackup.
            for arn in [
                format!("arn:aws:dynamodb:us-ea\u{0}st-1:{ACCT}:tbl"),
                format!("arn:aws:s3:us-east-1:{ACCT}:t"),
                format!("{}/index/gsi1", table("t367name")),
                format!("{}/", table("t367name")),
                format!("arn::dynamodb:us-east-1:{ACCT}:table/"),
            ] {
                assert_eq!(
                    message(arn_check(op, &arn)).unwrap(),
                    at_table_name(&arn, FRAME),
                    "{op}"
                );
            }
            let bad = table("t367\u{0}name");
            assert!(
                message(arn_check(op, &bad))
                    .unwrap()
                    .contains("Table name of ARN must satisfy"),
                "{op}"
            );
        }
    }

    /// The resource types the issue measured, in the caller's account.
    fn foreign_type_arns() -> Vec<String> {
        [
            "backup/t367name",
            "import/01700000000000-abcdef12",
            "Table/t367name",
            "stream/t367name",
        ]
        .iter()
        .map(|r| format!("arn:aws:dynamodb:us-east-1:{ACCT}:{r}"))
        .collect()
    }

    const ITEM_OPERATIONS: &[&str] = &[
        "GetItem",
        "PutItem",
        "UpdateItem",
        "DeleteItem",
        "Query",
        "Scan",
    ];

    #[test]
    fn control_plane_operations_name_a_resource_type_that_is_not_table() {
        for op in CONTROL_PLANE {
            for arn in foreign_type_arns() {
                assert_eq!(
                    message(arn_check(op, &arn)).unwrap(),
                    format!("1 validation error detected: Invalid resource type in '{arn}'"),
                    "{op} {arn}"
                );
            }
        }
    }

    #[test]
    fn item_operations_and_transaction_members_name_a_resource_type_in_the_frame() {
        for arn in foreign_type_arns() {
            for op in ITEM_OPERATIONS {
                assert_eq!(
                    message(arn_check(op, &arn)).unwrap(),
                    at_table_name(&arn, "Invalid resource type"),
                    "{op} {arn}"
                );
            }
            let location = "transactItems.1.member.get.tableName";
            assert_eq!(
                message(check_transact_member_arn(&arn, location)).unwrap(),
                format!(
                    "1 validation error detected: Value '{arn}' at '{location}' failed to \
                     satisfy constraint: Invalid resource type"
                ),
                "{arn}"
            );
        }
    }

    /// A `global-table/` ARN has no region: the control-plane operations name
    /// the region, the item operations keep the frame (the issue measured
    /// DescribeTable and GetItem).
    #[test]
    fn an_empty_region_names_the_region_on_control_plane_operations_only() {
        let arn = format!("arn:aws:dynamodb::{ACCT}:global-table/t367name");
        for op in CONTROL_PLANE {
            assert_eq!(
                message(arn_check(op, &arn)).unwrap(),
                format!("1 validation error detected: Invalid AWS region in '{arn}'"),
                "{op}"
            );
        }
        for op in ITEM_OPERATIONS {
            assert_eq!(
                message(arn_check(op, &arn)).unwrap(),
                at_table_name(&arn, FRAME),
                "{op}"
            );
        }
        assert_eq!(
            message(check_transact_member_arn(
                &arn,
                "transactItems.1.member.get.tableName"
            ))
            .unwrap(),
            at_table_name(&arn, FRAME)
                .replace("'tableName'", "'transactItems.1.member.get.tableName'")
        );
    }

    /// The account check comes first on the control-plane operations: an ARN of
    /// another account keeps the cross-account answer whatever its type.
    #[test]
    fn a_foreign_type_in_another_account_keeps_the_cross_account_answer() {
        for op in CONTROL_PLANE {
            for resource in ["backup/t367name", "Table/t367name", "global-table/t367name"] {
                for region in ["us-east-1", ""] {
                    let arn = format!("arn:aws:dynamodb:{region}:999999999999:{resource}");
                    assert!(access_denied(arn_check(op, &arn)), "{op} {arn}");
                }
            }
        }
    }

    /// Shapes the issue did not measure keep the frame.
    #[test]
    fn other_resources_without_a_foreign_type_keep_the_frame() {
        for arn in [
            format!("arn:aws:dynamodb:us-east-1:{ACCT}:tbl"),
            format!("arn:aws:dynamodb:us-east-1:{ACCT}:table/t367name/index/gsi1"),
            format!("arn:aws:dynamodb:us-east-1:{ACCT}:table/t367name/"),
        ] {
            assert_eq!(
                message(arn_check("GetItem", &arn)).unwrap(),
                at_table_name(&arn, FRAME),
                "{arn}"
            );
        }
        // `arn:aws:s3:...:backup/<name>` is answered `Invalid vendor code` by
        // the service; the frame here is main's answer, tracked in #1992.
    }

    /// A resource has a type only with exactly one `/` (measured in the review
    /// of #1963): more `/` keep the frame on every operation, including the
    /// `global-table/` shape with an empty region.
    #[test]
    fn a_resource_without_exactly_one_slash_keeps_the_frame() {
        let t = "t367name";
        let base = format!("arn:aws:dynamodb:us-east-1:{ACCT}:");
        let arns = [
            format!("{base}backup/{t}/extra"),
            format!("{base}backup/{t}/a/b"),
            format!("{base}backup//{t}"),
            format!("{base}backup/{t}/"),
            format!("{base}import/01700000000000-abcdef12/x"),
            format!("{base}stream/{t}/x"),
            format!("{base}Table/{t}/x"),
            format!("{base}global-table/{t}/x"),
            format!("arn:aws:dynamodb::{ACCT}:global-table/{t}/x"),
            format!("{base}backup/{t}/extra/"),
        ];
        for arn in &arns {
            for op in ITEM_OPERATIONS.iter().chain(CONTROL_PLANE) {
                assert_eq!(
                    message(arn_check(op, arn)).unwrap(),
                    at_table_name(arn, FRAME),
                    "{op} {arn}"
                );
            }
            let location = "transactItems.1.member.get.tableName";
            let m = message(check_transact_member_arn(arn, location)).unwrap();
            assert!(m.ends_with(&format!("constraint: {FRAME}")), "{m}");
        }
    }

    /// An empty partition keeps the frame, including the `global-table/` shape
    /// that the control plane would otherwise answer with the region.
    #[test]
    fn an_empty_partition_keeps_the_frame() {
        for arn in [
            format!("arn::dynamodb:us-east-1:{ACCT}:backup/t367name"),
            format!("arn::dynamodb::{ACCT}:global-table/t367name"),
        ] {
            for op in ITEM_OPERATIONS.iter().chain(CONTROL_PLANE) {
                assert_eq!(
                    message(arn_check(op, &arn)).unwrap(),
                    at_table_name(&arn, FRAME),
                    "{op} {arn}"
                );
            }
        }
    }

    /// The region characters come before the type: `US_east` and U+0000 get the
    /// region sentence of the operation, as on a `table/` ARN.
    #[test]
    fn the_region_characters_are_checked_before_the_type() {
        for region in ["US_east", "us-ea\u{0}st-1"] {
            for resource in ["backup/t367name", "Table/t367name"] {
                let arn = format!("arn:aws:dynamodb:{region}:{ACCT}:{resource}");
                for op in CONTROL_PLANE {
                    assert_eq!(
                        message(arn_check(op, &arn)).unwrap(),
                        format!("1 validation error detected: Invalid AWS region in '{arn}'"),
                        "{op} {arn:?}"
                    );
                }
                for op in ITEM_OPERATIONS {
                    assert_eq!(
                        message(arn_check(op, &arn)).unwrap(),
                        at_table_name(&arn, "Invalid AWS region"),
                        "{op} {arn:?}"
                    );
                }
                let m = message(check_transact_member_arn(
                    &arn,
                    "transactItems.2.member.put.tableName",
                ))
                .unwrap();
                assert!(m.ends_with("constraint: Invalid AWS region"), "{m}");
            }
        }
    }

    /// On item operations an empty account comes before the type; an account
    /// of 11 or 13 digits, letters or U+0000 does not (measured in the review
    /// of #1963). The control plane answers an account that is not the
    /// caller's before the shape.
    #[test]
    fn an_empty_account_is_checked_before_the_type_on_item_operations() {
        let arn = "arn:aws:dynamodb:us-east-1::backup/t367name";
        for op in ITEM_OPERATIONS {
            assert_eq!(
                message(arn_check(op, arn)).unwrap(),
                at_table_name(arn, "Invalid subscriber ID"),
                "{op}"
            );
        }
        let m = message(check_transact_member_arn(
            arn,
            "transactItems.1.member.get.tableName",
        ))
        .unwrap();
        assert!(m.ends_with("constraint: Invalid subscriber ID"), "{m}");
        for (case, account) in ["12345678901", "1234567890123", "12345678901x", "1234\u{0}"]
            .iter()
            .enumerate()
        {
            let arn = format!("arn:aws:dynamodb:us-east-1:{account}:backup/t367name");
            for op in ITEM_OPERATIONS {
                assert_eq!(
                    message(arn_check(op, &arn)).unwrap(),
                    at_table_name(&arn, "Invalid resource type"),
                    "{op} account case {case}"
                );
            }
        }
        for op in CONTROL_PLANE {
            assert!(access_denied(arn_check(op, arn)), "{op}");
        }
    }

    /// The empty region comes before the empty account: with both empty the
    /// item operations get the frame (measured in the review of #1963), not
    /// `Invalid subscriber ID`. The control plane answers the empty account as
    /// an account that is not the caller's.
    #[test]
    fn an_empty_region_is_checked_before_an_empty_account() {
        for arn in [
            "arn:aws:dynamodb:::global-table/t367name",
            "arn:aws:dynamodb:::backup/t367name",
        ] {
            for op in ITEM_OPERATIONS {
                assert_eq!(
                    message(arn_check(op, arn)).unwrap(),
                    at_table_name(arn, FRAME),
                    "{op} {arn}"
                );
            }
            let location = "transactItems.1.member.get.tableName";
            let m = message(check_transact_member_arn(arn, location)).unwrap();
            assert!(m.ends_with(&format!("constraint: {FRAME}")), "{m}");
            for op in CONTROL_PLANE {
                assert!(access_denied(arn_check(op, arn)), "{op} {arn}");
            }
        }
    }

    /// The region characters come before the empty account: `US_east` with an
    /// empty account gets the region sentence on the item operations.
    #[test]
    fn a_bad_region_is_checked_before_an_empty_account() {
        for arn in [
            "arn:aws:dynamodb:US_east::backup/t367name",
            "arn:aws:dynamodb:US_east::Table/t367name",
        ] {
            for op in ITEM_OPERATIONS {
                assert_eq!(
                    message(arn_check(op, arn)).unwrap(),
                    at_table_name(arn, "Invalid AWS region"),
                    "{op} {arn}"
                );
            }
            let location = "transactItems.1.member.get.tableName";
            let m = message(check_transact_member_arn(arn, location)).unwrap();
            assert!(m.ends_with("constraint: Invalid AWS region"), "{m}");
        }
    }

    #[test]
    fn other_shapes_get_the_valid_arn_format_frame() {
        for arn in [
            "arn:aws:s3:::t367\u{0}name".to_owned(),
            format!("{}/index/i\u{0}x", table("t367name")),
            format!("{}/index/ix", table("t367\u{0}name")),
            format!("{}/stream/2026-10-24T00:00:00.000", table("t367\u{0}name")),
            format!("{}/index/ix", table("t367name")),
            "arn:\u{0}".to_owned(),
            format!("{}/", table("t367\u{0}name")),
        ] {
            let m = message(arn_check("Query", &arn)).unwrap_or_else(|| panic!("{arn:?}"));
            assert_eq!(m, at_table_name(&arn, FRAME));
        }
        let m = message(check_transact_member_arn(
            &table("t367\u{0}name"),
            "transactItems.1.member.put.tableName",
        ))
        .unwrap();
        assert!(m.contains("at 'transactItems.1.member.put.tableName' failed to satisfy constraint: Table name of ARN"), "{m}");
        assert!(
            message(arn_check(
                "DescribeTable",
                &format!("{}/index/ix", table("t367\u{0}name"))
            ))
            .is_some()
        );
    }

    #[test]
    fn table_arn_fields_stream_backup_and_tag_arns() {
        let bad = table("t367\u{0}name");
        assert_eq!(
            message(check_table_arn_field("RestoreTableToPointInTime", &bad)).unwrap(),
            "Invalid Request: Invalid TableArn: Invalid Table ARN"
        );
        assert_eq!(
            message(check_table_arn_field("ExportTableToPointInTime", &bad)).unwrap(),
            "Invalid TableArn: Invalid Table ARN"
        );
        assert!(check_table_arn_field("ExportTableToPointInTime", &table("ok")).is_ok());
        let stream = format!("{bad}/stream/2026-10-24T00:00:00.000");
        assert_eq!(
            message(check_stream_arn(&stream)).unwrap(),
            "Invalid StreamArn"
        );
        let label = format!("{}/stream/2026\u{0}", table("ok"));
        assert_eq!(
            message(check_stream_arn(&label)).unwrap(),
            "Invalid StreamArn"
        );
        assert!(check_stream_arn(&format!("{}/stream/2026", table("ok"))).is_ok());
        // U+0001 and a space measured on 21 Nov 2026.
        for segment in ["t367\u{0}name", "t367\u{1}name", "t367 name"] {
            let backup = format!("{}/backup/01700000000000-abcdef12", table(segment));
            assert_eq!(
                message(check_backup_arn(&backup)).as_deref(),
                Some("Invalid Backup ARN"),
                "{segment:?}"
            );
        }
        let backup = format!("{bad}/backup/01700000000000-abcdef12");
        let backup_id = format!("{}/backup/0170\u{0}", table("ok"));
        assert!(check_backup_arn(&backup_id).is_ok(), "left to the engine");
        // The gate parses the ARN as sent: a trailing line terminator stays
        // in the backup id, also when it is the whole id (measured on
        // 2026-11-25), and whitespace before it is refused, whatever the
        // table segment (measured on 2026-12-08).
        assert_eq!(
            message(check_backup_arn(&format!("{backup}\n"))).unwrap(),
            "Invalid Backup ARN"
        );
        assert_eq!(
            message(check_backup_arn(&format!("{bad}/backup/\n"))).unwrap(),
            "Invalid Backup ARN"
        );
        for padded in [
            format!(" {backup}"),
            format!("\t{}/backup/0170", table("ok")),
            format!("\u{a0}{}/backup/0170", table("ok")),
        ] {
            assert_eq!(
                message(check_backup_arn(&padded)).unwrap(),
                "Invalid Backup ARN",
                "{padded:?}"
            );
        }
        assert_eq!(
            message(check_tag_resource_arn(&bad, ACCT, || Ok(()))).unwrap(),
            format!("Invalid TableArn: Invalid ResourceArn provided as input {bad}")
        );
        assert_eq!(
            message(check_tag_resource_arn(&stream, ACCT, || Ok(()))).unwrap(),
            "Invalid StreamArn"
        );
        assert!(check_tag_resource_arn(&format!("{bad}/index/i"), ACCT, || Ok(())).is_ok());
        // The request's tags are reported before a bad table segment, and a
        // bad stream ARN before the tags. A good ARN leaves them to the engine.
        let tags = || Err(validation("bad tag".to_owned()));
        assert_eq!(
            message(check_tag_resource_arn(&bad, ACCT, tags)).unwrap(),
            "bad tag"
        );
        assert_eq!(
            message(check_tag_resource_arn(&stream, ACCT, tags)).unwrap(),
            "Invalid StreamArn"
        );
        assert!(check_tag_resource_arn(&table("ok"), ACCT, tags).is_ok());
        // Another account's ARN is left to the cross-account refusal.
        assert!(check_tag_resource_arn(&bad, "210987654321", tags).is_ok());
    }
}

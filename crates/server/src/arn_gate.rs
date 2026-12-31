// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The ARN shapes `table_name_gate` refuses before any catalog lookup, with the
//! service's sentences (measured 2026-10-24 unless marked derived).
//!
//! A `TableName` may be a table ARN. On the item operations the service checks
//! the shape, the partition, the vendor, the region, the table segment's
//! length, its pattern and the account, in that order (measured 2026-11-07, and 2026-11-20 for the
//! length, except the region before the pattern, which is derived). An empty
//! account comes before the length (measured 2026-12-13). For a table segment
//! of 3 to 255 characters outside the pattern, the gate answers the pattern
//! first. The service answers `Invalid subscriber ID` (measured 2026-12-13):
//!
//! | `TableName` | sentence at `'tableName'` |
//! |---|---|
//! | not a plain table ARN (too few fields, a resource without a `/`, an index, stream or backup suffix) | the `Valid ARN format is ...` frame |
//! | an empty partition, and on the item operations an empty region | the frame, ahead of every row below (measured 2026-12-24) |
//! | a partition other than `aws` | `Invalid AWS partition`, ahead of every row below, another service with one `/` in its resource included (measured 2026-12-24) |
//! | a `dynamodb` ARN whose resource has exactly one `/` and a type other than `table` (`backup/`, `import/`, `stream/`, `Table/`) | `Invalid resource type` (measured 2026-12-10 in the caller's account); a region that is not the server's, an empty region or, on item operations, an empty account is answered first, in that order, as below |
//! | the same with an empty region (`global-table/`), whatever the account | control plane: `Invalid AWS region in '<arn>'`; item operations: the frame (measured) |
//! | the same with a region and an empty account | `Invalid subscriber ID` on the item operations (measured) |
//! | the same with a resource with two or more `/` | the frame |
//! | a plain table ARN of another service | `Invalid vendor code` (measured 2026-11-07) |
//! | a region segment that is not the server's, compared as written | `Invalid AWS region` (measured 2026-12-24 with another region, `US-EAST-1` and U+0000) |
//! | an empty region, on the control plane | `Invalid AWS region in '<arn>'` (measured 2026-12-24) |
//! | a table segment shorter than 3, the empty one included | `Table name of ARN must have length greater than or equal to 3` (measured 2026-11-20) |
//! | a table segment longer than 255 | `Table name of ARN must have length less than or equal to 255` (measured 2026-11-20) |
//! | a table segment that fails the pattern | `Table name of ARN must satisfy regular expression pattern: ...` |
//! | an account segment that is not 12 ASCII digits, the empty one included | `Invalid subscriber ID` |
//!
//! The item operations count the table segment's length in UTF-8 bytes, the
//! control-plane operations in UTF-16 code units (measured 2026-11-20).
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
//! (derived for an account the catalog holds; for an account it holds,
//! `cross_account` answers a partition, vendor or region fault first, through
//! [`check_known_account_table_arn`]). This covers `DescribeTable`
//! with `arn:aws:s3:::<name>`, whose empty account segment is not the
//! caller's (AccessDeniedException, measured 2026-10-24). In the caller's
//! account they answer the shape and the table segment as the item operations
//! do, and a partition, vendor or region fault as `1 validation error
//! detected: Invalid AWS partition in '<arn>'`, `... Invalid vendor code in
//! '<arn>'` or `... Invalid AWS region in '<arn>'`, with no location
//! (measured 2026-11-06, 2026-11-07 and 2026-12-24).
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
    /// A partition segment other than `aws`, the empty one excepted.
    Partition,
    /// A plain table ARN of another service.
    Vendor,
    /// A region segment that carries a character outside `[a-z0-9-]`, or
    /// that is not the server's own, the empty one excepted.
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
/// the item operations, for a server in `region`. `None` means a well-formed
/// plain table ARN whose segments all pass.
pub(crate) fn table_arn_fault(arn: &str, control_plane: bool, region: &str) -> Option<ArnFault> {
    let Some(f) = fields(arn) else {
        return Some(ArnFault::NotPlainTable);
    };
    // An empty partition, and on the item operations an empty region, get
    // the frame ahead of every other segment (measured 2026-12-24, #794).
    if f.partition.is_empty() || (f.region.is_empty() && !control_plane) {
        return Some(ArnFault::NotPlainTable);
    }
    let table = match parse(arn) {
        Some(res) if res.sub.is_none() => res.table,
        // `parse` reads no empty table segment; an empty region is answered
        // below (measured 2026-12-13).
        None if f.resource == "table/" => String::new(),
        _ => return Some(foreign_type_fault(arn, region).unwrap_or(ArnFault::NotPlainTable)),
    };
    // The partition, then the vendor, then the region, each ahead of the
    // table segment and the account (measured 2026-12-24, #794).
    if foreign_partition(f.partition) {
        return Some(ArnFault::Partition);
    }
    if f.service != "dynamodb" {
        return Some(ArnFault::Vendor);
    }
    if f.region.is_empty() {
        return Some(ArnFault::RegionMissing);
    }
    if foreign_region(f.region, region) {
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

/// True for a partition segment that is not empty and not this server's.
fn foreign_partition(partition: &str) -> bool {
    !partition.is_empty() && partition != extenddb_storage::util::ARN_PARTITION
}

/// True for a region segment that is not empty and not the server's `own`.
/// The service compares it as written: `US-EAST-1` is refused in us-east-1.
fn foreign_region(region: &str, own: &str) -> bool {
    !region.is_empty() && region != own
}

/// An ARN whose resource type is not `table`, or of another service. The
/// resource has a type only when it has exactly one `/` (`backup/<name>`);
/// more or fewer keep the frame (measured in the review of #1963, and on
/// 2026-12-24 for `s3` and `aws-cn`). Before the type, the service checks the
/// partition, then the vendor, then a region other than the server's, then an
/// empty region (the frame on the item operations), then an empty account
/// (`Invalid subscriber ID` on the item operations; the control plane answers
/// an account of another caller before it gets here). A resource type was
/// measured with `backup/`, `import/`, `stream/`, `Table/` in the caller's
/// account and `global-table/` with an empty region. An account of 11 or 13
/// digits, letters or U+0000 is not checked and gets `Invalid resource type`.
fn foreign_type_fault(arn: &str, region: &str) -> Option<ArnFault> {
    let f = fields(arn)?;
    let (kind, name) = f.resource.split_once('/')?;
    if kind == "table" || name.contains('/') {
        return None;
    }
    if foreign_partition(f.partition) {
        return Some(ArnFault::Partition);
    }
    if f.service != "dynamodb" {
        return Some(ArnFault::Vendor);
    }
    if foreign_region(f.region, region) {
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
        ArnFault::Partition => "Invalid AWS partition",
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
/// [`length_left_to_engine`] holds, and on a control-plane operation an ARN
/// of another account that `arn::parse` reads to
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
    let Some(fault) = table_arn_fault(arn, control_plane, region) else {
        return Ok(());
    };
    if matches!(fault, ArnFault::Length(_))
        && matches!(operation, "Query" | "Scan")
        && length_left_to_engine(arn, account_id, region)
    {
        return Ok(());
    }
    if control_plane && let Some(e) = segment_refusal(&fault, arn) {
        return Err(e);
    }
    Err(one_error(arn, "tableName", arn_constraint(fault)))
}

/// The control plane's answer for a segment fault, with no location.
fn segment_refusal(fault: &ArnFault, arn: &str) -> Option<DynamoDbError> {
    let segment = match fault {
        ArnFault::Partition => "AWS partition",
        ArnFault::Vendor => "vendor code",
        ArnFault::Region | ArnFault::RegionMissing => "AWS region",
        ArnFault::ResourceType => "resource type",
        _ => return None,
    };
    Some(validation(format!(
        "1 validation error detected: Invalid {segment} in '{arn}'"
    )))
}

/// A control-plane `TableName` ARN of another account that this deployment
/// holds. The service answers a partition, vendor or region fault before the
/// account there, with the control-plane text (measured 2026-12-24 for
/// DescribeTable, DescribeTimeToLive, DescribeContinuousBackups, UpdateTable,
/// DeleteTable, UpdateTimeToLive, UpdateContinuousBackups, CreateBackup and
/// ListBackups, #794). In an account that does not exist it answers
/// `Access is denied` first.
pub(crate) fn check_known_account_table_arn(arn: &str, region: &str) -> Result<(), DynamoDbError> {
    match table_arn_fault(arn, true, region) {
        Some(
            fault @ (ArnFault::Partition
            | ArnFault::Vendor
            | ArnFault::Region
            | ArnFault::RegionMissing),
        ) => Err(segment_refusal(&fault, arn).expect("a segment fault")),
        _ => Ok(()),
    }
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
pub(crate) fn length_left_to_engine(arn: &str, account_id: &str, region: &str) -> bool {
    matches!(
        table_arn_fault(arn, false, region),
        Some(ArnFault::Length(_))
    ) && fields(arn).is_some_and(|f| f.account == account_id && table_segment_in_pattern(&f))
}

/// A `TransactItems` member's `TableName` that is an ARN, at `location`
/// (`transactItems.<n>.member.<op>.tableName`). A plain table ARN with a bad
/// table segment is measured; the other faults take the same constraints as a
/// top-level `TableName` (derived).
#[cfg(test)]
pub(crate) fn check_transact_member_arn(
    arn: &str,
    location: &str,
    region: &str,
) -> Result<(), DynamoDbError> {
    match transact_member_arn_constraint(arn, region) {
        None => Ok(()),
        Some(constraint) => Err(one_error(arn, location, constraint)),
    }
}

/// The clause that [`check_transact_member_arn`] gives for `arn`, if any.
pub(crate) fn transact_member_arn_constraint(arn: &str, region: &str) -> Option<&'static str> {
    table_arn_fault(arn, false, region).map(arn_constraint)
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
    check_tags: impl FnOnce() -> Result<(), DynamoDbError>,
) -> Result<(), DynamoDbError> {
    check_stream_arn(arn)?;
    match parse(arn) {
        Some(res) if res.sub.is_none() && !in_pattern(&res.table) => {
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
    /// The member check on a server in us-east-1.
    fn check_transact_member_arn(arn: &str, location: &str) -> Result<(), DynamoDbError> {
        super::check_transact_member_arn(arn, location, "us-east-1")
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
        // (table ARN, control plane, item operations); `None` passes.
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

    /// Measured 2026-12-24 in us-east-1, twice each (#794): a partition other
    /// than `aws`, then a region other than the server's, is answered ahead of
    /// the table segment, the account and the resource type. The control plane
    /// names the segment alone; the item operations and the transaction
    /// members give it at the location. An empty region gets the frame on the
    /// item operations ahead of the partition and the vendor.
    #[test]
    fn another_partition_or_region_is_answered_before_the_other_segments() {
        let arn = |p: &str, r: &str, a: &str, res: &str| format!("arn:{p}:dynamodb:{r}:{a}:{res}");
        let west = |res: &str| arn("aws", "us-west-2", ACCT, res);
        let cn = |res: &str| arn("aws-cn", "us-east-1", ACCT, res);
        let long = format!("table/{}", "x".repeat(256));
        let p = Some("AWS partition");
        let r = Some("AWS region");
        // (ARN, control plane segment, item operations constraint).
        let rows = [
            (cn("table/t794"), p, Some("Invalid AWS partition")),
            (
                arn("foo", "us-east-1", ACCT, "table/t794"),
                p,
                Some("Invalid AWS partition"),
            ),
            (
                arn("AWS", "us-east-1", ACCT, "table/t794"),
                p,
                Some("Invalid AWS partition"),
            ),
            (
                arn("aws-cn", "us-west-2", ACCT, "table/t794"),
                p,
                Some("Invalid AWS partition"),
            ),
            (cn("table/ab"), p, Some("Invalid AWS partition")),
            (cn("table/a*b"), p, Some("Invalid AWS partition")),
            (cn("table/"), p, Some("Invalid AWS partition")),
            (cn("backup/t794"), p, Some("Invalid AWS partition")),
            (cn("table/t794/index/i1"), None, Some(FRAME)),
            (
                format!("arn:aws-cn:s3:us-east-1:{ACCT}:table/t794"),
                p,
                Some("Invalid AWS partition"),
            ),
            (west("table/t794"), r, Some("Invalid AWS region")),
            (
                arn("aws", "eu-west-1", ACCT, "table/t794"),
                r,
                Some("Invalid AWS region"),
            ),
            (
                arn("aws", "US-EAST-1", ACCT, "table/t794"),
                r,
                Some("Invalid AWS region"),
            ),
            (
                arn("aws", "xx-nowhere-9", ACCT, "table/t794"),
                r,
                Some("Invalid AWS region"),
            ),
            (west("table/ab"), r, Some("Invalid AWS region")),
            (west("table/a*b"), r, Some("Invalid AWS region")),
            (west("table/a\u{0}"), r, Some("Invalid AWS region")),
            (west(&long), r, Some("Invalid AWS region")),
            (west("table/"), r, Some("Invalid AWS region")),
            (west("backup/t794"), r, Some("Invalid AWS region")),
            (west("import/t794"), r, Some("Invalid AWS region")),
            (west("table/t794/index/i1"), None, Some(FRAME)),
            (
                format!("arn:aws:s3:us-west-2:{ACCT}:table/t794"),
                Some("vendor code"),
                Some("Invalid vendor code"),
            ),
            (arn("aws", "", ACCT, "table/t794"), r, Some(FRAME)),
            (arn("aws", "", ACCT, "table/ab"), r, Some(FRAME)),
            (arn("aws", "", ACCT, "table/a*"), r, Some(FRAME)),
            (arn("aws", "", ACCT, "table/"), r, Some(FRAME)),
            (arn("aws", "", ACCT, "backup/t794"), r, Some(FRAME)),
            (arn("aws-cn", "", ACCT, "table/t794"), p, Some(FRAME)),
            (arn("aws-cn", "", ACCT, "global-table/t794"), p, Some(FRAME)),
            (
                format!("arn:aws:s3::{ACCT}:table/t794"),
                Some("vendor code"),
                Some(FRAME),
            ),
            (table("t794"), None, None),
            // An empty partition gets the frame ahead of every other segment.
            (arn("", "us-west-2", ACCT, "table/t794"), None, Some(FRAME)),
            (arn("", "us-east-1", ACCT, "table/t794"), None, Some(FRAME)),
            (arn("", "", ACCT, "table/t794"), None, Some(FRAME)),
            (arn("", "us-west-2", ACCT, "table/ab"), None, Some(FRAME)),
            (arn("", "us-west-2", ACCT, "backup/t794"), None, Some(FRAME)),
            (
                format!("arn::s3:us-east-1:{ACCT}:table/t794"),
                None,
                Some(FRAME),
            ),
            // Another service with one `/` in its resource.
            (
                format!("arn:aws-cn:s3:us-east-1:{ACCT}:bucket/x"),
                p,
                Some("Invalid AWS partition"),
            ),
            (
                format!("arn:aws:s3:us-east-1:{ACCT}:bucket/x"),
                Some("vendor code"),
                Some("Invalid vendor code"),
            ),
            (
                format!("arn:aws:s3:us-west-2:{ACCT}:bucket/x"),
                Some("vendor code"),
                Some("Invalid vendor code"),
            ),
            (format!("arn:aws-cn:s3::{ACCT}:bucket/x"), p, Some(FRAME)),
            // No `/` or more than one keeps the frame.
            (
                format!("arn:aws-cn:s3:us-east-1:{ACCT}:bucket"),
                None,
                Some(FRAME),
            ),
            (
                format!("arn:aws-cn:s3:us-east-1:{ACCT}:a/b/c"),
                None,
                Some(FRAME),
            ),
            (cn("table"), None, Some(FRAME)),
            (cn("backup/x/y"), None, Some(FRAME)),
        ];
        let get = "transactItems.1.member.get.tableName";
        for (arn, control, item) in rows {
            let want =
                control.map(|seg| format!("1 validation error detected: Invalid {seg} in '{arn}'"));
            for op in [
                "DescribeTable",
                "UpdateTable",
                "CreateBackup",
                "ListBackups",
            ] {
                let want = want
                    .clone()
                    .or_else(|| item.map(|c| at_table_name(&arn, c)));
                assert_eq!(message(arn_check(op, &arn)), want, "{op} {arn:?}");
            }
            let at = item.map(|c| at_table_name(&arn, c));
            for op in ["GetItem", "PutItem", "Query", "Scan"] {
                assert_eq!(message(arn_check(op, &arn)), at, "{op} {arn:?}");
            }
            assert_eq!(
                message(check_transact_member_arn(&arn, get)),
                at.map(|m| m.replace("'tableName'", &format!("'{get}'"))),
                "{arn:?}"
            );
        }
    }

    /// Measured 2026-12-24 (#794): with an account that does not exist, the
    /// control plane answers the account first and the item operations the
    /// partition or the region first.
    #[test]
    fn another_account_beside_another_partition_or_region() {
        let rows = [
            (
                "arn:aws-cn:dynamodb:us-east-1:111122223333:table/t794",
                "Invalid AWS partition",
            ),
            (
                "arn:aws:dynamodb:us-west-2:111122223333:table/t794",
                "Invalid AWS region",
            ),
            (
                "arn:aws:dynamodb:us-west-2:111122223333:table/a*",
                "Invalid AWS region",
            ),
            (
                "arn:aws-cn:dynamodb:us-east-1::table/t794",
                "Invalid AWS partition",
            ),
            (
                "arn:aws:dynamodb:us-west-2::table/t794",
                "Invalid AWS region",
            ),
            (
                "arn:aws:dynamodb:us-west-2:12345:table/t794",
                "Invalid AWS region",
            ),
            (
                "arn:aws-cn:dynamodb:us-east-1:12345:table/t794",
                "Invalid AWS partition",
            ),
        ];
        for (arn, item) in rows {
            // An ARN `parse` reads goes on to `cross_account`, which denies it.
            let control = arn_check("DescribeTable", arn);
            if parse(arn).is_some() {
                assert!(control.is_ok(), "{arn}");
            } else {
                assert!(access_denied(control), "{arn}");
            }
            assert_eq!(
                message(arn_check("GetItem", arn)),
                Some(at_table_name(arn, item)),
                "{arn}"
            );
        }
    }

    /// The region is compared with the server's own, not with a fixed one.
    #[test]
    fn the_region_is_compared_with_the_server_region() {
        let east = format!("arn:aws:dynamodb:us-east-1:{ACCT}:table/t794");
        let west = format!("arn:aws:dynamodb:us-west-2:{ACCT}:table/t794");
        let check = |op: &str, arn: &str| check_table_name_arn(op, arn, ACCT, "us-west-2");
        assert_eq!(check("GetItem", &west).ok(), Some(()));
        assert_eq!(check("DescribeTable", &west).ok(), Some(()));
        assert_eq!(
            message(check("GetItem", &east)),
            Some(at_table_name(&east, "Invalid AWS region"))
        );
        assert_eq!(
            message(check("DescribeTable", &east)),
            Some(format!(
                "1 validation error detected: Invalid AWS region in '{east}'"
            ))
        );
        let get = "transactItems.1.member.get.tableName";
        assert!(super::check_transact_member_arn(&east, get, "us-west-2").is_err());
        assert!(super::check_transact_member_arn(&west, get, "us-west-2").is_ok());
    }

    /// Measured 2026-12-24 with an account that exists (#794): the control
    /// plane answers a partition, vendor or region fault before the account.
    /// A well-formed ARN, and one with an index suffix, are left to the
    /// cross-account answer.
    #[test]
    fn a_known_account_gets_the_segment_answer_first() {
        let k = "444455556666";
        let rows = [
            (
                format!("arn:aws:dynamodb:us-west-2:{k}:table/t794"),
                Some("AWS region"),
            ),
            (
                format!("arn:aws:dynamodb:us-west-2:{k}:table/ab"),
                Some("AWS region"),
            ),
            (
                format!("arn:aws-cn:dynamodb:us-east-1:{k}:table/t794"),
                Some("AWS partition"),
            ),
            (
                format!("arn:aws:s3:us-east-1:{k}:table/t794"),
                Some("vendor code"),
            ),
            (
                format!("arn:aws:s3:us-west-2:{k}:table/t794"),
                Some("vendor code"),
            ),
            (
                format!("arn:aws:dynamodb::{k}:table/t794"),
                Some("AWS region"),
            ),
            (format!("arn:aws:dynamodb:us-east-1:{k}:table/t794"), None),
            (
                format!("arn:aws:dynamodb:us-east-1:{k}:table/t794/index/i1"),
                None,
            ),
        ];
        for (arn, segment) in rows {
            assert_eq!(
                message(check_known_account_table_arn(&arn, "us-east-1")),
                segment.map(|s| format!("1 validation error detected: Invalid {s} in '{arn}'")),
                "{arn}"
            );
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
            message(check_tag_resource_arn(&bad, || Ok(()))).unwrap(),
            format!("Invalid TableArn: Invalid ResourceArn provided as input {bad}")
        );
        assert_eq!(
            message(check_tag_resource_arn(&stream, || Ok(()))).unwrap(),
            "Invalid StreamArn"
        );
        assert!(check_tag_resource_arn(&format!("{bad}/index/i"), || Ok(())).is_ok());
        // The request's tags are reported before a bad table segment, and a
        // bad stream ARN before the tags. A good ARN leaves them to the engine.
        let tags = || Err(validation("bad tag".to_owned()));
        assert_eq!(
            message(check_tag_resource_arn(&bad, tags)).unwrap(),
            "bad tag"
        );
        assert_eq!(
            message(check_tag_resource_arn(&stream, tags)).unwrap(),
            "Invalid StreamArn"
        );
        assert!(check_tag_resource_arn(&table("ok"), tags).is_ok());
    }
}

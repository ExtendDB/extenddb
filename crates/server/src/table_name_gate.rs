// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The table name checks that run before any catalog lookup.
//!
//! A request's table names reach storage before the engine validates them:
//! authorization looks up each table's key schema (for `dynamodb:LeadingKeys`)
//! and the resource tags for the table ARN it builds from the name. On
//! PostgreSQL a name containing U+0000 cannot be bound as a `TEXT` parameter
//! (`invalid byte sequence for encoding "UTF8": 0x00`), so those lookups failed
//! and the request was answered 500 `Internal error during authorization`.
//! The service answers 400 `ValidationException`, and it does so before the
//! IAM decision: a principal with no DynamoDB permission gets the same
//! `ValidationException` for a bad name and `AccessDeniedException` for a real
//! one (measured 2026-10-24 with `DescribeTable`, `PutItem`, `Scan` and
//! `BatchWriteItem`). This module runs first in `authorize_request`.
//!
//! Sentences (measured 2026-10-24 unless marked otherwise):
//!
//! - A bare name outside `[a-zA-Z0-9_.-]+`: `Value '<name>' at '<location>'
//!   failed to satisfy constraint: Member must satisfy regular expression
//!   pattern: ...`. When the name is also shorter than 3 or longer than 255
//!   characters, or UTF-16 code units in the operations of `UTF16_LENGTH`,
//!   the message lists both clauses, the length first, joined by
//!   `; ` under `2 validation errors detected:` (measured at `tableName`;
//!   at `tableCreationParameters.tableName` the service gave the two clauses
//!   in either order, measured 2026-12-08; derived for the other locations).
//!   GetItem, PutItem and DeleteItem with their `Key` or `Item` as an
//!   object, and Query and Scan, give the length clause alone instead, and
//!   UpdateItem with its `Key` lists the pattern clause first, when every
//!   AttributeValue in the members the operation reads is well formed and
//!   the deployment's `[limits]` refuse the length too; over 1024 characters
//!   they give the member's bound (measured 2026-12-24 and 2026-12-31, see
//!   `item_answer`).
//!   Locations: `tableName` for `TableName`,
//!   `targetTableName` and `sourceTableName` of RestoreTableToPointInTime (a
//!   RestoreTableFromBackup `TargetTableName` is described below),
//!   `tableCreationParameters.tableName`, `exclusiveStartTableName`,
//!   `indexName` for `Query` and `Scan`, and
//!   `transactItems.<n>.member.<op>.tableName` (1-based, `put`, `get`,
//!   `delete`, `update`, `conditionCheck`). A name inside the pattern but of a
//!   bad length is left to the engine handlers, for the reason given in
//!   `extenddb_core::validation::table_name_length`. Beside a name outside the
//!   pattern, `TransactWriteItems` lists the other actions' names of a bad
//!   length here (measured 2026-11-13 and 2026-11-14). An empty
//!   `DescribeTable` name fails both clauses (measured 2026-11-18). An
//!   `IndexName` of a bad length is refused first, with
//!   the text of `extenddb_engine::check_index_name_length` and no pattern
//!   clause, ahead of the `TableName` pattern and ARN checks and after a
//!   member of the wrong JSON type (measured 2026-12-10). A
//!   `SearchVectors` request gets its member bounds and name checks from the
//!   request checks the handler runs first
//!   (`extenddb_engine::check_search_vectors_request`), so a request that
//!   reaches this gate passes them.
//! - `ListStreams` has its own validator: `TableName must be at least 3
//!   characters long and at most 255 characters long`, measured for a U+0000
//!   name, and on 2026-11-04 for a table ARN and for `abc:def`; applied to
//!   any other character outside the pattern (derived). The gate also gives
//!   it for a name of 1, 2 or more than 255 characters, which the engine does
//!   not check (measured 2026-11-07 with 1, 2 and 256; 3 and 255 pass). Its
//!   `ExclusiveStartStreamArn` takes the stream ARN rules of `arn_gate`
//!   (measured 2026-11-06), after `TableName`: with both bad the service
//!   answers the `TableName` sentence in either member order (measured
//!   2026-11-07). A start ARN under 37 or over 1024 characters whose shape is
//!   bad (a table segment outside the pattern, or U+0000 in the table segment
//!   or the label) gets the length sentence from here, with the `limit`
//!   sentence first when `Limit` is below 1, so it is still answered before
//!   the IAM decision. The service applies the model's length constraints
//!   before the ARN's shape (measured 2026-11-21 under 37 characters, and on
//!   2026-12-12 over 1024). Any other value outside the bounds is left to the
//!   engine, which gives the same sentence. The bounds count characters: a
//!   character above U+FFFF counts as one (measured 2026-12-12 and 2026-12-13,
//!   see the bounds in `crates/engine/src/streams.rs`). U+0000 in the start
//!   ARN's account, region or partition is accepted by the service and by
//!   storage, which binds only the table segment and the label.
//! - A `RequestItems` key outside the pattern: `at 'requestItems'` with the
//!   map-key constraint list. The service renders its own dump of the whole
//!   map inside `Value '...'`, as compact JSON (`request_items_quote`). The
//!   first offending key the parsed map yields decides the sentence, which is
//!   the first in request order: this crate turns on `serde_json`'s
//!   `preserve_order` feature. A key that is an ARN takes the ARN constraint
//!   list (`arn_gate::MAP_KEYS_ARN`).
//! - ARN-shaped values: see `arn_gate`.
//! - A RestoreTableFromBackup `TargetTableName` outside the pattern gets the
//!   answer of `extenddb_engine::check_restore_table_name`: `TableName must
//!   be at least 3 characters long and at most 255 characters long` when its
//!   length in UTF-16 code units is outside 3 to 255, and the clauses at
//!   `targetTableName` otherwise. A top-level override member of another
//!   JSON kind (`extenddb_engine::check_restore_override_kinds`) and a
//!   `BackupArn` of another account (the cross-account refusal) are answered
//!   before it (measured on 2026-11-20, 2026-11-21 and 2026-11-25, on
//!   2026-12-03 for an account that exists, and on 2026-12-10 for
//!   `VectorIndexOverride` and the entries of the index lists), and so are
//!   the account and the shape of the `BackupArn`
//!   (`extenddb_engine::check_restore_backup_arn`: an absent or malformed one
//!   is `Invalid Backup ARN`, measured 2026-11-21). The kind check accepts a
//!   `ProvisionedThroughputOverride` list of two integers and a
//!   `BillingModeOverride` object whose one key is `PROVISIONED` or
//!   `PAY_PER_REQUEST` and whose value is null, which the service refuses
//!   before the name (#1106).
//! - A RestoreTableFromBackup `TargetTableName` or `BackupArn`, a
//!   DescribeBackup or DeleteBackup `BackupArn` and a
//!   DescribeContinuousBackups or UpdateContinuousBackups `TableName` that
//!   is neither a string nor null: `SerializationException`, before every
//!   check of a value (measured 2026-11-20 and 2026-11-21). On a restore
//!   this answer comes before the checks of the target name and of the
//!   overrides, and before the answer to a missing target. A member of
//!   another JSON type written before it is answered first by the service,
//!   which this check does not follow. The text is
//!   `Start of structure or map found where not expected: ` and the
//!   member's name, for example `TargetTableName`. The engine writes the
//!   same form for a `GlobalSecondaryIndexOverride`,
//!   `LocalSecondaryIndexOverride`, `OnDemandThroughputOverride` or
//!   `SSESpecificationOverride` of another JSON type. A
//!   `BillingModeOverride` or `ProvisionedThroughputOverride` of another
//!   JSON type that its parse refuses gets the same prefix with the parse
//!   error's text. The service's texts and its member order are #1012.
//!
//! The service reads `SourceTableName`, `TargetTableName` (both restores),
//! `TableCreationParameters.TableName` (`ImportTable`),
//! `ExclusiveStartTableName` and the `ListStreams` `TableName` as names, never
//! as ARNs; the service model gives each the `TableName` shape. For an ARN in
//! `ImportTable` it answers with the authorization of
//! `table/<value as written>` (measured 2026-11-03), a name the service reads
//! as a sub-resource path (a table ARN among them) with a denial for every
//! caller (`authz_resource::sub_resource_name`, #797), and for an ARN in
//! `SourceTableName` with the pattern sentence at `sourceTableName` for a
//! caller allowed every action (measured 2026-11-04). So the ARN rules do not
//! apply in these members: a value that starts with `arn:` and carries no
//! U+0000 is left to those later checks, and one that carries U+0000 gets the
//! member's own sentence (derived), as a bare name outside the pattern does.
//! `ListStreams` refuses every value outside the pattern, as measured.

use extenddb_core::error::{
    DynamoDbError, validation_error, validation_errors, validation_errors_detected,
};
use extenddb_core::validation::table_name_length::{
    MAP_KEYS_NAME, MEMBER_MAX, MEMBER_TOO_LONG, count_clause, length_clause, transact_name_location,
};
use serde_json::Value;

use crate::arn_gate::{self, PATTERN, in_pattern};
use crate::authz_resource::cross_account;
use crate::authz_resource::sub_resource_name::is_denied_name;
use crate::request_items_quote;

const LIST_STREAMS_NAME: &str =
    "TableName must be at least 3 characters long and at most 255 characters long";

/// The service's table name bounds. The gate lists a length clause beside
/// a pattern fault, and that request is refused whatever the deployment's
/// bounds. The item operations' one clause answer also needs the name to fail
/// the deployment's bounds (`item_answer`).
const NAME_BOUNDS: (usize, usize) = (3, 255);

/// The operations that count a table name in UTF-16 code units when they
/// choose its length clause, so a character above U+FFFF counts twice
/// (measured 2026-11-14 and 2026-11-18, and on 2026-12-24 for the time to
/// live and backup operations). The gate counts characters for every other
/// operation. The service counts characters on GetItem and PutItem with
/// their `Key` or `Item`, Query, Scan and TransactWriteItems (measured
/// 2026-11-18), on ListTables (measured 2026-11-25), and on DeleteItem and
/// UpdateItem with their `Key` (measured 2026-12-24).
const UTF16_LENGTH: [&str; 10] = [
    "CreateTable",
    "DeleteTable",
    "DescribeTable",
    "UpdateTable",
    "DescribeTimeToLive",
    "UpdateTimeToLive",
    "DescribeContinuousBackups",
    "UpdateContinuousBackups",
    "CreateBackup",
    "ListBackups",
];

/// Refuse a table name outside the service's character pattern, in any field
/// the operation carries one, before the name is used in any lookup. A
/// missing, non-string or empty name passes, except an empty `DescribeTable`
/// name and a member that `string_member` refuses for its JSON type.
/// `account_id` is the caller's account, which the ARN rules compare with the
/// ARN's, `region` the server's, and `bounds` the deployment's table name
/// bounds (`table_name_bounds`).
pub(crate) fn check_table_name_chars(
    operation: &str,
    input: &Value,
    account_id: &str,
    region: &str,
    bounds: (usize, usize),
) -> Result<(), DynamoDbError> {
    match operation {
        "BatchGetItem" | "BatchWriteItem" => check_request_items_keys(operation, input, account_id),
        "TransactGetItems" => check_transact_items(input, &["Get"], false, account_id),
        "TransactWriteItems" => {
            let subs = ["Put", "Delete", "Update", "ConditionCheck"];
            check_transact_items(input, &subs, true, account_id).or_else(|e| {
                transact_member_bound(input, &subs)?;
                Err(e)
            })
        }
        "TagResource" | "UntagResource" | "ListTagsOfResource" => {
            with_str(input, "ResourceArn", |arn| {
                // An absent or null list comes ahead of a bad stream ARN
                // (measured 2026-12-24).
                // An ARN of another account keeps its earlier answer; the
                // service denies access before it reads the list (#2817).
                let foreign = cross_account::find(operation, input, account_id).is_some();
                if !foreign && arn_gate::check_stream_arn(arn).is_err() {
                    crate::request_tags::refuse_null_tag_list(operation, input)?;
                }
                arn_gate::check_tag_resource_arn(arn, || {
                    if foreign {
                        crate::request_tags::validate_tag_contents(operation, input)
                    } else {
                        crate::request_tags::validate_request_tags(operation, input)
                    }
                })
            })
        }
        "DescribeStream" | "GetShardIterator" => {
            with_str(input, "StreamArn", arn_gate::check_stream_arn)
        }
        "DescribeBackup" | "DeleteBackup" => {
            string_member(input, "BackupArn")?;
            with_str(input, "BackupArn", arn_gate::check_backup_arn)
        }
        "CreateBackup" => {
            extenddb_engine::check_create_backup_member_types(input)?;
            check_name(input, "tableName", operation, account_id, region, bounds)
        }
        "DescribeContinuousBackups" | "UpdateContinuousBackups" => {
            string_member(input, "TableName")?;
            check_name(input, "tableName", operation, account_id, region, bounds)
        }
        "RestoreTableFromBackup" => {
            let target = input.get("TargetTableName");
            string_member(input, "TargetTableName")?;
            string_member(input, "BackupArn")?;
            with_str(input, "BackupArn", arn_gate::check_backup_arn)?;
            // A target name refused here gets the restore's own answer, its
            // length text before the member constraints, with the model's
            // bounds (measured on DynamoDB on 20 Nov 2026).
            check_name_member(target, "targetTableName").or_else(|_| {
                extenddb_engine::check_restore_override_kinds(input)?;
                // The cross-account refusal answers it, and `authorize_request`
                // looks no table up before that refusal.
                if cross_account::find(operation, input, account_id).is_some() {
                    return Ok(());
                }
                // The account and the shape of the `BackupArn` come before the
                // name, an absent one included (measured on 21 Nov 2026).
                extenddb_engine::check_restore_backup_arn(input, account_id)?;
                // The authorization layer denies this name after the backup (see
                // the ImportTable arm below for the invariant this relies on).
                if is_denied_name(operation, input) {
                    return Ok(());
                }
                let name = target.and_then(Value::as_str).unwrap_or_default();
                extenddb_engine::check_restore_table_name(name, "targetTableName", (3, 255))
            })
        }
        // The server refuses every RestoreTableToPointInTime before this
        // code runs.
        "RestoreTableToPointInTime" => {
            check_name_member(input.get("SourceTableName"), "sourceTableName")?;
            check_name_member(input.get("TargetTableName"), "targetTableName")?;
            with_str(input, "SourceTableArn", |a| {
                arn_gate::check_table_arn_field(operation, a)
            })
        }
        "ExportTableToPointInTime" => with_str(input, "TableArn", |a| {
            arn_gate::check_table_arn_field(operation, a)
        }),
        // Safe only while `authorize_request` always reaches `denied_name` for
        // ImportTable and RestoreTableFromBackup: add no early return before it.
        "ImportTable" if is_denied_name(operation, input) => Ok(()),
        "ImportTable" => check_name_member(
            input
                .get("TableCreationParameters")
                .and_then(|p| p.get("TableName")),
            "tableCreationParameters.tableName",
        ),
        "ListTables" => check_name_member(
            input.get("ExclusiveStartTableName"),
            "exclusiveStartTableName",
        ),
        "ListStreams" => {
            match input.get("TableName").and_then(Value::as_str) {
                Some(name)
                    if !name.is_empty()
                        && (!in_pattern(name) || !(3..=255).contains(&name.len())) =>
                {
                    return Err(DynamoDbError::ValidationException(
                        LIST_STREAMS_NAME.to_owned(),
                    ));
                }
                _ => {}
            }
            // Storage binds the start ARN's table segment and label; the
            // service refuses U+0000 in either (measured 2026-11-06). A value
            // outside the length bounds gets the length sentence whatever its
            // table segment says (measured 2026-11-21 under 37 characters,
            // and on 2026-12-12 over 1024). A value this gate refused before
            // the IAM decision stays refused before it, so when the shape
            // check refuses a value outside the bounds, the gate answers the
            // length clauses in its place, with `limit` first when `Limit` is
            // below 1. A value outside the bounds that is not a bad shape is
            // left to the engine.
            with_str(input, "ExclusiveStartStreamArn", |arn| {
                if extenddb_engine::list_streams_start_arn_in_bounds(arn) {
                    return arn_gate::check_stream_arn(arn);
                }
                match arn_gate::check_stream_arn(arn) {
                    Ok(()) => Ok(()),
                    Err(_) => Err(extenddb_engine::list_streams_member_error(
                        input.get("Limit").and_then(Value::as_i64),
                        Some(arn),
                    )
                    .expect("a start ARN outside the length bounds has a length clause")),
                }
            })
        }
        _ if has_no_table_member(operation) => Ok(()),
        "Query" | "Scan" | "SearchVectors" => {
            let index = input.get("IndexName").and_then(Value::as_str);
            if index.is_some_and(|i| extenddb_engine::check_index_name_length(i).is_err()) {
                // The SearchVectors request checks run ahead of this gate
                // and refuse a bad length, so this branch and the name checks
                // below only repeat them for SearchVectors.
                if operation == "SearchVectors" {
                    return Ok(());
                }
                return extenddb_engine::check_read_index_name(input, operation == "Scan");
            }
            check_name(input, "tableName", operation, account_id, region, bounds)?;
            match index {
                Some(index) if !index.is_empty() && !in_pattern(index) => {
                    Err(one_error(index, "indexName", &pattern_clause()))
                }
                _ => Ok(()),
            }
        }
        _ => check_name(input, "tableName", operation, account_id, region, bounds),
    }
}

/// A member the service reads as a string: one that is neither a string nor
/// null is refused before any value is checked.
fn string_member(input: &Value, member: &str) -> Result<(), DynamoDbError> {
    match input.get(member) {
        None | Some(Value::Null | Value::String(_)) => Ok(()),
        Some(_) => Err(DynamoDbError::SerializationException(format!(
            "Start of structure or map found where not expected: {member}"
        ))),
    }
}

fn with_str(
    input: &Value,
    field: &str,
    check: impl Fn(&str) -> Result<(), DynamoDbError>,
) -> Result<(), DynamoDbError> {
    match input.get(field).and_then(Value::as_str) {
        Some(s) if !s.is_empty() => check(s),
        _ => Ok(()),
    }
}

/// True for an operation whose request has no member that holds a table name
/// or ARN. The service ignores a `TableName` sent to one of them (measured
/// 2026-11-21).
pub(crate) fn has_no_table_member(operation: &str) -> bool {
    matches!(
        operation,
        "DescribeLimits"
            | "DescribeEndpoints"
            | "GetRecords"
            | "ExecuteStatement"
            | "BatchExecuteStatement"
            | "ExecuteTransaction"
    )
}

fn pattern_clause() -> String {
    format!("Member must satisfy regular expression pattern: {PATTERN}")
}

fn one_error(value: &str, location: &str, constraint: &str) -> DynamoDbError {
    DynamoDbError::ValidationException(validation_error(value, location, constraint))
}

/// The `TableName` of `input`: a bare name outside the pattern is refused
/// with the pattern clause, and with the length clause too when it is
/// shorter than 3 or longer than 255 (see `item_answer` for the item
/// operations); an `arn:` value goes through the ARN rules.
fn check_name(
    input: &Value,
    location: &str,
    operation: &str,
    account_id: &str,
    region: &str,
    bounds: (usize, usize),
) -> Result<(), DynamoDbError> {
    let Some(name) = input.get("TableName").and_then(Value::as_str) else {
        return Ok(());
    };
    if name.starts_with("arn:") {
        return arn_gate::check_table_name_arn(operation, name, account_id, region);
    }
    // The service reads an empty DescribeTable name as one that fails the
    // length and the pattern (measured 2026-11-18).
    if in_pattern(name) && !(name.is_empty() && operation == "DescribeTable") {
        return Ok(());
    }
    if let Some(answer) = item_answer(input, name, location, operation, bounds) {
        return Err(answer);
    }
    let utf16 = UTF16_LENGTH.contains(&operation);
    Err(bare_names_error(&[(name, location.to_owned())], utf16))
}

/// The item operations' answer for `name`, outside the pattern, when their
/// `Key` or `Item` is an object, even an empty one, and every AttributeValue
/// in the members the operation reads is well formed (`well_formed`): a name over 1024
/// characters gets the member's bound, and any other bad length the length
/// clause alone, the pattern clause first on UpdateItem (#1129, measured
/// 2026-12-24 and 2026-12-31). Otherwise the gate keeps both clauses, length
/// first: the service answers a missing member (#1248) and a member of
/// another JSON type (#1479) in other ways. The length must fail both the
/// service's bounds and the deployment's, so a name either accepts keeps the
/// pattern clause.
fn item_answer(
    input: &Value,
    name: &str,
    location: &str,
    operation: &str,
    bounds: (usize, usize),
) -> Option<DynamoDbError> {
    let member = match operation {
        "PutItem" => Some("Item"),
        "GetItem" | "DeleteItem" | "UpdateItem" => Some("Key"),
        "Query" | "Scan" => None,
        _ => return None,
    };
    if !member.is_none_or(|m| input.get(m).is_some_and(Value::is_object)) {
        return None;
    }
    let (values, conditions) = av_members(operation);
    let ok = values.iter().all(|m| well_formed(input.get(*m), None))
        && conditions
            .iter()
            .all(|m| well_formed(input.get(*m), Some(*m)));
    if !ok {
        return None;
    }
    // The text is the service's; the guard is the deployment's bounds.
    length_clause(name, bounds)?;
    let length = length_clause(name, NAME_BOUNDS)?;
    if name.chars().count() > MEMBER_MAX.max(bounds.1) {
        return Some(DynamoDbError::ValidationException(
            validation_errors_detected(&[format!(
                "Value at 'TableName' failed to satisfy constraint: {MEMBER_TOO_LONG}"
            )]),
        ));
    }
    if operation != "UpdateItem" {
        return Some(one_error(name, location, length));
    }
    let pattern = pattern_clause();
    Some(DynamoDbError::ValidationException(validation_errors(&[
        (name, location, &pattern),
        (name, location, length),
    ])))
}

/// The members of `operation` that hold AttributeValues: maps of them, then
/// maps of conditions and updates with a `Value` or an `AttributeValueList`.
/// The service reads only the operation's own members (measured 2026-12-31).
fn av_members(operation: &str) -> (&'static [&'static str], &'static [&'static str]) {
    match operation {
        "GetItem" => (&["Key"], &[]),
        "PutItem" => (&["Item", "ExpressionAttributeValues"], &["Expected"]),
        "DeleteItem" => (&["Key", "ExpressionAttributeValues"], &["Expected"]),
        "UpdateItem" => (
            &["Key", "ExpressionAttributeValues"],
            &["Expected", "AttributeUpdates"],
        ),
        "Query" => (
            &["ExclusiveStartKey", "ExpressionAttributeValues"],
            &["KeyConditions", "QueryFilter"],
        ),
        _ => (
            &["ExclusiveStartKey", "ExpressionAttributeValues"],
            &["ScanFilter"],
        ),
    }
}

/// False when `member` is not absent, null or an object, or holds an
/// AttributeValue that is not well formed (`av_ok`) at any depth. With a
/// `condition` member name, each entry is an object and only the values that
/// member reads are checked, null counting as absent: `AttributeUpdates`
/// reads `Value`, the three filters read `AttributeValueList`, `Expected`
/// reads both (measured 2026-12-31). Anything else the service answers in
/// another way.
fn well_formed(member: Option<&Value>, condition: Option<&str>) -> bool {
    let entries = match member {
        None | Some(Value::Null) => return true,
        Some(Value::Object(entries)) => entries,
        Some(_) => return false,
    };
    entries.values().all(|v| {
        let Some(name) = condition else {
            return av_ok(v);
        };
        let Some(c) = v.as_object() else {
            return false;
        };
        let list = name == "Expected" || name != "AttributeUpdates";
        let value = name == "Expected" || name == "AttributeUpdates";
        let list_ok = !list
            || match c.get("AttributeValueList") {
                None | Some(Value::Null) => true,
                Some(Value::Array(l)) => l.iter().all(av_ok),
                Some(_) => false,
            };
        list_ok && (!value || c.get("Value").is_none_or(|v| v.is_null() || av_ok(v)))
    })
}

/// An AttributeValue with exactly one known type descriptor whose payload has
/// that type's JSON kind.
fn av_ok(value: &Value) -> bool {
    let Some(map) = value.as_object() else {
        return false;
    };
    let mut entries = map.iter();
    let (Some((key, payload)), None) = (entries.next(), entries.next()) else {
        return false;
    };
    let strings = |items: &Vec<Value>| items.iter().all(Value::is_string);
    match (key.as_str(), payload) {
        ("S" | "N" | "B", Value::String(_)) | ("BOOL" | "NULL", Value::Bool(_)) => true,
        ("SS" | "NS" | "BS", Value::Array(items)) => strings(items),
        ("L", Value::Array(items)) => items.iter().all(av_ok),
        ("M", Value::Object(m)) => m.values().all(av_ok),
        _ => false,
    }
}

/// A member the service reads as a name (see the module docs): a value
/// outside the pattern is refused as a bare name is, unless it starts with
/// `arn:` and carries no U+0000, which is passed on.
fn check_name_member(value: Option<&Value>, location: &str) -> Result<(), DynamoDbError> {
    let Some(name) = value.and_then(Value::as_str) else {
        return Ok(());
    };
    if name.is_empty() || in_pattern(name) {
        return Ok(());
    }
    if name.starts_with("arn:") && !name.contains('\u{0}') {
        return Ok(());
    }
    Err(bare_name_error(name, location))
}

/// The service lists every failed constraint of a member in one message, the
/// length clause before the pattern clause.
fn bare_name_error(name: &str, location: &str) -> DynamoDbError {
    bare_names_error(&[(name, location.to_owned())], false)
}

/// [`bare_name_error`] for several members, in the order given. A name inside
/// the pattern contributes its length clause alone.
fn bare_names_error(names: &[(&str, String)], utf16: bool) -> DynamoDbError {
    let pattern = pattern_clause();
    let mut faults: Vec<(&str, &str, &str)> = Vec::new();
    for (name, location) in names {
        let length = if utf16 {
            count_clause(name.encode_utf16().count(), NAME_BOUNDS)
        } else {
            length_clause(name, NAME_BOUNDS)
        };
        if let Some(clause) = length {
            faults.push((name, location, clause));
        }
        if name.is_empty() || !in_pattern(name) {
            faults.push((name, location, &pattern));
        }
    }
    DynamoDbError::ValidationException(validation_errors(&faults))
}

/// A `RequestItems` key outside the pattern, or an ARN key that the ARN rules
/// refuse. The sentence from `at 'requestItems'` onward is the service's; the
/// whole map is quoted as the service quotes it. The engine handlers give a
/// key of a bad length the same sentence, after the request is read, and
/// quote the key alone (#1056).
///
/// `BatchWriteItem` refuses a `table/` ARN key for its account segment only
/// when the segment carries U+0000; any other bad account segment is passed on to the
/// cross-account answer for an account that does not exist, `Access is
/// denied`. Measured 2026-11-06: a letter and 13 digits got `Access is denied`
/// on every request, and U+0000 and 11 digits got either that or the map-key
/// constraint from one request to the next. `BatchGetItem` refused all four
/// here on every request. A key of another resource type (`backup/`,
/// `Table/`, `global-table/`) is always refused with the map-key text, as on
/// main, whatever its account. A `BatchWriteItem` key whose table segment
/// has a bad length is passed on in the same way when its account is not the
/// caller's (measured 2026-12-13, five times each); the empty table segment,
/// which `arn::parse` does not read, is refused there. In the caller's
/// account, a key whose table segment has a bad length and is inside the
/// pattern goes on to the engine handlers in both operations
/// (`arn_gate::length_left_to_engine`).
fn check_request_items_keys(
    operation: &str,
    input: &Value,
    account_id: &str,
) -> Result<(), DynamoDbError> {
    let Some(map) = input.get("RequestItems").and_then(Value::as_object) else {
        return Ok(());
    };
    // An empty key comes ahead of every other key fault, the enum members and
    // the projections, with the service's bounds, but after a value the
    // handler's typed read refuses (measured 2026-12-24). Each empty
    // BatchGetItem AttributesToGet is listed with it (measured 2026-12-31).
    if map.contains_key("") && !extenddb_engine::is_serialization_fault(operation, input) {
        extenddb_core::validation::table_name_length::check_request_items_member_bound(
            map.iter().map(|(key, entry)| {
                let list = entry.get("AttributesToGet").and_then(Value::as_array);
                (
                    key,
                    operation == "BatchGetItem" && list.is_some_and(Vec::is_empty),
                )
            }),
            NAME_BOUNDS.1,
        )?;
    }
    for key in map.keys() {
        if key.starts_with("arn:") {
            if arn_gate::length_left_to_engine(key, account_id) {
                continue;
            }
            let refused = match arn_gate::table_arn_fault(key, false) {
                None => false,
                // Only a table ARN that `arn::parse` reads goes on to the
                // cross-account answer; a key of another resource type
                // (`backup/`, `Table/`, `global-table/`) keeps this refusal.
                Some(arn_gate::ArnFault::Account | arn_gate::ArnFault::Length(_))
                    if operation == "BatchWriteItem" =>
                {
                    extenddb_core::arn::parse(key).is_none_or(|res| {
                        res.account == account_id || res.account.contains('\u{0}')
                    })
                }
                Some(_) => true,
            };
            if refused {
                return Err(request_items_quote::refusal(
                    operation,
                    input,
                    map,
                    arn_gate::MAP_KEYS_ARN,
                ));
            }
        } else if !in_pattern(key) {
            return Err(request_items_quote::refusal(
                operation,
                input,
                map,
                MAP_KEYS_NAME,
            ));
        }
    }
    Ok(())
}

/// A `TransactItems` member whose sub-operation names a table outside the
/// pattern, or by an ARN that the ARN rules refuse. With `list_lengths`
/// (`TransactWriteItems`) the message lists every action's name outside the
/// pattern and every name of a bad length, as the service does (measured
/// 2026-11-13 and 2026-11-14), up to the first ARN that the ARN rules refuse.
/// The list ends at that ARN. The service also lists the ARN's fault and the
/// later actions' faults (measured 2026-11-25), and this check leaves them
/// out. Names of a bad length alone are left to the engine, which checks them
/// after the request is read. With `list_lengths`, so is a table ARN in the
/// caller's account `account_id` whose table segment has a bad length and is
/// inside the pattern (`arn_gate::length_left_to_engine`).
fn check_transact_items(
    input: &Value,
    subs: &[&str],
    list_lengths: bool,
    account_id: &str,
) -> Result<(), DynamoDbError> {
    let Some(items) = input.get("TransactItems").and_then(Value::as_array) else {
        return Ok(());
    };
    let mut names: Vec<(&str, String)> = Vec::new();
    let mut outside = false;
    for (i, item) in items.iter().enumerate() {
        for sub in subs {
            let Some(name) = item
                .get(sub)
                .and_then(|o| o.get("TableName"))
                .and_then(Value::as_str)
            else {
                continue;
            };
            if name.is_empty() {
                continue;
            }
            let location = transact_name_location(i, sub);
            if name.starts_with("arn:") {
                if list_lengths && arn_gate::length_left_to_engine(name, account_id) {
                    continue;
                }
                if let Err(e) = arn_gate::check_transact_member_arn(name, &location) {
                    return Err(if outside {
                        bare_names_error(&names, false)
                    } else {
                        e
                    });
                }
            } else if !in_pattern(name) {
                if !list_lengths {
                    return Err(bare_name_error(name, &location));
                }
                outside = true;
                names.push((name, location));
            } else if list_lengths && length_clause(name, NAME_BOUNDS).is_some() {
                names.push((name, location));
            }
        }
    }
    if outside {
        return Err(bare_names_error(&names, false));
    }
    Ok(())
}

/// The names that are empty or over 1024 characters in the `TransactItems`
/// members `subs`. The service answers them alone, ahead of a name outside the
/// pattern and an ARN that the ARN rules refuse (measured 2026-12-03 and
/// 2026-12-24), so they replace the
/// answer of [`check_transact_items`] when it refuses the request. As there,
/// the bounds are the service's.
fn transact_member_bound(input: &Value, subs: &[&str]) -> Result<(), DynamoDbError> {
    extenddb_core::validation::table_name_length::check_transact_member_bound(
        transact_names(input, subs),
        NAME_BOUNDS.1,
    )
}

/// Each string `TableName` of the `TransactItems` members `subs`, as
/// `(action index, member, name)`, in action order and then in the order of
/// `subs`.
fn transact_names<'a>(
    input: &'a Value,
    subs: &'a [&'a str],
) -> impl Iterator<Item = (usize, &'a str, &'a str)> + 'a {
    let items = input.get("TransactItems").and_then(Value::as_array);
    items
        .into_iter()
        .flatten()
        .enumerate()
        .flat_map(move |(i, item)| {
            subs.iter().filter_map(move |sub| {
                let name = item.get(sub)?.get("TableName")?.as_str()?;
                Some((i, *sub, name))
            })
        })
}

#[cfg(test)]
#[path = "table_name_gate_empty_tests.rs"]
mod empty_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const NUL: &str = "t367\u{0}name";
    const ARN: &str = "arn:aws:dynamodb:us-east-1:123456789012:table/t367\u{0}name";
    const PAT: &str = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";
    /// The caller's `BackupArn`: a restore's target name is checked after it.
    const BACKUP: &str =
        "arn:aws:dynamodb:us-east-1:123456789012:table/t367name/backup/01700000000000-abcdef12";

    fn chars(op: &str, input: &Value) -> Result<(), DynamoDbError> {
        check_table_name_chars(op, input, "123456789012", "us-east-1", (3, 255))
    }

    fn message(operation: &str, input: Value) -> Option<String> {
        match chars(operation, &input) {
            Ok(()) => None,
            Err(DynamoDbError::ValidationException(m)) => Some(m),
            Err(other) => panic!("unexpected error {other:?}"),
        }
    }

    fn one(value: &str, location: &str, constraint: &str) -> String {
        format!(
            "1 validation error detected: Value '{value}' at '{location}' failed to satisfy \
             constraint: {constraint}"
        )
    }

    #[test]
    fn nul_in_table_name_is_refused_with_the_pattern_message() {
        let m = message("DescribeTable", json!({ "TableName": NUL })).expect("refused");
        assert_eq!(m, one(NUL, "tableName", PAT));
    }

    #[test]
    fn other_characters_outside_the_pattern_are_refused_and_plain_names_pass() {
        for name in [
            "a b",
            "tab\tle",
            "t/name",
            "t:name",
            "caf\u{e9}",
            "\u{0}t367name",
        ] {
            assert!(
                message("PutItem", json!({ "TableName": name })).is_some(),
                "{name:?}"
            );
        }
        for name in ["abc", "Table_1.a-b", &"x".repeat(300), "ab"] {
            assert!(
                message("Query", json!({ "TableName": name })).is_none(),
                "{name:?}"
            );
        }
        for input in [
            json!({}),
            json!({ "TableName": "" }),
            json!({ "TableName": null }),
            json!({ "TableName": 7 }),
            json!({ "TableName": "arn:aws:dynamodb:us-east-1:123456789012:table/t367name" }),
        ] {
            assert!(message("GetItem", input.clone()).is_none(), "{input}");
        }
    }

    #[test]
    fn a_name_failing_two_constraints_lists_the_length_clause_first() {
        let m = message("DescribeTable", json!({ "TableName": "\u{0}" })).expect("refused");
        assert_eq!(
            m,
            format!(
                "2 validation errors detected: Value '\u{0}' at 'tableName' failed to satisfy \
                 constraint: Member must have length greater than or equal to 3; \
                 Value '\u{0}' at 'tableName' failed to satisfy constraint: {PAT}"
            )
        );
        let long = format!("{}\u{0}", "x".repeat(300));
        let m = message("CreateTable", json!({ "TableName": long })).expect("refused");
        assert!(m.starts_with("2 validation errors detected: "), "{m}");
        assert!(
            m.contains("Member must have length less than or equal to 255; "),
            "{m}"
        );
    }

    /// A request of `op` naming `name`, with the `Key` or `Item` it carries
    /// set to `member`.
    fn item_request(op: &str, name: &str, member: Value) -> Value {
        match op {
            "PutItem" => json!({ "TableName": name, "Item": member }),
            "Query" | "Scan" => json!({ "TableName": name }),
            _ => json!({ "TableName": name, "Key": member }),
        }
    }

    fn two(name: &str, first: &str, second: &str) -> String {
        format!(
            "2 validation errors detected: Value '{name}' at 'tableName' failed to satisfy \
             constraint: {first}; Value '{name}' at 'tableName' failed to satisfy \
             constraint: {second}"
        )
    }

    const ITEM_OPS: [&str; 6] = [
        "GetItem",
        "PutItem",
        "DeleteItem",
        "UpdateItem",
        "Query",
        "Scan",
    ];
    const SHORT: &str = "Member must have length greater than or equal to 3";
    const LONG: &str = "Member must have length less than or equal to 255";

    #[test]
    fn item_operations_answer_a_bad_length_alone_and_update_item_the_pattern_first() {
        let long = format!("{}\u{1F600}", "a".repeat(255));
        let e256 = "\u{e9}".repeat(256);
        let names = [
            ("\u{1F600}a", SHORT),
            ("a!", SHORT),
            ("\u{e9}\u{e9}", SHORT),
            (long.as_str(), LONG),
            (e256.as_str(), LONG),
        ];
        for (name, length) in names {
            for member in [json!({ "pk": { "S": "a" } }), json!({})] {
                for op in ITEM_OPS {
                    let m = message(op, item_request(op, name, member.clone())).expect("refused");
                    let want = if op == "UpdateItem" {
                        two(name, PAT, length)
                    } else {
                        one(name, "tableName", length)
                    };
                    assert_eq!(m, want, "{op} {name:?} {member}");
                }
            }
        }
        // 128 characters: the pattern clause alone everywhere.
        let emoji = "\u{1F600}".repeat(128);
        for op in ITEM_OPS {
            let m = message(op, item_request(op, &emoji, json!({ "pk": { "S": "a" } })))
                .expect("refused");
            assert_eq!(m, one(&emoji, "tableName", PAT), "{op}");
        }
    }

    /// Without its `Key` or `Item` the service answers the missing member
    /// (#1248); the gate keeps both clauses, length first.
    #[test]
    fn item_operations_without_their_key_or_item_keep_both_clauses() {
        for op in ["GetItem", "PutItem", "DeleteItem", "UpdateItem"] {
            for input in [
                json!({ "TableName": "a!" }),
                item_request(op, "a!", Value::Null),
                item_request(op, "a!", json!("x")),
                item_request(op, "a!", json!([])),
                item_request(op, "a!", json!(5)),
            ] {
                let m = message(op, input.clone()).expect("refused");
                assert_eq!(m, two("a!", SHORT, PAT), "{op} {input}");
            }
        }
    }

    /// An AttributeValue without exactly one known, non-null type
    /// descriptor anywhere in the request brings back both clauses, length
    /// first; a bad payload of a known descriptor does not.
    #[test]
    fn a_malformed_attribute_value_keeps_both_clauses() {
        let z = json!({ "Z": "a" });
        let bad = [
            z.clone(),
            json!({}),
            Value::Null,
            json!({ "S": null }),
            json!({ "S": "a", "N": "1" }),
            json!({ "S": "a", "Z": "a" }),
            json!({ "L": [z] }),
            json!({ "M": { "x": z } }),
            json!({ "SS": [null] }),
            json!({ "S": 5 }),
            json!({ "BOOL": "x" }),
            json!({ "Value": { "S": "a" } }),
        ];
        for av in &bad {
            for op in ["GetItem", "PutItem", "DeleteItem", "UpdateItem"] {
                let input = item_request(op, "a!", json!({ "pk": av }));
                assert_eq!(
                    message(op, input).unwrap(),
                    two("a!", SHORT, PAT),
                    "{op} {av}"
                );
            }
        }
        let k = json!({ "pk": { "S": "a" } });
        let cond = json!({ "x": { "ComparisonOperator": "EQ", "AttributeValueList": [z] } });
        let cases = [
            (
                "Scan",
                json!({ "TableName": "a!", "ExpressionAttributeValues": { ":v": z } }),
            ),
            (
                "Query",
                json!({ "TableName": "a!", "ExclusiveStartKey": { "pk": z } }),
            ),
            ("Query", json!({ "TableName": "a!", "KeyConditions": cond })),
            ("Query", json!({ "TableName": "a!", "QueryFilter": cond })),
            ("Scan", json!({ "TableName": "a!", "ScanFilter": cond })),
            (
                "PutItem",
                json!({ "TableName": "a!", "Item": k, "Expected": cond }),
            ),
            (
                "PutItem",
                json!({ "TableName": "a!", "Item": k, "Expected": { "x": { "Value": z } } }),
            ),
            (
                "UpdateItem",
                json!({ "TableName": "a!", "Key": k, "AttributeUpdates": { "x": { "Value": z } } }),
            ),
        ];
        for (op, input) in cases {
            assert_eq!(
                message(op, input.clone()).unwrap(),
                two("a!", SHORT, PAT),
                "{op} {input}"
            );
        }
        for av in [
            json!({ "N": "x" }),
            json!({ "S": "" }),
            json!({ "NULL": false }),
            json!({ "SS": [] }),
        ] {
            let input = item_request("GetItem", "a!", json!({ "pk": av }));
            assert_eq!(
                message("GetItem", input).unwrap(),
                one("a!", "tableName", SHORT),
                "{av}"
            );
        }
    }

    /// A member that is not an object, an `AttributeValueList` that is not an
    /// array and a `Value`-keyed object in a map of values keep both clauses.
    #[test]
    fn a_member_of_another_kind_keeps_both_clauses() {
        let cases = [
            ("Scan", json!({ "ExpressionAttributeValues": [] })),
            ("Query", json!({ "ExclusiveStartKey": [] })),
            (
                "Scan",
                json!({ "ExpressionAttributeValues": { ":v": { "S": 5 } } }),
            ),
            (
                "Scan",
                json!({ "ExpressionAttributeValues": { ":v": { "Value": { "S": "a" } } } }),
            ),
            (
                "Query",
                json!({ "KeyConditions": { "x": { "AttributeValueList": { "S": "a" } } } }),
            ),
            ("Scan", json!({ "ScanFilter": { "x": "y" } })),
            (
                "Scan",
                json!({ "ScanFilter": { "x": { "AttributeValueList": "x" } } }),
            ),
        ];
        for (op, mut input) in cases {
            input["TableName"] = json!("a!");
            assert_eq!(
                message(op, input.clone()).unwrap(),
                two("a!", SHORT, PAT),
                "{op} {input}"
            );
        }
    }

    /// Legal condition and update entries without a `Value` or an
    /// `AttributeValueList`, and a malformed value in a member the operation
    /// does not read, keep the one clause answer.
    #[test]
    fn entries_without_values_and_other_operations_members_give_one_clause() {
        let z = json!({ "Z": "a" });
        let k = json!({ "pk": { "S": "a" } });
        let cases = [
            (
                "PutItem",
                json!({ "Item": k, "Expected": { "x": { "Exists": false } } }),
            ),
            (
                "PutItem",
                json!({ "Item": k, "Expected": { "x": { "Exists": true } } }),
            ),
            (
                "PutItem",
                json!({ "Item": k, "Expected": { "x": { "Value": null } } }),
            ),
            ("PutItem", json!({ "Item": k, "Expected": { "x": {} } })),
            (
                "DeleteItem",
                json!({ "Key": k, "Expected": { "x": { "ComparisonOperator": "NOT_NULL" } } }),
            ),
            (
                "UpdateItem",
                json!({ "Key": k, "AttributeUpdates": { "x": { "Action": "DELETE" } } }),
            ),
            (
                "Query",
                json!({ "KeyConditions": { "x": { "ComparisonOperator": "NULL" } } }),
            ),
            (
                "Scan",
                json!({ "ScanFilter": { "x": { "ComparisonOperator": "NULL" } } }),
            ),
            ("Scan", json!({ "Key": { "pk": z } })),
            ("GetItem", json!({ "Key": k, "Item": { "pk": z } })),
            (
                "PutItem",
                json!({ "Item": k, "ExclusiveStartKey": { "pk": z } }),
            ),
            ("Query", json!({ "ScanFilter": { "x": { "Value": z } } })),
        ];
        for (op, mut input) in cases {
            input["TableName"] = json!("a!");
            let expected = if op == "UpdateItem" {
                two("a!", PAT, SHORT)
            } else {
                one("a!", "tableName", SHORT)
            };
            assert_eq!(
                message(op, input.clone()).unwrap(),
                expected,
                "{op} {input}"
            );
        }
    }

    /// `AttributeUpdates` reads only `Value`, the filters only
    /// `AttributeValueList`; `Expected` reads both.
    #[test]
    fn a_condition_member_reads_only_its_own_values() {
        let z = json!({ "Z": "a" });
        let k = json!({ "pk": { "S": "a" } });
        let ok = json!({ "S": "a" });
        let one_clause = [
            (
                "Scan",
                json!({ "ScanFilter": { "x": { "Value": z, "AttributeValueList": [ok] } } }),
            ),
            (
                "Query",
                json!({ "KeyConditions": { "x": { "Value": z } }, "QueryFilter": { "x": { "Value": z } } }),
            ),
        ];
        for (op, mut input) in one_clause {
            input["TableName"] = json!("a!");
            assert_eq!(
                message(op, input.clone()).unwrap(),
                one("a!", "tableName", SHORT),
                "{op} {input}"
            );
        }
        let update = json!({ "Key": k, "TableName": "a!",
            "AttributeUpdates": { "x": { "Action": "PUT", "Value": ok, "AttributeValueList": "x" } } });
        assert_eq!(
            message("UpdateItem", update).unwrap(),
            two("a!", PAT, SHORT)
        );
        let both_read = [
            json!({ "Item": k, "Expected": { "x": { "Value": ok, "AttributeValueList": "x" } } }),
            json!({ "Item": k, "Expected": { "x": { "Value": z } } }),
        ];
        for mut input in both_read {
            input["TableName"] = json!("a!");
            assert_eq!(
                message("PutItem", input.clone()).unwrap(),
                two("a!", SHORT, PAT),
                "{input}"
            );
        }
    }

    /// Over 1024 characters the item operations answer the member's bound,
    /// counting characters.
    #[test]
    fn item_operations_answer_the_member_bound_over_1024_characters() {
        let k = json!({ "pk": { "S": "a" } });
        let over = format!("{}!", "a".repeat(1024));
        let member = "1 validation error detected: Value at 'TableName' failed to satisfy \
                      constraint: Member must have length less than or equal to 1024";
        for op in ITEM_OPS {
            assert_eq!(
                message(op, item_request(op, &over, k.clone())).unwrap(),
                member,
                "{op}"
            );
        }
        for name in [format!("{}!", "a".repeat(1023)), "\u{1F600}".repeat(513)] {
            let m = message("GetItem", item_request("GetItem", &name, k.clone())).unwrap();
            assert_eq!(m, one(&name, "tableName", LONG));
        }
    }

    /// A length that the deployment's `[limits]` or the service's bounds
    /// allow keeps both clauses.
    #[test]
    fn item_operations_keep_both_clauses_for_a_length_either_allows() {
        let k = json!({ "pk": { "S": "a" } });
        let long = format!("{}!", "a".repeat(280));
        let mid = format!("{}!", "a".repeat(150));
        let cases = [
            ("a!", SHORT, (1, 300)),
            (long.as_str(), LONG, (1, 300)),
            ("abc!", "", (5, 255)),
            (mid.as_str(), "", (3, 100)),
        ];
        for (name, length, bounds) in cases {
            for op in ITEM_OPS {
                let input = item_request(op, name, k.clone());
                let m = check_table_name_chars(op, &input, "123456789012", "us-east-1", bounds);
                let Err(DynamoDbError::ValidationException(m)) = m else {
                    panic!("{op} {m:?}");
                };
                let expected = if length.is_empty() {
                    one(name, "tableName", PAT)
                } else {
                    two(name, length, PAT)
                };
                assert_eq!(m, expected, "{op} {name} {bounds:?}");
            }
        }
    }

    /// The other operations keep both clauses, length first.
    #[test]
    fn other_operations_keep_both_clauses() {
        for op in ["DescribeTimeToLive", "SearchVectors", "DescribeTable"] {
            let m = message(op, json!({ "TableName": "a!", "Key": {} })).unwrap();
            assert_eq!(m, two("a!", SHORT, PAT), "{op}");
        }
    }

    #[test]
    fn the_other_name_fields_report_their_own_location() {
        let cases = [
            (
                "RestoreTableFromBackup",
                json!({ "TargetTableName": NUL, "BackupArn": BACKUP }),
                "targetTableName",
            ),
            (
                "RestoreTableToPointInTime",
                json!({ "SourceTableName": NUL }),
                "sourceTableName",
            ),
            (
                "RestoreTableToPointInTime",
                json!({ "TargetTableName": NUL }),
                "targetTableName",
            ),
            (
                "ImportTable",
                json!({ "TableCreationParameters": { "TableName": NUL } }),
                "tableCreationParameters.tableName",
            ),
            (
                "ListTables",
                json!({ "ExclusiveStartTableName": NUL }),
                "exclusiveStartTableName",
            ),
            ("ListBackups", json!({ "TableName": NUL }), "tableName"),
            ("UpdateTimeToLive", json!({ "TableName": NUL }), "tableName"),
        ];
        for (op, input, location) in cases {
            assert_eq!(
                message(op, input).as_deref(),
                Some(one(NUL, location, PAT).as_str()),
                "{op}"
            );
        }
        assert_eq!(
            message(
                "Query",
                json!({ "TableName": "ok", "IndexName": "g\u{0}2" })
            )
            .unwrap(),
            one("g\u{0}2", "indexName", PAT)
        );
        assert!(message("Scan", json!({ "TableName": "ok", "IndexName": "gsi1" })).is_none());
        assert_eq!(
            message("ListStreams", json!({ "TableName": NUL })).unwrap(),
            "TableName must be at least 3 characters long and at most 255 characters long"
        );
        // A restore's target name gets the restore's length text first.
        assert_eq!(
            message(
                "RestoreTableFromBackup",
                json!({ "TargetTableName": "a*", "BackupArn": BACKUP })
            )
            .unwrap(),
            "TableName must be at least 3 characters long and at most 255 characters long"
        );
    }

    #[test]
    fn an_index_name_of_a_bad_length_is_refused_ahead_of_the_table_name() {
        let short = "1 validation error detected: Value at 'IndexName' failed to satisfy \
                     constraint: Member must have length greater than or equal to 3";
        let long = "1 validation error detected: Value at 'IndexName' failed to satisfy \
                    constraint: Member must have length less than or equal to 255";
        let over = "*".repeat(256);
        for (index, expected) in [("", short), ("a*", short), (over.as_str(), long)] {
            for table in ["ok", NUL, "t*", ARN] {
                let input = json!({ "TableName": table, "IndexName": index });
                for op in ["Query", "Scan"] {
                    assert_eq!(
                        message(op, input.clone()).as_deref(),
                        Some(expected),
                        "{op}"
                    );
                }
                assert!(message("SearchVectors", input).is_none(), "{table}");
            }
        }
        let shape = json!({ "TableName": "t*", "IndexName": "gg", "Limit": "x" });
        for op in ["Query", "Scan"] {
            assert!(matches!(
                check_table_name_chars(op, &shape, "123456789012", "us-east-1", (3, 255)),
                Err(DynamoDbError::SerializationException(_))
            ));
        }
    }

    #[test]
    fn search_vectors_index_name_outside_the_pattern_is_refused_as_query_is() {
        for bad in ["vidx/extra", "g\u{0}2", "a b", "v%2fx"] {
            let input = json!({ "TableName": "ok", "IndexName": bad });
            let expected = one(bad, "indexName", PAT);
            assert_eq!(message("SearchVectors", input.clone()).unwrap(), expected);
            assert_eq!(message("Query", input).unwrap(), expected);
        }
        for input in [
            json!({ "TableName": "ok", "IndexName": "vidx" }),
            json!({ "TableName": "ok" }),
        ] {
            assert!(message("SearchVectors", input.clone()).is_none(), "{input}");
        }
        // The table name is checked as for any operation.
        assert_eq!(
            message(
                "SearchVectors",
                json!({ "TableName": NUL, "IndexName": "vidx" })
            )
            .unwrap(),
            one(NUL, "tableName", PAT)
        );
    }

    #[test]
    fn members_read_as_names_pass_an_arn_on_unless_it_carries_nul() {
        let good = "arn:aws:dynamodb:us-east-1:123456789012:table/t367name";
        let index = format!("{good}/index/ix");
        let cases = [
            (
                "RestoreTableFromBackup",
                "TargetTableName",
                "targetTableName",
            ),
            (
                "RestoreTableToPointInTime",
                "SourceTableName",
                "sourceTableName",
            ),
            (
                "RestoreTableToPointInTime",
                "TargetTableName",
                "targetTableName",
            ),
            (
                "ListTables",
                "ExclusiveStartTableName",
                "exclusiveStartTableName",
            ),
        ];
        // The other operations do not read `BackupArn`.
        for (op, member, location) in cases {
            for passed in [good, index.as_str(), "arn:aws:s3:::bucket"] {
                assert!(
                    message(op, json!({ member: passed, "BackupArn": BACKUP })).is_none(),
                    "{op} {passed}"
                );
            }
            // A new table name of two pieces is denied by authorization, NUL
            // included (measured 2026-12-18, #797).
            let expected = (op != "RestoreTableFromBackup").then(|| one(ARN, location, PAT));
            assert_eq!(
                message(op, json!({ member: ARN, "BackupArn": BACKUP })),
                expected,
                "{op}"
            );
        }
        let import = |name: &str| json!({ "TableCreationParameters": { "TableName": name } });
        assert!(message("ImportTable", import(good)).is_none());
        assert!(message("ImportTable", import(ARN)).is_none());
    }

    /// A new table name the authorization layer denies to every caller (#797)
    /// is not refused by the gate, and one it does not deny still is.
    #[test]
    fn a_new_table_name_that_authorization_denies_passes_the_gate() {
        let import = |name: &str| json!({ "TableCreationParameters": { "TableName": name } });
        let restore = |name: &str| json!({ "TargetTableName": name, "BackupArn": BACKUP });
        for name in ["a/b", "abc/d/e/f", "abc/d/", "///"] {
            assert!(message("ImportTable", import(name)).is_none(), "{name}");
            assert!(
                message("RestoreTableFromBackup", restore(name)).is_none(),
                "{name}"
            );
            // A bad or absent `BackupArn` is answered before the denial.
            for backup in [json!("notarn"), Value::Null] {
                let input = json!({ "TargetTableName": name, "BackupArn": backup });
                assert_eq!(
                    message("RestoreTableFromBackup", input).unwrap(),
                    "Invalid Backup ARN",
                    "{name}"
                );
            }
        }
        for name in ["a/b/c", "abc/", "a b"] {
            assert_eq!(
                message("ImportTable", import(name)).unwrap(),
                one(name, "tableCreationParameters.tableName", PAT),
                "{name}"
            );
            assert!(
                message("RestoreTableFromBackup", restore(name)).is_some(),
                "{name}"
            );
        }
        // Another operation keeps the pattern answer for a slash name.
        assert_eq!(
            message("CreateTable", json!({ "TableName": "a/b" })).unwrap(),
            one("a/b", "tableName", PAT)
        );
    }

    #[test]
    fn list_streams_refuses_an_arn_with_its_own_sentence() {
        for name in [
            "arn:aws:dynamodb:us-east-1:123456789012:table/t367name",
            ARN,
        ] {
            assert_eq!(
                message("ListStreams", json!({ "TableName": name })).unwrap(),
                LIST_STREAMS_NAME,
                "{name}"
            );
        }
        assert!(message("ListStreams", json!({ "TableName": "t367name" })).is_none());
        assert!(message("ListStreams", json!({})).is_none());
    }

    #[test]
    fn a_table_name_is_ignored_where_the_request_has_no_table_member() {
        let own = "arn:aws:dynamodb:us-east-1:123456789012:table/";
        let names = [
            own.to_owned(),
            format!("{own}a b"),
            format!("{own}ab"),
            "a*".to_owned(),
            "ab".to_owned(),
            "t\u{0}x".to_owned(),
            format!("{own}t\u{0}x"),
            "x".repeat(256),
            "arn:aws:dynamodb:us-east-1:111122223333:table/abc".to_owned(),
        ];
        for op in [
            "DescribeLimits",
            "DescribeEndpoints",
            "ExecuteStatement",
            "BatchExecuteStatement",
            "ExecuteTransaction",
            "GetRecords",
        ] {
            for name in &names {
                let input = json!({ "TableName": name });
                assert_eq!(message(op, input.clone()), None, "{op} {name:?}");
                assert_eq!(
                    crate::authz_resource::cross_account::find(op, &input, "123456789012"),
                    None,
                    "{op} {name:?}"
                );
            }
        }
    }

    /// Measured 2026-11-07: 1, 2 and 256 characters get the sentence, alone
    /// and beside a bad `ExclusiveStartStreamArn`, in either member order; 3
    /// and 255 characters pass.
    #[test]
    fn list_streams_refuses_a_name_of_a_bad_length_before_the_start_arn() {
        let start = "arn:aws:dynamodb:us-east-1:123456789012:table/t367name/stream/2026\u{0}";
        for name in [
            "a".to_owned(),
            "ab".to_owned(),
            "a".repeat(256),
            NUL.to_owned(),
        ] {
            for input in [
                json!({ "TableName": name }),
                json!({ "TableName": name, "ExclusiveStartStreamArn": start }),
                json!({ "ExclusiveStartStreamArn": start, "TableName": name }),
            ] {
                assert_eq!(
                    message("ListStreams", input).as_deref(),
                    Some(LIST_STREAMS_NAME),
                    "{name:?}"
                );
            }
        }
        for name in ["abc".to_owned(), "a".repeat(255)] {
            assert!(message("ListStreams", json!({ "TableName": name })).is_none());
            assert_eq!(
                message(
                    "ListStreams",
                    json!({ "TableName": name, "ExclusiveStartStreamArn": start })
                )
                .as_deref(),
                Some("Invalid StreamArn")
            );
        }
    }

    #[test]
    fn arn_bearing_fields_are_checked_before_authorization() {
        let m = message("DescribeTable", json!({ "TableName": ARN })).expect("refused");
        assert!(m.contains("Table name of ARN must satisfy"), "{m}");
        assert_eq!(
            message(
                "RestoreTableToPointInTime",
                json!({ "SourceTableArn": ARN })
            )
            .unwrap(),
            "Invalid Request: Invalid TableArn: Invalid Table ARN"
        );
        assert_eq!(
            message("ExportTableToPointInTime", json!({ "TableArn": ARN })).unwrap(),
            "Invalid TableArn: Invalid Table ARN"
        );
        let stream = format!("{ARN}/stream/2026-10-24T00:00:00.000");
        for op in ["DescribeStream", "GetShardIterator"] {
            assert_eq!(
                message(op, json!({ "StreamArn": stream })).unwrap(),
                "Invalid StreamArn"
            );
        }
        let backup = format!("{ARN}/backup/01700000000000-abcdef12");
        for op in ["DescribeBackup", "DeleteBackup", "RestoreTableFromBackup"] {
            assert_eq!(
                message(op, json!({ "BackupArn": backup })).unwrap(),
                "Invalid Backup ARN"
            );
        }
        // Whitespace before a backup ARN is answered before a bad
        // TargetTableName (measured on 2026-12-08).
        let padded =
            " arn:aws:dynamodb:us-east-1:123456789012:table/t/backup/01700000000000-abcdef12";
        assert_eq!(
            message(
                "RestoreTableFromBackup",
                json!({ "BackupArn": padded, "TargetTableName": "bad name!" })
            )
            .unwrap(),
            "Invalid Backup ARN"
        );
        for op in ["TagResource", "UntagResource", "ListTagsOfResource"] {
            let tagged = json!({
                "ResourceArn": ARN,
                "Tags": [{"Key": "k", "Value": "v"}],
                "TagKeys": ["k"],
            });
            assert_eq!(
                message(op, tagged).unwrap(),
                format!("Invalid TableArn: Invalid ResourceArn provided as input {ARN}")
            );
            // With no tags, the empty list comes first (measured 2026-12-24).
            if op != "ListTagsOfResource" {
                assert!(
                    message(op, json!({ "ResourceArn": ARN }))
                        .unwrap()
                        .starts_with("Atleast one Tag")
                );
            }
            let tagged_stream = json!({
                "ResourceArn": stream,
                "Tags": [],
                "TagKeys": [],
            });
            assert_eq!(message(op, tagged_stream).unwrap(), "Invalid StreamArn");
            // An absent list comes ahead of the bad stream ARN (measured
            // 2026-12-24).
            let bare = message(op, json!({ "ResourceArn": stream })).unwrap();
            if op == "ListTagsOfResource" {
                assert_eq!(bare, "Invalid StreamArn");
            } else {
                assert!(bare.contains("Value null at 'tag"), "{op}: {bare}");
            }
            assert!(message(op, json!({ "ResourceArn": format!("{ARN}/index/i") })).is_none());
            assert!(message(op, json!({})).is_none());
        }
    }

    /// Another account's ARN keeps the gate's earlier answer for every list
    /// form (measured 2026-12-27: the service denies access first).
    #[test]
    fn a_tag_list_refusal_is_skipped_for_another_accounts_arn() {
        let foreign = ARN.replace("123456789012", "111111111111");
        let stream = format!("{foreign}/stream/2026-10-24T00:00:00.000");
        for op in ["TagResource", "UntagResource"] {
            let member = if op == "TagResource" {
                "Tags"
            } else {
                "TagKeys"
            };
            for list in [None, Some(json!(null)), Some(json!([]))] {
                let mut table = json!({ "ResourceArn": foreign });
                let mut strm = json!({ "ResourceArn": stream });
                if let Some(l) = list {
                    table[member] = l.clone();
                    strm[member] = l;
                }
                assert!(message(op, table).unwrap().starts_with("Invalid TableArn"));
                assert_eq!(message(op, strm).unwrap(), "Invalid StreamArn");
            }
        }
    }

    /// Measured on DynamoDB on 20 and 21 Nov 2026 (see the module docs). The
    /// `SerializationException` text names the member and is ExtendDB's
    /// (DynamoDB's texts are #1012).
    #[test]
    fn a_member_of_another_json_type_is_refused_before_its_value_is_checked() {
        let own =
            "arn:aws:dynamodb:us-east-1:123456789012:table/t367name/backup/01700000000000-abcdef12";
        let refused_arn = format!("{ARN}/backup/01700000000000-abcdef12");
        let (arn, target, name) = ("BackupArn", "TargetTableName", "t367name");
        let disable = json!({ "PointInTimeRecoveryEnabled": false });
        let (restore, pitr) = ("RestoreTableFromBackup", "DescribeContinuousBackups");
        // (operation, body, the member refused, or `None` when the gate passes)
        let mut rows = vec![
            (restore, json!({ arn: 5, target: "a*" }), Some(arn)),
            // Both of another JSON type: the TargetTableName is answered.
            (restore, json!({ arn: 5, target: 5 }), Some(target)),
            (restore, json!({ arn: null, target: name }), None),
            (restore, json!({ arn: own, target: null }), None),
            (pitr, json!({ "TableName": null }), None),
            (pitr, json!({ "TableName": name }), None),
        ];
        let values = [
            json!(5),
            json!(true),
            json!({}),
            json!([]),
            json!(["a"]),
            json!(5.5),
        ];
        for value in values {
            rows.push((restore, json!({ arn: value, target: name }), Some(arn)));
            rows.push((
                restore,
                json!({ arn: refused_arn, target: value }),
                Some(target),
            ));
            rows.push((pitr, json!({ "TableName": value }), Some("TableName")));
            let body = json!({ "TableName": value, "PointInTimeRecoverySpecification": disable });
            rows.push(("UpdateContinuousBackups", body, Some("TableName")));
            rows.push(("DescribeBackup", json!({ arn: value }), Some(arn)));
            rows.push(("DeleteBackup", json!({ arn: value }), Some(arn)));
        }
        for (op, input, refused) in rows {
            let answer = match chars(op, &input) {
                Ok(()) => None,
                Err(DynamoDbError::SerializationException(m)) => Some(m),
                Err(other) => panic!("{op} {input}: unexpected error {other:?}"),
            };
            let expected =
                refused.map(|m| format!("Start of structure or map found where not expected: {m}"));
            assert_eq!(answer, expected, "{op} {input}");
        }
    }

    /// Measured on DynamoDB on 25 Dec 2026: a `CreateBackup` `TableName` or
    /// `BackupName` of another JSON type is answered ahead of a name outside
    /// the pattern and of a table ARN of another account or region.
    #[test]
    fn a_create_backup_member_of_another_json_type_is_answered_first() {
        let number = "NUMBER_VALUE cannot be converted to String";
        for input in [
            json!({ "TableName": "a!", "BackupName": 5 }),
            json!({ "TableName": "", "BackupName": 5 }),
            json!({ "TableName": format!("{ARN}x"), "BackupName": 5 }),
            json!({ "TableName": "arn:aws:dynamodb:us-east-1:111111111111:table/abc", "BackupName": 5 }),
            json!({ "TableName": "arn:aws:dynamodb:us-west-9:123456789012:table/abc", "BackupName": 5 }),
            json!({ "TableName": 5, "BackupName": "a!" }),
        ] {
            match chars("CreateBackup", &input) {
                Err(DynamoDbError::SerializationException(m)) => assert_eq!(m, number, "{input}"),
                other => panic!("{input}: unexpected answer {other:?}"),
            }
        }
        // A string pair is left to the name checks.
        assert!(matches!(
            chars(
                "CreateBackup",
                &json!({ "TableName": "a!", "BackupName": "bk" })
            ),
            Err(DynamoDbError::ValidationException(_))
        ));
    }

    /// Measured on DynamoDB on 20, 21 and 25 Nov 2026, and on 10 Dec 2026 for
    /// `VectorIndexOverride` and the entries of the index lists:
    /// with a target name the gate refuses, an override member of another JSON
    /// kind is answered first, and a `BackupArn` of another account is passed
    /// on to the cross-account refusal. Then the account and the shape of the
    /// `BackupArn` are answered (a null one stands for an absent one); its id
    /// is answered after the name. Any other override fault keeps the name's
    /// answer. Each body has the caller's `BackupArn` unless the row gives
    /// one. Only the type of a `SerializationException` is checked (#1012).
    #[test]
    fn a_refused_restore_target_name_is_answered_after_the_types_and_the_account() {
        let own =
            "arn:aws:dynamodb:us-east-1:123456789012:table/t367name/backup/01700000000000-abcdef12";
        let other = own.replace("123456789012", "111122223333");
        let invalid = "Invalid Backup ARN";
        let gsi = "GlobalSecondaryIndexOverride";
        let pt = "ProvisionedThroughputOverride";
        let sse = "SSESpecificationOverride";
        let bm = "BillingModeOverride";
        let vector = "VectorIndexOverride";
        let ser = "SerializationException";
        let len = "TableName must be at least 3 characters long and at most 255 characters long";
        let rows = [
            (json!({ "BackupArn": other }), "a*", "passed"),
            (json!({ "BackupArn": other }), "a b", "passed"),
            (json!({ "BackupArn": other }), "t\u{0}x", "passed"),
            (json!({ "BackupArn": other, gsi: [{}] }), "a*", "passed"),
            (json!({ "BackupArn": other, gsi: {} }), "a*", ser),
            (json!({ "BackupArn": other, vector: 5 }), "a*", ser),
            (json!({ "BackupArn": other, vector: {} }), "a*", ser),
            (json!({ "BackupArn": other, gsi: [5] }), "a*", ser),
            (
                json!({ "BackupArn": other, "LocalSecondaryIndexOverride": [5] }),
                "a*",
                ser,
            ),
            (json!({ "BackupArn": other, vector: [5] }), "a*", ser),
            (json!({ "BackupArn": other, gsi: [null] }), "a*", "passed"),
            (
                json!({ "BackupArn": other, "LocalSecondaryIndexOverride": [["li",
                    [{ "AttributeName": "pk", "KeyType": "HASH" }],
                    { "ProjectionType": "ALL" }]] }),
                "a*",
                ser,
            ),
            (
                json!({ "BackupArn": other, gsi: [{ "IndexName": "gi",
                    "KeySchema": [{ "AttributeName": "k", "KeyType": "FOO" }],
                    "Projection": { "ProjectionType": "ALL" } }, 5] }),
                "a*",
                ser,
            ),
            (json!({ "BackupArn": null }), "a*", invalid),
            (json!({ "BackupArn": "x" }), "a*", invalid),
            (
                json!({ "BackupArn": own.split("/backup/").next() }),
                "a*",
                invalid,
            ),
            (
                json!({ "BackupArn": "arn:aws:s3:::b" }),
                "a*",
                "Access is denied",
            ),
            (
                json!({ "BackupArn": own.replace("01700000000000-abcdef12", "bad") }),
                "a*",
                len,
            ),
            (json!({ "BackupArn": "x" }), "ab", "passed"),
            (json!({ gsi: {} }), "a*", ser),
            (json!({ gsi: {} }), "a b", ser),
            (json!({ "LocalSecondaryIndexOverride": {} }), "a*", ser),
            (json!({ sse: 5 }), "a*", ser),
            (json!({ pt: "x" }), "a*", ser),
            (json!({ "OnDemandThroughputOverride": 5 }), "a*", ser),
            (json!({ vector: 5 }), "a*", ser),
            (json!({ vector: {} }), "a*", ser),
            (json!({ gsi: [5] }), "a*", ser),
            (json!({ "LocalSecondaryIndexOverride": [5] }), "a*", ser),
            (json!({ vector: [5] }), "a*", ser),
            (json!({ bm: 5 }), "a*", ser),
            (json!({ bm: "PAY", sse: 5 }), "a*", ser),
            (json!({ bm: "PAY" }), "a*", len),
            (json!({ bm: "PROVISIONED" }), "a*", len),
            (
                json!({ pt: { "ReadCapacityUnits": 0, "WriteCapacityUnits": 1 } }),
                "a*",
                len,
            ),
            (json!({ pt: {} }), "a*", len),
            (
                json!({ pt: { "ReadCapacityUnits": 1.5, "WriteCapacityUnits": 1 } }),
                "a*",
                len,
            ),
            (json!({ gsi: [{}] }), "a*", len),
            (
                json!({ gsi: [{ "IndexName": "gi", "Projection": { "ProjectionType": "FOO" },
                    "KeySchema": [{ "AttributeName": "k", "KeyType": "HASH" }] }] }),
                "a*",
                len,
            ),
            (json!({}), "a*", len),
            (
                json!({ bm: null, gsi: null, "LocalSecondaryIndexOverride": null, pt: null,
                    "OnDemandThroughputOverride": null, sse: null, vector: null }),
                "a*",
                len,
            ),
            // A name inside the pattern is passed on to the later checks.
            (json!({ gsi: {} }), "ab", "passed"),
        ];
        for (members, name, expected) in rows {
            let mut input = json!({ "BackupArn": own, "TargetTableName": name });
            for (member, value) in members.as_object().unwrap() {
                input[member] = value.clone();
            }
            let answer = match chars("RestoreTableFromBackup", &input) {
                Ok(()) => "passed".to_owned(),
                Err(DynamoDbError::SerializationException(_)) => ser.to_owned(),
                Err(
                    DynamoDbError::ValidationException(m) | DynamoDbError::AccessDeniedException(m),
                ) => m,
                Err(other) => panic!("unexpected error {other:?}"),
            };
            assert_eq!(answer, expected, "{input}");
        }
    }

    #[test]
    fn list_streams_checks_the_exclusive_start_stream_arn() {
        let own = "arn:aws:dynamodb:us-east-1:123456789012:table/t367name";
        for start in [
            format!("{own}/stream/2026\u{0}"),
            format!("{ARN}/stream/2026-11-06T00:00:00.000"),
        ] {
            for input in [
                json!({ "ExclusiveStartStreamArn": start }),
                json!({ "TableName": "t367name", "ExclusiveStartStreamArn": start }),
            ] {
                assert_eq!(
                    message("ListStreams", input).as_deref(),
                    Some("Invalid StreamArn"),
                    "{start:?}"
                );
            }
        }
        for start in [
            "arn:aws:dynamodb:us-east-1:1234\u{0}:table/t367name/stream/2026-11-06T00:00:00.000",
            "arn:aws:dynamodb:us-ea\u{0}st-1:123456789012:table/t367name/stream/2026",
            "arn:aws:dynamodb:us-east-1:123456789012:table/t367name/stream/2026",
        ] {
            assert!(
                message("ListStreams", json!({ "ExclusiveStartStreamArn": start })).is_none(),
                "{start:?}"
            );
        }
    }

    /// A start ARN under 37 or over 1024 characters with a bad shape gets the
    /// length sentence from the gate, `limit` first when `Limit` is below 1;
    /// from 37 to 1024 characters the gate gives `Invalid StreamArn`.
    /// Characters are counted, not bytes.
    #[test]
    fn list_streams_answers_a_start_arn_outside_the_length_bounds_with_its_length() {
        const LIMIT: &str = "Value at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1";
        const MIN: &str = "Value at 'exclusiveStartStreamArn' failed to satisfy constraint: Member must have length greater than or equal to 37";
        const MAX: &str = "Value at 'exclusiveStartStreamArn' failed to satisfy constraint: Member must have length less than or equal to 1024";
        let one_clause = |clause: &str| format!("1 validation error detected: {clause}");
        let min = one_clause(MIN);
        let max = one_clause(MAX);
        let both = |clause: &str| format!("2 validation errors detected: {LIMIT}; {clause}");
        let answer = |start: &str, extra: Value| {
            let mut input = json!({ "ExclusiveStartStreamArn": start });
            for (member, value) in extra.as_object().unwrap() {
                input[member] = value.clone();
            }
            message("ListStreams", input)
        };
        for start in [
            "arn:aws:dynamodb:::table/ /stream/x".to_owned(),
            "arn:aws:dynamodb:::table/\u{0}/stream/x".to_owned(),
            "arn:aws:dynamodb:::table/t/stream/\u{0}".to_owned(),
        ] {
            assert_eq!(start.chars().count(), 35, "{start:?}");
            assert_eq!(answer(&start, json!({})), Some(min.clone()), "{start:?}");
            assert_eq!(
                answer(&start, json!({ "TableName": "t367name" })),
                Some(min.clone()),
                "{start:?}"
            );
            assert_eq!(
                answer(&start, json!({ "Limit": 0 })),
                Some(both(MIN)),
                "{start:?}"
            );
            // An invalid TableName comes first.
            assert_eq!(
                answer(&start, json!({ "TableName": "a" })).as_deref(),
                Some(LIST_STREAMS_NAME),
                "{start:?}"
            );
        }
        // Not a bad shape: left to the engine.
        for start in [
            "x".repeat(35),
            "arn:aws:dynamodb:::table/t/stream/x".to_owned(),
        ] {
            assert!(answer(&start, json!({})).is_none(), "{start:?}");
        }
        for start in [
            "arn:aws:dynamodb:::table/ /stream/xyzw".to_owned(),
            "arn:aws:dynamodb:::table/\u{0}/stream/xyzw".to_owned(),
        ] {
            assert_eq!(start.chars().count(), 38, "{start:?}");
            assert_eq!(
                answer(&start, json!({})).as_deref(),
                Some("Invalid StreamArn"),
                "{start:?}"
            );
        }
        for start in [
            format!("arn:aws:dynamodb:::table/ {}/stream/x", " ".repeat(1000)),
            format!(
                "arn:aws:dynamodb:::table/a\u{0}b{}/stream/x",
                "c".repeat(1000)
            ),
            format!(
                "arn:aws:dynamodb:::table/t{}/stream/\u{0}",
                "c".repeat(1000)
            ),
        ] {
            assert!(start.chars().count() > 1024, "{start:?}");
            assert_eq!(answer(&start, json!({})), Some(max.clone()), "{start:?}");
            assert_eq!(
                answer(&start, json!({ "Limit": 0 })),
                Some(both(MAX)),
                "{start:?}"
            );
        }
        // Characters are counted, not bytes: a byte count gives `at_1024`
        // (2013 bytes) the maximum sentence. `at_1025` is 2015 bytes.
        let multibyte =
            |n: usize| format!("arn:aws:dynamodb:::table/ {}/stream/x", "\u{e9}".repeat(n));
        let at_1024 = multibyte(1024 - 35);
        assert_eq!(at_1024.chars().count(), 1024);
        assert_eq!(
            answer(&at_1024, json!({})).as_deref(),
            Some("Invalid StreamArn")
        );
        let at_1025 = multibyte(1024 - 35 + 1);
        assert_eq!(at_1025.chars().count(), 1025);
        assert_eq!(answer(&at_1025, json!({})), Some(max.clone()));
        // 36 characters but 37 bytes: the minimum sentence only if characters are counted.
        let short_multibyte = multibyte(1);
        assert_eq!(
            (short_multibyte.chars().count(), short_multibyte.len()),
            (36, 37)
        );
        assert_eq!(answer(&short_multibyte, json!({})), Some(min.clone()));
        // A character above U+FFFF counts as one character, as DynamoDB
        // Streams counts it (us-east-1, 2026-12-12 and 2026-12-13: 18 and 19
        // U+1F600 get the minimum sentence, 512 and 513 get `Invalid
        // StreamArn`). After a 34 character prefix, 1 and 2 of them make 35
        // and 36 characters (the minimum sentence), 3 make 37 and 990 make
        // 1024 (`Invalid StreamArn`), and 991 make 1025 (the maximum sentence).
        let emoji = |n: usize| {
            format!(
                "arn:aws:dynamodb:::table/ /stream/{}",
                "\u{1F600}".repeat(n)
            )
        };
        assert_eq!(emoji(2).chars().count(), 36);
        assert_eq!(answer(&emoji(2), json!({})), Some(min.clone()));
        assert_eq!(
            answer(&emoji(3), json!({})).as_deref(),
            Some("Invalid StreamArn")
        );
        assert_eq!(emoji(990).chars().count(), 1024);
        assert_eq!(
            answer(&emoji(990), json!({})).as_deref(),
            Some("Invalid StreamArn")
        );
        assert_eq!(answer(&emoji(991), json!({})), Some(max.clone()));
        assert_eq!(answer(&emoji(1), json!({})), Some(min.clone()));
        let at_37 = "arn:aws:dynamodb:::table/ /stream/xyz".to_owned();
        assert_eq!(at_37.chars().count(), 37);
        assert_eq!(
            answer(&at_37, json!({})).as_deref(),
            Some("Invalid StreamArn")
        );
    }

    #[test]
    fn batch_write_passes_an_account_segment_without_nul_on() {
        let key = |account: &str| format!("arn:aws:dynamodb:us-east-1:{account}:table/t367name");
        for account in ["12345678901x", "12345678901", "1234567890123"] {
            let k = key(account);
            assert!(
                message(
                    "BatchWriteItem",
                    json!({ "RequestItems": { k.as_str(): [] } })
                )
                .is_none(),
                "{k}"
            );
            assert_eq!(
                message(
                    "BatchGetItem",
                    json!({ "RequestItems": { k.as_str(): {} } })
                )
                .unwrap(),
                one(
                    &json!({ k.as_str(): {} }).to_string(),
                    "requestItems",
                    arn_gate::MAP_KEYS_ARN
                )
            );
        }
        let k = key("1234\u{0}");
        for op in ["BatchWriteItem", "BatchGetItem"] {
            assert_eq!(
                message(op, json!({ "RequestItems": { k.as_str(): [] } })).unwrap(),
                one(
                    &json!({ k.as_str(): [] }).to_string(),
                    "requestItems",
                    arn_gate::MAP_KEYS_ARN
                ),
                "{op}"
            );
        }
    }

    /// A key that is a `backup/` or `global-table/` ARN keeps the map-key
    /// constraint; without the refusal the request would reach the engine and
    /// answer `ResourceNotFoundException`.
    #[test]
    fn batch_keys_of_another_resource_type_keep_the_map_key_text() {
        for key in [
            "arn:aws:dynamodb:us-east-1:123456789012:backup/t367name",
            "arn:aws:dynamodb::123456789012:global-table/t367name",
            "arn:aws:dynamodb:us-east-1:123456789012:Table/t367name",
            "arn:aws:dynamodb:us-east-1::backup/t367name",
            "arn:aws:dynamodb:us-east-1::Table/t367name",
            "arn:aws:dynamodb:::global-table/t367name",
            "arn:aws:dynamodb:::backup/t367name",
        ] {
            for op in ["BatchGetItem", "BatchWriteItem"] {
                assert_eq!(
                    message(op, json!({ "RequestItems": { key: {} } })).unwrap(),
                    one(
                        &json!({ key: {} }).to_string(),
                        "requestItems",
                        arn_gate::MAP_KEYS_ARN
                    ),
                    "{op} {key}"
                );
            }
        }
    }

    #[test]
    fn batch_request_items_keys_are_refused_at_request_items() {
        for op in ["BatchWriteItem", "BatchGetItem"] {
            // The service quoted the two keys in either order (measured 2026-12-24);
            // the request's order is ExtendDB's choice.
            let m = message(op, json!({ "RequestItems": { "ok": {}, NUL: {} } })).expect("refused");
            let whole = json!({ "ok": {}, NUL: {} }).to_string();
            assert_eq!(m, one(&whole, "requestItems", MAP_KEYS_NAME));
            let m = message(op, json!({ "RequestItems": { ARN: {} } })).expect("refused");
            let whole = json!({ ARN: {} }).to_string();
            assert_eq!(m, one(&whole, "requestItems", arn_gate::MAP_KEYS_ARN));
            assert!(message(op, json!({ "RequestItems": { "ok": {} } })).is_none());
            assert!(message(op, json!({ "RequestItems": [] })).is_none());
        }
    }

    /// Measured 2026-11-20 and 2026-11-21 for the caller's account, and
    /// 2026-12-13 for every row: `BatchGetItem` refuses a key whose table
    /// segment has a bad length with the map-key text, and `BatchWriteItem`
    /// does so for a key of the caller's account only. A key of another, an
    /// empty or a malformed account goes on to the cross-account answer,
    /// `Access is denied`. A key counts its table segment in UTF-8 bytes: 85
    /// U+1F600 are 340 bytes and 170 UTF-16 code units (measured in the review
    /// of 2026-12-14 with `BatchWriteItem`). In the caller's account both
    /// operations answer the counts and the single-account rule first
    /// (measured in the review of 2026-12-14), so the gate passes a key whose
    /// table segment is inside the pattern on to the engine handlers, which
    /// give the map-key text.
    #[test]
    fn batch_keys_with_a_table_segment_of_a_bad_length() {
        let long = "x".repeat(256);
        let emoji = "\u{1F600}".repeat(85);
        // (account, table segment, refused here by BatchGetItem, by BatchWriteItem)
        let rows = [
            ("111122223333", emoji.as_str(), true, false),
            ("123456789012", "ab", false, false),
            ("123456789012", long.as_str(), false, false),
            ("123456789012", "", false, false),
            ("123456789012", "a*", true, true),
            ("123456789012", "a\u{0}", true, true),
            ("111122223333", "ab", true, false),
            ("111122223333", long.as_str(), true, false),
            ("12345", "ab", true, false),
            ("12345", long.as_str(), true, false),
            ("", "ab", true, false),
            ("", long.as_str(), true, false),
        ];
        for (row, (account, segment, get_refused, write_refused)) in rows.into_iter().enumerate() {
            let key = format!("arn:aws:dynamodb:us-east-1:{account}:table/{segment}");
            let whole = json!({ key.as_str(): {} }).to_string();
            let refused = Some(one(&whole, "requestItems", arn_gate::MAP_KEYS_ARN));
            let input = json!({ "RequestItems": { key.as_str(): {} } });
            assert_eq!(
                message("BatchGetItem", input.clone()),
                refused.clone().filter(|_| get_refused),
                "row {row}"
            );
            assert_eq!(
                message("BatchWriteItem", input),
                refused.filter(|_| write_refused),
                "row {row}"
            );
        }
    }

    /// Measured in the review of 2026-12-14 with `ab` and 256 `x` in the
    /// caller's account: `TransactWriteItems` answers a 37-character
    /// `ClientRequestToken`, and `Query` and `Scan` a `Limit` of 0, before the
    /// length of a table ARN, so the gate passes such a member or `TableName`
    /// on to the engine handler when its table segment is inside the pattern.
    /// A segment outside the pattern, another account and `TransactGetItems`
    /// get the length here.
    #[test]
    fn transact_write_members_of_a_bad_length_in_the_callers_account_go_on() {
        let own =
            |segment: &str| format!("arn:aws:dynamodb:us-east-1:123456789012:table/{segment}");
        let long = "x".repeat(256);
        let min = "Table name of ARN must have length greater than or equal to 3";
        // (operation, TransactItems member or None for TableName, ARN,
        // constraint or None when the ARN goes on)
        let rows = [
            ("TransactWriteItems", Some("Put"), own("ab"), None),
            (
                "TransactWriteItems",
                Some("ConditionCheck"),
                own(&long),
                None,
            ),
            ("TransactWriteItems", Some("Delete"), own(""), None),
            ("TransactWriteItems", Some("Update"), own("a*"), Some(min)),
            ("TransactWriteItems", Some("Put"), own("a\u{0}"), Some(min)),
            (
                "TransactWriteItems",
                Some("Put"),
                "arn:aws:dynamodb:us-east-1:111122223333:table/ab".to_owned(),
                Some(min),
            ),
            ("TransactGetItems", Some("Get"), own("ab"), Some(min)),
            ("Query", None, own("ab"), None),
            ("Scan", None, own(&long), None),
        ];
        for (op, member, arn, constraint) in rows {
            let (input, location) = match member {
                Some(m) => (
                    json!({ "TransactItems": [{ m: { "TableName": arn } }] }),
                    transact_name_location(0, m),
                ),
                None => (json!({ "TableName": arn }), "tableName".to_owned()),
            };
            assert_eq!(
                message(op, input),
                constraint.map(|c| one(&arn, &location, c)),
                "{op} {arn:?}"
            );
        }
    }

    #[test]
    fn transact_members_are_refused_with_their_member_index_and_operation() {
        let m = message(
            "TransactWriteItems",
            json!({ "TransactItems": [
                { "Put": { "TableName": "okay", "Item": {} } },
                { "Delete": { "TableName": NUL, "Key": {} } },
            ] }),
        )
        .expect("refused");
        assert_eq!(m, one(NUL, "transactItems.2.member.delete.tableName", PAT));
        for (sub, member) in [("Update", "update"), ("ConditionCheck", "conditionCheck")] {
            let m = message(
                "TransactWriteItems",
                json!({ "TransactItems": [ { sub: { "TableName": NUL } } ] }),
            )
            .expect("refused");
            assert_eq!(
                m,
                one(
                    NUL,
                    &format!("transactItems.1.member.{member}.tableName"),
                    PAT
                )
            );
        }
        let m = message(
            "TransactGetItems",
            json!({ "TransactItems": [ { "Get": { "TableName": NUL, "Key": {} } } ] }),
        )
        .expect("refused");
        assert_eq!(m, one(NUL, "transactItems.1.member.get.tableName", PAT));
        let m = message(
            "TransactWriteItems",
            json!({ "TransactItems": [ { "Put": { "TableName": ARN, "Item": {} } } ] }),
        )
        .expect("refused");
        assert_eq!(
            m,
            one(
                ARN,
                "transactItems.1.member.put.tableName",
                "Table name of ARN must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
            )
        );
        assert!(
            message(
                "TransactWriteItems",
                json!({ "TransactItems": [ { "Delete": { "TableName": "ok" } } ] })
            )
            .is_none()
        );
    }

    /// Issue #1056 rows the gate answers (measured 2026-11-13, 2026-11-14 and
    /// 2026-11-18). A name of a bad length alone passes on to the engine, and
    /// every operation but `DescribeTable` passes an empty name on.
    #[test]
    fn bad_lengths_beside_a_pattern_fault_and_the_empty_describe_table_name() {
        let len = "Member must have length greater than or equal to 3";
        let at = |v: &str, l: &str, c: &str| {
            format!("Value '{v}' at '{l}' failed to satisfy constraint: {c}")
        };
        let put = |t: &str| json!({ "Put": { "TableName": t, "Item": {} } });
        let del = |t: &str| json!({ "Delete": { "TableName": t, "Key": {} } });
        let n256 = "n".repeat(256);
        // Measured 2026-12-03: a name over 1024 characters is answered alone.
        let a1025 = "a".repeat(1025);
        let over =
            "1 validation error detected: Value at 'TransactItems.1.member.Delete.TableName' \
            failed to satisfy constraint: Member must have length less than or equal to 1024"
                .to_owned();
        let rows = [
            (
                "DescribeTable",
                json!({ "TableName": "" }),
                Some(format!(
                    "2 validation errors detected: {}; {}",
                    at("", "tableName", len),
                    at("", "tableName", PAT)
                )),
            ),
            (
                "TransactWriteItems",
                json!({ "TransactItems": [put("ab"), del("bad name")] }),
                Some(format!(
                    "2 validation errors detected: {}; {}",
                    at("ab", "transactItems.1.member.put.tableName", len),
                    at("bad name", "transactItems.2.member.delete.tableName", PAT)
                )),
            ),
            (
                "TransactWriteItems",
                json!({ "TransactItems": [put("ab"), del(&n256)] }),
                None,
            ),
            (
                "TransactWriteItems",
                json!({ "TransactItems": [put("bad name"), del(&a1025)] }),
                Some(over.clone()),
            ),
            (
                "TransactWriteItems",
                json!({ "TransactItems": [put("arn:aws:s3:us-east-1:123456789012:table/abc"),
                    del(&a1025)] }),
                Some(over),
            ),
            (
                "TransactWriteItems",
                json!({ "TransactItems": [put("ab"), del(&a1025)] }),
                None,
            ),
            ("GetItem", json!({ "TableName": "ab" }), None),
            (
                "BatchGetItem",
                json!({ "RequestItems": { "ab": {} } }),
                None,
            ),
            (
                "BatchWriteItem",
                json!({ "RequestItems": { "ab": [] } }),
                None,
            ),
            ("CreateTable", json!({ "TableName": "", "Tags": "x" }), None),
            (
                "CreateTable",
                json!({ "TableName": n256, "Tags": "x" }),
                None,
            ),
        ];
        for (op, input, expected) in rows {
            assert_eq!(message(op, input.clone()), expected, "{op} {input}");
        }
        for op in [
            "CreateTable",
            "UpdateTable",
            "DeleteTable",
            "PutItem",
            "GetItem",
            "Query",
            "DescribeTimeToLive",
        ] {
            assert_eq!(message(op, json!({ "TableName": "" })), None, "{op}");
        }
    }

    /// Issues #1019 (measured 2026-11-14 and 2026-11-18) and #1128 (measured
    /// 2026-12-24), with Query and Scan as operations that keep the character
    /// count. U+1F600 followed by `a` (3 code units) and 127 U+1F600 followed
    /// by `a` (255 code units) sit on the two bounds, and 254 `a` followed by
    /// U+1F600 (255 characters) is one code unit over.
    #[test]
    fn utf16_operations_count_a_name_in_code_units() {
        let long = Some("Member must have length less than or equal to 255");
        // Written out rather than read from `UTF16_LENGTH`, so an operation
        // dropped from the list fails here.
        let utf16 = [
            "CreateTable",
            "DescribeTable",
            "DeleteTable",
            "UpdateTable",
            "DescribeTimeToLive",
            "UpdateTimeToLive",
            "DescribeContinuousBackups",
            "UpdateContinuousBackups",
            "CreateBackup",
            "ListBackups",
        ];
        let (emoji, e_acute) = ("\u{1F600}", "\u{e9}");
        // (operations, name, the clause listed before the pattern clause)
        let rows = [
            (&utf16[..], emoji.repeat(2), None),
            (&utf16[..], format!("{emoji}a"), None),
            (&utf16[..], format!("a{emoji}"), None),
            (&utf16[..], format!("{emoji}\u{0}"), None),
            (&utf16[..], format!("{}a", emoji.repeat(127)), None),
            (&utf16[..], emoji.repeat(128), long),
            (&utf16[..], format!("{}{emoji}", "a".repeat(254)), long),
            (&utf16[..], e_acute.repeat(200), None),
            (&["Query", "Scan"][..], emoji.repeat(128), None),
        ];
        for (ops, name, length) in rows {
            let expected = match length {
                Some(clause) => format!(
                    "2 validation errors detected: Value '{name}' at 'tableName' failed to \
                     satisfy constraint: {clause}; Value '{name}' at 'tableName' failed to \
                     satisfy constraint: {PAT}"
                ),
                None => one(&name, "tableName", PAT),
            };
            for op in ops {
                assert_eq!(
                    message(op, json!({ "TableName": name })).as_deref(),
                    Some(expected.as_str()),
                    "{op} {} characters",
                    name.chars().count()
                );
            }
        }
    }
}

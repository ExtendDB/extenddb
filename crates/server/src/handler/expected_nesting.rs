// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! The older form in which the service reads a `PutItem`, `UpdateItem` or
//! `DeleteItem` whose members that the operation reads are 128 JSON levels
//! deep or more ([`older_form`]): its member checks
//! (`extenddb_engine::check_older_form_members`), and the nesting text of an
//! `Expected` value and the texts of an `AttributeValueList` beside a `Value`
//! or with no `ComparisonOperator`, without `1 validation error detected: `.

use extenddb_core::arn::fields;
use extenddb_core::error::DynamoDbError;
use extenddb_core::partiql::params::NESTING_MESSAGE;
use extenddb_engine::{LIST_WITHOUT_OPERATOR, VALUE_AND_LIST};
use serde_json::Value;

use crate::AppState;
use crate::request_parse::nesting_depth;

/// Whether the service reads this request in its older form: a `PutItem`,
/// `UpdateItem` or `DeleteItem` whose members that the operation reads are
/// 128 JSON levels deep or more ([`read_levels`]). `depth` is the depth of
/// the whole body, never less than that of the members read, so a body of
/// fewer than 128 levels is not walked. Measured 2026-12-14 and 2026-12-17,
/// us-east-1: a `Value` of 62 nested maps, 128 levels, is read in that form,
/// and one of 61 maps, 126 levels, or of 61 maps around a string set, 127
/// levels, is not.
pub(super) fn older_form(operation: &str, depth: usize, input: &Value) -> bool {
    depth >= 128
        && matches!(operation, "PutItem" | "UpdateItem" | "DeleteItem")
        && read_levels(operation, input) >= 128
}

/// The member checks of a request in the [`older_form`]
/// (`extenddb_engine::check_older_form_members`), with [`older_form_table_arn`]
/// for a `TableName` that starts with `arn:`, called from `account_id`.
pub(super) fn check_older_form(
    operation: &str,
    input: &Value,
    state: &AppState,
    account_id: &str,
) -> Result<(), DynamoDbError> {
    extenddb_engine::check_older_form_members(operation, input, &state.limits, |arn| {
        older_form_table_arn(arn, account_id, &state.region)
    })
}

/// The faults of a `TableName` ARN in the caller's account that the service
/// reads in its older form, for a server in `region`. The service words them
/// as `DescribeTable` does: `Invalid resource type in '<arn>'`, `Invalid AWS
/// region in '<arn>'` and `Invalid vendor code in '<arn>'` with no location,
/// and it counts the table segment's length in UTF-16 code units. Measured
/// 2026-12-18, us-east-1, each request twice: `PutItem`, `UpdateItem` and
/// `DeleteItem` at 204 JSON levels gave the answer of `DescribeTable` for each
/// of 30 ARNs. This check returns `Ok` for an ARN whose account segment is
/// not the caller's, the empty one included, and the table name gate then
/// answers it as it answers a shallower request. The service refuses those
/// ARNs in the older form with `AccessDeniedException` (`Access is denied`);
/// #2444 tracks that answer.
fn older_form_table_arn(arn: &str, account_id: &str, region: &str) -> Result<(), DynamoDbError> {
    if fields(arn).is_some_and(|f| f.account != account_id) {
        return Ok(());
    }
    crate::arn_gate::check_table_name_arn("DescribeTable", arn, account_id, region)
}

/// Whether the texts of [`bare_nesting_text`] go without
/// `1 validation error detected: `: a request in the [`older_form`] (`older`)
/// with no `ExpressionAttributeValues`. Beside those values the service
/// answers an `Expected` value with its usage text, and a value nested past
/// the limit in them with a text that names its key (#1858).
pub(super) fn expected_nesting_is_bare(older: bool, input: &Value) -> bool {
    older
        && input
            .get("ExpressionAttributeValues")
            .is_none_or(Value::is_null)
}

/// The JSON levels of `input` counted over the members that the operation
/// reads: `Item` (`PutItem`) or `Key`, the `Value` of each `AttributeUpdates`
/// entry (`UpdateItem`), the `Value` and `AttributeValueList` of each
/// `Expected` entry, and `ExpressionAttributeValues`. The service counts no
/// other member (measured 2026-12-14, us-east-1, beside a `Value` of 33 maps:
/// an unknown member of 127 to 130 nested lists, at the top level or in the
/// entry, keeps the prefix, and so does a `Key`, `Item` or `AttributeUpdates`
/// value of 63 maps in an operation that does not have that member). Measured
/// 2026-12-17, us-east-1: an `ExpressionAttributeValues` value of 62 maps,
/// 127 levels, is not read in the older form, and one of 62 maps around a
/// string set, 128 levels, is.
fn read_levels(operation: &str, input: &Value) -> usize {
    let levels = |value: Option<&Value>| {
        value.map_or(0, |value| {
            nesting_depth(&serde_json::to_vec(value).unwrap_or_default())
        })
    };
    // A map of entries is one level and each entry one more, around the
    // deepest of the members of an entry that are read.
    let entries = |member: &str, read: &[&str]| {
        input
            .get(member)
            .and_then(Value::as_object)
            .map_or(0, |entries| {
                let entry = |entry: &Value| {
                    1 + read.iter().map(|m| levels(entry.get(m))).max().unwrap_or(0)
                };
                1 + entries.values().map(entry).max().unwrap_or(0)
            })
    };
    // `put_item_item` refuses a PutItem `Item` this deep first, with the text
    // alone (#814). The `Item` arm changes no answer until that text carries
    // the prefix.
    let item = if operation == "PutItem" {
        "Item"
    } else {
        "Key"
    };
    let updates = if operation == "UpdateItem" {
        entries("AttributeUpdates", &["Value"])
    } else {
        0
    };
    1 + levels(input.get(item))
        .max(entries("Expected", &["Value", "AttributeValueList"]))
        .max(updates)
        .max(levels(input.get("ExpressionAttributeValues")))
}

/// `err` without `1 validation error detected: ` when it is the nesting text
/// or the text of an `AttributeValueList` beside a `Value` or with no
/// `ComparisonOperator`, and unchanged otherwise. The service sends both
/// `AttributeValueList` texts alone for a list of 62 nested maps, 129 levels,
/// also beside `Exists` or a `ComparisonOperator`, and with the prefix for one
/// of 61 maps, 127 levels (measured 2026-12-16, us-east-1).
pub(super) fn bare_nesting_text(err: DynamoDbError) -> DynamoDbError {
    match err {
        DynamoDbError::ValidationException(message) => {
            let bare = message
                .strip_prefix("1 validation error detected: ")
                .filter(|text| {
                    *text == NESTING_MESSAGE
                        || text.starts_with(VALUE_AND_LIST)
                        || text.starts_with(LIST_WITHOUT_OPERATOR)
                })
                .map(str::to_owned);
            DynamoDbError::ValidationException(bare.unwrap_or(message))
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::{bare_nesting_text, expected_nesting_is_bare, older_form, older_form_table_arn};
    use crate::request_parse::nesting_depth;
    use extenddb_core::error::DynamoDbError;
    use extenddb_core::partiql::params::NESTING_MESSAGE;
    use serde_json::{Value, json};

    fn maps(n: usize, leaf: &Value) -> Value {
        (0..n).fold(leaf.clone(), |v, _| json!({"M": {"a": v}}))
    }

    fn lists(n: usize) -> Value {
        (1..n).fold(json!([]), |v, _| json!([v]))
    }

    #[test]
    fn the_prefix_goes_when_the_members_read_reach_128_levels() {
        // Each body, and whether the `PutItem`, `UpdateItem` and `DeleteItem`
        // nesting text goes bare (measured 2026-12-14, us-east-1).
        let leaf = json!({"S": "leaf"});
        let set = json!({"SS": ["x"]});
        let deep = json!({"a": {"Value": maps(33, &leaf)}});
        let rows = [
            (
                "value-maps-62",
                json!({"Expected": {"a": {"Value": maps(62, &leaf)}}}),
                [true; 3],
            ),
            (
                "value-maps-61-around-set",
                json!({"Expected": {"a": {"Value": maps(61, &set)}}}),
                [false; 3],
            ),
            (
                "list-maps-61-around-set",
                json!({"Expected": {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [maps(61, &set)]}}}),
                [true; 3],
            ),
            (
                "top-level-unknown-lists-127",
                json!({"Expected": deep, "Zzz": lists(127)}),
                [false; 3],
            ),
            (
                "unknown-lists-127-in-the-entry",
                json!({"Expected": {"a": {"Value": maps(33, &leaf), "Zzz": lists(127)}}}),
                [false; 3],
            ),
            (
                "key-maps-63",
                json!({"Expected": deep, "Key": {"pk": maps(63, &leaf)}}),
                [false, true, true],
            ),
            (
                "item-maps-63",
                json!({"Expected": deep, "Item": {"d": maps(63, &leaf)}}),
                [true, false, false],
            ),
            (
                "attribute-updates-maps-63",
                json!({"Expected": deep, "AttributeUpdates": {"c": {"Value": maps(63, &leaf)}}}),
                [false, true, false],
            ),
            // The `ExpressionAttributeValues` exclusion: the service answers
            // this body with its usage text, not the nesting text (#1858).
            (
                "values-beside-value-maps-62",
                json!({"Expected": {"a": {"Value": maps(62, &leaf)}}, "ExpressionAttributeValues": {}}),
                [false; 3],
            ),
        ];
        for (name, body, bare) in rows {
            let depth = nesting_depth(body.to_string().as_bytes());
            for (op, bare) in ["PutItem", "UpdateItem", "DeleteItem"]
                .into_iter()
                .zip(bare)
            {
                assert_eq!(
                    expected_nesting_is_bare(older_form(op, depth, &body), &body),
                    bare,
                    "{name} {op}"
                );
            }
            assert!(
                !expected_nesting_is_bare(older_form("TransactWriteItems", depth, &body), &body),
                "{name}"
            );
        }
    }

    #[test]
    fn the_older_form_counts_the_expression_attribute_values() {
        // Each body, and whether `PutItem`, `UpdateItem` and `DeleteItem` read
        // it in the older form (measured 2026-12-17, us-east-1). The nesting
        // text keeps its prefix beside `ExpressionAttributeValues`.
        let leaf = json!({"S": "leaf"});
        let set = json!({"SS": ["x"]});
        let rows = [
            (
                "values-maps-62",
                json!({"ExpressionAttributeValues": {":v": maps(62, &leaf)}}),
                false,
            ),
            (
                "values-maps-62-around-set",
                json!({"ExpressionAttributeValues": {":v": maps(62, &set)}}),
                true,
            ),
            (
                "value-maps-62-beside-values",
                json!({"Expected": {"a": {"Value": maps(62, &leaf)}}, "ExpressionAttributeValues": {":v": leaf}}),
                true,
            ),
        ];
        for (name, body, older) in rows {
            let depth = nesting_depth(body.to_string().as_bytes());
            for op in ["PutItem", "UpdateItem", "DeleteItem"] {
                assert_eq!(older_form(op, depth, &body), older, "{name} {op}");
                assert!(
                    !expected_nesting_is_bare(older_form(op, depth, &body), &body),
                    "{name} {op}"
                );
            }
            assert!(!older_form("TransactWriteItems", depth, &body), "{name}");
        }
    }

    #[test]
    fn only_the_measured_texts_lose_the_prefix() {
        let text = |err| match err {
            DynamoDbError::ValidationException(message) => message,
            other => panic!("{other:?}"),
        };
        for bare in [
            NESTING_MESSAGE,
            "One or more parameter values were invalid: AttributeValueList can only be used with a ComparisonOperator for Attribute: a",
            "One or more parameter values were invalid: Value and AttributeValueList cannot be used together for Attribute: a",
        ] {
            let wrapped = format!("1 validation error detected: {bare}");
            assert_eq!(
                text(bare_nesting_text(DynamoDbError::ValidationException(
                    wrapped
                ))),
                bare
            );
        }
        let other =
            "1 validation error detected: The parameter cannot be converted to a numeric value: x";
        assert_eq!(
            text(bare_nesting_text(DynamoDbError::ValidationException(
                other.to_owned()
            ))),
            other
        );
    }

    #[test]
    fn an_older_form_table_arn_is_worded_as_describe_table_words_it() {
        // `TableName` ARNs, and the service's answer to a `PutItem`,
        // `UpdateItem` and `DeleteItem` at 204 JSON levels and to a
        // `DescribeTable` (measured 2026-12-18, us-east-1, each request
        // twice). `None` is a valid ARN in the caller's account.
        let acct = "123456789012";
        let base = format!("arn:aws:dynamodb:us-east-1:{acct}:");
        let named = |segment: &str, arn: &str| {
            Some(format!(
                "1 validation error detected: Invalid {segment} in '{arn}'"
            ))
        };
        let at = |arn: &str, clause: &str| {
            Some(format!(
                "1 validation error detected: Value '{arn}' at 'tableName' failed to satisfy \
                 constraint: {clause}"
            ))
        };
        let frame = "Valid ARN format is \
            'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', \
            where Resource name must have length less than or equal to 255, \
            Resource name must have length greater than or equal to 3, \
            Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";
        let pattern = "Table name of ARN must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";
        let short = "Table name of ARN must have length greater than or equal to 3";
        let mut rows: Vec<(String, Option<String>)> = Vec::new();
        for kind in ["tabl", "backup", "stream", "Table", "import"] {
            let arn = format!("{base}{kind}/fix1876");
            rows.push((arn.clone(), named("resource type", &arn)));
        }
        for arn in [
            format!("arn:aws:dynamodb::{acct}:global-table/fix1876"),
            format!("arn:aws:dynamodb:US_east:{acct}:backup/fix1876"),
            format!("arn:aws:dynamodb:US_east:{acct}:table/fix1876"),
        ] {
            rows.push((arn.clone(), named("AWS region", &arn)));
        }
        let vendor = format!("arn:aws:s3:us-east-1:{acct}:table/fix1876");
        rows.push((vendor.clone(), named("vendor code", &vendor)));
        for arn in [
            format!("{base}table/fix1876/index/i1"),
            format!("{base}table"),
            "arn:aws:dynamodb".to_owned(),
            format!("{base}backup/fix1876/x"),
            format!("arn::dynamodb:us-east-1:{acct}:backup/fix1876"),
        ] {
            rows.push((arn.clone(), at(&arn, frame)));
        }
        for (segment, clause) in [
            ("ab".to_owned(), short.to_owned()),
            (
                "a".repeat(256),
                "Table name of ARN must have length less than or equal to 255".to_owned(),
            ),
            ("a!b".to_owned(), pattern.to_owned()),
            // 2 UTF-16 code units in 4 bytes, and 200 in 400.
            ("\u{e9}\u{e9}".to_owned(), short.to_owned()),
            ("\u{e9}".repeat(200), pattern.to_owned()),
        ] {
            let arn = format!("{base}table/{segment}");
            rows.push((arn.clone(), at(&arn, &clause)));
        }
        rows.push((format!("{base}table/fix1876"), None));
        for (arn, answer) in rows {
            let got = match older_form_table_arn(&arn, acct, "us-east-1") {
                Ok(()) => None,
                Err(DynamoDbError::ValidationException(message)) => Some(message),
                Err(other) => panic!("{arn}: {other:?}"),
            };
            assert_eq!(got, answer, "{arn}");
        }
    }

    #[test]
    fn an_older_form_arn_of_another_account_is_left_to_the_table_name_gate() {
        // Routing only: this check returns `Ok` for an account segment other
        // than the caller's, the empty one included. #2444 tracks the
        // service's answer to these ARNs in the older form.
        for arn in [
            "arn:aws:dynamodb:us-east-1:999999999999:backup/fix1876",
            "arn:aws:dynamodb:us-east-1:12345678901:table/fix1876",
            "arn:aws:dynamodb:us-east-1::backup/fix1876",
            "arn:aws:dynamodb:::backup/fix1876",
        ] {
            assert!(
                older_form_table_arn(arn, "123456789012", "us-east-1").is_ok(),
                "{arn}"
            );
        }
    }
}

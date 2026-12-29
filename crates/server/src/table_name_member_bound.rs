// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A table name over the bound of the member, 1024 characters.
//!
//! The service checks the member's bound before the table name rules, before
//! authorization, and ahead of the constraints of every other value, whatever
//! the name holds: letters, a character outside the pattern, spaces or a table
//! ARN (measured in us-east-1 on 2026-12-28 and 2026-12-29, two sends per
//! row). It reads the JSON type of every member first, so a member of the
//! wrong type gets its `SerializationException` ahead of the bound.
//!
//! - The item operations write `Value at 'TableName'` with no value quoted.
//! - The other operations with a top-level `TableName`, `CreateTable` and
//!   `ListBackups` included, quote the name at `tableName` and count it in
//!   UTF-16 code units.
//! - `BatchGetItem` and `BatchWriteItem` name the key at `RequestItems.<key>`,
//!   and the transact operations the member at
//!   `TransactItems.<n>.member.<Op>.TableName`. Both count code points.
//!
//! The service lists other constraint clauses beside the bound (`Limit` 0, a
//! count over its maximum). This check answers the bound alone (#3012).
//!
//! A table ARN of another account, in the control plane operations, goes on to
//! the authorization refusal (measured 2026-12-29).
//!
//! A deployment whose maximum name length is above 1024 can create longer
//! names, so for it the bound is that maximum. An operation that does not
//! model a top-level `TableName` ignores a stray one, as the service does.

use extenddb_core::error::{DynamoDbError, validation_error};
use extenddb_core::limits::LimitsConfig;
use extenddb_core::validation::table_name_length::{
    MEMBER_MAX, MEMBER_TOO_LONG, check_transact_member_bound, validate_item_table_name,
    validate_request_items_keys,
};
use serde_json::Value;

const ITEM_OPERATIONS: [&str; 6] = [
    "GetItem",
    "PutItem",
    "UpdateItem",
    "DeleteItem",
    "Query",
    "Scan",
];

/// The operations with a top-level `TableName` that quote it at `tableName`.
const QUOTED_OPERATIONS: [&str; 10] = [
    "CreateBackup",
    "CreateTable",
    "DeleteTable",
    "DescribeContinuousBackups",
    "DescribeTable",
    "DescribeTimeToLive",
    "ListBackups",
    "UpdateContinuousBackups",
    "UpdateTable",
    "UpdateTimeToLive",
];

/// Refuse a table name over the member's bound, ahead of every other check of
/// the name and of authorization.
pub(crate) fn check_member_bound(
    operation: &str,
    input: &Value,
    limits: &LimitsConfig,
    account_id: &str,
) -> Result<(), DynamoDbError> {
    let max = MEMBER_MAX.max(limits.max_table_name_length);
    let refusal = match operation {
        "TransactGetItems" => transact_bound(input, &["Get"], max),
        "TransactWriteItems" => {
            transact_bound(input, &["Put", "Delete", "Update", "ConditionCheck"], max)
        }
        "BatchGetItem" | "BatchWriteItem" => {
            let keys = input.get("RequestItems").and_then(Value::as_object);
            let long = keys
                .into_iter()
                .flat_map(|map| map.keys())
                .filter(|k| k.chars().count() > max);
            validate_request_items_keys(long, limits)
        }
        _ if ITEM_OPERATIONS.contains(&operation) => match name_of(input) {
            Some(name) if name.chars().count() > max => validate_item_table_name(name, limits),
            _ => Ok(()),
        },
        _ if QUOTED_OPERATIONS.contains(&operation) => match name_of(input) {
            // A table ARN of another account is refused by authorization first.
            Some(name)
                if name.encode_utf16().count() > max
                    && !extenddb_core::arn::parse(name)
                        .is_some_and(|r| r.account != account_id) =>
            {
                Err(DynamoDbError::ValidationException(validation_error(
                    name,
                    "tableName",
                    MEMBER_TOO_LONG,
                )))
            }
            _ => Ok(()),
        },
        _ => Ok(()),
    };
    refusal.map_err(|bound| {
        extenddb_engine::body_serialization_fault(operation, input).unwrap_or(bound)
    })
}

fn name_of(input: &Value) -> Option<&str> {
    input.get("TableName").and_then(Value::as_str)
}

fn transact_bound(input: &Value, subs: &[&str], max: usize) -> Result<(), DynamoDbError> {
    let items = input.get("TransactItems").and_then(Value::as_array);
    check_transact_member_bound(
        items
            .into_iter()
            .flatten()
            .enumerate()
            .flat_map(|(i, item)| {
                subs.iter().filter_map(move |sub| {
                    Some((i, *sub, item.get(sub)?.get("TableName")?.as_str()?))
                })
            }),
        max,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const BOUND: &str = "Member must have length less than or equal to 1024";
    const ITEM: &str = "1 validation error detected: Value at 'TableName' failed to satisfy constraint: Member must have length less than or equal to 1024";

    fn run(operation: &str, body: &Value, limits: &LimitsConfig) -> Option<String> {
        match check_member_bound(operation, body, limits, "123456789012") {
            Ok(()) => None,
            Err(
                DynamoDbError::ValidationException(m) | DynamoDbError::SerializationException(m),
            ) => Some(m),
            Err(other) => panic!("unexpected error {other:?}"),
        }
    }

    /// A request for `operation` that names `name`, with the members the
    /// operation reads and no others.
    fn request(operation: &str, name: &str) -> Value {
        let key = json!({ "pk": { "S": "a" } });
        let extra = match operation {
            "GetItem" | "UpdateItem" | "DeleteItem" => json!({ "Key": key }),
            "PutItem" => json!({ "Item": key }),
            "Query" => json!({ "KeyConditionExpression": "pk = :v",
                "ExpressionAttributeValues": { ":v": { "S": "a" } } }),
            "CreateTable" => json!({
                "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }],
                "AttributeDefinitions": [{ "AttributeName": "pk", "AttributeType": "S" }] }),
            "UpdateTimeToLive" => json!({
                "TimeToLiveSpecification": { "Enabled": true, "AttributeName": "t" } }),
            "UpdateContinuousBackups" => json!({
                "PointInTimeRecoverySpecification": { "PointInTimeRecoveryEnabled": true } }),
            "CreateBackup" => json!({ "BackupName": "bk-name" }),
            _ => json!({}),
        };
        let mut body = extra;
        body["TableName"] = json!(name);
        body
    }

    fn answer(operation: &str, name: &str) -> Option<String> {
        run(
            operation,
            &request(operation, name),
            &LimitsConfig::default(),
        )
    }

    fn quoted(name: &str) -> String {
        format!(
            "1 validation error detected: Value '{name}' at 'tableName' failed to satisfy constraint: {BOUND}"
        )
    }

    fn member(location: &str) -> String {
        format!(
            "1 validation error detected: Value at '{location}' failed to satisfy constraint: {BOUND}"
        )
    }

    fn arn(table: &str) -> String {
        format!("arn:aws:dynamodb:us-east-1:123456789012:table/{table}")
    }

    #[test]
    fn a_name_over_the_bound_is_answered_alone_whatever_it_holds() {
        let own_arn = arn(&"x".repeat(1100));
        for name in [
            "a".repeat(1025),
            format!("{}!", "a".repeat(1024)),
            "!".repeat(1025),
            "a b".repeat(367),
            own_arn,
            format!("arn:{}", "x".repeat(1100)),
        ] {
            for op in QUOTED_OPERATIONS {
                assert_eq!(answer(op, &name), Some(quoted(&name)), "{op}");
            }
            for op in ITEM_OPERATIONS {
                assert_eq!(answer(op, &name).as_deref(), Some(ITEM), "{op}");
            }
        }
    }

    #[test]
    fn the_bound_is_in_characters_for_items_and_in_utf16_units_for_the_rest() {
        let smile = '\u{1F600}';
        let wide: String = std::iter::repeat_n(smile, 513).collect();
        let edge: String = std::iter::repeat_n(smile, 512).collect();
        let mixed = format!("{}{smile}", "a".repeat(1023));
        for op in QUOTED_OPERATIONS {
            assert_eq!(answer(op, &wide), Some(quoted(&wide)), "{op} 513");
            assert_eq!(answer(op, &mixed), Some(quoted(&mixed)), "{op} mixed");
            assert_eq!(answer(op, &edge), None, "{op} 512");
        }
        for op in ITEM_OPERATIONS {
            assert_eq!(answer(op, &wide), None, "{op} 513");
            assert_eq!(answer(op, &mixed), None, "{op} 1024 characters");
            let over = format!("{mixed}a");
            assert_eq!(answer(op, &over).as_deref(), Some(ITEM), "{op} over");
        }
    }

    #[test]
    fn names_at_the_bound_and_other_operations_pass() {
        let at_bound = "a".repeat(1024);
        for op in QUOTED_OPERATIONS.iter().chain(&ITEM_OPERATIONS) {
            assert_eq!(answer(op, &at_bound), None, "{op}");
            assert_eq!(
                answer(op, &arn(&"x".repeat(1024 - arn("").len()))),
                None,
                "{op}"
            );
        }
        for op in [
            "SearchVectors",
            "ListStreams",
            "DescribeLimits",
            "ListTables",
            "TagResource",
            "DescribeBackup",
            "RestoreTableFromBackup",
            "DescribeStream",
        ] {
            assert_eq!(answer(op, &"a".repeat(1025)), None, "{op}");
        }
    }

    #[test]
    fn a_stray_top_level_name_is_ignored_where_the_operation_has_no_such_member() {
        let long = "a".repeat(1025);
        let batch = json!({
            "TableName": long,
            "RequestItems": { "abc": { "Keys": [{ "pk": { "S": "a" } }] } },
        });
        let write = json!({
            "TableName": long,
            "RequestItems": { "abc": [{ "PutRequest": { "Item": { "pk": { "S": "a" } } } }] },
        });
        let transact = json!({
            "TableName": long,
            "TransactItems": [{ "Put": { "TableName": "abc", "Item": {} } }],
        });
        let limits = LimitsConfig::default();
        assert_eq!(run("BatchGetItem", &batch, &limits), None);
        assert_eq!(run("BatchWriteItem", &write, &limits), None);
        assert_eq!(run("TransactWriteItems", &transact, &limits), None);
        assert_eq!(run("TransactGetItems", &transact, &limits), None);
    }

    #[test]
    fn a_member_of_the_wrong_json_type_is_answered_ahead_of_the_bound() {
        let long = "a".repeat(1025);
        let limits = LimitsConfig::default();
        let wrong = json!({ "TableName": long, "Key": "x" });
        let message = run("GetItem", &wrong, &limits).expect("a refusal");
        assert!(
            message.starts_with("Start of structure or map found where not expected"),
            "{message}"
        );
        let wrong = json!({ "TableName": long, "ProvisionedThroughput": "x",
            "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }] });
        let message = run("CreateTable", &wrong, &limits).expect("a refusal");
        assert!(
            message.starts_with("Start of structure or map found where not expected"),
            "{message}"
        );
        let transact = json!({ "TransactItems": [{ "Get": { "TableName": long, "Key": "x" } }] });
        let message = run("TransactGetItems", &transact, &limits).expect("a refusal");
        assert!(
            message.starts_with("Start of structure or map found where not expected"),
            "{message}"
        );
        let enum_fault = json!({ "TableName": long, "Item": {}, "ReturnValues": "BAD" });
        assert_eq!(run("PutItem", &enum_fault, &limits).as_deref(), Some(ITEM));
    }

    #[test]
    fn a_member_that_is_missing_or_an_unknown_variant_does_not_preempt_the_bound() {
        let long = "a".repeat(1025);
        let limits = LimitsConfig::default();
        let cases = [
            ("CreateTable", json!({ "TableName": long })),
            (
                "CreateTable",
                json!({ "TableName": long, "BillingMode": "BAD", "KeySchema": [] }),
            ),
            (
                "UpdateTable",
                json!({ "TableName": long, "BillingMode": "BAD" }),
            ),
            ("UpdateTimeToLive", json!({ "TableName": long })),
        ];
        for (op, body) in cases {
            assert_eq!(run(op, &body, &limits), Some(quoted(&long)), "{op}");
        }
        for op in ["PutItem", "GetItem", "DeleteItem"] {
            let body = json!({ "TableName": long });
            assert_eq!(run(op, &body, &limits).as_deref(), Some(ITEM), "{op}");
        }
    }

    #[test]
    fn a_table_arn_of_another_account_goes_to_authorization_on_the_quoted_operations() {
        let limits = LimitsConfig::default();
        let name = format!(
            "arn:aws:dynamodb:us-west-2:111122223333:table/{}",
            "x".repeat(1100)
        );
        let own = format!(
            "arn:aws:dynamodb:us-west-2:123456789012:table/{}",
            "x".repeat(1100)
        );
        for op in QUOTED_OPERATIONS {
            assert_eq!(answer(op, &name), None, "{op}");
            assert_eq!(answer(op, &own), Some(quoted(&own)), "{op}");
        }
        for op in ITEM_OPERATIONS {
            assert_eq!(answer(op, &name).as_deref(), Some(ITEM), "{op}");
        }
        assert!(
            run(
                "BatchGetItem",
                &json!({ "RequestItems": { name.as_str(): {} } }),
                &limits
            )
            .is_some()
        );
    }

    #[test]
    fn batch_and_transact_names_are_refused_before_authorization_in_every_form() {
        let limits = LimitsConfig::default();
        let a1025 = "a".repeat(1025);
        let bang = format!("{}!", "a".repeat(1024));
        let arn_key = arn(&"x".repeat(1100));
        for key in [&a1025, &bang, &arn_key] {
            let get =
                json!({ "RequestItems": { "abc": { "Keys": [] }, key.as_str(): { "Keys": [] } } });
            let put = json!({ "RequestItems": { "ab": [], key.as_str(): [] } });
            let expected = member(&format!("RequestItems.{key}"));
            assert_eq!(run("BatchGetItem", &get, &limits), Some(expected.clone()));
            assert_eq!(run("BatchWriteItem", &put, &limits), Some(expected));
            for (op, sub) in [
                ("TransactGetItems", "Get"),
                ("TransactWriteItems", "Put"),
                ("TransactWriteItems", "Delete"),
                ("TransactWriteItems", "Update"),
                ("TransactWriteItems", "ConditionCheck"),
            ] {
                let members = match sub {
                    "Put" => json!({ "Item": { "pk": { "S": "a" } } }),
                    "ConditionCheck" => json!({ "Key": { "pk": { "S": "a" } },
                        "ConditionExpression": "attribute_exists(pk)" }),
                    "Update" => {
                        json!({ "Key": { "pk": { "S": "a" } }, "UpdateExpression": "SET a = :v",
                        "ExpressionAttributeValues": { ":v": { "S": "a" } } })
                    }
                    _ => json!({ "Key": { "pk": { "S": "a" } } }),
                };
                let named = |name: &str| {
                    let mut action = members.clone();
                    action["TableName"] = json!(name);
                    json!({ sub: action })
                };
                let body = json!({ "TransactItems": [named("abc"), named(key)] });
                assert_eq!(
                    run(op, &body, &limits),
                    Some(member(&format!("TransactItems.1.member.{sub}.TableName"))),
                    "{op} {sub}"
                );
            }
        }
        let exact = "a".repeat(1024);
        let body = json!({ "RequestItems": { exact.as_str(): { "Keys": [] } } });
        assert_eq!(run("BatchGetItem", &body, &limits), None);
    }

    #[test]
    fn a_wide_deployment_limit_moves_the_bound_for_every_path() {
        let wide = LimitsConfig {
            max_table_name_length: 2000,
            ..LimitsConfig::default()
        };
        let long = "a".repeat(1025);
        let bang = format!("{long}!");
        let get = json!({ "RequestItems": { bang.as_str(): { "Keys": [] } } });
        let transact = json!({ "TransactItems": [{ "Get": { "TableName": long, "Key": { "pk": { "S": "a" } } } }] });
        assert_eq!(run("BatchGetItem", &get, &wide), None);
        assert_eq!(run("TransactGetItems", &transact, &wide), None);
        for op in ["DescribeTable", "GetItem"] {
            assert_eq!(run(op, &json!({ "TableName": long }), &wide), None, "{op}");
            assert_eq!(run(op, &json!({ "TableName": 7 }), &wide), None, "{op}");
        }
        let over = "a".repeat(2001);
        assert_eq!(
            run("DescribeTable", &json!({ "TableName": over }), &wide),
            Some(quoted(&over))
        );
    }
}

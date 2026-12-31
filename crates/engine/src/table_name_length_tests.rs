// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Table names shorter than 3 or longer than 255 characters (issue #1056),
//! and over the 1024 characters of the `TableName` member.
//!
//! Each row is the service's answer, measured on 2026-11-13, 2026-11-14,
//! 2026-11-18, 2026-12-03 and 2026-12-07, except that a `RequestItems` row
//! renders the key alone where the service quotes its rendering of the whole
//! map, and the `BatchGetItem` row of two keys over 1024 characters lists
//! them sorted, where the service listed them in either order. The context's
//! catalog is an empty in-memory database, so a request that reached a table
//! lookup would get none of these answers.

use std::sync::Arc;

use serde_json::{Value, json};

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_storage::server_components::ServerComponentsOptions;
use extenddb_storage_sqlite::SqliteConfig;

use crate::OperationContext;
use crate::partiql::test_context::{block_on, context};
use crate::query_key_values::LIMIT_BELOW_ONE;

const LEN3: &str = "Member must have length greater than or equal to 3";
const LEN255: &str = "Member must have length less than or equal to 255";
const LEN1024: &str = "Member must have length less than or equal to 1024";
const MAP_KEYS: &str = "Map keys must satisfy constraint: \
    [Member must have length less than or equal to 255, \
    Member must have length greater than or equal to 3, \
    Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]";
const MAP_KEYS_MEMBER: &str = "Map keys must satisfy constraint: \
    [Member must have length less than or equal to 1024, \
    Member must have length greater than or equal to 1]";
const MAP_KEYS_ARN: &str = "Map keys must satisfy constraint: \
    [Valid resource name or resource arn must be given. Valid resource arn format is \
    'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', \
    where Resource name must have length less than or equal to 255, \
    Resource name must have length greater than or equal to 3, \
    Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]";
const ARN_LEN3: &str = "Table name of ARN must have length greater than or equal to 3";
const ARN_LEN255: &str = "Table name of ARN must have length less than or equal to 255";
/// A table ARN with a table name of 2 characters (`ab`).
const ARN_AB: &str = "arn:aws:dynamodb:us-east-1:123456789012:table/ab";

fn at(value: &str, location: &str, clause: &str) -> String {
    format!("Value '{value}' at '{location}' failed to satisfy constraint: {clause}")
}

fn one(value: &str, location: &str, clause: &str) -> Option<String> {
    Some(format!(
        "1 validation error detected: {}",
        at(value, location, clause)
    ))
}

fn key(pk: &str) -> Value {
    json!({ "pk": { "S": pk }, "sk": { "S": "b" } })
}

/// The member's clauses, `Value at '<location>'` with no value quoted.
fn member(locations: &[&str], clause: &str) -> Option<String> {
    let clauses: Vec<String> = locations
        .iter()
        .map(|l| format!("Value at '{l}' failed to satisfy constraint: {clause}"))
        .collect();
    Some(extenddb_core::error::validation_errors_detected(&clauses))
}

/// The rows of the order of the name checks (measured 2026-12-03): a name of
/// a bad length is answered ahead of the faults that follow it in each row,
/// and a 37-character `ClientRequestToken` ahead of the name. The four rows
/// of an action with no operation were measured on 2026-12-07: it comes
/// after a name over 1024 characters and ahead of the name of 2 characters
/// and of an action with two members, in any place of the list. The last
/// five rows were measured in the review of 2026-12-14: the token, 101 keys,
/// 26 write requests and a `Limit` of 0 on `Scan` and `Query` come ahead of
/// the table name of a table ARN.
fn order_rows() -> Vec<(&'static str, Value, Option<String>)> {
    let x65536 = "x".repeat(65536);
    let token = "t".repeat(37);
    let token_fault = member(
        &["ClientRequestToken"],
        "Member must have length less than or equal to 36",
    );
    let ab_put = one("ab", "transactItems.1.member.put.tableName", LEN3);
    let ab_key = one("ab", "requestItems", MAP_KEYS);
    let twi = |items: Value| json!({ "TransactItems": items });
    let bwi = |requests: Value| json!({ "RequestItems": { "ab": requests } });
    let put = |t: &str| json!({ "Put": { "TableName": t, "Item": key("a") } });
    let no_operation = one(
        "",
        "transactItems",
        "TransactWriteRequest should contain Delete or Put or Update or ConditionCheck",
    );
    let mut rows = vec![
        (
            "TransactWriteItems",
            twi(json!([{}, put("ab")])),
            no_operation.clone(),
        ),
        (
            "TransactWriteItems",
            twi(json!([put("ab"), {}])),
            no_operation.clone(),
        ),
        (
            "TransactWriteItems",
            twi(json!([{ "Put": { "TableName": "abc", "Item": key("a") },
                "Delete": { "TableName": "abc", "Key": key("a") } }, {}])),
            no_operation,
        ),
        (
            "TransactWriteItems",
            twi(json!([{}, put(&"a".repeat(1025))])),
            member(&["TransactItems.1.member.Put.TableName"], LEN1024),
        ),
        (
            "TransactWriteItems",
            twi(json!([{ "Put": { "TableName": "ab",
                "Item": { "pk": { "S": "a" }, x65536.as_str(): { "S": "v" } } } }])),
            ab_put.clone(),
        ),
        (
            "TransactWriteItems",
            twi(json!([{ "Update": { "TableName": "ab", "Key": key("a"),
                "UpdateExpression": "SET #n = :v", "ExpressionAttributeNames": { "#n": x65536 },
                "ExpressionAttributeValues": { ":v": { "S": "x" } } } }])),
            one("ab", "transactItems.1.member.update.tableName", LEN3),
        ),
        (
            "TransactWriteItems",
            twi(json!([{ "Put": { "TableName": "ab", "Item": key("a") },
                "Delete": { "TableName": "abc", "Key": key("a") } }])),
            ab_put,
        ),
        (
            "TransactWriteItems",
            json!({ "ClientRequestToken": token,
                "TransactItems": [{ "Put": { "TableName": "ab", "Item": key("a") } }] }),
            token_fault.clone(),
        ),
        (
            "TransactWriteItems",
            json!({ "ClientRequestToken": token, "TransactItems": [{
                "Put": { "TableName": "abc", "Item": key("a") },
                "Delete": { "TableName": "abc", "Key": key("a") } }] }),
            token_fault.clone(),
        ),
        (
            "BatchWriteItem",
            bwi(
                json!([{ "PutRequest": { "Item": { "pk": { "S": "a" }, x65536.as_str(): { "S": "v" } } } }]),
            ),
            ab_key.clone(),
        ),
        ("BatchWriteItem", bwi(json!([{}])), ab_key.clone()),
        (
            "BatchWriteItem",
            bwi(json!([{ "PutRequest": { "Item": { "pk": { "S": "a" }, "v": { "N": "x" } } } }])),
            ab_key,
        ),
        (
            "TransactWriteItems",
            json!({ "ClientRequestToken": token, "TransactItems": [put(ARN_AB)] }),
            token_fault,
        ),
        (
            "BatchGetItem",
            json!({ "RequestItems": { ARN_AB: { "Keys": (0..101)
                .map(|i| json!({ "pk": { "S": i.to_string() } })).collect::<Vec<_>>() } } }),
            member(
                &[&format!("RequestItems.{ARN_AB}.member.Keys")],
                "Member must have length less than or equal to 100",
            ),
        ),
        (
            "BatchWriteItem",
            json!({ "RequestItems": { ARN_AB: (0..26)
                .map(|i| json!({ "PutRequest": { "Item": { "pk": { "S": i.to_string() } } } }))
                .collect::<Vec<_>>() } }),
            Some(format!(
                "1 validation error detected: Value '{{{ARN_AB}=[{}]}}' at 'requestItems' \
                 failed to satisfy constraint: Map value must satisfy constraint: \
                 [Member must have length less than or equal to 25, \
                 Member must have length greater than or equal to 1]",
                ["WriteRequest"; 26].join(", ")
            )),
        ),
        (
            "Scan",
            json!({ "TableName": ARN_AB, "Limit": 0 }),
            Some(LIMIT_BELOW_ONE.to_owned()),
        ),
        (
            "Query",
            json!({ "TableName": ARN_AB, "Limit": 0, "KeyConditionExpression": "pk = :v",
                "ExpressionAttributeValues": { ":v": { "S": "a" } } }),
            Some(LIMIT_BELOW_ONE.to_owned()),
        ),
    ];
    rows.extend(read_order_rows());
    rows
}

/// `GetItem` and `BatchGetItem` answer a name of a bad length ahead of a
/// number the service cannot read, the expression mix, every projection
/// fault and a duplicate key, in any table (measured 2026-12-24).
fn read_order_rows() -> Vec<(&'static str, Value, Option<String>)> {
    let n256 = "n".repeat(256);
    let bad_number = json!({ "pk": { "N": "x" } });
    let ab = one("ab", "tableName", LEN3);
    let ab_key = one("ab", "requestItems", MAP_KEYS);
    let get = |fields: Value| {
        let mut body = json!({ "TableName": "ab", "Key": key("a") });
        body.as_object_mut()
            .expect("an object")
            .extend(fields.as_object().expect("an object").clone());
        body
    };
    let bgi = |items: Value| json!({ "RequestItems": items });
    let mut rows = vec![
        (
            "GetItem",
            get(json!({ "ProjectionExpression": "a,,b" })),
            ab.clone(),
        ),
        ("GetItem", get(json!({ "Key": bad_number })), ab.clone()),
        (
            "GetItem",
            get(json!({ "ExpressionAttributeNames": { "#a": "a" } })),
            ab.clone(),
        ),
        (
            "GetItem",
            get(json!({ "ProjectionExpression": "a", "AttributesToGet": ["a"] })),
            ab.clone(),
        ),
        (
            "GetItem",
            get(json!({ "ProjectionExpression": "#x" })),
            ab.clone(),
        ),
        (
            "GetItem",
            get(json!({ "ProjectionExpression": "a, a" })),
            ab.clone(),
        ),
        (
            "GetItem",
            get(json!({ "ProjectionExpression": "a", "ExpressionAttributeNames": { "#u": "u" } })),
            ab,
        ),
        (
            "GetItem",
            get(json!({ "TableName": n256, "Key": bad_number })),
            one(&n256, "tableName", LEN255),
        ),
        (
            "GetItem",
            get(json!({ "TableName": "", "ProjectionExpression": "a,,b" })),
            member(
                &["TableName"],
                "Member must have length greater than or equal to 1",
            ),
        ),
        (
            "GetItem",
            get(json!({ "TableName": "a".repeat(1025), "Key": bad_number })),
            member(&["TableName"], LEN1024),
        ),
        (
            "BatchGetItem",
            bgi(json!({ "ab": { "Keys": [bad_number] } })),
            ab_key.clone(),
        ),
        (
            "BatchGetItem",
            bgi(json!({ "ab": { "Keys": [key("a"), key("a")] } })),
            ab_key.clone(),
        ),
        (
            "BatchGetItem",
            bgi(json!({ "ab": { "Keys": [key("a")], "ProjectionExpression": "a,,b" } })),
            ab_key.clone(),
        ),
        (
            "BatchGetItem",
            bgi(
                json!({ "ab": { "Keys": [key("a")], "ProjectionExpression": "a",
                "AttributesToGet": ["a"] } }),
            ),
            ab_key.clone(),
        ),
        (
            "BatchGetItem",
            bgi(json!({ "ab": { "Keys": [key("a")], "ExpressionAttributeNames": { "#a": "a" } } })),
            ab_key.clone(),
        ),
        (
            "BatchGetItem",
            bgi(json!({ "okname": { "Keys": [bad_number] }, "ab": { "Keys": [key("a")] } })),
            ab_key.clone(),
        ),
        (
            "BatchGetItem",
            bgi(
                json!({ "okname": { "Keys": [key("a"), key("a")] }, "ab": { "Keys": [key("a")] } }),
            ),
            ab_key.clone(),
        ),
        (
            "BatchGetItem",
            bgi(json!({ n256.as_str(): { "Keys": [bad_number] } })),
            one(&n256, "requestItems", MAP_KEYS),
        ),
        (
            "BatchGetItem",
            bgi(json!({ ARN_AB: { "Keys": [bad_number] } })),
            one(ARN_AB, "requestItems", MAP_KEYS_ARN),
        ),
        (
            "BatchGetItem",
            bgi(json!({ "ab": { "Keys": [key("a")], "ProjectionExpression": "a, a" } })),
            ab_key.clone(),
        ),
        (
            "BatchGetItem",
            bgi(
                json!({ "okname": { "Keys": [key("a")], "ProjectionExpression": "a,,b" },
                "ab": { "Keys": [key("a")] } }),
            ),
            ab_key,
        ),
    ];
    rows.extend(read_fault_rows());
    rows.extend(member_form_rows());
    rows
}

/// A value fault found while the body is read comes after a name of a bad
/// length, and a `NULL` of false in another table too. An invalid Base64 `B`
/// text gets `SerializationException` ahead of the name (measured
/// 2026-12-24).
fn read_fault_rows() -> Vec<(&'static str, Value, Option<String>)> {
    let ab = one("ab", "tableName", LEN3);
    let ab_key = one("ab", "requestItems", MAP_KEYS);
    let null_false = json!({ "pk": { "NULL": false } });
    let two_types = json!({ "pk": { "S": "a", "N": "1" } });
    vec![
        (
            "GetItem",
            json!({ "TableName": "ab", "Key": key("a"), "ExpressionAttributeNames": {} }),
            ab.clone(),
        ),
        (
            "GetItem",
            json!({ "TableName": "ab", "Key": key("a"), "ProjectionExpression": "a",
                "ExpressionAttributeNames": { "a": "x" } }),
            ab.clone(),
        ),
        (
            "GetItem",
            json!({ "TableName": "ab", "Key": two_types }),
            ab.clone(),
        ),
        (
            "GetItem",
            json!({ "TableName": "ab", "Key": null_false }),
            ab,
        ),
        (
            "BatchGetItem",
            json!({ "RequestItems": { "ab": { "Keys": [key("a")], "ExpressionAttributeNames": {} } } }),
            ab_key.clone(),
        ),
        (
            "BatchGetItem",
            json!({ "RequestItems": { "okname": { "Keys": [null_false] },
                "ab": { "Keys": [key("a")] } } }),
            ab_key,
        ),
        (
            "GetItem",
            json!({ "TableName": "ab", "Key": { "pk": { "B": "!!!" } } }),
            None,
        ),
        (
            "BatchGetItem",
            json!({ "RequestItems": { "ab": { "Keys": [{ "pk": { "B": "!!!" } }] } } }),
            None,
        ),
    ]
}

/// The `TableName` member's bounds and an empty `AttributesToGet` are listed
/// together ahead of every other fault but a `SerializationException`, and
/// beside a value with no type or two types they get the quoted form. A fault
/// that quotes the phrase `validation error detected` from the request does
/// not stop the name (measured in us-east-1 on 2026-12-30, each twice).
fn member_form_rows() -> Vec<(&'static str, Value, Option<String>)> {
    let len1 = "Member must have length greater than or equal to 1";
    let long = "a".repeat(1025);
    let two_types = json!({ "pk": { "S": "a", "N": "1" } });
    let null_false = json!({ "pk": { "NULL": false } });
    let ab = one("ab", "tableName", LEN3);
    let get = |name: &str, key: Value, extra: Value| {
        let mut body = json!({ "TableName": name, "Key": key });
        body.as_object_mut()
            .expect("an object")
            .extend(extra.as_object().expect("an object").clone());
        ("GetItem", body)
    };
    let batch = |name: &str, keys: Value, extra: Value| {
        let mut entry = json!({ "Keys": keys });
        entry
            .as_object_mut()
            .expect("an object")
            .extend(extra.as_object().expect("an object").clone());
        ("BatchGetItem", json!({ "RequestItems": { name: entry } }))
    };
    let atg = json!({ "AttributesToGet": [] });
    let atg_clause = format!("Value at 'AttributesToGet' failed to satisfy constraint: {len1}");
    let quoted_atg =
        format!("Value '[]' at 'attributesToGet' failed to satisfy constraint: {len1}");
    let list = |clauses: &[&str]| {
        Some(extenddb_core::error::validation_errors_detected(
            &clauses.iter().map(|c| (*c).to_owned()).collect::<Vec<_>>(),
        ))
    };
    let name_member =
        |clause: &str| format!("Value at 'TableName' failed to satisfy constraint: {clause}");
    let empty_name = [
        at("", "tableName", LEN3),
        at(
            "",
            "tableName",
            "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+",
        ),
    ];
    let long_quoted = at(&long, "tableName", LEN1024);
    let batch_atg = |t: &str| {
        format!(
            "Value at 'RequestItems.{t}.member.AttributesToGet' failed to satisfy constraint: {len1}"
        )
    };
    let batch_quoted_atg = |t: &str| {
        format!(
            "Value '[]' at 'requestItems.{t}.member.attributesToGet' failed to satisfy constraint: {len1}"
        )
    };
    let map_member = |t: &str| at(t, "requestItems", MAP_KEYS_MEMBER);
    // 120 keys in two tables go over the total: the name still comes first.
    let many = |n: usize| -> Vec<Value> {
        (0..n)
            .map(|i| json!({ "pk": { "S": i.to_string() } }))
            .collect()
    };
    let mut over_total_keys = many(59);
    over_total_keys.push(json!({ "pk": { "NULL": false } }));
    let over_total = (
        "BatchGetItem",
        json!({ "RequestItems": { "ab": { "Keys": over_total_keys }, "okname": { "Keys": many(60) } } }),
    );
    let rows: Vec<((&'static str, Value), Option<String>)> = vec![
        (over_total, one("ab", "requestItems", MAP_KEYS)),
        (
            get("ab", json!({"pk": {"S": "a"}}), atg.clone()),
            list(&[&atg_clause]),
        ),
        (
            get("okname", json!({"pk": {"S": "a"}}), atg.clone()),
            list(&[&atg_clause]),
        ),
        (
            get(
                "ab",
                json!({"pk": {"S": "a"}}),
                json!({ "AttributesToGet": [], "ProjectionExpression": "a,,b" }),
            ),
            list(&[&atg_clause]),
        ),
        (
            get("", json!({"pk": {"S": "a"}}), atg.clone()),
            list(&[&atg_clause, &name_member(len1)]),
        ),
        (
            get(&long, json!({"pk": {"S": "a"}}), atg.clone()),
            list(&[&atg_clause, &name_member(LEN1024)]),
        ),
        (
            get("", null_false.clone(), atg.clone()),
            list(&[&atg_clause, &name_member(len1)]),
        ),
        (
            get("ab", two_types.clone(), atg.clone()),
            list(&[&at("ab", "tableName", LEN3), &quoted_atg]),
        ),
        (
            get("okname", two_types.clone(), atg.clone()),
            list(&[&quoted_atg]),
        ),
        (
            get("", two_types.clone(), atg),
            list(&[&empty_name[0], &empty_name[1], &quoted_atg]),
        ),
        (
            get("", json!({"pk": {}}), json!({})),
            list(&[&empty_name[0], &empty_name[1]]),
        ),
        (
            get("", json!({"pk": {"M": {"a": {}}}}), json!({})),
            list(&[&empty_name[0], &empty_name[1]]),
        ),
        (
            get("", two_types.clone(), json!({})),
            list(&[&empty_name[0], &empty_name[1]]),
        ),
        (
            get(&long, json!({"pk": {}}), json!({})),
            list(&[&long_quoted]),
        ),
        (
            get(&long, two_types.clone(), json!({})),
            list(&[&long_quoted]),
        ),
        (
            get(
                "ab",
                json!({"pk": {"SS": ["validation error detected", "validation error detected"]}}),
                json!({}),
            ),
            ab.clone(),
        ),
        (
            get(
                "ab",
                json!({"pk": {"S": "a"}}),
                json!({ "ProjectionExpression": "#a", "ExpressionAttributeNames": { "validation error detected": "x", "#a": "a" } }),
            ),
            ab,
        ),
        (
            batch(
                "ab",
                json!([{"pk": {"S": "a"}}]),
                json!({ "AttributesToGet": [] }),
            ),
            list(&[&batch_atg("ab")]),
        ),
        (
            batch(
                "okname",
                json!([{"pk": {"S": "a"}}]),
                json!({ "AttributesToGet": [] }),
            ),
            list(&[&batch_atg("okname")]),
        ),
        (
            batch(
                "",
                json!([{"pk": {"S": "a"}}]),
                json!({ "AttributesToGet": [] }),
            ),
            list(&[
                &format!("Value at 'RequestItems.' failed to satisfy constraint: {len1}"),
                &batch_atg(""),
            ]),
        ),
        (
            batch("", json!([null_false.clone()]), json!({})),
            list(&[&format!(
                "Value at 'RequestItems.' failed to satisfy constraint: {len1}"
            )]),
        ),
        (
            batch(
                "",
                json!([{"pk": {"S": "a"}}, {"pk": {"S": "a"}}]),
                json!({}),
            ),
            list(&[&format!(
                "Value at 'RequestItems.' failed to satisfy constraint: {len1}"
            )]),
        ),
        (
            batch("", json!([{"pk": {"S": "a"}}]), json!({})),
            list(&[&format!(
                "Value at 'RequestItems.' failed to satisfy constraint: {len1}"
            )]),
        ),
        (
            batch("", json!([two_types.clone()]), json!({})),
            one("", "requestItems", MAP_KEYS_MEMBER),
        ),
        (
            batch("", json!([{"pk": {}}]), json!({})),
            one("", "requestItems", MAP_KEYS_MEMBER),
        ),
        (
            batch(&long, json!([two_types.clone()]), json!({})),
            one(&long, "requestItems", MAP_KEYS_MEMBER),
        ),
        (
            batch("", json!([two_types]), json!({ "AttributesToGet": [] })),
            list(&[&map_member(""), &batch_quoted_atg("")]),
        ),
        (
            batch(
                "okname",
                json!([null_false]),
                json!({ "AttributesToGet": [] }),
            ),
            list(&[&batch_atg("okname")]),
        ),
    ];
    rows.into_iter()
        .map(|((op, body), expected)| (op, body, expected))
        .collect()
}

/// `None` stands for `SerializationException`: the service answers a member
/// of the wrong type ahead of the name, with a message ExtendDB does not
/// match.
fn rows() -> Vec<(&'static str, Value, Option<String>)> {
    let n256 = "n".repeat(256);
    let k256 = "k".repeat(256);
    let (a1024, a1025, b1025) = ("a".repeat(1024), "a".repeat(1025), "b".repeat(1025));
    let put = |t: &str, pk: &str| json!({ "Put": { "TableName": t, "Item": key(pk) } });
    let del = |t: &str, pk: &str| json!({ "Delete": { "TableName": t, "Key": key(pk) } });
    let a_key = json!({ "pk": { "S": "a" } });
    let keys = || json!({ "Keys": [{ "pk": { "S": "a" } }] });
    let write = || json!([{ "PutRequest": { "Item": { "pk": { "S": "a" } } } }]);
    let bgi_a = format!("RequestItems.{a1025}");
    let bgi_b = format!("RequestItems.{b1025}");
    // 85 U+1F600: 340 bytes and 85 characters.
    let arn_e85 = format!(
        "arn:aws:dynamodb:us-east-1:123456789012:table/{}",
        "\u{1F600}".repeat(85)
    );
    let mut rows = vec![
        (
            "GetItem",
            json!({ "TableName": a1025, "Key": a_key }),
            member(&["TableName"], LEN1024),
        ),
        (
            "GetItem",
            json!({ "TableName": a1024, "Key": a_key }),
            one(&a1024, "tableName", LEN255),
        ),
        (
            "GetItem",
            json!({ "TableName": "", "Key": a_key }),
            member(
                &["TableName"],
                "Member must have length greater than or equal to 1",
            ),
        ),
        (
            "PutItem",
            json!({ "TableName": a1025, "Item": a_key }),
            member(&["TableName"], LEN1024),
        ),
        (
            "BatchGetItem",
            json!({ "RequestItems": { b1025.as_str(): keys(), a1025.as_str(): keys() } }),
            member(&[&bgi_a, &bgi_b], LEN1024),
        ),
        (
            "BatchGetItem",
            json!({ "RequestItems": { "ab": keys(), a1025.as_str(): keys() } }),
            member(&[&bgi_a], LEN1024),
        ),
        (
            "BatchGetItem",
            json!({ "RequestItems": { "zz": keys(), "ab": keys() } }),
            one("ab", "requestItems", MAP_KEYS),
        ),
        (
            "BatchWriteItem",
            json!({ "RequestItems": { "ab": write(), a1025.as_str(): write() } }),
            one(&a1025, "requestItems", MAP_KEYS_MEMBER),
        ),
        (
            "TransactWriteItems",
            json!({ "TransactItems": [put("ab", "a"), del(&a1025, "b")] }),
            member(&["TransactItems.1.member.Delete.TableName"], LEN1024),
        ),
        (
            "TransactWriteItems",
            json!({ "TransactItems": [put(&a1025, "a"), del(&b1025, "b")] }),
            member(
                &[
                    "TransactItems.0.member.Put.TableName",
                    "TransactItems.1.member.Delete.TableName",
                ],
                LEN1024,
            ),
        ),
        (
            "TransactWriteItems",
            json!({ "TransactItems": [put(&a1024, "a")] }),
            one(&a1024, "transactItems.1.member.put.tableName", LEN255),
        ),
    ];
    rows.extend(order_rows());
    rows.extend(vec![
        (
            "GetItem",
            json!({ "TableName": "ab", "Key": { "pk": { "S": "a" } } }),
            one("ab", "tableName", LEN3),
        ),
        // A table ARN, which counts its table name in UTF-8 bytes (measured
        // 2026-11-20 and in the review of 2026-12-14).
        (
            "TransactWriteItems",
            json!({ "TransactItems": [put(ARN_AB, "a")] }),
            one(ARN_AB, "transactItems.1.member.put.tableName", ARN_LEN3),
        ),
        (
            "TransactWriteItems",
            json!({ "TransactItems": [del(&arn_e85, "a")] }),
            one(&arn_e85, "transactItems.1.member.delete.tableName", ARN_LEN255),
        ),
        (
            "BatchGetItem",
            json!({ "RequestItems": { ARN_AB: keys() } }),
            one(ARN_AB, "requestItems", MAP_KEYS_ARN),
        ),
        (
            "BatchWriteItem",
            json!({ "RequestItems": { arn_e85.as_str(): write() } }),
            one(&arn_e85, "requestItems", MAP_KEYS_ARN),
        ),
        (
            "Scan",
            json!({ "TableName": arn_e85 }),
            one(&arn_e85, "tableName", ARN_LEN255),
        ),
        (
            "Query",
            json!({ "TableName": ARN_AB, "KeyConditionExpression": "pk = :v",
                "ExpressionAttributeValues": { ":v": { "S": "a" } } }),
            one(ARN_AB, "tableName", ARN_LEN3),
        ),
        (
            "BatchGetItem",
            json!({ "RequestItems": { k256.as_str(): { "ConsistentRead": true,
                "ExpressionAttributeNames": { "#p": "pk" }, "Keys": [{ "pk": { "S": "a" } }],
                "ProjectionExpression": "#p" } } }),
            one(&k256, "requestItems", MAP_KEYS),
        ),
        (
            "BatchWriteItem",
            json!({ "RequestItems": { "ab": [{ "PutRequest": { "Item": { "pk": { "S": "a" } } } }] } }),
            one("ab", "requestItems", MAP_KEYS),
        ),
        (
            "TransactWriteItems",
            json!({ "TransactItems": [put("ab", "a"),
                { "Delete": { "TableName": n256, "Key": key("c") } }] }),
            Some(format!(
                "2 validation errors detected: {}; {}",
                at("ab", "transactItems.1.member.put.tableName", LEN3),
                at(&n256, "transactItems.2.member.delete.tableName", LEN255)
            )),
        ),
        ("GetItem", json!({ "TableName": "ab", "Key": "x" }), None),
        (
            "BatchGetItem",
            json!({ "RequestItems": { "ab": { "Keys": "x" } } }),
            None,
        ),
        (
            "BatchWriteItem",
            json!({ "RequestItems": { "ab": "x" } }),
            None,
        ),
        (
            "TransactWriteItems",
            json!({ "TransactItems": [{ "Put": { "TableName": "ab", "Item": "x" } }] }),
            None,
        ),
    ]);
    rows
}

#[test]
fn a_name_of_a_bad_length_is_refused_before_the_lookup() {
    block_on(async {
        let ctx = context(None).await;
        for (op, body, expected) in rows() {
            let row = format!("{op} {body}");
            match (crate::dispatch(op, body, &ctx, "").await, expected) {
                (Err(DynamoDbError::ValidationException(m)), Some(want)) => {
                    assert_eq!(m, want, "{row}");
                }
                (Err(DynamoDbError::SerializationException(_)), None) => {}
                (Err(other), _) => panic!("{row}: {other:?}"),
                (Ok(_), _) => panic!("{row}: answered without an error"),
            }
        }
    });
}

/// A deployment whose `[limits]` bounds are 1 and 1100 characters creates the
/// tables `ab` and ones of 256 and 1025 characters, and each operation accepts
/// them.
#[test]
fn the_deployment_bounds_decide_which_lengths_are_refused() {
    block_on(async {
        let config = SqliteConfig {
            path: ":memory:".to_owned(),
            pool_size: 1,
        };
        let mut options = ServerComponentsOptions::default();
        options.release = "test";
        let components =
            (extenddb_storage_sqlite::backend().server_components)(&config, "us-east-1", options)
                .await
                .unwrap_or_else(|e| panic!("server components: {e:?}"));
        let account_id = components.catalog_store.default_account_id().await;
        let account_id = account_id.unwrap().expect("the bootstrapped account");
        components
            .catalog_store
            .set_setting("control_plane_delay_seconds", "0")
            .await
            .unwrap();
        let ctx = OperationContext {
            storage: components.engine,
            limits: Arc::new(LimitsConfig {
                min_table_name_length: 1,
                max_table_name_length: 1100,
                ..LimitsConfig::default()
            }),
            account_id: Arc::from(account_id),
            ..context(None).await
        };
        let (n256, n1025) = ("n".repeat(256), "n".repeat(1025));
        let item = json!({ "pk": { "S": "a" } });
        for name in ["ab", n256.as_str(), n1025.as_str()] {
            for (op, body) in [
                (
                    "CreateTable",
                    json!({ "TableName": name, "BillingMode": "PAY_PER_REQUEST",
                        "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }],
                        "AttributeDefinitions": [{ "AttributeName": "pk", "AttributeType": "S" }] }),
                ),
                ("GetItem", json!({ "TableName": name, "Key": item })),
                (
                    "BatchGetItem",
                    json!({ "RequestItems": { name: { "Keys": [item] } } }),
                ),
                (
                    "BatchWriteItem",
                    json!({ "RequestItems": { name: [{ "PutRequest": { "Item": item } }] } }),
                ),
                (
                    "TransactWriteItems",
                    json!({ "TransactItems": [{ "Put": { "TableName": name, "Item": item } }] }),
                ),
            ] {
                if let Err(e) = crate::dispatch(op, body, &ctx, "").await {
                    panic!("{op} {name}: {e:?}");
                }
            }
        }
    });
}

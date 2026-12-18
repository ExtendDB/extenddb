// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the form of a member that its token fingerprint hashes.

use super::super::compute_fingerprint;
use super::super::tests::{NO_RCC, NO_RICM, fp};
use super::*;

/// A `Put` of the item `{pk: "k"}` on table `t`, with `extra` members
/// added or replaced.
fn put(extra: Value) -> Value {
    member(
        "Put",
        serde_json::json!({"TableName": "t", "Item": {"pk": {"S": "k"}}}),
        extra,
    )
}

/// An `Update` of the key `{pk: "k"}` on table `t` by `expression`.
fn update(expression: &str, extra: Value) -> Value {
    let base = serde_json::json!({
        "TableName": "t", "Key": {"pk": {"S": "k"}}, "UpdateExpression": expression
    });
    member("Update", base, extra)
}

fn member(action: &str, mut base: Value, extra: Value) -> Value {
    if let (Value::Object(base), Value::Object(extra)) = (&mut base, extra) {
        base.extend(extra);
    }
    serde_json::json!({ "TransactItems": [{ action: base }] })
}

/// The pairs measured against the service on 2026-12-17, two sends each:
/// `true` where the service replays the second request under the first
/// one's token, `false` where it answers
/// `IdempotentParameterMismatchException`. The `INSERT` and `UPDATE` rows
/// hold the member an `ExecuteTransaction` statement is translated into.
#[test]
#[allow(clippy::too_many_lines)]
fn fingerprint_hashes_the_meaning_of_each_member() {
    use serde_json::json;
    let item = |a: Value| json!({"Item": {"pk": {"S": "k"}, "a": a}});
    let x = json!({":v": {"S": "x"}});
    let xy = json!({":v": {"S": "x"}, ":w": {"S": "y"}});
    let one = json!({":v": {"N": "1"}});
    let list = json!({":v": {"L": [{"N": "1"}]}});
    let cond = |condition: &str| put(json!({ "ConditionExpression": condition }));
    let cond_v = |condition: &str, values: &Value| {
        put(json!({"ConditionExpression": condition, "ExpressionAttributeValues": values}))
    };
    let ne = |name: &str| format!("attribute_not_exists({name})");
    let (ne_a, ne_b, ne_c, ne_d) = (ne("a"), ne("b"), ne("c"), ne("d"));
    let rows = [
        (
            "number spelling",
            put(item(json!({"N": "1"}))),
            put(item(json!({"N": "1.0"}))),
            true,
        ),
        (
            "number exponent",
            put(item(json!({"N": "1"}))),
            put(item(json!({"N": "1e0"}))),
            true,
        ),
        (
            "numbers in a map and a list",
            put(item(
                json!({"L": [{"N": "1.0"}, {"M": {"x": {"N": "1.0"}}}]}),
            )),
            put(item(json!({"L": [{"N": "1"}, {"M": {"x": {"N": "1"}}}]}))),
            true,
        ),
        (
            "string set order",
            put(item(json!({"SS": ["x", "y"]}))),
            put(item(json!({"SS": ["y", "x"]}))),
            true,
        ),
        (
            "number set order",
            put(item(json!({"NS": ["1", "2"]}))),
            put(item(json!({"NS": ["2", "1"]}))),
            true,
        ),
        (
            "binary set order",
            put(item(json!({"BS": ["YQ==", "Yg=="]}))),
            put(item(json!({"BS": ["Yg==", "YQ=="]}))),
            true,
        ),
        (
            "another set member",
            put(item(json!({"SS": ["x", "y"]}))),
            put(item(json!({"SS": ["x", "z"]}))),
            false,
        ),
        (
            "another value",
            put(item(json!({"N": "1"}))),
            put(item(json!({"N": "2"}))),
            false,
        ),
        (
            "NONE",
            put(json!({})),
            put(json!({"ReturnValuesOnConditionCheckFailure": "NONE"})),
            true,
        ),
        (
            "ALL_OLD",
            put(json!({})),
            put(json!({"ReturnValuesOnConditionCheckFailure": "ALL_OLD"})),
            false,
        ),
        (
            "names with no expression",
            put(json!({})),
            put(json!({"ExpressionAttributeNames": {"#x": "a"}})),
            true,
        ),
        (
            "values with no expression",
            put(json!({})),
            put(json!({"ExpressionAttributeValues": x})),
            true,
        ),
        (
            "a binary value without its padding",
            put(item(json!({"B": "YQ=="}))),
            put(item(json!({"B": "YQ"}))),
            true,
        ),
        (
            "a name alias",
            put(json!({"ConditionExpression": "attribute_not_exists(pk)"})),
            put(
                json!({"ConditionExpression": "attribute_not_exists(#k)", "ExpressionAttributeNames": {"#k": "pk"}}),
            ),
            true,
        ),
        (
            "an alias of another attribute",
            put(json!({"ConditionExpression": "attribute_not_exists(pk)"})),
            put(
                json!({"ConditionExpression": "attribute_not_exists(#k)", "ExpressionAttributeNames": {"#k": "a"}}),
            ),
            false,
        ),
        (
            "spacing and parentheses",
            put(json!({"ConditionExpression": "attribute_not_exists(pk)"})),
            put(json!({"ConditionExpression": " ( attribute_not_exists( pk ) )"})),
            true,
        ),
        (
            "an INSERT statement",
            put(
                json!({"ConditionExpression": "attribute_not_exists(#n0)", "ExpressionAttributeNames": {"#n0": "pk"}}),
            ),
            put(json!({"ConditionExpression": "attribute_not_exists(pk)"})),
            true,
        ),
        (
            "an INSERT statement without its condition",
            put(
                json!({"ConditionExpression": "attribute_not_exists(#n0)", "ExpressionAttributeNames": {"#n0": "pk"}}),
            ),
            put(json!({})),
            false,
        ),
        (
            "terms in another order",
            put(
                json!({"ConditionExpression": "attribute_not_exists(pk) AND attribute_not_exists(a)"}),
            ),
            put(
                json!({"ConditionExpression": "attribute_not_exists(a) AND attribute_not_exists(pk)"}),
            ),
            false,
        ),
        (
            "IN operands in another order",
            put(json!({"ConditionExpression": "a IN (:v, :w)", "ExpressionAttributeValues": xy})),
            put(json!({"ConditionExpression": "a IN (:w, :v)", "ExpressionAttributeValues": xy})),
            false,
        ),
        (
            "renamed placeholders",
            update(
                "SET #x = :v",
                json!({"ExpressionAttributeNames": {"#x": "a"}, "ExpressionAttributeValues": x}),
            ),
            update(
                "SET #y = :w",
                json!({"ExpressionAttributeNames": {"#y": "a"}, "ExpressionAttributeValues": {":w": {"S": "x"}}}),
            ),
            true,
        ),
        (
            "keyword case",
            update("SET a = :v", json!({"ExpressionAttributeValues": x})),
            update("set a=:v", json!({"ExpressionAttributeValues": x})),
            true,
        ),
        (
            "actions in another order",
            update(
                "SET a = :v, b = :w REMOVE c",
                json!({"ExpressionAttributeValues": xy}),
            ),
            update(
                "REMOVE c SET b = :w, a = :v",
                json!({"ExpressionAttributeValues": xy}),
            ),
            true,
        ),
        (
            "one value under two placeholders",
            update(
                "SET a = :v, b = :v",
                json!({"ExpressionAttributeValues": x}),
            ),
            update(
                "SET a = :v, b = :w",
                json!({"ExpressionAttributeValues": {":v": {"S": "x"}, ":w": {"S": "x"}}}),
            ),
            true,
        ),
        (
            "another value under a renamed placeholder",
            update("SET a = :v", json!({"ExpressionAttributeValues": x})),
            update(
                "SET a = :w",
                json!({"ExpressionAttributeValues": {":w": {"S": "y"}}}),
            ),
            false,
        ),
        (
            "an UPDATE statement",
            update(
                "SET #n0 = #n1 + :v0",
                json!({
                    "ConditionExpression": "attribute_exists(#n2)",
                    "ExpressionAttributeNames": {"#n0": "n", "#n1": "n", "#n2": "pk"},
                    "ExpressionAttributeValues": {":v0": {"N": "1.0"}}
                }),
            ),
            update(
                "SET n = n + :v",
                json!({
                    "ConditionExpression": "attribute_exists(pk)",
                    "ExpressionAttributeValues": {":v": {"N": "1"}}
                }),
            ),
            true,
        ),
        (
            "operands of + in another order",
            update("SET n = n + :v", json!({"ExpressionAttributeValues": one})),
            update("SET n = :v + n", json!({"ExpressionAttributeValues": one})),
            false,
        ),
        (
            "- in place of +",
            update("SET n = n - :v", json!({"ExpressionAttributeValues": one})),
            update("SET n = n + :v", json!({"ExpressionAttributeValues": one})),
            false,
        ),
        (
            "function arguments in another order",
            update(
                "SET l = list_append(l, :v)",
                json!({"ExpressionAttributeValues": list}),
            ),
            update(
                "SET l = list_append(:v, l)",
                json!({"ExpressionAttributeValues": list}),
            ),
            false,
        ),
        (
            "a list index and a map key 0",
            cond("attribute_not_exists(a[0])"),
            put(
                json!({"ConditionExpression": "attribute_not_exists(a.#z)", "ExpressionAttributeNames": {"#z": "0"}}),
            ),
            false,
        ),
        (
            "NOT left out",
            cond("NOT attribute_exists(a)"),
            cond("attribute_exists(a)"),
            false,
        ),
        (
            "< in place of <=",
            cond_v("attribute_not_exists(n) OR n <= :v", &one),
            cond_v("attribute_not_exists(n) OR n < :v", &one),
            false,
        ),
        (
            "BETWEEN bounds in another order",
            cond("attribute_not_exists(n) OR n BETWEEN lo AND hi"),
            cond("attribute_not_exists(n) OR n BETWEEN hi AND lo"),
            false,
        ),
        (
            "an AND chain, the last terms in parentheses",
            cond(&format!("{ne_a} AND {ne_b} AND {ne_c}")),
            cond(&format!("{ne_a} AND ({ne_b} AND {ne_c})")),
            true,
        ),
        (
            "an AND chain of four, nested from the right in parentheses",
            cond(&format!("{ne_a} AND {ne_b} AND {ne_c} AND {ne_d}")),
            cond(&format!("{ne_a} AND ({ne_b} AND ({ne_c} AND {ne_d}))")),
            true,
        ),
        (
            "an AND chain, the first terms in parentheses",
            cond(&format!("{ne_a} AND {ne_b} AND {ne_c}")),
            cond(&format!("({ne_a} AND {ne_b}) AND {ne_c}")),
            false,
        ),
        (
            "an AND chain of four in two groups",
            cond(&format!("{ne_a} AND {ne_b} AND {ne_c} AND {ne_d}")),
            cond(&format!("({ne_a} AND {ne_b}) AND ({ne_c} AND {ne_d})")),
            false,
        ),
        (
            "an OR chain, the last terms in parentheses",
            cond(&format!("{ne_a} OR {ne_b} OR {ne_c}")),
            cond(&format!("{ne_a} OR ({ne_b} OR {ne_c})")),
            true,
        ),
        (
            "an OR chain of four in two groups",
            cond(&format!("{ne_a} OR {ne_b} OR {ne_c} OR {ne_d}")),
            cond(&format!("({ne_a} OR {ne_b}) OR ({ne_c} OR {ne_d})")),
            false,
        ),
        (
            "AND ahead of OR, in parentheses",
            cond(&format!("{ne_a} OR {ne_b} AND {ne_c}")),
            cond(&format!("{ne_a} OR ({ne_b} AND {ne_c})")),
            true,
        ),
        (
            "one term in parentheses",
            cond(&format!("{ne_a} AND {ne_b}")),
            cond(&format!("({ne_a}) AND {ne_b}")),
            true,
        ),
    ];
    for (id, first, second, same) in rows {
        assert_eq!(fp(&first, "tok-1") == fp(&second, "tok-1"), same, "{id}");
    }
}

/// A member whose expression does not parse keeps its maps, so two such
/// members with other values do not share a fingerprint. Validation
/// refuses the member before its token is looked up.
#[test]
fn a_member_whose_expression_does_not_parse_keeps_its_maps() {
    let member = |value: &str| {
        put(serde_json::json!({
            "ConditionExpression": "attribute_not_exists(",
            "ExpressionAttributeValues": {":v": {"S": value}}
        }))
    };
    assert_ne!(fp(&member("x"), "tok-1"), fp(&member("y"), "tok-1"));
}

/// An AND chain and an OR chain of 100,000 terms, which a
/// `max_expression_tokens` above the default lets through, nest 100,000
/// levels from the right. Each is written and taken apart in a loop, so
/// it fits a test thread's stack.
#[test]
fn a_long_chain_is_written_in_a_loop() {
    let limits = LimitsConfig {
        max_expression_tokens: 1_000_000,
        ..LimitsConfig::default()
    };
    for op in [" AND ", " OR "] {
        let condition = vec!["a = b"; 100_000].join(op);
        let body = put(serde_json::json!({ "ConditionExpression": condition }));
        let long = compute_fingerprint(&body, "tok-1", NO_RCC, NO_RICM, &limits);
        assert_ne!(long, fp(&put(serde_json::json!({})), "tok-1"), "{op}");
    }
}

/// Each use of a value adds its digest to the text, not the value: 525
/// uses of a 2,000,000-byte value write about 50 KB, where writing the
/// value at each use wrote about 1.05 GB.
#[test]
fn a_value_used_many_times_is_written_as_its_digest() {
    let expression = (0..525)
        .map(|i| format!("a{i}=:v"))
        .collect::<Vec<_>>()
        .join(",");
    assert_eq!(expression.len() + "SET ".len(), 4093);
    let mut member = serde_json::json!({
        "TableName": "t",
        "Key": {"pk": {"S": "k"}},
        "UpdateExpression": format!("SET {expression}"),
        "ExpressionAttributeValues": {":v": {"S": "x".repeat(2_000_000)}}
    });
    let Value::Object(member) = &mut member else {
        unreachable!("an object")
    };
    canonical_member(member, &LimitsConfig::default());
    let written = serde_json::to_string(member).unwrap().len();
    assert!(written < 525 * 100, "{written} bytes");
}

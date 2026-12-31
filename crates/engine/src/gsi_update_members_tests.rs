// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The member constraints of `UpdateTable`'s throughput and index updates.
//! Every expected message was measured against Amazon DynamoDB in us-east-1
//! on 2026-12-17, twice per request, on a table name that does not exist.

use std::sync::Arc;

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::UpdateTableInput;
use extenddb_storage_sqlite::SqliteEngine;
use serde_json::{Value, json};

use super::refuse_member_faults;
use crate::OperationContext;
use crate::update_table::handle_update_table;

const AT_LEAST_ONE: &str = "Member must have value greater than or equal to 1";
const SHORT: &str = "Member must have length greater than or equal to 3";
const LONG: &str = "Member must have length less than or equal to 255";
const PATTERN: &str = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";

fn pt(read: i64, write: i64) -> Value {
    json!({ "ReadCapacityUnits": read, "WriteCapacityUnits": write })
}

/// An index `Update` of `name` carrying `throughput`.
fn update(name: &str, throughput: Value) -> Value {
    json!({ "Update": { "IndexName": name, "ProvisionedThroughput": throughput } })
}

fn delete(name: &str) -> Value {
    json!({ "Delete": { "IndexName": name } })
}

/// A `Create` of `name` keyed on `key_count` HASH elements `k0`, `k1`, ...
fn create(name: &str, key_count: usize) -> Value {
    let keys: Vec<Value> = (0..key_count)
        .map(|i| json!({ "AttributeName": format!("k{i}"), "KeyType": "HASH" }))
        .collect();
    json!({ "Create": {
        "IndexName": name,
        "KeySchema": keys,
        "Projection": { "ProjectionType": "ALL" },
    }})
}

fn definitions(count: usize) -> Value {
    (0..count)
        .map(|i| json!({ "AttributeName": format!("k{i}"), "AttributeType": "S" }))
        .collect()
}

/// A request to the missing table `edbv-missing` with `updates` and the
/// members of `extra`.
fn request(updates: Value, extra: Value) -> Value {
    let mut body = json!({ "TableName": "edbv-missing", "GlobalSecondaryIndexUpdates": updates });
    for (key, value) in extra.as_object().expect("an object") {
        body[key] = value.clone();
    }
    body
}

/// One clause.
fn clause(value: &str, path: &str, constraint: &str) -> String {
    format!("Value '{value}' at '{path}' failed to satisfy constraint: {constraint}")
}

/// The two clauses of a `ProvisionedThroughput` of 0 and 0 at `prefix`.
fn both_zero(prefix: &str) -> [String; 2] {
    [
        clause("0", &format!("{prefix}.writeCapacityUnits"), AT_LEAST_ONE),
        clause("0", &format!("{prefix}.readCapacityUnits"), AT_LEAST_ONE),
    ]
}

/// The path to element `position`'s (1-based) `action` member `member`.
fn at(position: usize, action: &str, member: &str) -> String {
    format!("globalSecondaryIndexUpdates.{position}.member.{action}.{member}")
}

fn update_pt(position: usize) -> String {
    at(position, "update", "provisionedThroughput")
}

/// The service's envelope around `clauses`.
fn detected(clauses: &[String]) -> String {
    let n = clauses.len();
    format!(
        "{n} validation error{} detected: {}",
        if n == 1 { "" } else { "s" },
        clauses.join("; ")
    )
}

fn message(result: Result<(), DynamoDbError>) -> String {
    match result.expect_err("refused") {
        DynamoDbError::ValidationException(m) => m,
        other => panic!("{other:?}"),
    }
}

fn faults_of(body: Value) -> Result<(), DynamoDbError> {
    let input: UpdateTableInput = serde_json::from_value(body).expect("a request");
    refuse_member_faults(&input)
}

/// The figures of an index Update below 1, write first, at the element's
/// position.
#[test]
fn an_index_update_throughput_below_one_names_each_figure() {
    let zero = both_zero(&update_pt(1));
    let rows: [(Value, Vec<String>); 4] = [
        (pt(0, 0), zero.to_vec()),
        (
            pt(0, 5),
            vec![clause(
                "0",
                &format!("{}.readCapacityUnits", update_pt(1)),
                AT_LEAST_ONE,
            )],
        ),
        (
            pt(-1, 0),
            vec![
                clause(
                    "0",
                    &format!("{}.writeCapacityUnits", update_pt(1)),
                    AT_LEAST_ONE,
                ),
                clause(
                    "-1",
                    &format!("{}.readCapacityUnits", update_pt(1)),
                    AT_LEAST_ONE,
                ),
            ],
        ),
        (
            pt(5, -3),
            vec![clause(
                "-3",
                &format!("{}.writeCapacityUnits", update_pt(1)),
                AT_LEAST_ONE,
            )],
        ),
    ];
    for (throughput, clauses) in rows {
        let body = request(json!([update("g2x", throughput.clone())]), json!({}));
        assert_eq!(message(faults_of(body)), detected(&clauses), "{throughput}");
    }
    let body = request(json!([update("g2x", pt(1, 1))]), json!({}));
    faults_of(body).expect("1 and 1 pass");
}

/// The clauses of every member in one message: the table's throughput, then
/// each element in order, in an element the Create name, the Update name,
/// the Update throughput, then the Delete name.
#[test]
fn the_member_clauses_of_every_element_answer_together() {
    let zero1 = both_zero(&update_pt(1));
    let zero2 = both_zero(&update_pt(2));
    let short =
        |position, action, name: &str| clause(name, &at(position, action, "indexName"), SHORT);
    let a256 = "x".repeat(256);
    let rows: Vec<(&str, Value, Vec<String>)> = vec![
        (
            "a short Update name",
            request(json!([update("ab", pt(0, 0))]), json!({})),
            [vec![short(1, "update", "ab")], zero1.to_vec()].concat(),
        ),
        (
            "a long Update name",
            request(json!([update(&a256, pt(0, 0))]), json!({})),
            [
                vec![clause(&a256, &at(1, "update", "indexName"), LONG)],
                zero1.to_vec(),
            ]
            .concat(),
        ),
        (
            "an Update name outside the pattern",
            request(json!([update("a b", pt(0, 0))]), json!({})),
            [
                vec![clause("a b", &at(1, "update", "indexName"), PATTERN)],
                zero1.to_vec(),
            ]
            .concat(),
        ),
        (
            "a short Delete name, then an Update at 0",
            request(json!([delete("ab"), update("g2x", pt(0, 0))]), json!({})),
            [vec![short(1, "delete", "ab")], zero2.to_vec()].concat(),
        ),
        (
            "an Update at 0, then a short Delete name",
            request(json!([update("g2x", pt(0, 0)), delete("ab")]), json!({})),
            [zero1.to_vec(), vec![short(2, "delete", "ab")]].concat(),
        ),
        (
            "two short Delete names",
            request(json!([delete("ab"), delete("cd")]), json!({})),
            vec![short(1, "delete", "ab"), short(2, "delete", "cd")],
        ),
        (
            "an element with a short Create name and an Update named cd at 0",
            {
                let mut element = create("ab", 1);
                element["Update"] = update("cd", pt(0, 0))["Update"].clone();
                request(
                    json!([element]),
                    json!({ "AttributeDefinitions": definitions(1) }),
                )
            },
            [
                vec![short(1, "create", "ab"), short(1, "update", "cd")],
                zero1.to_vec(),
            ]
            .concat(),
        ),
        (
            "an element with a short Delete name and an Update named cd at 0",
            {
                let mut element = delete("ab");
                element["Update"] = update("cd", pt(0, 0))["Update"].clone();
                request(json!([element]), json!({}))
            },
            [
                vec![short(1, "update", "cd")],
                zero1.to_vec(),
                vec![short(1, "delete", "ab")],
            ]
            .concat(),
        ),
        (
            "an element with a short Create, Update and Delete name, the Update at 0",
            {
                let mut element = create("ab", 1);
                element["Update"] = update("cd", pt(0, 0))["Update"].clone();
                element["Delete"] = delete("ef")["Delete"].clone();
                request(
                    json!([element]),
                    json!({ "AttributeDefinitions": definitions(1) }),
                )
            },
            [
                vec![short(1, "create", "ab"), short(1, "update", "cd")],
                zero1.to_vec(),
                vec![short(1, "delete", "ef")],
            ]
            .concat(),
        ),
        (
            "a table throughput of 0 and an Update at 0",
            request(
                json!([update("g2x", pt(0, 0))]),
                json!({ "ProvisionedThroughput": pt(0, 0) }),
            ),
            [both_zero("provisionedThroughput").to_vec(), zero1.to_vec()].concat(),
        ),
        (
            "a table read of 0 and an Update write of 0",
            request(
                json!([update("g2x", pt(5, 0))]),
                json!({ "ProvisionedThroughput": pt(0, 5) }),
            ),
            vec![
                clause("0", "provisionedThroughput.readCapacityUnits", AT_LEAST_ONE),
                clause(
                    "0",
                    &format!("{}.writeCapacityUnits", update_pt(1)),
                    AT_LEAST_ONE,
                ),
            ],
        ),
        (
            "a table throughput of 0 and a short Delete name",
            request(
                json!([delete("ab")]),
                json!({ "ProvisionedThroughput": pt(0, 0) }),
            ),
            [
                both_zero("provisionedThroughput").to_vec(),
                vec![short(1, "delete", "ab")],
            ]
            .concat(),
        ),
    ];
    for (what, body, clauses) in rows {
        assert_eq!(message(faults_of(body)), detected(&clauses), "{what}");
    }
}

/// Six Updates at 0 and 0 are twelve faults; the service lists the first 10
/// and counts 10.
#[test]
fn the_clauses_stop_at_ten() {
    let updates: Vec<Value> = (0..6)
        .map(|i| update(&format!("g{i}x"), pt(0, 0)))
        .collect();
    let clauses: Vec<String> = (1..=5).flat_map(|p| both_zero(&update_pt(p))).collect();
    let body = request(Value::Array(updates), json!({}));
    assert_eq!(message(faults_of(body)), detected(&clauses));
}

/// The cut is checked before each figure: a table read of 0 and five
/// Updates at 0 list 10 clauses, ending on the fifth Update's write figure.
/// A name with two clauses after nine clauses brings the count to 11. A
/// name after ten clauses gets none.
#[test]
fn the_cut_falls_between_two_figures_and_after_a_name() {
    let table = json!({ "ProvisionedThroughput": pt(0, 5) });
    let table_read = clause("0", "provisionedThroughput.readCapacityUnits", AT_LEAST_ONE);
    let five: Vec<Value> = (0..5)
        .map(|i| update(&format!("g{i}x"), pt(0, 0)))
        .collect();
    let mut clauses = vec![table_read.clone()];
    clauses.extend((1..=4).flat_map(|p| both_zero(&update_pt(p))));
    clauses.push(clause(
        "0",
        &format!("{}.writeCapacityUnits", update_pt(5)),
        AT_LEAST_ONE,
    ));
    let body = request(Value::Array(five), table.clone());
    assert_eq!(message(faults_of(body)), detected(&clauses), "X1");

    let mut four: Vec<Value> = (0..4)
        .map(|i| update(&format!("g{i}x"), pt(0, 0)))
        .collect();
    four.push(delete("a "));
    let mut clauses = vec![table_read];
    clauses.extend((1..=4).flat_map(|p| both_zero(&update_pt(p))));
    let path = at(5, "delete", "indexName");
    clauses.push(clause("a ", &path, SHORT));
    clauses.push(clause("a ", &path, PATTERN));
    let body = request(Value::Array(four), table);
    assert_eq!(message(faults_of(body)), detected(&clauses), "X2");

    let mut five: Vec<Value> = (0..5)
        .map(|i| update(&format!("g{i}x"), pt(0, 0)))
        .collect();
    five.push(delete("ab"));
    let clauses: Vec<String> = (1..=5).flat_map(|p| both_zero(&update_pt(p))).collect();
    let body = request(Value::Array(five), json!({}));
    assert_eq!(message(faults_of(body)), detected(&clauses), "X4");
}

/// The not-null clause of an index Update figure.
fn null_at(position: usize, unit: &str) -> String {
    format!(
        "Value null at '{}.{unit}' failed to satisfy constraint: Member must not be null",
        update_pt(position)
    )
}

fn below_one(value: &str, position: usize, unit: &str) -> String {
    clause(
        value,
        &format!("{}.{unit}", update_pt(position)),
        AT_LEAST_ONE,
    )
}

/// The faults of one index Update of g2x whose `ProvisionedThroughput` is the
/// raw JSON `throughput`.
fn raw_faults(throughput: &str) -> Result<(), DynamoDbError> {
    let body = format!(
        r#"{{"TableName": "edbv-missing", "GlobalSecondaryIndexUpdates": [{{"Update": {{"IndexName": "g2x", "ProvisionedThroughput": {throughput}}}}}]}}"#
    );
    faults_of(serde_json::from_str(&body).expect("JSON"))
}

/// A missing or `null` figure gets the not-null clause in its place, write
/// first (rows N1 to N9).
#[test]
fn a_missing_or_null_update_figure_gets_the_not_null_clause() {
    const W: &str = "writeCapacityUnits";
    const R: &str = "readCapacityUnits";
    let rows: [(&str, Vec<String>); 8] = [
        (
            r#"{"ReadCapacityUnits": 0}"#,
            vec![null_at(1, W), below_one("0", 1, R)],
        ),
        ("{}", vec![null_at(1, W), null_at(1, R)]),
        (
            r#"{"ReadCapacityUnits": 0, "WriteCapacityUnits": null}"#,
            vec![null_at(1, W), below_one("0", 1, R)],
        ),
        (r#"{"ReadCapacityUnits": 5}"#, vec![null_at(1, W)]),
        (
            r#"{"WriteCapacityUnits": 0}"#,
            vec![below_one("0", 1, W), null_at(1, R)],
        ),
        (
            r#"{"ReadCapacityUnits": null, "WriteCapacityUnits": 5}"#,
            vec![null_at(1, R)],
        ),
        (
            r#"{"WriteCapacityUnits": 0.5}"#,
            vec![below_one("0", 1, W), null_at(1, R)],
        ),
        (r#"{"WriteCapacityUnits": 5}"#, vec![null_at(1, R)]),
    ];
    for (throughput, clauses) in rows {
        assert_eq!(
            message(raw_faults(throughput)),
            detected(&clauses),
            "{throughput}"
        );
    }
    // Two elements: the first's two not-null clauses, then the second's.
    let body = request(
        json!([
            { "Update": { "IndexName": "g2x", "ProvisionedThroughput": {} } },
            update("g3x", pt(0, 0)),
        ]),
        json!({}),
    );
    let clauses = [
        vec![null_at(1, W), null_at(1, R)],
        both_zero(&update_pt(2)).to_vec(),
    ]
    .concat();
    assert_eq!(message(faults_of(body)), detected(&clauses), "N8");
}

/// A figure is read as the table's figures are: truncated toward zero and
/// saturated at the 64-bit bounds (rows F1 to F9).
#[test]
fn an_update_figure_is_truncated_and_saturated() {
    const R: &str = "readCapacityUnits";
    let min = i64::MIN.to_string();
    let refused: [(&str, &str); 7] = [
        ("0.5", "0"),
        ("0.99", "0"),
        ("-0", "0"),
        ("-1.5", "-1"),
        ("-1e20", &min),
        ("-9223372036854775809", &min),
        ("0.0", "0"),
    ];
    for (figure, read_as) in refused {
        let throughput = format!(r#"{{"ReadCapacityUnits": {figure}, "WriteCapacityUnits": 5}}"#);
        assert_eq!(
            message(raw_faults(&throughput)),
            detected(&[below_one(read_as, 1, R)]),
            "{figure}"
        );
    }
    for figure in ["1.9", "2E0", "1e0"] {
        let throughput = format!(r#"{{"ReadCapacityUnits": {figure}, "WriteCapacityUnits": 5}}"#);
        raw_faults(&throughput).expect(figure);
    }
}

/// A context on an empty in-memory catalog: every table is missing.
async fn context() -> OperationContext {
    let account = "000000000000";
    let storage = SqliteEngine::new_in_memory("us-east-1", account, 409_600)
        .await
        .expect("an in-memory catalog opens");
    crate::test_context::context_on(Arc::new(storage), account)
}

/// The error type and message the handler gives `body`.
async fn answer(ctx: &OperationContext, body: Value) -> (String, String) {
    let e = handle_update_table(body, ctx).await.expect_err("refused");
    (e.error_type().to_owned(), e.message().to_owned())
}

/// Through the handler, the member clauses answer before the rules that come
/// after them on the service, and before the table is read.
#[tokio::test]
async fn the_member_clauses_answer_before_the_other_rules_and_the_table_read() {
    let ctx = context().await;
    let zero1 = both_zero(&update_pt(1));
    let zero2 = both_zero(&update_pt(2));
    let short_delete = clause("ab", &at(1, "delete", "indexName"), SHORT);
    let rows: Vec<(&str, Value, Vec<String>)> = vec![
        (
            "an Update at 0",
            request(json!([update("g2x", pt(0, 0))]), json!({})),
            zero1.to_vec(),
        ),
        (
            "a Create of 9 keys, then an Update at 0",
            request(
                json!([create("gix", 9), update("g2x", pt(0, 0))]),
                json!({ "AttributeDefinitions": definitions(9) }),
            ),
            zero2.to_vec(),
        ),
        (
            "beside OnDemandThroughput",
            request(
                json!([{ "Update": {
                    "IndexName": "g2x",
                    "ProvisionedThroughput": pt(0, 0),
                    "OnDemandThroughput": { "MaxReadRequestUnits": 10, "MaxWriteRequestUnits": 10 },
                }}]),
                json!({}),
            ),
            zero1.to_vec(),
        ),
        (
            "beside WarmThroughput",
            request(
                json!([{ "Update": {
                    "IndexName": "g2x",
                    "ProvisionedThroughput": pt(0, 0),
                    "WarmThroughput": { "ReadUnitsPerSecond": 12000 },
                }}]),
                json!({}),
            ),
            zero1.to_vec(),
        ),
        (
            "beside BillingMode PAY_PER_REQUEST",
            request(
                json!([update("g2x", pt(0, 0))]),
                json!({ "BillingMode": "PAY_PER_REQUEST" }),
            ),
            zero1.to_vec(),
        ),
        (
            "beside BillingMode PAY_PER_REQUEST and a table throughput",
            request(
                json!([update("g2x", pt(0, 0))]),
                json!({ "BillingMode": "PAY_PER_REQUEST", "ProvisionedThroughput": pt(5, 5) }),
            ),
            zero1.to_vec(),
        ),
        (
            "beside BillingMode PROVISIONED without a table throughput",
            request(
                json!([update("g2x", pt(0, 0))]),
                json!({ "BillingMode": "PROVISIONED" }),
            ),
            zero1.to_vec(),
        ),
        (
            "beside a stream enable without a view type",
            request(
                json!([update("g2x", pt(0, 0))]),
                json!({ "StreamSpecification": { "StreamEnabled": true } }),
            ),
            zero1.to_vec(),
        ),
        (
            "an Update at 0 and a Delete of the same index",
            request(json!([update("g2x", pt(0, 0)), delete("g2x")]), json!({})),
            zero1.to_vec(),
        ),
        (
            "an element with two actions, then an Update at 0",
            request(
                json!([
                    { "Update": { "IndexName": "aaa", "WarmThroughput": { "ReadUnitsPerSecond": 12000 } },
                      "Delete": { "IndexName": "bbb" } },
                    update("g2x", pt(0, 0)),
                ]),
                json!({ "AttributeDefinitions": definitions(1) }),
            ),
            zero2.to_vec(),
        ),
        (
            "a table throughput above the per-table maximum",
            request(
                json!([update("g2x", pt(0, 0))]),
                json!({ "ProvisionedThroughput": pt(100_000, 100_000) }),
            ),
            zero1.to_vec(),
        ),
        (
            "a table throughput past the bound",
            request(
                json!([update("g2x", pt(0, 0))]),
                json!({ "ProvisionedThroughput": pt(5, 1_000_000_000_001) }),
            ),
            zero1.to_vec(),
        ),
        (
            "a table throughput above the per-table maximum, a short Delete name, an Update at 0",
            request(
                json!([delete("ab"), update("g2x", pt(0, 0))]),
                json!({ "ProvisionedThroughput": pt(100_000, 100_000) }),
            ),
            [vec![short_delete.clone()], zero2.to_vec()].concat(),
        ),
        (
            "a table throughput of 0 beside BillingMode PAY_PER_REQUEST",
            json!({
                "TableName": "edbv-missing",
                "BillingMode": "PAY_PER_REQUEST",
                "ProvisionedThroughput": pt(0, 0),
            }),
            both_zero("provisionedThroughput").to_vec(),
        ),
        (
            "a short Delete name beside BillingMode PROVISIONED without a table throughput",
            request(
                json!([delete("ab")]),
                json!({ "BillingMode": "PROVISIONED" }),
            ),
            vec![short_delete.clone()],
        ),
        (
            "a short Delete name beside BillingMode PAY_PER_REQUEST and a table throughput",
            request(
                json!([delete("ab")]),
                json!({ "BillingMode": "PAY_PER_REQUEST", "ProvisionedThroughput": pt(5, 5) }),
            ),
            vec![short_delete],
        ),
    ];
    for (what, body, clauses) in rows {
        assert_eq!(
            answer(&ctx, body).await,
            ("ValidationException".to_owned(), detected(&clauses)),
            "{what}"
        );
    }
}

/// An Update at 1 and 1, and one far above any maximum, reach the table
/// lookup.
#[tokio::test]
async fn an_update_throughput_of_one_or_more_reaches_the_table_lookup() {
    let ctx = context().await;
    for throughput in [pt(1, 1), pt(100_000, 100_000), pt(5, 1_000_000_000_001)] {
        let body = request(json!([update("g2x", throughput.clone())]), json!({}));
        let (kind, _) = answer(&ctx, body).await;
        assert_eq!(kind, "ResourceNotFoundException", "{throughput}");
    }
}

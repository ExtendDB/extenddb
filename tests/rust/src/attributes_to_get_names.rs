// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `AttributesToGet` name checks of `GetItem`, `BatchGetItem`, `Query`
//! and `Scan` (issues #1852 and #1928): an empty, oversized or repeated name
//! is refused, ahead of the checks DynamoDB answers after it and behind the
//! ones it answers before it. Each order was measured against DynamoDB in
//! us-east-1 on 2026-12-11, 2026-12-12 and 2026-12-13 (raw signed requests,
//! each sent at least twice): the `ReturnConsumedCapacity`, `Limit` and
//! `TotalSegments` checks of Scan, the table name pattern of GetItem, Scan,
//! BatchGetItem and Query, the key number check of GetItem, the
//! `ProjectionExpression` mix of BatchGetItem, the two Query values the note
//! names, 101 keys in one table, 101 tables, and the Query `Limit` and
//! `ReturnConsumedCapacity` rows, and an empty or oversized name beside a
//! missing table on all four operations. The total key count across
//! BatchGetItem tables comes after the name (#1924), which the unit test
//! `a_bad_name_comes_ahead_of_the_total_key_count` pins.

use std::collections::HashMap;

use aws_sdk_dynamodb::operation::get_item::builders::GetItemFluentBuilder;
use aws_sdk_dynamodb::operation::query::builders::QueryFluentBuilder;
use aws_sdk_dynamodb::operation::scan::builders::ScanFluentBuilder;
use aws_sdk_dynamodb::types::builders::KeysAndAttributesBuilder;
use aws_sdk_dynamodb::types::{
    ComparisonOperator, Condition, ConditionalOperator, KeysAndAttributes, ReturnConsumedCapacity,
    Select,
};

use crate::number_validation_all_ops::{number_key, refused, NUMERIC};
use crate::test_base::*;

const DUPLICATE_ATTRIBUTE_TEXT: &str =
    "One or more parameter values were invalid: Duplicate value in attribute name: a";
const EMPTY_NAME_TEXT: &str = "Empty attribute name";
const TOO_LARGE_TEXT: &str = "Attribute name is too large, must be less than 65536 bytes";
const EMPTY_MAP_TEXT: &str = "ExpressionAttributeNames must not be empty";
const MIX_TEXT: &str =
    "Can not use both expression and non-expression parameters in the same request";
const DUPLICATE_LONG_TEXT: &str =
    "One or more parameter values were invalid: Duplicate value in attribute name: n0";
const DUPLICATE_KEYS_TEXT: &str = "Provided list of item keys contains duplicates";

/// The message `refused` returns for a `ValidationException` with `text`.
fn refusal(text: &str) -> String {
    format!("ValidationException:{text}")
}

/// Check each row: a label, the answer, and the message it must start with.
/// The label names the row that failed.
fn check_rows(rows: Vec<(String, String, &str)>) {
    for (label, got, text) in rows {
        let want = refusal(text);
        assert!(got.starts_with(&want), "{label}: got {got}, want {want}");
    }
}

/// Like `check_rows`, with the whole message.
fn check_exact_rows(rows: Vec<(String, String, &str)>) {
    for (label, got, text) in rows {
        assert_eq!(got, refusal(text), "{label}");
    }
}

/// The first bad name in list order, for lists of `a`, `""`, a 65536 byte
/// name and each of them repeated.
fn list_order_rows() -> Vec<(String, Vec<String>, &'static str)> {
    let large = "m".repeat(65_536);
    let list = |names: &[&str]| names.iter().map(|n| (*n).to_owned()).collect::<Vec<_>>();
    vec![
        (
            "empty then repeat".to_owned(),
            list(&["", "a", "a"]),
            EMPTY_NAME_TEXT,
        ),
        (
            "repeat after an empty".to_owned(),
            list(&["a", "", "a"]),
            EMPTY_NAME_TEXT,
        ),
        ("two empty".to_owned(), list(&["", ""]), EMPTY_NAME_TEXT),
        (
            "oversized then repeat".to_owned(),
            vec![large.clone(), "a".to_owned(), "a".to_owned()],
            TOO_LARGE_TEXT,
        ),
        (
            "two oversized".to_owned(),
            vec![large.clone(), large],
            TOO_LARGE_TEXT,
        ),
        (
            "repeat then empty".to_owned(),
            list(&["a", "a", ""]),
            DUPLICATE_ATTRIBUTE_TEXT,
        ),
    ]
}

/// The lengths of a list with a repeat for which DynamoDB answered the
/// duplicate (us-east-1, 2026-12-11 and 2026-12-12). The placeholder text the
/// handlers build from 468 names is over 4096 bytes.
const LONG_LIST_LENGTHS: [usize; 3] = [468, 2001, 5001];

/// A list of `count` names, the first repeated at the end.
fn long_list_with_a_repeat(count: usize) -> Vec<String> {
    let mut names: Vec<String> = (0..count - 1).map(|i| format!("n{i}")).collect();
    names.push("n0".to_owned());
    names
}

fn names_of(names: &[String]) -> Vec<&str> {
    names.iter().map(String::as_str).collect()
}

fn one_condition() -> Condition {
    Condition::builder()
        .comparison_operator(ComparisonOperator::Eq)
        .attribute_value_list(s("x"))
        .build()
        .expect("condition")
}

// ========== GETITEM ==========

/// A GetItem of `table` with `AttributesToGet` `names`, changed by `shape`,
/// and the message it is refused with.
async fn get_item_answer(
    table: &str,
    names: &[&str],
    shape: impl FnOnce(GetItemFluentBuilder) -> GetItemFluentBuilder,
) -> String {
    let key = HashMap::from([(HASH_KEY_S.to_owned(), s("alice"))]);
    let mut req = client().get_item().table_name(table).set_key(Some(key));
    for name in names {
        req = req.attributes_to_get(*name);
    }
    refused(shape(req).send().await)
}

#[tokio::test]
async fn get_item_repeated_name_is_reported_ahead_of_other_checks() {
    let t = tables().await;
    let table = &t.simple_key_string;
    let dup = &["a", "a"];
    let empty_names = || Some(HashMap::new());
    let rows = vec![
        (
            "table that exists".to_owned(),
            get_item_answer(table, dup, |r| r).await,
        ),
        (
            "table that does not exist".to_owned(),
            get_item_answer("no_such_table_for_atg_get", dup, |r| r).await,
        ),
        (
            "ProjectionExpression".to_owned(),
            get_item_answer(table, dup, |r| r.projection_expression("b")).await,
        ),
        (
            "ExpressionAttributeNames without an expression".to_owned(),
            get_item_answer(table, dup, |r| r.expression_attribute_names("#x", "x")).await,
        ),
        (
            "empty ExpressionAttributeNames".to_owned(),
            get_item_answer(table, dup, |r| {
                r.set_expression_attribute_names(empty_names())
            })
            .await,
        ),
    ];
    check_exact_rows(
        rows.into_iter()
            .map(|(label, got)| (label, got, DUPLICATE_ATTRIBUTE_TEXT))
            .collect(),
    );
}

#[tokio::test]
async fn get_item_empty_names_map_beside_a_good_list_keeps_its_refusal() {
    let t = tables().await;
    let got = get_item_answer(&t.simple_key_string, &["a", "b"], |r| {
        r.set_expression_attribute_names(Some(HashMap::new()))
    })
    .await;
    assert_eq!(got, refusal(EMPTY_MAP_TEXT));
}

#[tokio::test]
async fn get_item_key_number_check_comes_ahead_of_the_name_check() {
    let t = tables().await;
    let table = &t.comp_key_number_string;
    let bad_key = |r: GetItemFluentBuilder| r.set_key(Some(number_key("abc")));
    let rows = vec![
        (
            "repeat".to_owned(),
            get_item_answer(table, &["a", "a"], bad_key).await,
            NUMERIC,
        ),
        // DynamoDB answers the key number ahead of an empty map beside a
        // bad list (us-east-1, 2026-12-12).
        (
            "repeat beside an empty ExpressionAttributeNames".to_owned(),
            get_item_answer(table, &["a", "a"], |r| {
                bad_key(r.set_expression_attribute_names(Some(HashMap::new())))
            })
            .await,
            NUMERIC,
        ),
    ];
    check_exact_rows(rows);
}

#[tokio::test]
async fn get_item_first_bad_name_in_list_order_is_reported() {
    let t = tables().await;
    let table = &t.simple_key_string;
    let mut rows = Vec::new();
    for (label, names, text) in list_order_rows() {
        let answer = get_item_answer(table, &names_of(&names), |r| r).await;
        rows.push((label, answer, text));
    }
    // A list of one bad name gets the same walk (issue #1928).
    let large = "m".repeat(65_536);
    rows.push((
        "one empty".to_owned(),
        get_item_answer(table, &[""], |r| r).await,
        EMPTY_NAME_TEXT,
    ));
    rows.push((
        "one oversized".to_owned(),
        get_item_answer(table, &[large.as_str()], |r| r).await,
        TOO_LARGE_TEXT,
    ));
    check_exact_rows(rows);
}

#[tokio::test]
async fn get_item_a_repeat_in_a_long_list_is_reported() {
    let t = tables().await;
    let mut rows = Vec::new();
    for count in LONG_LIST_LENGTHS {
        let names = long_list_with_a_repeat(count);
        let got = get_item_answer(&t.simple_key_string, &names_of(&names), |r| r).await;
        rows.push((format!("{count} names"), got, DUPLICATE_LONG_TEXT));
    }
    check_exact_rows(rows);
}

// ========== BATCHGETITEM ==========

/// The keys of one table: its own key and the listed names, changed by `shape`.
fn batch_table(
    names: &[&str],
    shape: impl FnOnce(KeysAndAttributesBuilder) -> KeysAndAttributesBuilder,
) -> KeysAndAttributes {
    let key = HashMap::from([(HASH_KEY_S.to_owned(), s("alice"))]);
    let mut b = KeysAndAttributes::builder().keys(key);
    for name in names {
        b = b.attributes_to_get(*name);
    }
    shape(b).build().expect("keys")
}

/// A BatchGetItem of the tables in `request`, and the message it is refused with.
async fn batch_answer(request: Vec<(&str, KeysAndAttributes)>) -> String {
    let mut req = client().batch_get_item();
    for (table, keys) in request {
        req = req.request_items(table, keys);
    }
    refused(req.send().await)
}

#[tokio::test]
async fn batch_get_item_repeats_in_two_tables_report_the_first_table_in_name_order() {
    let t = tables().await;
    // DynamoDB reports either table at random from call to call. This server
    // reports the table that comes first in name order, which is one of its
    // answers.
    let (first, second) = if t.comp_key_string_number < t.simple_key_string {
        (&t.comp_key_string_number, &t.simple_key_string)
    } else {
        (&t.simple_key_string, &t.comp_key_string_number)
    };
    for run in 0..10 {
        let got = batch_answer(vec![
            (first.as_str(), batch_table(&["a", "a"], |b| b)),
            (second.as_str(), batch_table(&["b", "b"], |b| b)),
        ])
        .await;
        check_exact_rows(vec![(format!("run {run}"), got, DUPLICATE_ATTRIBUTE_TEXT)]);
    }
}

#[tokio::test]
async fn batch_get_item_faults_in_two_tables_report_the_first_table_in_name_order() {
    let t = tables().await;
    let (first, second) = if t.comp_key_string_number < t.simple_key_string {
        (&t.comp_key_string_number, &t.simple_key_string)
    } else {
        (&t.simple_key_string, &t.comp_key_string_number)
    };
    let got = batch_answer(vec![
        (first.as_str(), batch_table(&["", "a"], |b| b)),
        (second.as_str(), batch_table(&["b", "b"], |b| b)),
    ])
    .await;
    check_exact_rows(vec![("empty name first".to_owned(), got, EMPTY_NAME_TEXT)]);
}

#[tokio::test]
async fn batch_get_item_distinct_names_are_served() {
    let t = tables().await;
    client()
        .batch_get_item()
        .request_items(&t.simple_key_string, batch_table(&["a", "b"], |b| b))
        .send()
        .await
        .expect("distinct AttributesToGet names are served");
}

#[tokio::test]
async fn batch_get_item_repeated_name_is_reported_ahead_of_other_table_checks() {
    let t = tables().await;
    let table = t.simple_key_string.as_str();
    let dup = &["a", "a"];
    let rows = vec![
        (
            "ExpressionAttributeNames without a ProjectionExpression".to_owned(),
            batch_answer(vec![(
                table,
                batch_table(dup, |b| b.expression_attribute_names("#x", "x")),
            )])
            .await,
        ),
        (
            "table that does not exist".to_owned(),
            batch_answer(vec![(
                "no_such_table_for_atg_batch",
                batch_table(dup, |b| b),
            )])
            .await,
        ),
    ];
    check_exact_rows(
        rows.into_iter()
            .map(|(label, got)| (label, got, DUPLICATE_ATTRIBUTE_TEXT))
            .collect(),
    );
}

#[tokio::test]
async fn batch_get_item_checks_that_keep_their_place_ahead_of_a_repeated_name() {
    let t = tables().await;
    let table = t.simple_key_string.as_str();
    let other = t.comp_key_string_number.as_str();
    let dup = &["a", "a"];
    let keys = |count: usize| -> Vec<HashMap<String, aws_sdk_dynamodb::types::AttributeValue>> {
        (0..count)
            .map(|i| HashMap::from([(HASH_KEY_S.to_owned(), s(&format!("k{i}")))]))
            .collect()
    };
    let rows = vec![
        // The ProjectionExpression mix, in the same table and in another one.
        (
            "ProjectionExpression beside the repeat".to_owned(),
            batch_answer(vec![(
                table,
                batch_table(dup, |b| b.projection_expression("b")),
            )])
            .await,
            MIX_TEXT,
        ),
        (
            "ProjectionExpression in another table".to_owned(),
            batch_answer(vec![
                (table, batch_table(dup, |b| b)),
                (other, batch_table(&[], |b| b.projection_expression("b"))),
            ])
            .await,
            MIX_TEXT,
        ),
        // The table and key counts, which also run ahead of the name pass.
        (
            "101 keys in one table".to_owned(),
            batch_answer(vec![(
                table,
                batch_table(dup, |b| b.set_keys(Some(keys(101)))),
            )])
            .await,
            "1 validation error detected: Value at 'RequestItems.",
        ),
        (
            "an empty ExpressionAttributeNames beside a good list".to_owned(),
            batch_answer(vec![(
                table,
                batch_table(&["a", "b"], |b| {
                    b.set_expression_attribute_names(Some(HashMap::new()))
                }),
            )])
            .await,
            EMPTY_MAP_TEXT,
        ),
    ];
    check_rows(rows);
}

#[tokio::test]
async fn batch_get_item_the_name_comes_ahead_of_the_key_number_pass() {
    // DynamoDB answered the duplicate for a key `{"N":"bob"}` beside
    // `["a","a"]`, on a table that exists and on a missing table, and the
    // number text beside `["a","b"]` (us-east-1, 2026-12-13, twice each).
    let t = tables().await;
    let table = t.simple_key_string.as_str();
    let bad_key =
        |names: &[&str]| batch_table(names, |b| b.set_keys(Some(vec![number_key("abc")])));
    let rows = vec![
        (
            "repeat, table that exists".to_owned(),
            batch_answer(vec![(table, bad_key(&["a", "a"]))]).await,
            DUPLICATE_ATTRIBUTE_TEXT,
        ),
        (
            "repeat, missing table".to_owned(),
            batch_answer(vec![(
                "no_such_table_for_atg_batch_key",
                bad_key(&["a", "a"]),
            )])
            .await,
            DUPLICATE_ATTRIBUTE_TEXT,
        ),
        (
            "good list, table that exists".to_owned(),
            batch_answer(vec![(table, bad_key(&["a", "b"]))]).await,
            NUMERIC,
        ),
    ];
    check_rows(rows);
}

#[tokio::test]
async fn batch_get_item_a_repeated_name_is_reported_ahead_of_a_key_listed_twice_and_an_empty_map() {
    // DynamoDB answered the duplicate name, twice out of two for each shape
    // (us-east-1, 2026-12-11 and 2026-12-12).
    let t = tables().await;
    let table = t.simple_key_string.as_str();
    let dup = &["a", "a"];
    let key = || HashMap::from([(HASH_KEY_S.to_owned(), s("k0"))]);
    let rows = vec![
        (
            "the same key twice in the table of the repeat".to_owned(),
            batch_answer(vec![(
                table,
                batch_table(dup, |b| b.set_keys(Some(vec![key(), key()]))),
            )])
            .await,
        ),
        (
            "an empty ExpressionAttributeNames in the table of the repeat".to_owned(),
            batch_answer(vec![(
                table,
                batch_table(dup, |b| {
                    b.set_expression_attribute_names(Some(HashMap::new()))
                }),
            )])
            .await,
        ),
    ];
    check_exact_rows(
        rows.into_iter()
            .map(|(label, got)| (label, got, DUPLICATE_ATTRIBUTE_TEXT))
            .collect(),
    );
}

#[tokio::test]
async fn batch_get_item_a_key_listed_twice_in_another_table_answers_either_fault() {
    // With the key listed twice in another table, DynamoDB answers the
    // duplicate keys or the duplicate name, one or the other from call to
    // call (us-east-1, 2026-12-12), so this row accepts both.
    let t = tables().await;
    let table = t.simple_key_string.as_str();
    let other = t.comp_key_string_number.as_str();
    let key = || HashMap::from([(HASH_KEY_S.to_owned(), s("k0"))]);
    let got = batch_answer(vec![
        (table, batch_table(&["a", "a"], |b| b)),
        (
            other,
            batch_table(&[], |b| b.set_keys(Some(vec![key(), key()]))),
        ),
    ])
    .await;
    assert!(
        got == refusal(DUPLICATE_ATTRIBUTE_TEXT) || got.starts_with(&refusal(DUPLICATE_KEYS_TEXT)),
        "{got}"
    );
}

#[tokio::test]
async fn batch_get_item_first_bad_name_in_list_order_is_reported() {
    let t = tables().await;
    let table = t.simple_key_string.as_str();
    let mut rows = Vec::new();
    for (label, names, text) in list_order_rows() {
        let answer = batch_answer(vec![(table, batch_table(&names_of(&names), |b| b))]).await;
        rows.push((label, answer, text));
    }
    check_exact_rows(rows);
}

#[tokio::test]
async fn batch_get_item_a_repeat_in_a_long_list_is_reported() {
    let t = tables().await;
    let mut rows = Vec::new();
    for count in LONG_LIST_LENGTHS {
        let names = long_list_with_a_repeat(count);
        let got = batch_answer(vec![(
            t.simple_key_string.as_str(),
            batch_table(&names_of(&names), |b| b),
        )])
        .await;
        rows.push((format!("{count} names"), got, DUPLICATE_LONG_TEXT));
    }
    check_exact_rows(rows);
}

// ========== QUERY ==========

/// A Query of `table` on `#h = :hv` with `AttributesToGet` `names`, changed
/// by `shape`, and the message it is refused with.
async fn query_answer(
    table: &str,
    names: &[&str],
    shape: impl FnOnce(QueryFluentBuilder) -> QueryFluentBuilder,
) -> String {
    let mut req = client()
        .query()
        .table_name(table)
        .key_condition_expression("#h = :hv")
        .expression_attribute_names("#h", HASH_KEY_S)
        .expression_attribute_values(":hv", s("x"));
    for name in names {
        req = req.attributes_to_get(*name);
    }
    refused(shape(req).send().await)
}

#[tokio::test]
async fn query_repeated_name_is_reported_ahead_of_the_parameter_mix() {
    let t = tables().await;
    let table = &t.simple_key_string;
    let dup = &["a", "a"];
    let rows = vec![
        (
            "KeyConditionExpression".to_owned(),
            query_answer(table, dup, |r| r).await,
        ),
        (
            "ProjectionExpression".to_owned(),
            query_answer(table, dup, |r| r.projection_expression("#h")).await,
        ),
        (
            "FilterExpression".to_owned(),
            query_answer(table, dup, |r| r.filter_expression("#h = :hv")).await,
        ),
        (
            "table that does not exist".to_owned(),
            query_answer("no_such_table_for_atg_query", dup, |r| r).await,
        ),
    ];
    check_exact_rows(
        rows.into_iter()
            .map(|(label, got)| (label, got, DUPLICATE_ATTRIBUTE_TEXT))
            .collect(),
    );
}

#[tokio::test]
async fn query_key_conditions_repeated_name_is_refused() {
    let t = tables().await;
    let got = refused(
        client()
            .query()
            .table_name(&t.simple_key_string)
            .key_conditions(HASH_KEY_S, one_condition())
            .attributes_to_get("a")
            .attributes_to_get("a")
            .send()
            .await,
    );
    assert_eq!(got, refusal(DUPLICATE_ATTRIBUTE_TEXT));
}

#[tokio::test]
async fn query_distinct_names_beside_a_key_condition_expression_keep_the_mix_refusal() {
    let t = tables().await;
    let got = query_answer(&t.simple_key_string, &["a", "b"], |r| r).await;
    check_rows(vec![("distinct names".to_owned(), got, MIX_TEXT)]);
}

#[tokio::test]
async fn query_limit_and_return_consumed_capacity_come_ahead_of_a_repeated_name() {
    let t = tables().await;
    let table = &t.simple_key_string;
    let dup = &["a", "a"];
    let limit = query_answer(table, dup, |r| r.limit(0)).await;
    assert!(
        limit.contains("Limit' failed to satisfy constraint"),
        "{limit}"
    );
    let rcc = query_answer(table, dup, |r| {
        r.return_consumed_capacity(ReturnConsumedCapacity::from("bad"))
    })
    .await;
    assert!(
        rcc.contains("at 'returnConsumedCapacity' failed to satisfy"),
        "{rcc}"
    );
}

#[tokio::test]
async fn query_first_bad_name_in_list_order_is_reported() {
    let t = tables().await;
    let table = &t.simple_key_string;
    let mut rows = Vec::new();
    for (label, names, text) in list_order_rows() {
        let answer = query_answer(table, &names_of(&names), |r| r).await;
        rows.push((label, answer, text));
    }
    check_exact_rows(rows);
}

#[tokio::test]
async fn query_a_repeat_in_a_long_list_is_reported_ahead_of_the_mix() {
    let t = tables().await;
    let mut rows = Vec::new();
    for count in LONG_LIST_LENGTHS {
        let names = long_list_with_a_repeat(count);
        let got = query_answer(&t.simple_key_string, &names_of(&names), |r| r).await;
        rows.push((format!("{count} names"), got, DUPLICATE_LONG_TEXT));
    }
    check_exact_rows(rows);
}

// ========== SCAN ==========

/// A Scan of `table` with `AttributesToGet` `names`, changed by `shape`, and
/// the message it is refused with.
async fn scan_answer(
    table: &str,
    names: &[&str],
    shape: impl FnOnce(ScanFluentBuilder) -> ScanFluentBuilder,
) -> String {
    let mut req = client().scan().table_name(table);
    for name in names {
        req = req.attributes_to_get(*name);
    }
    refused(shape(req).send().await)
}

#[tokio::test]
async fn scan_repeated_name_is_reported_ahead_of_other_parameter_checks() {
    let t = tables().await;
    let table = &t.simple_key_string;
    let dup = &["a", "a"];
    let rows = vec![
        (
            "no other parameter".to_owned(),
            scan_answer(table, dup, |r| r).await,
        ),
        (
            "ProjectionExpression".to_owned(),
            scan_answer(table, dup, |r| r.projection_expression("b")).await,
        ),
        (
            "ExpressionAttributeNames without an expression".to_owned(),
            scan_answer(table, dup, |r| r.expression_attribute_names("#x", "x")).await,
        ),
        (
            "empty ExpressionAttributeNames".to_owned(),
            scan_answer(table, dup, |r| {
                r.set_expression_attribute_names(Some(HashMap::new()))
            })
            .await,
        ),
        (
            "ExpressionAttributeValues without an expression".to_owned(),
            scan_answer(table, dup, |r| r.expression_attribute_values(":v", s("x"))).await,
        ),
        (
            "ConditionalOperator without ScanFilter".to_owned(),
            scan_answer(table, dup, |r| {
                r.conditional_operator(ConditionalOperator::And)
            })
            .await,
        ),
        (
            "ConditionalOperator with one ScanFilter condition".to_owned(),
            scan_answer(table, dup, |r| {
                r.conditional_operator(ConditionalOperator::And)
                    .scan_filter("b", one_condition())
            })
            .await,
        ),
        (
            "invalid Select".to_owned(),
            scan_answer(table, dup, |r| r.select(Select::from("bad"))).await,
        ),
        (
            "table that does not exist".to_owned(),
            scan_answer("no_such_table_for_atg_scan", dup, |r| r).await,
        ),
    ];
    check_exact_rows(
        rows.into_iter()
            .map(|(label, got)| (label, got, DUPLICATE_ATTRIBUTE_TEXT))
            .collect(),
    );
}

#[tokio::test]
async fn scan_mixes_with_a_filter_report_the_repeated_name_ahead_of_the_mix() {
    let t = tables().await;
    let table = &t.simple_key_string;
    let dup = &["a", "a"];
    let rows = vec![
        (
            "valid FilterExpression".to_owned(),
            scan_answer(table, dup, |r| {
                r.filter_expression("b = :v")
                    .expression_attribute_values(":v", s("x"))
            })
            .await,
        ),
        (
            "FilterExpression that does not parse".to_owned(),
            scan_answer(table, dup, |r| r.filter_expression("b =")).await,
        ),
        (
            "FilterExpression with an undefined value".to_owned(),
            scan_answer(table, dup, |r| r.filter_expression("b = :nope")).await,
        ),
        (
            "empty FilterExpression".to_owned(),
            scan_answer(table, dup, |r| r.filter_expression("")).await,
        ),
        (
            "ScanFilter with ProjectionExpression".to_owned(),
            scan_answer(table, dup, |r| {
                r.scan_filter("b", one_condition())
                    .projection_expression("c")
            })
            .await,
        ),
        (
            "ScanFilter with FilterExpression".to_owned(),
            scan_answer(table, dup, |r| {
                r.scan_filter("b", one_condition())
                    .filter_expression("b = :v")
                    .expression_attribute_values(":v", s("x"))
            })
            .await,
        ),
        (
            "ProjectionExpression with FilterExpression".to_owned(),
            scan_answer(table, dup, |r| {
                r.projection_expression("c")
                    .filter_expression("b = :v")
                    .expression_attribute_values(":v", s("x"))
            })
            .await,
        ),
    ];
    // DynamoDB answered the duplicate for each of these (us-east-1,
    // 2026-12-11 and 2026-12-12).
    check_exact_rows(
        rows.into_iter()
            .map(|(label, got)| (label, got, DUPLICATE_ATTRIBUTE_TEXT))
            .collect(),
    );
}

#[tokio::test]
async fn scan_range_checks_come_ahead_of_a_repeated_name() {
    let t = tables().await;
    let table = &t.simple_key_string;
    let dup = &["a", "a"];
    let rows = vec![
        (
            "Limit 0".to_owned(),
            scan_answer(table, dup, |r| r.limit(0)).await,
            "1 validation error detected: Value at 'Limit' failed to satisfy constraint",
        ),
        (
            "TotalSegments 0".to_owned(),
            scan_answer(table, dup, |r| r.segment(0).total_segments(0)).await,
            "The parameter TotalSegments should be greater than or equal to 1",
        ),
        // The other range checks are answered ahead of the name as well, as
        // they were before the name check existed.
        (
            "TotalSegments over 1000000".to_owned(),
            scan_answer(table, dup, |r| r.segment(0).total_segments(1_000_001)).await,
            "1 validation error detected: Value '1000001' at 'totalSegments'",
        ),
        (
            "Segment below 0".to_owned(),
            scan_answer(table, dup, |r| r.segment(-1).total_segments(2)).await,
            "1 validation error detected: Value '-1' at 'segment'",
        ),
        (
            "Segment over 999999".to_owned(),
            scan_answer(table, dup, |r| {
                r.segment(1_000_000).total_segments(1_000_000)
            })
            .await,
            "1 validation error detected: Value '1000000' at 'segment'",
        ),
    ];
    check_rows(rows);
}

#[tokio::test]
async fn scan_a_bad_return_consumed_capacity_comes_ahead_of_a_repeated_name() {
    let t = tables().await;
    let table = &t.simple_key_string;
    let dup = &["a", "a"];
    let rcc = scan_answer(table, dup, |r| {
        r.return_consumed_capacity(ReturnConsumedCapacity::from("bad"))
    })
    .await;
    assert!(
        rcc.starts_with(&refusal(
            "1 validation error detected: Value 'bad' at 'returnConsumedCapacity'"
        )),
        "{rcc}"
    );
    // Both enums invalid beside a repeat: DynamoDB answers the one
    // returnConsumedCapacity error (us-east-1, 2026-12-11 and 2026-12-12).
    let both = scan_answer(table, dup, |r| {
        r.select(Select::from("bad"))
            .return_consumed_capacity(ReturnConsumedCapacity::from("bad"))
    })
    .await;
    assert!(
        both.starts_with(&refusal(
            "1 validation error detected: Value 'bad' at 'returnConsumedCapacity'"
        )) && !both.contains("'select'"),
        "{both}"
    );
}

#[tokio::test]
async fn scan_an_empty_names_map_gives_way_to_a_range_check() {
    let t = tables().await;
    let table = &t.simple_key_string;
    let rows = vec![(
        "good list".to_owned(),
        scan_answer(table, &["a", "b"], |r| {
            r.set_expression_attribute_names(Some(HashMap::new()))
        })
        .await,
        EMPTY_MAP_TEXT,
    )];
    check_exact_rows(rows);
    // DynamoDB answers the range text ahead of an empty map beside a bad list
    // (us-east-1, 2026-12-11 and 2026-12-12).
    let rows = vec![
        (
            "repeat and Limit 0".to_owned(),
            scan_answer(table, &["a", "a"], |r| {
                r.set_expression_attribute_names(Some(HashMap::new()))
                    .limit(0)
            })
            .await,
            "1 validation error detected: Value at 'Limit' failed to satisfy constraint",
        ),
        (
            "repeat and TotalSegments 0".to_owned(),
            scan_answer(table, &["a", "a"], |r| {
                r.set_expression_attribute_names(Some(HashMap::new()))
                    .segment(0)
                    .total_segments(0)
            })
            .await,
            "The parameter TotalSegments should be greater than or equal to 1",
        ),
    ];
    check_rows(rows);
}

#[tokio::test]
async fn scan_distinct_names_are_served() {
    let t = tables().await;
    client()
        .scan()
        .table_name(&t.simple_key_string)
        .attributes_to_get("a")
        .attributes_to_get("b")
        .limit(1)
        .send()
        .await
        .expect("distinct AttributesToGet names are served");
}

#[tokio::test]
async fn scan_first_bad_name_in_list_order_is_reported() {
    let t = tables().await;
    let table = &t.simple_key_string;
    let mut rows = Vec::new();
    for (label, names, text) in list_order_rows() {
        let answer = scan_answer(table, &names_of(&names), |r| r).await;
        rows.push((label, answer, text));
    }
    check_exact_rows(rows);
}

#[tokio::test]
async fn scan_a_repeat_in_a_long_list_is_reported() {
    let t = tables().await;
    let mut rows = Vec::new();
    for count in LONG_LIST_LENGTHS {
        let names = long_list_with_a_repeat(count);
        let got = scan_answer(&t.simple_key_string, &names_of(&names), |r| r).await;
        rows.push((format!("{count} names"), got, DUPLICATE_LONG_TEXT));
    }
    check_exact_rows(rows);
}

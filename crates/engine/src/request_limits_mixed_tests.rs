// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `check_mixed_account_item_counts`: the counts of a batch or transaction
//! whose tables are in more than one account, one named by an ARN of another
//! account. The answers were measured against Amazon DynamoDB in us-east-1 on
//! 2026-12-25 and 2026-12-31. The service gave the single account text in
//! every sample for the bodies of the first test. For a body fault such as an
//! empty set, it gave the fault in some samples and the single account text in
//! others; ExtendDB keeps the fault.

use serde_json::{Value, json};

use super::*;

const ARN: &str = "arn:aws:dynamodb:us-east-1:000000000000:table/far";

fn check(operation: &str, body: &Value) -> Result<(), DynamoDbError> {
    check_mixed_account_item_counts(operation, body, &LimitsConfig::default(), "123456789012")
}

fn put(item: Value) -> Value {
    json!({"PutRequest": {"Item": item}})
}

/// A `BatchWriteItem` of 13 requests on `tbl` and 13 on [`ARN`], over the
/// total of 25, the first request on `tbl` writing `first`.
fn write_over_total(first: Value) -> Value {
    let mut own = vec![put(first)];
    own.extend(vec![put(json!({"pk": {"S": "a"}})); 12]);
    json!({"RequestItems": {"tbl": own, ARN: vec![put(json!({"pk": {"S": "a"}})); 13]}})
}

fn get_over_total() -> Value {
    let keys = |n: usize| -> Vec<Value> {
        (0..n)
            .map(|i| json!({"pk": {"S": format!("k{i}")}}))
            .collect()
    };
    json!({"RequestItems": {"tbl": {"Keys": keys(51)}, ARN: {"Keys": keys(50)}}})
}

#[test]
fn a_batch_over_its_total_passes_to_the_single_account_text() {
    let clean = json!({"pk": {"S": "a"}});
    assert!(check("BatchWriteItem", &write_over_total(clean)).is_ok());
    assert!(check("BatchGetItem", &get_over_total()).is_ok());
    for key in [
        json!({"pk": {}}),
        json!({"pk": {"S": "a", "N": "1"}}),
        json!({"pk": {"L": [{}]}}),
        json!({"pk": {"M": {"x": {}}}}),
    ] {
        let mut body = get_over_total();
        body["RequestItems"]["tbl"]["Keys"][0] = key.clone();
        let result = check("BatchGetItem", &body);
        assert!(result.is_ok());
    }
    for item in [
        json!({"pk": {"S": ""}}),
        json!({"v": {"S": "a"}}),
        json!({"pk": {"S": "a", "N": "1"}}),
        json!({"pk": {"S": "a"}, "v": {"B": "YQ"}}),
        json!({"pk": {"S": "a"}, "v": {}}),
        json!({"pk": {"S": "a"}, "v": {"NS": [null]}}),
        json!({"pk": {"S": "a"}, "v": {"BS": [null]}}),
        json!({"pk": {"S": "a"}, "v": {"M": {"x": {}}}}),
        json!({"pk": {"S": "a"}, "v": {"L": [{}]}}),
    ] {
        let result = check("BatchWriteItem", &write_over_total(item.clone()));
        assert!(result.is_ok());
    }
}

#[test]
fn a_body_fault_keeps_its_answer() {
    for (item, text) in [
        (
            json!({"pk": {"S": "a"}, "v": {"SS": ["x", "x"]}}),
            "duplicates",
        ),
        (
            json!({"pk": {"S": "a"}, "v": {"SS": []}}),
            "may not be empty",
        ),
        (
            json!({"pk": {"S": "a"}, "v": {"N": "abc"}}),
            "numeric value",
        ),
        (
            json!({"pk": {"S": "a"}, "v": {"N": EMPTY_ATTRIBUTE_VALUE}}),
            "numeric value",
        ),
        (
            json!({"pk": {"S": "a"}, "v": {"SS": [EMPTY_ATTRIBUTE_VALUE, EMPTY_ATTRIBUTE_VALUE]}}),
            "duplicates",
        ),
    ] {
        match check("BatchWriteItem", &write_over_total(item.clone())) {
            Err(DynamoDbError::ValidationException(m)) => assert!(m.contains(text)),
            _ => panic!("expected the body fault"),
        }
    }
    let mut body = write_over_total(json!({"pk": {"S": "a"}}));
    let own = body["RequestItems"]["tbl"].take();
    body["RequestItems"]["ab"] = own;
    body["RequestItems"].as_object_mut().unwrap().remove("tbl");
    match check("BatchWriteItem", &body) {
        Err(DynamoDbError::ValidationException(m)) => {
            assert!(m.contains("Value 'ab' at 'requestItems'"));
        }
        _ => panic!("expected the table name fault"),
    }
}

#[test]
fn a_type_or_enum_fault_comes_ahead_of_the_single_account_text() {
    let wrong_type = json!({"pk": {"S": 5}});
    assert!(matches!(
        check("BatchWriteItem", &write_over_total(wrong_type)),
        Err(DynamoDbError::SerializationException(_))
    ));
    let mut body = get_over_total();
    body["ReturnConsumedCapacity"] = json!("BAD");
    match check("BatchGetItem", &body) {
        Err(DynamoDbError::ValidationException(m)) => assert!(
            m.starts_with("1 validation error detected: Value 'BAD' at 'returnConsumedCapacity'")
        ),
        _ => panic!("expected the enum fault"),
    }
    // An enum value that holds the text of a fault that passes is still the
    // enum fault.
    for (operation, mut body, member) in [
        ("BatchGetItem", get_over_total(), "ReturnConsumedCapacity"),
        (
            "BatchWriteItem",
            write_over_total(json!({"pk": {"S": "a"}})),
            "ReturnItemCollectionMetrics",
        ),
    ] {
        body[member] = json!(EMPTY_ATTRIBUTE_VALUE);
        match check(operation, &body) {
            Err(DynamoDbError::ValidationException(m)) => {
                assert!(m.starts_with("1 validation error detected: Value 'Supplied"));
            }
            _ => panic!("expected the enum fault"),
        }
    }
}

#[test]
fn the_other_counts_keep_their_refusal() {
    // 26 tables, and 26 requests on one table, get the count first.
    let one = vec![put(json!({"pk": {"S": "a"}}))];
    let mut tables: serde_json::Map<String, Value> = (0..25)
        .map(|i| (format!("tbl{i:02}"), json!(one)))
        .collect();
    tables.insert(ARN.to_owned(), json!(one));
    let m = match check("BatchWriteItem", &json!({"RequestItems": tables})) {
        Err(DynamoDbError::ValidationException(m)) => m,
        _ => panic!("expected the table count"),
    };
    assert!(m.contains("Member must have length less than or equal to 25"));
    // With a table of no requests too, both count faults are listed.
    tables.insert("tbl05".to_owned(), json!([]));
    match check("BatchWriteItem", &json!({"RequestItems": tables})) {
        Err(DynamoDbError::ValidationException(m)) => {
            assert!(m.starts_with("2 validation errors detected"));
        }
        _ => panic!("expected both count faults"),
    }
    let many = vec![put(json!({"pk": {"S": "a"}})); 26];
    let body = json!({"RequestItems": {"tbl": many, ARN: one}});
    assert!(matches!(
        check("BatchWriteItem", &body),
        Err(DynamoDbError::ValidationException(m)) if m.contains("Member must have length")
    ));
    let items = vec![json!({"Get": {"TableName": ARN, "Key": {"pk": {"S": "a"}}}}); 101];
    assert!(matches!(
        check("TransactGetItems", &json!({"TransactItems": items})),
        Err(DynamoDbError::ValidationException(m)) if m.contains("Member must have length")
    ));
    // Within the counts the single account text comes next.
    let body = json!({"RequestItems": {"tbl": one, ARN: one}});
    assert!(check("BatchWriteItem", &body).is_ok());
}

/// A `BatchWriteItem` of `own` tables of `per` puts, the first of them
/// `first`, and one put on [`ARN`]. The tables from `by_arn` on are named by
/// an ARN of the caller's account.
fn own_tables(own: usize, per: usize, by_arn: usize, first: Value) -> Value {
    let one = put(json!({"pk": {"S": "a"}}));
    let mut tables = serde_json::Map::new();
    for i in 0..own {
        let mut items = vec![one.clone(); per];
        if i == 0 {
            items[0] = put(first.clone());
        }
        let name = if i < by_arn {
            format!("tbl{i:02}")
        } else {
            format!("arn:aws:dynamodb:us-east-1:123456789012:table/tbl{i:02}")
        };
        tables.insert(name, json!(items));
    }
    tables.insert(ARN.to_owned(), json!([one]));
    json!({"RequestItems": tables})
}

fn is_total(result: &Result<(), DynamoDbError>) -> bool {
    matches!(result, Err(DynamoDbError::ValidationException(m)) if m.contains("Too many items"))
}

#[test]
fn the_total_is_kept_when_most_orders_reach_it_first() {
    let clean = json!({"pk": {"S": "a"}});
    // Share of orders that reach the total first, then the measured answers
    // of the service (the total in 9 of 10, 8 of 12, 2 of 6 and 0 of 16).
    // 25 own puts in 25 tables never pass the total of 25.
    for (own, per, share) in [
        (24, 13, 23.0 / 25.0),
        (4, 13, 0.6),
        (2, 13, 1.0 / 3.0),
        (9, 3, 0.1),
        (25, 1, 0.0),
    ] {
        let body = own_tables(own, per, own, clean.clone());
        let got = total_first_share("BatchWriteItem", &body, "123456789012");
        assert!((got - share).abs() < 1e-9, "{own} x {per}: {got}");
        assert_eq!(
            is_total(&check("BatchWriteItem", &body)),
            share > 0.5,
            "{own} x {per}"
        );
    }
    // A bare name and an ARN of the caller's account are one account.
    assert!(is_total(&check(
        "BatchWriteItem",
        &own_tables(24, 13, 12, clean.clone())
    )));
    let body = own_tables(24, 13, 12, clean.clone());
    assert!(
        check_mixed_account_item_counts("BatchWriteItem", &body, &LimitsConfig::default(), "")
            .is_ok()
    );
    // 25 own puts are not over the total: 13 and 12, then 50 and 50 keys.
    let one = put(clean.clone());
    let body = json!({"RequestItems": {"tbl": vec![one.clone(); 13], "tb2": vec![one.clone(); 12], ARN: [one]}});
    assert!(check("BatchWriteItem", &body).is_ok());
    let mut body = get_over_total();
    body["RequestItems"]["tbl"]["Keys"]
        .as_array_mut()
        .unwrap()
        .pop();
    body["RequestItems"]["tb2"] = body["RequestItems"][ARN].clone();
    body["RequestItems"][ARN] = json!({"Keys": [{"pk": {"S": "a"}}]});
    assert!(check("BatchGetItem", &body).is_ok());
    // 51, 51 and 50 keys in another account: a third of the orders.
    let mut body = get_over_total();
    body["RequestItems"]["tb2"] = body["RequestItems"]["tbl"].clone();
    assert!(check("BatchGetItem", &body).is_ok());
}

#[test]
fn a_fault_that_passes_gets_the_single_account_text_where_the_total_is_kept() {
    for first in [
        json!({"pk": {"S": "a"}, "v": {}}),
        json!({"pk": {"S": "a", "N": "1"}}),
        json!({"pk": {"S": "a"}, "v": {"L": [{}]}}),
    ] {
        let body = own_tables(24, 13, 24, first.clone());
        assert!(check("BatchWriteItem", &body).is_ok(), "{first}");
    } // 4 own tables of 100 keys and 1 key in another account: the total in
    // 6 of 8 clean samples, and the single account text in 8 of 8 with
    // either key fault (measured 2026-12-31).
    let keys: Vec<Value> = (0..100)
        .map(|i| json!({"pk": {"S": format!("k{i}")}}))
        .collect();
    let mut tables = serde_json::Map::new();
    for i in 0..4 {
        tables.insert(format!("tbl{i}"), json!({"Keys": keys}));
    }
    tables.insert(ARN.to_owned(), json!({"Keys": [keys[0]]}));
    let mut body = json!({"RequestItems": tables});
    assert!(is_total(&check("BatchGetItem", &body)));
    for key in [json!({"pk": {}}), json!({"pk": {"S": "a", "N": "1"}})] {
        body["RequestItems"]["tbl0"]["Keys"][0] = key.clone();
        assert!(check("BatchGetItem", &body).is_ok(), "{key}");
    }
}

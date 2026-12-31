// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `check_mixed_account_item_counts`: the counts of a batch or transaction
//! whose tables are in more than one account, one named by an ARN of another
//! account. The answers were measured against Amazon DynamoDB in us-east-1 on
//! 2026-12-25. The service gave the single account text in every sample for
//! the bodies of the first test. For a body fault such as an empty set, it gave
//! the fault in some samples and the single account text in others; ExtendDB
//! keeps the fault.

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
    for key in [json!({"pk": {}}), json!({"pk": {"S": "a", "N": "1"}})] {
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

#[test]
fn one_account_over_the_total_keeps_the_total() {
    let one = put(json!({"pk": {"S": "a"}}));
    let tables = |own: usize, far: usize| {
        let mut tables = serde_json::Map::new();
        for i in 0..own {
            tables.insert(format!("tbl{i:02}"), json!(vec![one.clone(); 13]));
        }
        tables.insert(ARN.to_owned(), json!(vec![one.clone(); far]));
        json!({"RequestItems": tables})
    };
    // 26 own puts pass the total of 25 alone.
    match check("BatchWriteItem", &tables(2, 1)) {
        Err(DynamoDbError::ValidationException(m)) => {
            assert!(m.contains("Too many items requested"));
        }
        _ => panic!("expected the total"),
    }
    // 13 own and 13 in another account: no account passes it.
    assert!(check("BatchWriteItem", &tables(1, 13)).is_ok());
    let mut body = get_over_total();
    let keys = body["RequestItems"]["tbl"]["Keys"].clone();
    body["RequestItems"]["tbl2"] = json!({"Keys": keys});
    body["RequestItems"]["tbl2"]["Keys"][0] = json!({"pk": {"S": "z"}});
    assert!(matches!(
        check("BatchGetItem", &body),
        Err(DynamoDbError::ValidationException(m)) if m.contains("Too many items")
    ));
}

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A PutItem or BatchWriteItem value of the wrong JSON type (issue #1104). The
//! service reads the JSON of the whole request first, so the answer is a
//! SerializationException ahead of an empty value, the table name or an enum
//! member. Measured in us-east-1 on 2026-12-28, two sends per row. The tests
//! pin the class only: the text is this reader's own (#1012).

use serde_json::{Value, json};

use extenddb_core::error::DynamoDbError;

use crate::partiql::test_context::{block_on, context};

const TABLE: &str = "oracle-1104-missing";

fn put(members: &str, extra: Value) -> Value {
    let item: Value =
        serde_json::from_str(&format!(r#"{{"pk": {{"S": "k1"}}, {members}}}"#)).unwrap();
    let mut body = json!({ "TableName": TABLE, "Item": item });
    body.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    body
}

fn answer(operation: &str, body: Value) -> &'static str {
    block_on(async {
        let ctx = context(None).await;
        let result = match operation {
            "put" => crate::put_item::handle_put_item(body, &ctx).await,
            _ => crate::batch_write_item::handle_batch_write_item(body, &ctx).await,
        };
        match result {
            Err(DynamoDbError::SerializationException(_)) => "serialization",
            Err(DynamoDbError::ValidationException(_)) => "validation",
            _ => "other",
        }
    })
}

fn batch(requests: Vec<Value>) -> Value {
    json!({"RequestItems": {TABLE: requests}})
}

fn put_request(members: &str) -> Value {
    json!({"PutRequest": {"Item": put(members, json!({}))["Item"].clone()}})
}

#[test]
fn wrong_json_type_is_a_serialization_exception() {
    for members in [
        r#""a": {"NS": [1]}"#,
        r#""a": {"SS": [1]}"#,
        r#""a": {"BS": [1]}"#,
        r#""a": {"L": [{}, {"S": 1}]}"#,
        r#""a": {"NS": [1]}, "b": {}"#,
        r#""a": {}, "b": {"NS": [1]}"#,
        r#""a": {}, "b": {"N": 1}"#,
        r#""a": {}, "b": {"S": true}"#,
        r#""a": {}, "b": {"M": []}"#,
        r#""a": {}, "b": {"L": {}}"#,
        r#""a": {}, "b": {"SS": "x"}"#,
        r#""a": {}, "b": "x""#,
        r#""a": {}, "b": {"BOOL": "x"}"#,
        r#""a": {}, "b": {"NULL": "on"}"#,
        r#""a": {"SS": []}, "b": {"NS": [1]}"#,
        r#""a": {"M": {"k": {"L": [{"NS": [1]}]}}}"#,
    ] {
        assert_eq!(
            answer("put", put(members, json!({}))),
            "serialization",
            "{members}"
        );
    }
}

#[test]
fn wrong_json_type_comes_ahead_of_the_other_members() {
    let set = r#""a": {"NS": [1]}"#;
    for extra in [
        json!({"ReturnValues": "BOGUS"}),
        json!({"ReturnValues": "ALL_NEW"}),
        json!({"ReturnConsumedCapacity": "X"}),
        json!({"ReturnItemCollectionMetrics": "X"}),
        json!({"TableName": "a"}),
        json!({"TableName": null}),
    ] {
        assert_eq!(
            answer("put", put(set, extra.clone())),
            "serialization",
            "{extra}"
        );
    }
    let mut body = put(set, json!({}));
    body.as_object_mut().unwrap().remove("TableName");
    assert_eq!(answer("put", body), "serialization");
}

#[test]
fn a_string_read_as_a_boolean_is_not_a_type_fault() {
    for word in [
        "true", "false", "TRUE", "False", "yes", "No", "t", "n", "1", "0",
    ] {
        for tag in ["BOOL", "NULL"] {
            let members = format!(r#""a": {{}}, "b": {{"{tag}": "{word}"}}"#);
            assert_eq!(
                answer("put", put(&members, json!({}))),
                "validation",
                "{members}"
            );
            let batched = batch(vec![put_request(&members)]);
            assert_eq!(answer("batch", batched), "validation", "{members}");
        }
    }
    let nested = r#""a": {"L": [{}, {"BOOL": "true"}]}"#;
    assert_eq!(answer("put", put(nested, json!({}))), "validation");
}

#[test]
fn other_faults_keep_their_class() {
    for members in [
        r#""a": {"L": [{}, {}]}"#,
        r#""a": {"NS": []}"#,
        r#""a": {"SS": ["x", "x"]}"#,
    ] {
        assert_eq!(
            answer("put", put(members, json!({}))),
            "validation",
            "{members}"
        );
    }
}

#[test]
fn batch_write_item_answers_the_same() {
    let set = r#""a": {"NS": [1]}"#;
    let key = json!({"DeleteRequest": {"Key": {"pk": {"NS": [1]}}}});
    let filler = |count: usize| -> Vec<Value> {
        (0..count)
            .map(|i| json!({"PutRequest": {"Item": {"pk": {"S": format!("f{i}")}}}}))
            .collect()
    };
    let mut second = filler(1);
    second.push(put_request(set));
    let mut after_empty = filler(1);
    after_empty.push(put_request(r#""a": {}, "b": {"NS": [1]}"#));
    let mut keyed = filler(1);
    keyed.push(key.clone());
    for requests in [
        vec![put_request(set)],
        second,
        after_empty,
        keyed,
        vec![key],
    ] {
        assert_eq!(
            answer("batch", batch(requests.clone())),
            "serialization",
            "{requests:?}"
        );
    }
    // 13 puts on each of two tables are over the request total of 25.
    let over = |last: Value| {
        let mut first = filler(13);
        first.push(last);
        json!({"RequestItems": {TABLE: first, "oracle-1104-missing-b": filler(13)}})
    };
    assert_eq!(answer("batch", over(put_request(set))), "serialization");
    assert_eq!(
        answer("batch", over(put_request(r#""a": {}, "b": {"NS": [1]}"#))),
        "serialization"
    );
    let enum_member = json!({"ReturnConsumedCapacity": "X"});
    let mut body = batch(vec![put_request(set)]);
    body.as_object_mut()
        .unwrap()
        .extend(enum_member.as_object().unwrap().clone());
    assert_eq!(answer("batch", body), "serialization");
}

#[test]
fn over_the_total_a_b_text_without_padding_still_comes_first() {
    // Measured rows of TestBatchTotalCountOrder: over the total, the service
    // reads the values again in request order, and `YQ` ahead of the type
    // fault answers the length text.
    let filler = |count: usize| -> Vec<Value> {
        (0..count)
            .map(|i| json!({"PutRequest": {"Item": {"pk": {"S": format!("f{i}")}}}}))
            .collect()
    };
    let answer = |first: Vec<Value>, second: Vec<Value>| {
        let body = json!({"RequestItems": {TABLE: first, "oracle-1104-missing-b": second}});
        block_on(async {
            let ctx = context(None).await;
            match crate::batch_write_item::handle_batch_write_item(body, &ctx).await {
                Err(DynamoDbError::SerializationException(text)) => text,
                Err(other) => format!("{other:?}"),
                Ok(_) => "ok".to_owned(),
            }
        })
    };
    let last = |requests: &[Value]| {
        let mut first = filler(13 - requests.len());
        first.extend_from_slice(requests);
        first
    };
    let padding = "Base64 encoded length is expected a multiple of 4 bytes but found: 2";
    let delete_key = json!({"DeleteRequest": {"Key": {"pk": {"S": 1}}}});
    for requests in [
        vec![put_request(r#""b": {"B": "YQ"}, "v": {"S": 1}"#)],
        vec![put_request(r#""b": {"B": "YQ"}, "v": {"SS": [1]}"#)],
        vec![
            put_request(r#""b": {"B": "YQ"}"#),
            put_request(r#""v": {"S": 1}"#),
        ],
        vec![put_request(r#""b": {"B": "YQ"}"#), delete_key.clone()],
        vec![put_request(
            r#""m": {"M": {"a": {"B": "YQ"}, "b": {"NS": [1]}}}"#,
        )],
        vec![put_request(r#""l": {"L": [{"B": "YQ"}, {"S": 1}]}"#)],
    ] {
        assert_eq!(answer(last(&requests), filler(13)), padding, "{requests:?}");
    }
    // In request order across the tables: `YQ` in the first table ahead of a
    // type fault in the second answers the length text, and the other way
    // round the type text.
    let yq = last(&[put_request(r#""b": {"B": "YQ"}"#)]);
    let wrong = last(&[put_request(r#""v": {"S": 1}"#)]);
    assert_eq!(answer(yq.clone(), wrong.clone()), padding);
    assert_ne!(answer(wrong, yq), padding);
    let type_first = last(&[put_request(r#""a": {"S": 1}, "b": {"B": "YQ"}"#)]);
    assert_ne!(answer(type_first, filler(13)), padding);
}

#[test]
fn a_type_fault_in_the_second_table_is_read() {
    let body = json!({"RequestItems": {
        TABLE: [put_request(r#""a": {"S": "x"}"#)],
        "oracle-1104-missing-b": [put_request(r#""a": {}, "b": {"NS": [1]}"#)],
    }});
    assert_eq!(answer("batch", body), "serialization");
}

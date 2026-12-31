// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use serde::Deserialize;
use serde_json::{Value, json};

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::CreateTableInput;

use super::{input_error, is_type_fault};

fn error_of(body: &Value) -> DynamoDbError {
    input_error(CreateTableInput::deserialize(body).expect_err("the body must not parse"))
}

fn with(member: &str, value: Value) -> Value {
    let mut body = json!({
        "TableName": "t",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
    });
    body[member] = value;
    body
}

/// A member of the wrong JSON type, at the top level or nested, is the one
/// failure reported before the TableName and Tags checks. A null member, a
/// missing member and an enum value outside its set wait behind them.
#[test]
fn only_a_member_of_the_wrong_type_is_a_type_fault() {
    for (body, fault) in [
        (with("Tags", json!("x")), true),
        (with("KeySchema", json!("x")), true),
        (
            with(
                "KeySchema",
                json!([{"AttributeName": 5, "KeyType": "HASH"}]),
            ),
            true,
        ),
        (with("KeySchema", Value::Null), false),
        (with("BillingMode", json!("FOO")), false),
        (json!({"TableName": "t", "AttributeDefinitions": []}), false),
    ] {
        match error_of(&body) {
            DynamoDbError::SerializationException(msg) => {
                assert_eq!(is_type_fault(&msg), fault, "{body}: {msg}");
            }
            other => panic!("{body}: {other:?}"),
        }
    }
}

#[test]
fn a_missing_table_name_has_the_service_sentence() {
    match error_of(&json!({"KeySchema": [], "AttributeDefinitions": []})) {
        DynamoDbError::ValidationException(msg) => assert_eq!(
            msg,
            "The parameter 'TableName' is required but was not present in the request"
        ),
        other => panic!("{other:?}"),
    }
}

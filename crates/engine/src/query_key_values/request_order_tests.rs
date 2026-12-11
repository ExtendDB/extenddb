// SPDX-License-Identifier: Apache-2.0

//! Tests for the order of the request-time `Query` checks, and for a shape
//! fault reported ahead of them.

use extenddb_core::error::DynamoDbError;
use serde_json::{Value, json};

use super::tests::validate_query_request_body;
use super::tests::{LIMIT_ZERO, NUMERIC_BOB, RCC_BAD, SELECT_BAD, message, one_error};
use super::{LIMIT_BELOW_ONE, validate_query_select};

#[test]
fn request_time_checks_run_limit_then_mix_then_numbers() {
    let bad_number = serde_json::json!({
        "TableName": "t",
        "KeyConditionExpression": "pk = :u",
        "ExpressionAttributeValues": {":u": {"N": "bob"}},
    });

    let mut with_limit = bad_number.clone();
    with_limit["Limit"] = serde_json::json!(0);
    assert_eq!(
        message(validate_query_request_body(&with_limit)).as_deref(),
        Some(LIMIT_BELOW_ONE)
    );

    let mut with_mix = bad_number.clone();
    with_mix["KeyConditions"] = serde_json::json!({
        "pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}
    });
    assert_eq!(
        message(validate_query_request_body(&with_mix)).as_deref(),
        Some(
            "Can not use both expression and non-expression parameters in the same request: \
             Non-expression parameters: {KeyConditions} Expression parameters: {KeyConditionExpression}"
        )
    );

    assert_eq!(
        message(validate_query_request_body(&bad_number)).as_deref(),
        Some(NUMERIC_BOB)
    );

    // A number only a FilterExpression reads, and one nothing reads.
    for body in [
        serde_json::json!({
            "TableName": "t",
            "KeyConditionExpression": "pk = :p",
            "FilterExpression": "a = :n",
            "ExpressionAttributeValues": {":p": {"S": "x"}, ":n": {"N": "bob"}},
        }),
        serde_json::json!({
            "TableName": "t",
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "x"}, ":n": {"N": "bob"}},
        }),
    ] {
        assert_eq!(
            message(validate_query_request_body(&body)).as_deref(),
            Some(NUMERIC_BOB)
        );
    }

    // Legacy KeyConditions alone does not join the mix check; a well-formed
    // request passes.
    let legacy = serde_json::json!({
        "TableName": "t",
        "KeyConditions": {
            "pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}
        },
        "FilterExpression": "a = :n",
        "ExpressionAttributeValues": {":n": {"N": "5"}},
        "Limit": 1,
    });
    assert!(validate_query_request_body(&legacy).is_ok());
}

#[test]
fn enum_checks_sit_on_either_side_of_the_numbers() {
    // Measured 2026-10-24 and 2026-11-11: an invalid ReturnConsumedCapacity is
    // reported ahead of an N value that is not a number, and that value ahead
    // of an invalid Select; a Limit of 0 ahead of either enum.
    let bad_number = serde_json::json!({
        "TableName": "t",
        "KeyConditionExpression": "pk = :u",
        "ExpressionAttributeValues": {":u": {"N": "bob"}},
    });
    let mut rcc = bad_number.clone();
    rcc["ReturnConsumedCapacity"] = serde_json::json!("bad");
    assert_eq!(
        message(validate_query_request_body(&rcc)).as_deref(),
        Some(one_error(RCC_BAD).as_str())
    );
    let mut select = bad_number.clone();
    select["Select"] = serde_json::json!("bad");
    assert_eq!(
        message(validate_query_request_body(&select)).as_deref(),
        Some(NUMERIC_BOB)
    );
    for field in ["ReturnConsumedCapacity", "Select"] {
        let mut limit = bad_number.clone();
        limit[field] = serde_json::json!("bad");
        limit["Limit"] = serde_json::json!(0);
        assert_eq!(
            message(validate_query_request_body(&limit)).as_deref(),
            Some(LIMIT_BELOW_ONE),
            "{field}"
        );
    }
    // With the numbers valid, an invalid Select is still reported, by the
    // check that runs after the expression checks.
    let mut only_select = serde_json::json!({
        "TableName": "t",
        "KeyConditionExpression": "pk = :u",
        "ExpressionAttributeValues": {":u": {"S": "bob"}},
    });
    only_select["Select"] = serde_json::json!("bad");
    assert!(validate_query_request_body(&only_select).is_ok());
    assert!(
        message(validate_query_select(&only_select))
            .is_some_and(|m| m.contains("at 'select' failed to satisfy constraint"))
    );
}

#[test]
fn return_consumed_capacity_is_reported_ahead_of_the_parameter_mix() {
    // Measured 2026-11-11 with each non-expression parameter beside
    // KeyConditionExpression: an invalid ReturnConsumedCapacity is reported
    // ahead of the mix, and the mix ahead of an N value that is not a number
    // and of an invalid Select.
    for (name, value) in [
        ("AttributesToGet", json!(["a"])),
        (
            "QueryFilter",
            json!({"a": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}}),
        ),
        ("ConditionalOperator", json!("AND")),
        (
            "KeyConditions",
            json!({"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}}),
        ),
    ] {
        let mut body = json!({
            "TableName": "t",
            "KeyConditionExpression": "pk = :u",
            "ExpressionAttributeValues": {":u": {"N": "bob"}},
            "Select": "bad",
        });
        body[name] = value;
        let mix = format!(
            "Can not use both expression and non-expression parameters in the same request: \
             Non-expression parameters: {{{name}}} Expression parameters: \
             {{KeyConditionExpression}}"
        );
        assert_eq!(
            message(validate_query_request_body(&body)).as_deref(),
            Some(mix.as_str()),
            "{name}"
        );
        body["ReturnConsumedCapacity"] = json!("bad");
        assert_eq!(
            message(validate_query_request_body(&body)).as_deref(),
            Some(one_error(RCC_BAD).as_str()),
            "{name}"
        );
        body["Limit"] = json!(0);
        assert_eq!(
            message(validate_query_request_body(&body)).as_deref(),
            Some(LIMIT_BELOW_ONE),
            "{name}"
        );
    }
}

#[test]
fn each_member_and_value_is_read_on_its_own_for_a_shape_fault() {
    // Measured 2026-11-23, each body twice, with a table that does not exist.
    // A shape fault is reported past an unknown descriptor or an empty set in
    // another member or value, a number or an `"on"` in `ConsistentRead` is a
    // shape fault, and a member the service reads from a JSON type the typed
    // input refuses leaves the check's answer. Measured 2026-11-24 the same
    // way: a null member and a null name leave the check's answer too. Each
    // row holds the values, the other members and the answer.
    let shape = |text: &str| {
        (
            "SerializationException",
            format!("Start of structure or map found where not expected: {text}"),
        )
    };
    let select_5 = shape("invalid type: integer `5`, expected a string");
    let select_nope = (
        "ValidationException",
        one_error(&super::tests::SELECT_BAD.replace("'bad'", "'NOPE'")),
    );
    let (x1, sx) = (json!({":u": {"X": "1"}}), json!({":p": {"S": "x"}}));
    let rows = [
        (
            x1.clone(),
            json!({"Limit": 0, "Select": 5, "KeyConditionExpression": "pk = :u"}),
            select_5.clone(),
        ),
        (
            x1,
            json!({"Limit": 0, "KeyConditionExpression": "pk = :u"}),
            ("ValidationException", one_error(LIMIT_ZERO)),
        ),
        (
            json!({":p": {"S": "x"}, ":s": {"NS": []}}),
            json!({"Limit": 0, "Select": 5}),
            select_5,
        ),
        (
            json!({":p": {"S": "x"}, ":a": {"NS": []}, ":b": {"S": 5}}),
            json!({"Limit": 0}),
            shape("S value must be a string"),
        ),
        (
            sx.clone(),
            json!({"ConsistentRead": 1, "Select": "NOPE"}),
            shape("invalid type: integer `1`, expected a boolean"),
        ),
        (
            sx.clone(),
            json!({"ConsistentRead": "true", "Select": "NOPE"}),
            select_nope.clone(),
        ),
        (
            sx.clone(),
            json!({"ConsistentRead": "T", "Select": "NOPE"}),
            select_nope.clone(),
        ),
        (
            sx.clone(),
            json!({"ConsistentRead": "on", "Select": "NOPE"}),
            shape(r#"invalid type: string "on", expected a boolean"#),
        ),
        (
            sx.clone(),
            json!({"ScanIndexForward": "true", "Select": "NOPE"}),
            select_nope.clone(),
        ),
        (
            sx.clone(),
            json!({"ScanIndexForward": "0", "Select": "NOPE"}),
            select_nope.clone(),
        ),
        (
            sx.clone(),
            json!({"Limit": 1.5, "Select": "NOPE"}),
            select_nope.clone(),
        ),
        (
            sx.clone(),
            json!({"ScanIndexForward": null, "Select": "NOPE"}),
            select_nope.clone(),
        ),
        (
            sx.clone(),
            json!({"ExpressionAttributeNames": {"#a": null}, "Select": "NOPE"}),
            select_nope,
        ),
        (
            sx,
            json!({"ExpressionAttributeNames": {"#a": null}, "ReturnConsumedCapacity": "NOPE"}),
            (
                "ValidationException",
                one_error(&RCC_BAD.replace("'bad'", "'NOPE'")),
            ),
        ),
    ];
    let mismatches: Vec<String> = rows
        .into_iter()
        .filter_map(|(values, extra, expected)| {
            let body = super::tests::body_with(values, extra);
            // The raw-body checks, then the Select check, as handle_query runs
            // them before it deserializes the body.
            let checked =
                validate_query_request_body(&body).and_then(|()| validate_query_select(&body));
            let answer = match checked {
                Err(DynamoDbError::SerializationException(msg)) => ("SerializationException", msg),
                Err(DynamoDbError::ValidationException(msg)) => ("ValidationException", msg),
                other => panic!("{body}: unexpected answer {other:?}"),
            };
            (answer != expected).then(|| format!("{body}: {answer:?}"))
        })
        .collect();
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}

#[test]
fn a_shape_fault_in_another_field_is_reported_ahead_of_the_checks() {
    // Measured 2026-10-25: a field of the wrong JSON type
    // anywhere in the body answers SerializationException even when a Limit,
    // mix, enum or number check would fail.
    let shape_faults = [
        serde_json::json!({
            "TableName": "t", "KeyConditionExpression": "pk = :p",
            "Limit": 0, "ExpressionAttributeValues": "x",
        }),
        serde_json::json!({
            "TableName": "t", "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeNames": "x",
            "ExpressionAttributeValues": {":p": {"N": "bob"}},
        }),
        serde_json::json!({
            "TableName": "t", "KeyConditionExpression": "pk = :p",
            "Limit": "1", "ExpressionAttributeValues": {":p": {"N": "bob"}},
        }),
        serde_json::json!({
            "TableName": "t", "KeyConditionExpression": "pk = :p",
            "AttributesToGet": {"a": 1}, "ProjectionExpression": "a",
            "ExpressionAttributeValues": {":p": {"S": "x"}},
        }),
        serde_json::json!({
            "TableName": "t", "KeyConditionExpression": "pk = :p",
            "QueryFilter": [1], "FilterExpression": "a = :p",
            "ExpressionAttributeValues": {":p": {"S": "x"}},
        }),
        serde_json::json!({
            "TableName": "t", "KeyConditionExpression": "pk = :p",
            "Select": 5, "ExpressionAttributeValues": {":p": {"N": "bob"}},
        }),
        serde_json::json!({
            "TableName": "t", "KeyConditionExpression": "pk = :p",
            "Limit": 0, "Select": 5, "ExpressionAttributeValues": {":p": {"S": "x"}},
        }),
    ];
    for body in shape_faults {
        assert!(
            matches!(
                validate_query_request_body(&body),
                Err(DynamoDbError::SerializationException(_))
            ),
            "{body}"
        );
    }

    // A string enum value that is not a member is the checks' own answer, not a
    // shape fault.
    let mut select = serde_json::json!({
        "TableName": "t", "KeyConditionExpression": "pk = :p",
        "Limit": 0, "ExpressionAttributeValues": {":p": {"S": "x"}},
    });
    select["Select"] = serde_json::json!("bad");
    assert_eq!(
        message(validate_query_request_body(&select)).as_deref(),
        Some(LIMIT_BELOW_ONE)
    );
    select["ReturnConsumedCapacity"] = serde_json::json!("bad");
    select["Limit"] = serde_json::json!(1);
    assert!(
        message(validate_query_request_body(&select))
            .is_some_and(|m| m.contains("at 'returnConsumedCapacity' failed to satisfy constraint"))
    );

    // A ValidationException the deserializer raises does not preempt a check:
    // an empty NS beside a Limit of 0 answers the Limit text.
    let empty_set = serde_json::json!({
        "TableName": "t", "KeyConditionExpression": "pk = :p",
        "Limit": 0, "ExpressionAttributeValues": {":p": {"S": "x"}, ":s": {"NS": []}},
    });
    assert_eq!(
        message(validate_query_request_body(&empty_set)).as_deref(),
        Some(LIMIT_BELOW_ONE)
    );

    // Neither does an unknown type descriptor, which the deserializer reports
    // as a SerializationException: the service answers the Limit
    // ValidationException in the form that names the value (measured
    // 2026-10-25 and 2026-11-11).
    let unknown_type = serde_json::json!({
        "TableName": "t", "KeyConditionExpression": "pk = :p",
        "Limit": 0, "ExpressionAttributeValues": {":p": {"S": "x"}, ":a": {"X": "1"}},
    });
    assert_eq!(
        message(validate_query_request_body(&unknown_type)).as_deref(),
        Some(one_error(LIMIT_ZERO).as_str())
    );

    // A body that passes every check is left to the handler's deserializer.
    let shape_fault_only = serde_json::json!({
        "TableName": "t", "KeyConditionExpression": "pk = :p",
        "ExpressionAttributeValues": "x",
    });
    assert!(validate_query_request_body(&shape_fault_only).is_ok());
}

#[test]
fn legacy_condition_values_get_the_number_check() {
    // Rows K1 to K16, measured 2026-11-22, each request twice: table `n` has
    // `pk` (N) and `sk` (N) keys and a GSI `ngsi` on `n` (N), and table `s` a
    // `pk` (S) key. K12 (a value of the wrong key type) and K13 (two values
    // for EQ) also fail checks the handler makes after these.
    //
    // Each row holds the row, the members beside `"TableName": "n"`, and the
    // answer (null when the request passes these checks).
    let cond =
        |op: &str, values: Value| json!({"ComparisonOperator": op, "AttributeValueList": values});
    let eq = |n: &str| cond("EQ", json!([{"N": n}]));
    let num = |v: &str| format!("The parameter cannot be converted to a numeric value: {v}");
    let overflow =
        "Number overflow. Attempting to store a number with magnitude larger than supported range";
    let rcc = one_error(&RCC_BAD.replace("'bad'", "'BAD'"));
    let (k1, bob) = (json!({"pk": eq("abc")}), json!({"a": eq("bob")}));
    let between = cond("BETWEEN", json!([{"N": "1"}, {"N": "x"}]));
    let gt = cond("GT", json!([{"N": "1e200"}]));
    let two = cond("EQ", json!([{"N": "abc"}, {"N": "1"}]));
    let sx = cond("EQ", json!([{"S": "x"}]));
    let sy = cond("EQ", json!([{"S": "y"}]));
    let several = cond("EQ", json!([{"S": "x", "N": "1"}]));
    let (foo, foo_bob) = (
        cond("FOO", json!([{"S": "x"}])),
        cond("FOO", json!([{"N": "bob"}])),
    );
    let (empty, between_one) = (
        cond("EQ", json!([{}])),
        cond("BETWEEN", json!([{"N": "1"}])),
    );
    let (values, names) = (json!({":v": {"S": "x"}}), json!({"#a": "a"}));
    let long_key = json!({ format!(":{}", "a".repeat(300)): {"S": "x"} });
    let kx = json!({"pk": sx});
    let select = one_error(&SELECT_BAD.replace("'bad'", "'BAD'"));
    let rows = [
        json!(["K1", {"KeyConditions": k1}, num("abc")]),
        json!(["K2", {"KeyConditions": {"pk": eq("")}}, num("")]),
        json!(["K9", {"KeyConditions": {"pk": eq(" 5")}}, num(" 5")]),
        json!(["K3", {"KeyConditions": {"pk": eq("1"), "sk": between}}, num("x")]),
        json!(["K4", {"KeyConditions": {"pk": eq("1"), "sk": gt}}, overflow]),
        json!(["K10", {"KeyConditions": {"pk": eq("1")}}, null]),
        json!(["K14", {"IndexName": "ngsi", "KeyConditions": {"n": eq("abc")}}, num("abc")]),
        json!(["K15", {"IndexName": "ngsi", "KeyConditions": {"n": eq("")}}, num("")]),
        json!(["K12", {"TableName": "s", "KeyConditions": k1}, num("abc")]),
        json!(["K13", {"KeyConditions": {"pk": two}}, num("abc")]),
        json!(["K5", {"KeyConditions": k1, "Select": "BAD"}, num("abc")]),
        json!(["K6", {"KeyConditions": k1, "ReturnConsumedCapacity": "BAD"}, rcc]),
        json!(["K8", {"KeyConditions": k1, "Limit": 0}, LIMIT_BELOW_ONE]),
        json!(["K11", {"KeyConditions": k1, "FilterExpression": "a = :v",
            "ExpressionAttributeValues": {":v": {"N": "bob"}}}, NUMERIC_BOB]),
        json!(["K7", {"KeyConditions": k1, "QueryFilter": bob}, NUMERIC_BOB]),
        json!(["K16", {"KeyConditions": {"pk": eq("1")}, "QueryFilter": bob}, NUMERIC_BOB]),
        // Rows P1 to P25, measured 2026-12-03 on a table that does not exist,
        // each request twice. A null row passes these checks. On a table that
        // exists, the handler then gives the service's text to P1 to P6, P11,
        // P12, P16 and P17, and its own text to P7, P8, P9 and P21.
        json!(["P1", {"KeyConditions": k1, "QueryFilter": {"a": sx},
            "ConditionalOperator": "OR"}, null]),
        json!(["P2", {"KeyConditions": k1, "ConditionalOperator": "OR"}, null]),
        json!(["P3", {"KeyConditions": k1, "ExpressionAttributeValues": values}, null]),
        json!(["P4", {"KeyConditions": k1, "ExpressionAttributeNames": names}, null]),
        json!(["P5", {"KeyConditions": k1, "QueryFilter": {"a": several}}, null]),
        json!(["P6", {"KeyConditions": k1, "QueryFilter": {"a": empty}}, null]),
        json!(["P7", {"KeyConditions": k1, "QueryFilter": {"a": foo}}, null]),
        json!(["P8", {"KeyConditions": k1, "QueryFilter": {"a": between_one}}, null]),
        json!(["P9", {"KeyConditions": k1, "QueryFilter": {"a": sx, "b": sy},
            "ConditionalOperator": "XOR"}, null]),
        json!(["P23", {"KeyConditions": k1, "QueryFilter": {"a": sx, "b": sy},
            "ConditionalOperator": "AND"}, num("abc")]),
        json!(["P25", {"KeyConditions": k1, "QueryFilter": {"a": sx}}, num("abc")]),
        json!(["P13", {"KeyConditions": k1, "QueryFilter": {"a": several}, "Select": "BAD"},
            select]),
        json!(["P11", {"KeyConditions": kx, "QueryFilter": bob,
            "ExpressionAttributeValues": values}, null]),
        json!(["P12", {"KeyConditions": kx, "QueryFilter": bob, "ConditionalOperator": "OR"},
            null]),
        json!(["P16", {"KeyConditions": kx, "QueryFilter": bob,
            "ExpressionAttributeNames": names}, null]),
        json!(["P15", {"KeyConditions": kx, "QueryFilter": {"a": foo_bob}}, NUMERIC_BOB]),
        json!(["P17", {"KeyConditions": kx, "QueryFilter": {"a": several, "b": eq("bob")}}, null]),
        json!(["P18", {"KeyConditions": kx, "QueryFilter": {"a": eq("bob"), "b": several}},
            NUMERIC_BOB]),
        json!(["P21", {"KeyConditions": kx, "QueryFilter": {"a": eq("bob"), "b": sy},
            "ConditionalOperator": "XOR"}, null]),
        // Rows P28 to P30, measured 2026-12-07 in the same way: the handler's
        // deserializer then answers `ExpressionAttributeValues must not be
        // empty`, as the service does.
        json!(["P28", {"KeyConditions": k1, "ExpressionAttributeValues": {}}, null]),
        json!(["P29", {"KeyConditions": k1, "FilterExpression": "a = :v",
            "ExpressionAttributeValues": {}}, null]),
        json!(["P30", {"KeyConditions": {"pk": eq("1")}, "QueryFilter": bob,
            "ExpressionAttributeValues": {}}, null]),
        // Not measured on the service. X1 to X4 hold a map that the
        // `ExpressionAttributeValues` deserializer refuses: a key that is not
        // `:` and a name, a key over 255 bytes, `{"NULL": false}` and an empty
        // set. The deserializer then answers them with main's texts. X0 holds
        // a map that it reads.
        json!(["X1", {"KeyConditions": k1, "FilterExpression": "a = :v",
            "ExpressionAttributeValues": {"v": {"S": "x"}}}, null]),
        json!(["X2", {"KeyConditions": k1, "FilterExpression": "a = :v",
            "ExpressionAttributeValues": long_key}, null]),
        json!(["X3", {"KeyConditions": k1, "FilterExpression": "a = :v",
            "ExpressionAttributeValues": {":v": {"NULL": false}}}, null]),
        json!(["X4", {"KeyConditions": k1, "FilterExpression": "a = :v",
            "ExpressionAttributeValues": {":v": {"SS": []}}}, null]),
        json!(["X0", {"KeyConditions": k1, "FilterExpression": "a = :v",
            "ExpressionAttributeValues": values}, num("abc")]),
    ];
    for row in rows {
        let mut body = json!({"TableName": "n"});
        for (member, value) in row[1].as_object().into_iter().flatten() {
            body[member] = value.clone();
        }
        // The raw-body checks, then the Select check, as check_request runs
        // them.
        let got = validate_query_request_body(&body).and_then(|()| validate_query_select(&body));
        assert_eq!(message(got).as_deref(), row[2].as_str(), "{}", row[0]);
    }
}

#[test]
fn repeated_attributes_to_get_name_is_reported_ahead_of_the_parameter_mix() {
    // Measured in Nov 2026 (issue #1852 comment): a Query with a
    // KeyConditionExpression and AttributesToGet ["a", "a"] answers the
    // duplicate text, not the mix.
    let duplicate =
        "One or more parameter values were invalid: Duplicate value in attribute name: a";
    let kce = json!({
        "TableName": "t",
        "KeyConditionExpression": "pk = :k",
        "ExpressionAttributeValues": {":k": {"S": "x"}},
    });
    let with = |names: Value| {
        let mut body = kce.clone();
        body["AttributesToGet"] = names;
        body
    };
    assert_eq!(
        message(validate_query_request_body(&with(json!(["a", "a"])))).as_deref(),
        Some(duplicate)
    );
    // Distinct names still meet the mix check.
    assert_eq!(
        message(validate_query_request_body(&with(json!(["a", "b"])))).as_deref(),
        Some(
            "Can not use both expression and non-expression parameters in the same request: \
             Non-expression parameters: {AttributesToGet} Expression parameters: {KeyConditionExpression}"
        )
    );
    // Legacy KeyConditions with the repeat, no mix: the duplicate text.
    let legacy = json!({
        "TableName": "t",
        "KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}},
        "AttributesToGet": ["a", "a"],
    });
    assert_eq!(
        message(validate_query_request_body(&legacy)).as_deref(),
        Some(duplicate)
    );
}

#[test]
fn a_bad_attributes_to_get_name_is_reported_ahead_of_every_parameter_mix() {
    // Measured in Dec 2026: the duplicate text, not the mix, for each row,
    // also when the expression does not parse. The empty and oversized
    // names follow the same walk.
    let message_of = |body: Value| message(validate_query_request_body(&body)).unwrap();
    let rows = [
        json!({"KeyConditionExpression": "pk = :k", "ProjectionExpression": "b",
               "ExpressionAttributeValues": {":k": {"S": "x"}}}),
        json!({"KeyConditionExpression": "pk = :k", "FilterExpression": "b = :k",
               "ExpressionAttributeValues": {":k": {"S": "x"}}}),
        json!({"KeyConditionExpression": "pk = :k", "QueryFilter": {"b": {
               "ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}},
               "ExpressionAttributeValues": {":k": {"S": "x"}}}),
        json!({"KeyConditionExpression": "pk = :k", "ConditionalOperator": "AND",
               "ExpressionAttributeValues": {":k": {"S": "x"}}}),
        json!({"KeyConditionExpression": "pk = :k",
               "KeyConditions": {"pk": {"ComparisonOperator": "EQ",
               "AttributeValueList": [{"S": "x"}]}},
               "ExpressionAttributeValues": {":k": {"S": "x"}}}),
        json!({"KeyConditions": {"pk": {"ComparisonOperator": "EQ",
               "AttributeValueList": [{"S": "x"}]}}, "ProjectionExpression": "b"}),
        json!({"KeyConditions": {"pk": {"ComparisonOperator": "EQ",
               "AttributeValueList": [{"S": "x"}]}}, "FilterExpression": "b ="}),
        json!({"KeyConditionExpression": "pk =", "ProjectionExpression": "("}),
    ];
    let large = "m".repeat(65_536);
    let lists = [
        (
            json!(["a", "a"]),
            "One or more parameter values were invalid: Duplicate value in attribute name: a",
        ),
        (json!(["a", "", "a"]), "Empty attribute name"),
        (
            json!([large, "a", "a"]),
            "Attribute name is too large, must be less than 65536 bytes",
        ),
    ];
    for (names, text) in &lists {
        for (i, extra) in rows.iter().enumerate() {
            let mut body = extra.clone();
            body["TableName"] = json!("t");
            body["AttributesToGet"] = names.clone();
            assert_eq!(message_of(body.clone()), *text, "row {i}");
        }
    }
}

#[test]
fn an_unreadable_value_or_a_null_name_keeps_the_mix_ahead_of_a_repeat() {
    // Measured in Dec 2026: both answer the mix text first.
    let mix_start = "Can not use both expression and non-expression parameters in the same request";
    let rows = [
        json!({"TableName": "t", "KeyConditionExpression": "pk = :k",
               "ExpressionAttributeValues": {":k": {"N": "bob", "S": "x"}},
               "AttributesToGet": ["a", "a"]}),
        json!({"TableName": "t", "KeyConditionExpression": "pk = :k",
               "ExpressionAttributeNames": {"#n": null},
               "ExpressionAttributeValues": {":k": {"S": "x"}},
               "AttributesToGet": ["a", "a"]}),
    ];
    for (i, body) in rows.iter().enumerate() {
        let got = message(validate_query_request_body(body)).unwrap_or_default();
        assert!(got.starts_with(mix_start), "row {i}: {got}");
    }
}

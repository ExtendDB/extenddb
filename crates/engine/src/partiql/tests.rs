// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use extenddb_core::partiql::parse;

fn message(err: DynamoDbError) -> String {
    match err {
        DynamoDbError::ValidationException(m) => m,
        other => panic!("expected ValidationException, got {other:?}"),
    }
}

#[test]
fn a_translated_expression_may_reach_sixteen_bytes_a_statement_character() {
    let classic = LimitsConfig::default();
    let translated = translation_limits(&classic);
    assert_eq!(translated.max_expression_length_bytes, 131_072);
    assert_eq!(translated.max_expression_tokens, 131_072);
    // The other limits are the caller's.
    assert_eq!(
        translated.max_expression_depth,
        classic.max_expression_depth
    );
    assert_eq!(
        translated.max_attribute_name_bytes,
        classic.max_attribute_name_bytes
    );
    // The PartiQL parser counts the statement's operators instead.
    assert_eq!(classic.max_expression_operators, 300);
    assert_eq!(translated.max_expression_operators, usize::MAX);
}

#[test]
fn the_expression_prefix_is_dropped() {
    let sentence = "Incorrect operand type for operator or function; operator or function: <, \
                    operand type: BOOL";
    for kind in [
        "FilterExpression",
        "ConditionExpression",
        "KeyConditionExpression",
        "UpdateExpression",
        "ProjectionExpression",
    ] {
        let err = DynamoDbError::ValidationException(format!("Invalid {kind}: {sentence}"));
        assert_eq!(message(bare_expression_error(err)), sentence, "{kind}");
    }
}

#[test]
fn the_single_item_write_wrapper_is_dropped_with_the_prefix() {
    let sentence = "Two document paths overlap with each other; must remove or rewrite \
                    one of these paths; path one: [a], path two: [a]";
    let wrapped = crate::expression_helpers::single_item_write_prefix(
        DynamoDbError::ValidationException(format!("Invalid UpdateExpression: {sentence}")),
    );
    assert_eq!(
        message(wrapped.clone()),
        format!("1 validation error detected: Invalid UpdateExpression: {sentence}")
    );
    assert_eq!(message(bare_expression_error(wrapped)), sentence);
    // A message the wrapper did not add keeps its `1 validation error
    // detected: `.
    let enum_refusal = "1 validation error detected: Value 'X' at 'returnValues' failed to \
                        satisfy constraint: Member must satisfy enum value set: [NONE, \
                        ALL_OLD]";
    assert_eq!(
        message(bare_expression_error(DynamoDbError::ValidationException(
            enum_refusal.to_owned()
        ))),
        enum_refusal
    );
}

#[test]
fn other_errors_pass_through_unchanged() {
    let plain = DynamoDbError::ValidationException(
        "One or more parameter values were invalid: Missing the key pk in the item".to_owned(),
    );
    assert_eq!(
        message(bare_expression_error(plain)),
        "One or more parameter values were invalid: Missing the key pk in the item"
    );
    let other = bare_expression_error(DynamoDbError::ResourceNotFoundException(
        "Requested resource not found".to_owned(),
    ));
    assert!(matches!(other, DynamoDbError::ResourceNotFoundException(_)));
}

#[test]
fn parameters_are_checked_as_the_request_carries_them() {
    assert_eq!(check_parameters(None), Ok(()));
    let body: Value = serde_json::json!({
        "Parameters": [{"S": "a"}, {"L": [{"N": "1"}, {"N": "1e99999999999"}]}]
    });
    assert_eq!(
        check_parameters(body.get("Parameters")),
        Err("The parameter cannot be converted to a numeric value: 1e99999999999".to_owned())
    );
    let body: Value = serde_json::json!({ "Parameters": [{"N": ""}] });
    assert_eq!(
        check_parameters(body.get("Parameters")),
        Err("The parameter cannot be converted to a numeric value".to_owned())
    );
}

#[test]
fn a_parameter_of_the_wrong_json_type_in_any_statement_fails_the_request() {
    // (measured 2026-11-06: a content problem in an earlier statement,
    // or in the same one, does not come first)
    let body = serde_json::json!({ "Statements": [
        { "Statement": "x", "Parameters": [{"SS": []}] },
        { "Statement": "y" },
        { "Statement": "z", "Parameters": [{"S": "a"}, {"SS": [1]}] },
    ]});
    match check_request_parameter_types(member_parameters(body.get("Statements"))) {
        Err(DynamoDbError::SerializationException(message)) => assert_eq!(
            message,
            "Start of structure or map found where not expected: SS member must be a string"
        ),
        other => panic!("expected a SerializationException, got {other:?}"),
    }
    let body = serde_json::json!({ "Parameters": [{"SS": []}, {"X": 1}, {"S": null}] });
    assert!(check_request_parameter_types([body.get("Parameters")]).is_ok());
    assert!(check_request_parameter_types(member_parameters(None)).is_ok());
}

#[test]
fn a_parameter_is_read_without_the_members_the_model_ignores() {
    let body = serde_json::json!({
        "Statement": "x",
        "Parameters": [{"S": "a", "X": "1"}, {"N": "10", "B": null}],
    });
    let req = SingleRequest::from_body(&body).unwrap();
    assert_eq!(
        req.parameters,
        vec![
            AttributeValue::S("a".to_owned()),
            AttributeValue::N("10".to_owned())
        ]
    );
    assert_eq!(req.parameter_numbers, vec![None, Some("10".to_owned())]);
}

/// The statement checks of `sql` with the parameters `params`.
fn checked(sql: &str, params: &[AttributeValue]) -> Result<(), String> {
    check_statement(&parse(sql).unwrap(), params, sql)
}

const OPERAND_TYPE: &str = "Incorrect operand type for operator or function; operator or function: <, operand type: \
     BOOL";

#[test]
fn statement_checks_run_the_table_name_rule_first() {
    // A number in a condition is refused by the parser; one in a SET
    // value is left to these checks.
    for sql in [
        "UPDATE \"t\" SET q = 1e126 WHERE pk = 'a'",
        "UPDATE \"t\" SET q = size(m) WHERE pk = 'a'",
    ] {
        assert_eq!(
            checked(sql, &[]),
            Err(
                "Table name should be within the length [3, 255] and only contain 'a-z', \
                 'A-Z', '0-9', '-', '_', '.'."
                    .to_owned()
            ),
            "{sql}"
        );
    }
}

#[test]
fn a_projected_call_is_checked_after_the_name_rule_and_before_literals() {
    const PROJECTED_CALL: &str = "Unexpected path component at 1:8:5";
    assert_eq!(
        checked("SELECT COUNT(*) FROM \"t\" WHERE pk = 'a'", &[]),
        Err(
            "Table name should be within the length [3, 255] and only contain 'a-z', \
             'A-Z', '0-9', '-', '_', '.'."
                .to_owned()
        )
    );
    for sql in [
        "SELECT COUNT(*) FROM \"tbl\" WHERE pk = 1e126",
        "SELECT COUNT(*) FROM \"tbl\" WHERE pk = 'a' AND v < true",
    ] {
        assert_eq!(checked(sql, &[]), Err(PROJECTED_CALL.to_owned()), "{sql}");
    }
}

#[test]
fn statement_checks_run_overlapping_update_paths_last() {
    assert_eq!(
        checked("UPDATE \"tbl\" SET q = 1, q = 2 WHERE pk = 'a'", &[]),
        Err(
            "Two document paths overlap with each other; must remove or rewrite one of \
             these paths; path one: [q], path two: [q]"
                .to_owned()
        )
    );
    assert!(
        checked("UPDATE \"tbl\" SET q = 1e126, q = 2 WHERE pk = 'a'", &[])
            .unwrap_err()
            .starts_with("Number overflow.")
    );
    // (measured 2026-11-06, in both orders)
    for sql in [
        "UPDATE \"tbl\" SET a = size(m), a = 1 WHERE pk = 'a'",
        "UPDATE \"tbl\" SET a = 1, a = size(m) WHERE pk = 'a'",
    ] {
        assert_eq!(
            checked(sql, &[]),
            Err("The function is not allowed in an update expression; function: size".to_owned()),
            "{sql}"
        );
    }
}

#[test]
fn the_written_values_are_checked_after_the_operand_types() {
    // (measured 2026-11-06, with a literal and with a parameter)
    let params = [AttributeValue::Bool(true)];
    for (sql, params) in [
        (
            "UPDATE \"tbl\" SET q = 1e126 WHERE pk = 'a' AND val < ?",
            &params[..],
        ),
        (
            "UPDATE \"tbl\" SET q = 1e126 WHERE pk = 'a' AND val < true",
            &[],
        ),
        (
            "UPDATE \"tbl\" SET q = size(m) WHERE pk = 'a' AND val < ?",
            &params[..],
        ),
        (
            "UPDATE \"tbl\" SET q = upper(m) WHERE pk = 'a' AND val < true",
            &[],
        ),
        (
            "UPDATE \"tbl\" SET q = <<>> WHERE pk = 'a' AND val < true",
            &[],
        ),
        (
            "SELECT * FROM \"tbl\" WHERE pk = 1 AND val < ?",
            &params[..],
        ),
    ] {
        assert_eq!(checked(sql, params), Err(OPERAND_TYPE.to_owned()), "{sql}");
    }
}

#[test]
fn the_condition_literals_are_checked_before_the_operand_types() {
    // (measured 2026-11-06, in both orders)
    for sql in [
        "UPDATE \"tbl\" SET a = 1 WHERE pk = 'a' AND v = <<>> AND val < true",
        "UPDATE \"tbl\" SET a = 1 WHERE pk = 'a' AND val < true AND v = <<>>",
        "SELECT * FROM \"tbl\" WHERE pk = 'a' AND val < true AND v = <<>>",
        "UPDATE \"tbl\" SET a = size(m) WHERE pk = 'a' AND v = <<>>",
    ] {
        assert_eq!(
            checked(sql, &[]),
            Err("Empty bags are not supported".to_owned()),
            "{sql}"
        );
    }
}

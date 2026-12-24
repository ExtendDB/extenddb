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
    assert_eq!(translated.max_expression_values_bytes, usize::MAX);
    assert_eq!(translated.max_resolved_expression_bytes, usize::MAX);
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
fn only_a_translated_condition_takes_a_condition_function_as_an_operand() {
    let classic = LimitsConfig::default();
    let translated = translation_limits(&classic);
    assert!(!classic.condition_function_operands);
    assert!(translated.condition_function_operands);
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
fn a_set_call_whose_first_argument_is_not_its_target_comes_after_the_condition() {
    const SET_ADD: &str = "The first argument to SET_ADD must equal the assignment value at 1:22:7";
    for (sql, expected) in [
        (
            "UPDATE \"tbl\" SET x = set_add(z, 1) WHERE pk = 'a' AND y BETWEEN 1 AND 'b'",
            "The BETWEEN operator requires same data type for lower and upper bounds; lower \
             bound operand: AttributeValue: {N:1}, upper bound operand: AttributeValue: {S:b}",
        ),
        (
            "UPDATE \"tbl\" SET x = set_add(z, 1) WHERE pk = 'a' AND x > true",
            "Incorrect operand type for operator or function; operator or function: >, \
             operand type: BOOL",
        ),
        (
            "UPDATE \"tbl\" SET x = set_add(z, 1), y = 1e126 WHERE pk = 'a'",
            SET_ADD,
        ),
        (
            "UPDATE \"tbl\" SET x = set_add(z, 1), y = -0.0 WHERE pk = 'a'",
            SET_ADD,
        ),
    ] {
        assert_eq!(checked(sql, &[]), Err(expected.to_owned()), "{sql}");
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

/// UPDATE statements whose SET values hold 301 operators, alone or with
/// one more assignment or condition, the parameters of the request, and
/// the answer of these checks: the service's answer before it reads the
/// table, or `Ok(())` for arithmetic on a literal, or on a `?` bound to
/// a value, that is not a number, which the translation refuses for its
/// type (measured in us-east-1 on 2026-11-24 and 2026-11-28, each
/// statement twice, with the assignment beside the 301, on 2026-11-29
/// with it written first and written last, on 2026-12-12 for the
/// repeated key, on 2026-12-13, each statement twice, in both places,
/// on a table that exists and on one that does not, and on 2026-12-14
/// four times for a sign on the right of the 301st operator). The answer
/// of a sign, of a call with the wrong number of arguments and of
/// arithmetic on a value that is not a number depends on where it is
/// written; the rest do not. tests/test_partiql_limits.py sends the same
/// statements.
fn set_operator_counts() -> Vec<(String, Vec<AttributeValue>, Result<(), String>)> {
    let ops = |n: usize| {
        (0..n)
            .map(|i| format!("x{i} = a + 1"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let flat = ops(301);
    let groups = |n: usize| format!("y = {}'x'{}", "(".repeat(n), " + 1)".repeat(n));
    let calls_and_groups = |n: usize| {
        format!(
            "y = {}'x'+1{}",
            "(if_not_exists(b,".repeat(n),
            ")+1)+1".repeat(n)
        )
    };
    let update = |sets: &str| format!("UPDATE \"tbl\" SET {sets} WHERE pk = 'q'");
    let count = || Err(too_many_operators());
    let overflow = "Number overflow. Attempting to store a number with magnitude larger than \
                    supported range under root";
    let nesting = |step: &str| {
        format!(
            "Nesting Levels have exceeded supported limits under root{}",
            step.repeat(32)
        )
    };
    let lists = format!("y = {}1{}", "[".repeat(33), "]".repeat(33));
    let maps = format!("y = {}1{}", "{'a': ".repeat(33), "}".repeat(33));
    let operands = |name: &str, count: usize| {
        Err(format!(
            "Incorrect number of operands for operator or function; operator or function: \
             {name}, number of operands: {count}"
        ))
    };
    let mut rows = vec![
        (update(&ops(300)), Ok(())),
        (update(&flat), count()),
        (format!("{} RETURNING ALL NEW *", update(&flat)), count()),
        (
            format!("UPDATE \"tbl\" SET {flat} WHERE pk = 'q' AND pk = 'r'"),
            count(),
        ),
        (
            update(&format!(
                "x = {}1{}",
                "if_not_exists(x, ".repeat(301),
                ")".repeat(301)
            )),
            count(),
        ),
        (update(&format!("y = -a, {flat}")), operands("-", 1)),
        (update(&format!("{flat}, y = -a")), count()),
        (update(&format!("{}, y = -(a + 1)", ops(300))), count()),
        (
            update(&format!("{}, y = 'x' + -b", ops(300))),
            operands("-", 1),
        ),
        // Not measured: a sign or a string sum in a call that is the
        // 301st operator, or on the right of the 301st (main's answers).
        (
            update(&format!("{}, y = if_not_exists(c, -b)", ops(300))),
            operands("-", 1),
        ),
        (
            update(&format!("{}, y = 'x' + if_not_exists(c, -b)", ops(300))),
            operands("-", 1),
        ),
        (
            update(&format!("{}, y = if_not_exists(c, 'x' + a)", ops(300))),
            Ok(()),
        ),
        (update(&format!("{}, y = 1 + ('x' + a)", ops(300))), Ok(())),
        // A SET value that holds more than 301 operators round the
        // string and before it: 299 calls, each on the right of a `1+`,
        // round 300 sums and the string. The count keeps the
        // translation within the stack (see the parser's `walk`).
        (
            update(&format!(
                "y = {}{}1{} + ('x' + 1){}",
                "1+if_not_exists(b,".repeat(299),
                "(".repeat(300),
                "+1)".repeat(300),
                ")".repeat(299)
            )),
            count(),
        ),
        (
            update(&format!("y = if_not_exists(a, 1, 2), {flat}")),
            operands("if_not_exists", 3),
        ),
        (
            format!("UPDATE \"tbl\" SET {flat} WHERE pk = 'q' AND x < true"),
            Err(OPERAND_TYPE.to_owned()),
        ),
        (
            format!("UPDATE \"tbl\" SET {flat} WHERE pk = 'q' AND b = <<>>"),
            Err("Empty bags are not supported".to_owned()),
        ),
        // The service names another path second when other paths come
        // before the pair (`[x129]` after the 301, `[x2]` after three).
        (
            update(&format!("q = 1, q = 2, {flat}")),
            Err(
                "Two document paths overlap with each other; must remove or rewrite one \
                 of these paths; path one: [q], path two: [q]"
                    .to_owned(),
            ),
        ),
        // Arithmetic on a literal that holds no more than the 301st
        // operator, then past it.
        (update(&format!("y = 'x' - a, {flat}")), Ok(())),
        (update(&format!("{}, y = 'x' + a", ops(300))), Ok(())),
        (update(&format!("{}, y = a + 'x'", ops(300))), Ok(())),
        (
            update(&format!("{}, y = 'x' + a, z = a + 1", ops(299))),
            Ok(()),
        ),
        (update(&format!("{}, y = (a + 1) + 'x'", ops(300))), count()),
        (
            update(&format!("y = if_not_exists(b, 'x' + a), {flat}")),
            Ok(()),
        ),
        // The string in 300 groups, each closed by a `+ 1`, then in 301,
        // and in 150 and 151 levels of a call in a group, each closed by a
        // `+1`. The service gives the operand type for 301 groups and 151
        // levels too (measured at 301, 400 and 1000 groups, and at 151 and
        // 300 levels); the count keeps the translation within 300 groups
        // and calls (see the parser's `walk`).
        (update(&groups(300)), Ok(())),
        (update(&groups(301)), count()),
        (update(&calls_and_groups(150)), Ok(())),
        (update(&calls_and_groups(151)), count()),
    ];
    for literal in ["'x'", "true", "null", "[1]", "{'a': 1}", "<<1>>", "<<'a'>>"] {
        for value in [format!("y = {literal} + a"), format!("y = a + {literal}")] {
            rows.push((update(&format!("{value}, {flat}")), Ok(())));
            rows.push((update(&format!("{flat}, {value}")), count()));
        }
    }
    for (value, want) in [
        ("y = 1e200", overflow.to_owned()),
        ("y = 1e126", overflow.to_owned()),
        (
            "y = size(a)",
            "The function is not allowed in an update expression; function: size".to_owned(),
        ),
        (lists.as_str(), nesting("[0]")),
        (maps.as_str(), nesting(".a")),
        ("y = ?", PARAMETER_COUNT_MISMATCH.to_owned()),
        (
            "y = <<1, 'a'>>",
            "Unsupported data type in Bag. DynamoDB only supports either numbers or \
             strings in bags"
                .to_owned(),
        ),
        (
            "\"\" = 1",
            "Path component cannot be an empty string".to_owned(),
        ),
        ("y = <<>>", "Empty bags are not supported".to_owned()),
        (
            "y = <<1, 1.0>>",
            "One or more parameter values were invalid: Input collection [1, 1.0] contains \
             duplicates! under root"
                .to_owned(),
        ),
        (
            "y = <<'a', 'a'>>",
            "One or more parameter values were invalid: Input collection [a, a] contains \
             duplicates."
                .to_owned(),
        ),
    ] {
        rows.push((update(&format!("{value}, {flat}")), Err(want.clone())));
        rows.push((update(&format!("{flat}, {value}")), Err(want)));
    }
    // The refusals that name where the call or the number is written.
    for sets in [format!("y = foo(a), {flat}"), format!("{flat}, y = foo(a)")] {
        let sql = update(&sets);
        let column = sql.find("foo(").unwrap() + 1;
        rows.push((
            sql,
            Err(format!("Unrecognized function: foo at 1:{column}:3")),
        ));
    }
    for sets in [format!("y = -0.0, {flat}"), format!("{flat}, y = -0.0")] {
        let sql = update(&sets);
        let column = sql.find("-0.0").unwrap() + 2;
        rows.push((
            sql,
            Err(format!(
                "Negative zero decimal is not supported under key root at 1:{column}:3"
            )),
        ));
    }
    let mut rows: Vec<_> = rows
        .into_iter()
        .map(|(sql, want)| (sql, Vec::new(), want))
        .collect();
    // A `?` bound to a value is answered as the same literal is.
    let string = AttributeValue::S("x".to_owned());
    for (sets, value, want) in [
        (format!("y = ? + a, {flat}"), string.clone(), Ok(())),
        (format!("{flat}, y = ? + a"), string, count()),
        (
            format!("y = ? + a, {flat}"),
            AttributeValue::N("1".to_owned()),
            count(),
        ),
    ] {
        rows.push((update(&sets), vec![value], want));
    }
    rows
}

#[test]
fn too_few_parameters_are_refused_and_more_are_not() {
    let stmt = parse("UPDATE \"t\" SET a = ? WHERE pk = ? AND sk = 's'").unwrap();
    assert_eq!(
        check_parameter_count(&stmt, 1),
        Err(PARAMETER_COUNT_MISMATCH.to_owned())
    );
    assert!(check_parameter_count(&stmt, 2).is_ok());
    assert!(check_parameter_count(&stmt, 3).is_ok());
    let quoted = parse("UPDATE \"t\" SET a = '?' WHERE pk = 'k'").unwrap();
    assert!(check_parameter_count(&quoted, 0).is_ok());
}

#[test]
fn the_operator_count_of_the_set_values_comes_after_the_other_checks() {
    for (sql, params, want) in set_operator_counts() {
        let got = parse_for_execute_statement(&sql, &params)
            .map_err(|e| e.message)
            .and_then(|statement| check_statement(&statement, &params, &sql));
        assert_eq!(got, want, "{} ... {}", &sql[..40], &sql[sql.len() - 60..]);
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

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The order of the checks around the operator count and the syntax
//! error, as measured on the service.

use super::*;
use extenddb_core::limits::LimitsConfig;

// Operator cap placement, measured 2026-10-25 (us-east-1).

fn chain(n: usize) -> String {
    vec!["#v = :v"; n].join(" OR ")
}

/// Resolve `expr` with `#v` defined, `:v` an S, `:b` a BOOL and `:n` an N.
fn resolve(expr: &str) -> Result<(Option<Expr>, ExpressionMaps), DynamoDbError> {
    let names = HashMap::from([("#v".to_owned(), "v".to_owned())]);
    let values = HashMap::from([
        (":v".to_owned(), AttributeValue::S("x".to_owned())),
        (":b".to_owned(), AttributeValue::Bool(true)),
        (":n".to_owned(), AttributeValue::N("1".to_owned())),
    ]);
    resolve_condition(
        Some(expr),
        Some(&names),
        Some(&values),
        None,
        None,
        &LimitsConfig::default(),
    )
}

fn resolve_err(expr: &str) -> String {
    match resolve(expr) {
        Err(DynamoDbError::ValidationException(msg)) => msg,
        other => panic!("expected ValidationException, got {other:?}"),
    }
}

#[test]
fn count_over_the_cap_is_refused_with_the_full_count() {
    // 151 comparisons and 150 ORs: 301 [a30].
    assert_eq!(
        resolve_err(&chain(151)),
        "Invalid ConditionExpression: The expression contains too many operators; operator count: 301"
    );
    // 150 comparisons and 149 ORs: 299, accepted [a30].
    assert!(resolve(&chain(150)).is_ok());
}

#[test]
fn placeholder_and_operand_faults_beat_the_count() {
    // The service's answers of 2026-11-19 (us-east-1) on PutItem; [p17] of
    // 2026-10-25 for the BOOL operand.
    let rows = [
        (
            "p01",
            format!("{} OR #v = :zz", chain(151)),
            "An expression attribute value used in expression is not defined; attribute value: :zz",
        ),
        (
            "p02",
            format!("{} OR #x = :v", chain(151)),
            "An expression attribute name used in the document path is not defined; attribute name: #x",
        ),
        (
            "p03",
            format!("{} OR begins_with(#v, :n)", chain(151)),
            "Incorrect operand type for operator or function; operator or function: begins_with, operand type: N",
        ),
        (
            "p17",
            format!("{} OR #v < :b", chain(150)),
            "Incorrect operand type for operator or function; operator or function: <, operand type: BOOL",
        ),
        // Measured 2026-12-18 (#1209), 304 operators.
        (
            "D1",
            format!("{} OR size(:b) = :v", chain(151)),
            "Incorrect operand type for operator or function; operator or function: size, operand type: BOOL",
        ),
        // Under the cap, measured on Scan (2026-11-19; PutItem gives the same
        // text for w10 as [w12]): the first fault in the order of the text,
        // with the operands of a node before the node.
        (
            "s29",
            "begins_with(#v, :n) OR #v < :b".to_owned(),
            "Incorrect operand type for operator or function; operator or function: begins_with, operand type: N",
        ),
        (
            "s30",
            "#v < :b OR begins_with(#v, :n)".to_owned(),
            "Incorrect operand type for operator or function; operator or function: <, operand type: BOOL",
        ),
        (
            "w02",
            ":b < #x".to_owned(),
            "An expression attribute name used in the document path is not defined; attribute name: #x",
        ),
        (
            "w03",
            "#v BETWEEN :b AND :zz".to_owned(),
            "An expression attribute value used in expression is not defined; attribute value: :zz",
        ),
        (
            "w05",
            "begins_with(#x, :n)".to_owned(),
            "An expression attribute name used in the document path is not defined; attribute name: #x",
        ),
        (
            "w07",
            "#x BETWEEN :b AND :v".to_owned(),
            "An expression attribute name used in the document path is not defined; attribute name: #x",
        ),
        (
            "w08",
            "size(#x) < :b".to_owned(),
            "An expression attribute name used in the document path is not defined; attribute name: #x",
        ),
        (
            "w10",
            ":b < :zz".to_owned(),
            "An expression attribute value used in expression is not defined; attribute value: :zz",
        ),
    ];
    for (case, expr, want) in rows {
        assert_eq!(
            resolve_err(&expr),
            format!("Invalid ConditionExpression: {want}"),
            "{case}"
        );
    }
}

#[test]
fn an_undefined_value_in_a_branch_evaluation_skips_is_refused() {
    // [p04] measured 2026-11-19: `attribute_not_exists(pk)` holds for an
    // absent item, and the service still refuses `:zz`.
    assert_eq!(
        resolve_err("attribute_not_exists(pk) OR #v = :zz"),
        "Invalid ConditionExpression: An expression attribute value used in expression is not defined; attribute value: :zz"
    );
}

#[test]
fn syntax_error_beats_the_count() {
    // [e04] a 300-term chain followed by ` = =`.
    assert_eq!(
        resolve_err(&format!("{} = =", chain(300))),
        "Invalid ConditionExpression: Syntax error; token: \"=\", near: \":v = =\""
    );
}

/// `#v` is defined; `:v`, `:p` and `:s` are S values and `:n` is an N.
fn key_maps() -> ExpressionMaps {
    let names = HashMap::from([("#v".to_owned(), "v".to_owned())]);
    let values = HashMap::from([
        (":v".to_owned(), AttributeValue::S("x".to_owned())),
        (":p".to_owned(), AttributeValue::S("p1".to_owned())),
        (":s".to_owned(), AttributeValue::S("s1".to_owned())),
        (":n".to_owned(), AttributeValue::N("1".to_owned())),
    ]);
    build_expression_maps(Some(&names), Some(&values))
}

#[test]
fn key_condition_count_runs_before_the_key_grammar() {
    let limits = LimitsConfig::default();
    let maps = key_maps();
    // [a62] `pk = :v OR` + 150 terms: 301, the count, not the OR refusal.
    let expr = format!("pk = :v OR {}", vec!["#v = :v"; 150].join(" AND "));
    let err = parse_key_condition_expr(&expr, &maps, &limits).unwrap_err();
    assert!(
        matches!(&err, DynamoDbError::ValidationException(msg)
        if msg == "Invalid KeyConditionExpression: The expression contains too many operators; operator count: 301"),
        "got {err:?}"
    );
    // [a63] two conditions joined by OR under the cap: the key grammar
    // answers (measured 2026-11-19 as x25).
    let err = parse_key_condition_expr("pk = :v OR sk = :s", &maps, &limits).unwrap_err();
    assert!(
        matches!(&err, DynamoDbError::ValidationException(msg)
        if msg == "Invalid KeyConditionExpression: Invalid operator used in KeyConditionExpression"),
        "got {err:?}"
    );
    // [d23] a syntax error is reported by the key grammar in the service's words.
    let err = parse_key_condition_expr("pk = :v AND", &maps, &limits).unwrap_err();
    assert!(
        matches!(&err, DynamoDbError::ValidationException(msg)
        if msg == "Invalid KeyConditionExpression: Syntax error; token: \"<EOF>\", near: \"AND\""),
        "got {err:?}"
    );
}

#[test]
fn key_condition_placeholder_fault_beats_the_count() {
    // [k21] measured 2026-11-20: `#x = :p AND` 150 terms, with `#x`
    // undefined, answers the undefined name, not the count of 301.
    let expr = format!("#x = :p AND {}", vec!["#v = :v"; 150].join(" AND "));
    let err = parse_key_condition_expr(&expr, &key_maps(), &LimitsConfig::default()).unwrap_err();
    assert!(
        matches!(&err, DynamoDbError::ValidationException(msg)
        if msg == "Invalid KeyConditionExpression: An expression attribute name used in the document path is not defined; attribute name: #x"),
        "got {err:?}"
    );
}

/// A reserved word in a key condition is a fault of the ordered walk, and the
/// `enforce_reserved_keywords` limit switches it off. Measured 2026-12-24
/// (us-east-1) on Query, each request twice.
#[test]
fn key_condition_reserved_word_is_reported_in_written_order() {
    let mut limits = LimitsConfig::default();
    let maps = key_maps();
    let err_of =
        |expr: &str, limits: &LimitsConfig| match parse_key_condition_expr(expr, &maps, limits) {
            Err(DynamoDbError::ValidationException(msg)) => msg,
            other => panic!("{expr}: got {other:?}"),
        };
    let nope = "Invalid KeyConditionExpression: An expression attribute value used in expression is not defined; attribute value: :nope";
    let reserved = "Invalid KeyConditionExpression: Attribute name is a reserved keyword; reserved keyword: name";
    let size = "Invalid KeyConditionExpression: Incorrect operand type for operator or function; operator or function: size, operand type: N";
    assert_eq!(err_of("pk = :nope AND name = :s", &limits), nope);
    assert_eq!(err_of("pk = :p OR sk = :nope", &limits), nope);
    assert_eq!(err_of("name = :s AND pk = :nope", &limits), reserved);
    assert_eq!(err_of("pk = :p OR name = :s", &limits), reserved);
    assert_eq!(err_of("size(:n) = :s AND name = :s", &limits), size);
    assert_eq!(
        err_of("((pk = :p)) AND name = :s", &limits),
        "Invalid KeyConditionExpression: The expression has redundant parentheses;"
    );
    limits.enforce_reserved_keywords = false;
    assert_eq!(err_of("name = :s AND pk = :nope", &limits), nope);
}

#[test]
fn key_condition_syntax_errors_come_before_the_key_rules() {
    // Measured 2026-11-19 (us-east-1) on Query, probe cases in the first
    // column. A syntax error in the condition grammar is reported first;
    // an OR or a NOT that the grammar accepts is the key rules' refusal.
    let invalid = "Invalid operator used in KeyConditionExpression";
    let syntax =
        |token: &str, near: &str| format!("Syntax error; token: \"{token}\", near: \"{near}\"");
    let rows = [
        ("x20", "NOT pk = :p", invalid.to_owned()),
        ("x21", "pk = :p AND NOT sk = :s", invalid.to_owned()),
        ("k06", "NOT NOT pk = :p", invalid.to_owned()),
        ("k08", "(pk = :p) OR (sk = :s)", invalid.to_owned()),
        ("x22", "pk = :p AND NOT", syntax("<EOF>", "NOT")),
        ("x23", "pk = :p OR", syntax("<EOF>", "OR")),
        ("x24", "pk = :p =", syntax("=", ":p =")),
        ("k01", "pk = :p sk = :s", syntax("sk", ":p sk =")),
        ("k02", "pk = :p AND sk = :s sk", syntax("sk", ":s sk")),
        ("k05", "pk = :p OR OR sk = :s", syntax("OR", "OR OR sk")),
        ("k10", "NOT", syntax("<EOF>", "NOT")),
        ("k11", "pk = :p AND NOT NOT", syntax("<EOF>", "NOT")),
    ];
    let limits = LimitsConfig::default();
    let maps = key_maps();
    for (case, expr, want) in rows {
        let err = parse_key_condition_expr(expr, &maps, &limits).unwrap_err();
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg)
                if *msg == format!("Invalid KeyConditionExpression: {want}")),
            "{case}: got {err:?}"
        );
    }
}

/// A clause that is a `size` call or starts with one: the semantic pass of a
/// condition runs first, so the first fault in the order of the expression
/// is reported, and a key condition with none gets the nested operation text
/// (measured 2026-12-19 on Query, us-east-1, each twice; the cases are the
/// rows of that measurement, with the S `:p` and `:v` here).
#[test]
fn key_condition_size_clause_gets_the_condition_checks_first() {
    let size_of = |code: &str| {
        format!(
            "Incorrect operand type for operator or function; operator or function: size, operand type: {code}"
        )
    };
    let rows = [
        ("R01", "pk = :p AND size(:n) = :v", size_of("N")),
        (
            "R06",
            "pk = :p AND size(:s) = :v",
            "KeyConditionExpressions cannot contain nested operations".to_owned(),
        ),
        ("R09", "size(:n) = :v AND pk = :p", size_of("N")),
        (
            "R12",
            "pk = :p AND size(:n) BETWEEN :v AND :v",
            size_of("N"),
        ),
        ("R20", "pk = :p OR size(:n) = :v", size_of("N")),
        ("R34", "pk = :p AND size(:n) IN (:v)", size_of("N")),
        ("R35", "pk = :p AND NOT size(:n) = :v", size_of("N")),
        (
            "R37",
            "pk = :p AND size(:n)",
            "The function is not allowed to be used this way in an expression; function: size"
                .to_owned(),
        ),
    ];
    let limits = LimitsConfig::default();
    let maps = key_maps();
    for (case, expr, want) in rows {
        let err = parse_key_condition_expr(expr, &maps, &limits).unwrap_err();
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg)
                if *msg == format!("Invalid KeyConditionExpression: {want}")),
            "{case}: got {err:?}"
        );
    }
}

#[test]
fn projection_syntax_error_quotes_the_source() {
    // [d27]
    let limits = LimitsConfig::default();
    let err = parse_projection_expr("#v, , #v", &limits).unwrap_err();
    assert!(
        matches!(&err, DynamoDbError::ValidationException(msg)
        if msg == "Invalid ProjectionExpression: Syntax error; token: \",\", near: \", , #v\""),
        "got {err:?}"
    );
}

/// A reserved word in an update is a fault of the ordered walk, and the
/// `enforce_reserved_keywords` limit switches it off.
#[test]
fn update_reserved_word_follows_the_limit() {
    let maps = build_expression_maps(None, None);
    let mut limits = LimitsConfig::default();
    let err = parse_update_expr_checked("REMOVE out", &maps, &limits, false).unwrap_err();
    assert!(
        matches!(&err, DynamoDbError::ValidationException(msg)
            if msg == "Invalid UpdateExpression: Attribute name is a reserved keyword; reserved keyword: out"),
        "got {err:?}"
    );
    limits.enforce_reserved_keywords = false;
    assert!(parse_update_expr_checked("REMOVE out", &maps, &limits, false).is_ok());
}

fn update_err(expr: &str) -> String {
    let values = HashMap::from([(":n".to_owned(), AttributeValue::N("1".to_owned()))]);
    let maps = build_expression_maps(None, Some(&values));
    match parse_update_expr_checked(expr, &maps, &LimitsConfig::default(), false) {
        Err(DynamoDbError::ValidationException(msg)) => msg,
        other => panic!("{expr}: got {other:?}"),
    }
}

/// 150 nested calls around `call`, so `call` is the 151st call, the one that
/// crosses the limit.
fn crossing_call(call: &str) -> String {
    format!("{}{call}{}", "list_append(b, ".repeat(150), ")".repeat(150))
}

/// `SET out = :n, b = (` then `steps` calls, each with its second operand in
/// a group, around `:n`.
fn call_groups(steps: usize) -> String {
    format!(
        "SET out = :n, b = ({}:n{})",
        "if_not_exists(b, (".repeat(steps),
        "))".repeat(steps)
    )
}

fn deep(levels: usize) -> String {
    let open = "list_append(b, ".repeat(levels);
    let close = ")".repeat(levels);
    format!("{open}:n{close}")
}

/// The ordered walk, not a token pass, decides between two faults: a bad
/// function name written before a reserved word wins (measured 2026-12-15).
#[test]
fn update_function_name_before_reserved_word() {
    assert_eq!(
        update_err("SET a = foo(:n), out = :n"),
        "Invalid UpdateExpression: Invalid function name; function: foo"
    );
}

/// A reserved word written ahead of the call that crosses the nesting limit
/// is reported ahead of the crossing's own refusal (measured 2026-12-16,
/// UpdateItem, twice each).
#[test]
fn update_reserved_word_before_the_depth_crossing() {
    let reserved =
        "Invalid UpdateExpression: Attribute name is a reserved keyword; reserved keyword: out";
    for expr in [
        format!("SET out = :n, b = {}", deep(151)),
        format!("REMOVE out SET b = {}", deep(151)),
        format!("SET a.out = {}", deep(151)),
        format!("SET out = :n, a = {}", deep(151).replace(":n)", "foo(:n))")),
        format!("SET b = list_append(out, {})", deep(150)),
        format!("SET out = :n, a = {}", crossing_call("foo(:n)")),
        format!("SET out = :n, a = {}", crossing_call("size(:n)")),
        // The 151st level is the group of a function operand (measured
        // 2026-12-24, 75 and 76 steps of a call and a group).
        call_groups(75),
        call_groups(76),
    ] {
        assert_eq!(update_err(&expr), reserved, "{expr}");
    }
    // Without the reserved word, the walk over the whole value names the
    // nested `list_append` (measured 2026-12-24, twice).
    assert_eq!(
        update_err(&format!("SET b = {}", deep(151))),
        NESTED_LIST_APPEND
    );
}

const NESTED_LIST_APPEND: &str = "Invalid UpdateExpression: The function is not allowed to be used this way in an expression; function: list_append";

/// With the reserved word check off, the walk names the nested `list_append`
/// past the limit, not a reserved word.
#[test]
fn update_depth_crossing_with_reserved_check_off() {
    let values = HashMap::from([(":n".to_owned(), AttributeValue::N("1".to_owned()))]);
    let maps = build_expression_maps(None, Some(&values));
    let limits = LimitsConfig {
        enforce_reserved_keywords: false,
        ..LimitsConfig::default()
    };
    let expr = format!("SET out = :n, b = {}", deep(151));
    match parse_update_expr_checked(&expr, &maps, &limits, false) {
        Err(DynamoDbError::ValidationException(msg)) => assert_eq!(msg, NESTED_LIST_APPEND),
        other => panic!("got {other:?}"),
    }
}

/// A filter of `size` calls nested past the limit names `size` of type N,
/// and one of `foo` calls around an undefined `:u` names `:u` (measured
/// 2026-12-24, Scan, twice each).
#[test]
fn filter_calls_past_the_limit_answer_the_first_fault() {
    let values = HashMap::from([(":n".to_owned(), AttributeValue::N("1".to_owned()))]);
    let maps = build_expression_maps(None, Some(&values));
    for (expr, expected) in [
        (
            format!("{}a{} > :n", "size(".repeat(151), ")".repeat(151)),
            "Invalid FilterExpression: Incorrect operand type for operator or function; operator or function: size, operand type: N",
        ),
        (
            format!("{}:u{} = :n", "foo(".repeat(151), ")".repeat(151)),
            "Invalid FilterExpression: An expression attribute value used in expression is not defined; attribute value: :u",
        ),
    ] {
        match parse_condition_checked(
            &expr,
            &maps,
            &LimitsConfig::default(),
            true,
            ExpressionKind::Filter,
        ) {
            Err(DynamoDbError::ValidationException(msg)) => assert_eq!(msg, expected, "{expr}"),
            other => panic!("{expr}: got {other:?}"),
        }
    }
}

/// A ConditionExpression names its own kind past the limit (measured
/// 2026-12-24, PutItem, UpdateItem and DeleteItem, twice each). With
/// function operands, as for a PartiQL statement, a chain of `contains`
/// around a condition function has no fault and keeps the depth refusal.
#[test]
fn condition_calls_past_the_limit_name_the_condition() {
    let values = HashMap::from([(":n".to_owned(), AttributeValue::N("1".to_owned()))]);
    let maps = build_expression_maps(None, Some(&values));
    let size_chain = format!("{}a{} > :n", "size(".repeat(151), ")".repeat(151));
    let contains_chain = format!(
        "contains(a, {}attribute_exists(b){})",
        "contains(a, ".repeat(151),
        ")".repeat(151)
    );
    let function_operands = LimitsConfig {
        condition_function_operands: true,
        ..LimitsConfig::default()
    };
    for (expr, limits, expected) in [
        (
            size_chain,
            LimitsConfig::default(),
            "Invalid ConditionExpression: Incorrect operand type for operator or function; operator or function: size, operand type: N",
        ),
        (
            contains_chain,
            function_operands,
            "Invalid ConditionExpression: expression nesting depth exceeded",
        ),
    ] {
        match parse_condition_checked(&expr, &maps, &limits, false, ExpressionKind::Condition) {
            Err(DynamoDbError::ValidationException(msg)) => assert_eq!(msg, expected, "{expr}"),
            other => panic!("{expr}: got {other:?}"),
        }
    }
}

/// With `max_expression_depth = 0` the answer is the parse that stops at
/// the limit, on both paths, faults or not: the depth refusal, or the
/// refusal of the call at the limit.
#[test]
fn a_limit_of_zero_keeps_the_answer_at_the_limit() {
    let values = HashMap::from([(":n".to_owned(), AttributeValue::N("1".to_owned()))]);
    let maps = build_expression_maps(None, Some(&values));
    let limits = LimitsConfig {
        max_expression_depth: 0,
        ..LimitsConfig::default()
    };
    let too_deep = "Invalid FilterExpression: expression nesting depth exceeded";
    for (expr, expected) in [
        ("size(size(a)) = :n", too_deep),
        (
            "foo(:u) = :n",
            "Invalid FilterExpression: Invalid function name; function: foo",
        ),
        ("size(:n) = :n", too_deep),
        ("size(a) = :u", too_deep),
    ] {
        match parse_condition_checked(expr, &maps, &limits, true, ExpressionKind::Filter) {
            Err(DynamoDbError::ValidationException(msg)) => assert_eq!(msg, expected, "{expr}"),
            other => panic!("{expr}: got {other:?}"),
        }
    }
    // Without the limit 0 guard this chunk cuts its own call again and again.
    let update = super::tests::on_small_stack("max_expression_depth 0", move || {
        parse_update_expr_checked("SET a = size(:n)", &maps, &limits, false).map(drop)
    });
    match update {
        Err(DynamoDbError::ValidationException(msg)) => assert_eq!(
            msg,
            "Invalid UpdateExpression: The function is not allowed in an update expression; function: size"
        ),
        other => panic!("got {other:?}"),
    }
}

/// A `PartiQL` update may hold a sum in a function operand's group past the
/// limit: the service runs such a statement (measured 2026-12-31,
/// ExecuteStatement UPDATE, 151 nested `if_not_exists(q, ` around
/// `(a + 1) + 1`, twice), so the walk goes on to the undefined `:u`. A
/// caller's `UpdateExpression` answers the `+` (UpdateItem, twice).
#[test]
fn a_translated_update_past_the_limit_holds_sums() {
    let values = HashMap::from([(":n".to_owned(), AttributeValue::N("1".to_owned()))]);
    let maps = build_expression_maps(None, Some(&values));
    let expr = format!(
        "SET a = {}(:n + :n){}, b = :u",
        "if_not_exists(a, ".repeat(151),
        ")".repeat(151)
    );
    for (translated, expected) in [
        (
            true,
            "Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :u",
        ),
        (
            false,
            "Invalid UpdateExpression: Syntax error; token: \"+\", near: \":n + :n\"",
        ),
    ] {
        match parse_update_expr_checked(&expr, &maps, &LimitsConfig::default(), translated) {
            Err(DynamoDbError::ValidationException(msg)) => assert_eq!(msg, expected),
            other => panic!("translated {translated}: got {other:?}"),
        }
    }
}

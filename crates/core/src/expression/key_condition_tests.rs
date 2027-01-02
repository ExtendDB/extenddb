// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::resolve_tests::key;
use super::*;
use crate::expression::tokenize;
use crate::types::{AttributeValue, KeyType};
use std::collections::HashMap;

#[test]
fn key_condition_redundant_parens_rejected_with_canonical_message() {
    for expr in ["((pk = :v))", "((#pk = :pk)) AND (#sk = :sk)"] {
        let tokens = tokenize(expr).unwrap();
        let err = parse_key_condition(&tokens).unwrap_err();
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg)
                if msg == "Invalid KeyConditionExpression: The expression has redundant parentheses;"),
            "expr {expr}: got {err:?}"
        );
    }
}

#[test]
fn key_condition_valid_parens_accepted() {
    for expr in [
        "(pk = :v)",
        "(#pk = :pk) AND (#sk = :sk)",
        "(#pk = :pk AND #sk = :sk)",
        "(#pk = :pk AND (#sk = :sk))",
    ] {
        let tokens = tokenize(expr).unwrap();
        assert!(
            parse_key_condition(&tokens).is_ok(),
            "expr {expr} should parse"
        );
    }
}

#[test]
fn parse_three_clause_multipart() {
    // pk1 = :v1 AND pk2 = :v2 AND sk = :v3
    let tokens = tokenize("pk1 = :v1 AND pk2 = :v2 AND sk = :v3").unwrap();
    let kc = parse_key_condition(&tokens).unwrap();
    // First clause is pk_path, one extra_pk, one sk
    assert_eq!(kc.pk_path, vec![PathElement::Attribute("pk1".to_owned())]);
    assert_eq!(kc.extra_pk_conditions.len(), 1);
    assert!(kc.sk_condition.is_some());
}

#[test]
fn parse_four_clause_multipart() {
    let tokens = tokenize("a = :a AND b = :b AND c = :c AND d = :d").unwrap();
    let kc = parse_key_condition(&tokens).unwrap();
    assert_eq!(kc.pk_path, vec![PathElement::Attribute("a".to_owned())]);
    assert_eq!(kc.extra_pk_conditions.len(), 2);
    assert!(kc.sk_condition.is_some());
}

#[test]
fn parse_multipart_with_range_condition() {
    // pk1 = :v1 AND pk2 = :v2 AND sk > :v3
    let tokens = tokenize("pk1 = :v1 AND pk2 = :v2 AND sk > :v3").unwrap();
    let kc = parse_key_condition(&tokens).unwrap();
    assert_eq!(kc.pk_path, vec![PathElement::Attribute("pk1".to_owned())]);
    // pk2 is in extra_pk_conditions (will be reclassified by resolve_multipart)
    assert_eq!(kc.extra_pk_conditions.len(), 1);
    match &kc.sk_condition {
        Some(SortKeyCondition::Compare {
            op: CompareOp::Gt, ..
        }) => {}
        other => panic!("expected Gt SK condition, got {other:?}"),
    }
}

#[test]
fn parse_reversed_sort_key_comparison() {
    let tokens = tokenize("pk = :pk AND :lo <= sk").unwrap();
    let kc = parse_key_condition(&tokens).unwrap();

    assert_eq!(kc.pk_path, vec![PathElement::Attribute("pk".to_owned())]);
    match &kc.sk_condition {
        Some(SortKeyCondition::Compare {
            path,
            op: CompareOp::Ge,
            value: Expr::Placeholder(name),
        }) => {
            assert_eq!(path, &vec![PathElement::Attribute("sk".to_owned())]);
            assert_eq!(name, "lo");
        }
        other => panic!("expected reversed Ge SK condition, got {other:?}"),
    }
}

#[test]
fn parse_reversed_partition_key_equality() {
    let tokens = tokenize(":pk = pk").unwrap();
    let kc = parse_key_condition(&tokens).unwrap();

    assert_eq!(kc.pk_path, vec![PathElement::Attribute("pk".to_owned())]);
    assert_eq!(kc.pk_value, Expr::Placeholder("pk".to_owned()));
}

#[test]
fn reverse_comparator_maps_each_operator_and_is_involutive() {
    use CompareOp::{Eq, Ge, Gt, Le, Lt, Ne};

    let cases = [(Eq, Eq), (Ne, Ne), (Lt, Gt), (Le, Ge), (Gt, Lt), (Ge, Le)];

    for (op, reversed) in cases {
        assert_eq!(reverse_comparator(op), reversed);
        assert_eq!(reverse_comparator(reverse_comparator(op)), op);
    }
}

const NESTED_KEY_ERR: &str = "Invalid KeyConditionExpression: KeyConditionExpressions cannot have conditions on nested attributes";

#[test]
fn nested_dot_path_on_key_rejected() {
    for expr in [
        "pk.foo = :v",
        "pk = :p AND sk.foo = :v",
        "begins_with(sk.foo, :v)",
        "foo.bar = :v",
    ] {
        let tokens = tokenize(expr).unwrap();
        let err = parse_key_condition(&tokens).unwrap_err();
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg) if msg == NESTED_KEY_ERR),
            "expr {expr}: got {err:?}"
        );
    }
}

#[test]
fn nested_path_in_all_clause_shapes_rejected() {
    // Exercises every `raw_clause_path` arm (Compare/Between/BeginsWith) and a
    // 3-clause multi-part shape with a nested middle clause. Multi-part keys
    // are an ExtendDB extension real DynamoDB cannot express, hence a
    // parser-level test. The reject loop runs before classification, so a
    // nested clause in any position is rejected up front.
    for expr in [
        "pk.foo > :v",                            // single non-eq (Compare arm)
        "pk = :p AND sk.foo BETWEEN :a AND :b",   // Between arm
        "pk = :p AND begins_with(sk[0], :v)",     // BeginsWith arm, index
        "pk = :p AND :v < sk.foo",                // reversed value-first
        "pk1 = :v1 AND pk2.x = :v2 AND sk = :v3", // multi-part, nested middle
    ] {
        let tokens = tokenize(expr).unwrap();
        let err = parse_key_condition(&tokens).unwrap_err();
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg) if msg == NESTED_KEY_ERR),
            "expr {expr}: got {err:?}"
        );
    }
}

#[test]
fn index_path_on_key_rejected() {
    for expr in ["pk[0] = :v", "pk = :p AND sk[0] = :v"] {
        let tokens = tokenize(expr).unwrap();
        let err = parse_key_condition(&tokens).unwrap_err();
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg) if msg == NESTED_KEY_ERR),
            "expr {expr}: got {err:?}"
        );
    }
}

#[test]
fn nested_path_via_name_placeholder_rejected() {
    // The check is structural (path length), so it fires before #name
    // resolution.
    let tokens = tokenize("#d.foo = :v").unwrap();
    let err = parse_key_condition(&tokens).unwrap_err();
    assert!(
        matches!(&err, DynamoDbError::ValidationException(msg) if msg == NESTED_KEY_ERR),
        "got {err:?}"
    );
}

#[test]
fn top_level_key_paths_accepted() {
    for expr in ["pk = :v", "pk = :p AND sk = :s", "#pk = :p AND #sk = :s"] {
        let tokens = tokenize(expr).unwrap();
        assert!(
            parse_key_condition(&tokens).is_ok(),
            "expr {expr} should parse"
        );
    }
}

/// One expected clause: attribute, operand placeholder, equality.
type ExpectedClause = (&'static str, &'static str, bool);

/// The attribute and operand of each clause, and whether it is an
/// equality, which is what authorization reads to find the partition value
/// of a key condition the engine rejects for its operator.
#[test]
fn clause_operands_name_every_single_operand_clause() {
    let cases: &[(&str, &[ExpectedClause])] = &[
        ("pk = :v", &[("pk", "v", true)]),
        (
            "pk = :v AND sk = :s",
            &[("pk", "v", true), ("sk", "s", true)],
        ),
        ("pk > :v", &[("pk", "v", false)]),
        (":v > pk", &[("pk", "v", false)]),
        ("begins_with(pk, :v)", &[("pk", "v", false)]),
        ("(pk >= :v)", &[("pk", "v", false)]),
        ("#p <= :v", &[("#p", "v", false)]),
        (
            "pk = :v AND sk < :s",
            &[("pk", "v", true), ("sk", "s", false)],
        ),
        (
            "pk > :v AND sk = :s",
            &[("pk", "v", false), ("sk", "s", true)],
        ),
        (
            "pk < :v AND sk > :s",
            &[("pk", "v", false), ("sk", "s", false)],
        ),
        (
            "pk = :u AND pk > :v",
            &[("pk", "u", true), ("pk", "v", false)],
        ),
        // BETWEEN names two operands, so it contributes none.
        ("pk BETWEEN :lo AND :hi", &[]),
        ("pk = :v AND sk BETWEEN :lo AND :hi", &[("pk", "v", true)]),
    ];
    for (expr, want) in cases {
        let tokens = tokenize(expr).unwrap();
        let got = key_condition_clause_operands(&tokens).unwrap();
        let got: Vec<(String, String, bool)> = got
            .into_iter()
            .map(|clause| {
                let name = match &clause.path[0] {
                    PathElement::Attribute(n) => n.clone(),
                    PathElement::Index(i) => format!("[{i}]"),
                };
                let value = match clause.value {
                    Expr::Placeholder(n) => n,
                    other => format!("{other:?}"),
                };
                (name, value, clause.equality)
            })
            .collect();
        let want: Vec<(String, String, bool)> = want
            .iter()
            .map(|(a, v, e)| ((*a).to_owned(), (*v).to_owned(), *e))
            .collect();
        assert_eq!(got, want, "expr {expr}");
    }
}

/// The same syntax errors and unsupported constructs `parse_key_condition`
/// rejects before classification, with the same error: both read the clauses
/// through one parser.
#[test]
fn clause_operands_reject_what_the_parser_rejects() {
    for expr in [
        "pk :: :v",
        "pk > :v OR sk = :s",
        "((pk = :v))",
        "pk.sub > :v",
        "pk <> :v",
        "pk >",
    ] {
        let Ok(tokens) = tokenize(expr) else {
            continue;
        };
        let Err(operands_err) = key_condition_clause_operands(&tokens) else {
            panic!("expr {expr} should be rejected");
        };
        let Err(parser_err) = parse_key_condition(&tokens) else {
            panic!("expr {expr} should be rejected by parse_key_condition");
        };
        assert_eq!(
            format!("{operands_err:?}"),
            format!("{parser_err:?}"),
            "expr {expr}"
        );
    }
}

// Syntax error wording measured 2026-10-25 (us-east-1) on Query.

fn kce_msg(src: &str) -> String {
    match parse_key_condition_from(&tokenize(src).unwrap(), src) {
        Err(DynamoDbError::ValidationException(m)) => m,
        other => panic!("expected ValidationException, got {other:?}"),
    }
}

#[test]
fn repeated_operator_quotes_the_source_window() {
    // [d22] `pk = = :v`
    assert_eq!(
        kce_msg("pk = = :v"),
        "Invalid KeyConditionExpression: Syntax error; token: \"=\", near: \"= = :v\""
    );
    assert_eq!(
        kce_msg("pk = :v AND sk = = :s"),
        "Invalid KeyConditionExpression: Syntax error; token: \"=\", near: \"= = :s\""
    );
}

#[test]
fn a_lower_case_keyword_is_shown_as_written() {
    // Measured 2026-10-25: the token and the window are the source text.
    assert_eq!(
        kce_msg("pk = :p and and sk = :s"),
        "Invalid KeyConditionExpression: Syntax error; token: \"and\", near: \"and and sk\""
    );
}

#[test]
fn trailing_keyword_is_eof_with_the_keyword_as_window() {
    // [d23] `pk = :v AND`
    assert_eq!(
        kce_msg("pk = :v AND"),
        "Invalid KeyConditionExpression: Syntax error; token: \"<EOF>\", near: \"AND\""
    );
    assert_eq!(
        kce_msg("pk ="),
        "Invalid KeyConditionExpression: Syntax error; token: \"<EOF>\", near: \"=\""
    );
}

#[test]
fn stripped_outer_parentheses_keep_the_source_window() {
    // The window is taken from the full token list, so the stripped
    // parenthesis does not shift the quoted text.
    assert_eq!(
        kce_msg("(pk = = :v)"),
        "Invalid KeyConditionExpression: Syntax error; token: \"=\", near: \"= = :v\""
    );
}

#[test]
fn a_fault_at_the_first_token_keeps_leading_whitespace() {
    // Measured 2026-10-25: the window starts at the start of the expression.
    assert_eq!(
        kce_msg("  = pk = :v"),
        "Invalid KeyConditionExpression: Syntax error; token: \"=\", near: \"  = pk\""
    );
}

#[test]
fn or_and_not_answer_the_invalid_operator_refusal() {
    // Measured 2026-11-19 (us-east-1): [x25], [x20], [x21].
    for src in [
        "pk = :v OR sk = :s",
        "NOT pk = :p",
        "pk = :p AND NOT sk = :s",
    ] {
        assert_eq!(kce_msg(src), INVALID_OPERATOR, "{src}");
    }
}

#[test]
fn other_key_condition_texts_are_unchanged() {
    assert_eq!(
        kce_msg("pk"),
        "Invalid KeyConditionExpression: expected operator after operand"
    );
    assert_eq!(
        kce_msg("pk = :v AND sk = sk2"),
        "Invalid KeyConditionExpression: key condition values must be expression attribute value placeholders"
    );
}

const TYPE_ERR: &str = "One or more parameter values were invalid: Condition parameter \
                        type does not match schema type";

/// No `ExpressionAttributeValues`.
fn no_values() -> HashMap<String, AttributeValue> {
    HashMap::new()
}

/// `ExpressionAttributeValues` that define every placeholder of `expr`,
/// keyed without the leading `:`.
fn values_of(expr: &str) -> HashMap<String, AttributeValue> {
    tokenize(expr)
        .unwrap()
        .into_iter()
        .filter_map(|token| match token {
            Token::Placeholder(name) => Some((name, AttributeValue::S("v".to_owned()))),
            _ => None,
        })
        .collect()
}

/// `ExpressionAttributeNames` from `(reference, attribute)` pairs, keyed
/// without the leading `#`.
fn names_of(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(reference, attr)| ((*reference).to_owned(), (*attr).to_owned()))
        .collect()
}

/// Parse `expr` as the engine parses a request's key condition.
fn parse_with(
    expr: &str,
    names: &HashMap<String, String>,
    values: &HashMap<String, AttributeValue>,
) -> Result<KeyCondition, DynamoDbError> {
    let tokens = tokenize(expr).unwrap();
    parse_key_condition_with_maps(
        &tokens,
        expr,
        &ExpressionMaps::new(names.clone(), values.clone()),
    )?
}

/// [`parse_with`] with every placeholder of `expr` defined.
fn parse_request(
    expr: &str,
    names: &HashMap<String, String>,
) -> Result<KeyCondition, DynamoDbError> {
    parse_with(expr, names, &values_of(expr))
}

fn undefined_value(value: &str) -> String {
    format!(
        "Invalid KeyConditionExpression: An expression attribute value used in \
         expression is not defined; attribute value: :{value}"
    )
}
fn assert_refused<T: std::fmt::Debug>(result: Result<T, DynamoDbError>, want: &str, expr: &str) {
    match result {
        Err(DynamoDbError::ValidationException(msg)) => assert_eq!(msg, want, "expr {expr}"),
        other => panic!("expr {expr}: got {other:?}"),
    }
}

/// A second condition on one key attribute, on the partition key or the
/// sort key, written with plain names or through `#name` references and
/// whatever the operators, answers the one-condition-per-key message; a
/// nested path and redundant parentheses keep their own (measured
/// 2026-10-24, us-east-1). The multi-attribute shapes are not measured.
#[test]
fn duplicate_condition_on_one_key_attribute_rejected() {
    const REDUNDANT_PARENS: &str =
        "Invalid KeyConditionExpression: The expression has redundant parentheses;";
    let dup = ONE_CONDITION_PER_KEY_ERR;
    // The expression, its `#name` definitions and the answer.
    type Case<'a> = (&'a str, &'a [(&'a str, &'a str)], &'a str);
    let cases: &[Case<'_>] = &[
        ("pk = :a AND pk = :b", &[], dup),
        ("pk = :a AND pk = :a", &[], dup),
        ("pk = :a AND pk = :b AND sk = :c", &[], dup),
        ("pk = :a AND pk > :b", &[], dup),
        ("pk > :b AND pk = :a", &[], dup),
        (":a = pk AND pk = :b", &[], dup),
        ("(pk = :a) AND (pk = :b)", &[], dup),
        ("pk = :a AND sk = :b AND sk = :c", &[], dup),
        ("pk = :a AND sk = :b AND sk = :b", &[], dup),
        ("pk = :a AND sk BETWEEN :b AND :c AND sk = :b", &[], dup),
        (
            "pk = :a AND sk BETWEEN :b AND :c AND begins_with(sk, :b)",
            &[],
            dup,
        ),
        ("pk = :a AND begins_with(sk, :b) AND sk = :c", &[], dup),
        ("pk = :a AND sk > :b AND sk < :c", &[], dup),
        (
            "pk = :a AND begins_with(sk, :b) AND begins_with(sk, :c)",
            &[],
            dup,
        ),
        ("pk = :a AND pk = :b AND sk = :b AND sk = :c", &[], dup),
        ("sk = :b AND sk = :c", &[], dup),
        // `#p` and `pk` name one attribute once `#p` is resolved, on a
        // single-attribute key schema and a multi-attribute one alike.
        ("#p = :a AND pk = :b", &[("p", "pk")], dup),
        ("#hh = :x AND h = :y AND a = :z", &[("hh", "h")], dup),
        ("#p = :a AND #q = :b", &[("p", "pk"), ("q", "pk")], dup),
        ("pk = :a AND #s = :b AND sk = :c", &[("s", "sk")], dup),
        // The shapes of a multi-attribute key schema: `h` with the RANGE
        // attributes `a, b, c, d`, and `h1, h2` with `r`. The check reads
        // attribute names, so it needs no key schema.
        ("h = :x AND h = :y", &[], dup),
        ("h = :x AND h = :y AND a = :z", &[], dup),
        ("h = :x AND a = :y AND a = :z", &[], dup),
        ("h = :h AND a = :a AND a > :x", &[], dup),
        ("h = :h AND a > :x AND a = :a", &[], dup),
        ("h = :h AND a = :a AND b = :n AND b > :lo", &[], dup),
        ("h = :h AND h > :x", &[], dup),
        ("h = :h AND h = :y AND c = :c", &[], dup),
        ("a = :a AND a = :y", &[], dup),
        ("h1 = :x AND h1 = :y AND h2 = :z", &[], dup),
        ("h1 = :x AND h1 = :y", &[], dup),
        ("h1 = :x AND h2 = :n AND r = :r AND r > :y", &[], dup),
        ("h1 = :x AND r = :r AND r = :y", &[], dup),
        ("pk = :a AND pk.foo = :b", &[], NESTED_KEY_ERR),
        ("((pk = :a)) AND (pk = :b)", &[], REDUNDANT_PARENS),
    ];
    for (expr, names, want) in cases {
        assert_refused(parse_request(expr, &names_of(names)), want, expr);
    }
}

/// The first undefined reference in the order the expression is written is
/// reported, a `#name` or a `:value`, with or without a duplicate.
/// Measured 2026-10-24 for `#u = :a AND #u = :b`, 2026-10-31 for the
/// duplicates with `#u` the only undefined reference, and 2026-11-11 for
/// the rest (us-east-1, two sends each). The multi-attribute form is not
/// measured.
#[test]
fn first_undefined_reference_in_text_order_is_reported() {
    let none = HashMap::new();
    for (expr, values, want) in [
        // Every placeholder defined, `#u` the only undefined reference.
        (
            "#u = :a AND #u = :b",
            values_of("#u = :a AND #u = :b"),
            "#u",
        ),
        (
            "#u = :a AND #u > :b",
            values_of("#u = :a AND #u > :b"),
            "#u",
        ),
        (
            "#u = :a AND sk = :b AND sk = :c",
            values_of("#u = :a AND sk = :b AND sk = :c"),
            "#u",
        ),
        (
            "pk = :a AND pk = :b AND #u = :c",
            values_of("pk = :a AND pk = :b AND #u = :c"),
            "#u",
        ),
        (
            "h = :a AND h = :b AND #u = :c",
            values_of("h = :a AND h = :b AND #u = :c"),
            "#u",
        ),
        // No maps, or only some values: the first in text order.
        ("#u = :a AND #u = :b", no_values(), "#u"),
        ("pk = :q AND #u = :c", no_values(), ":q"),
        ("sk = :b AND pk = :a", no_values(), ":b"),
        ("pk = :b AND pk = :a", no_values(), ":b"),
        ("pk = :a AND pk = :b AND #u = :c", no_values(), ":a"),
        ("pk = :q AND pk = :b AND #u = :c", values_of(":b :c"), ":q"),
        ("pk = :a AND pk = :missing", values_of(":a"), ":missing"),
        ("#k = :v", no_values(), "#k"),
        ("pk = :v", no_values(), ":v"),
    ] {
        let want = match want.strip_prefix('#') {
            Some(name) => format!(
                "Invalid KeyConditionExpression: An expression attribute name used in the \
                 document path is not defined; attribute name: #{name}"
            ),
            None => undefined_value(&want[1..]),
        };
        assert_refused(parse_with(expr, &none, &values), &want, expr);
    }
}
/// The duplicate is reported by the parse, so it comes ahead of the key
/// value type check that `resolve_key_schema_with` runs and of the engine's
/// unused-value check, whichever way it is spelled (measured 2026-10-31:
/// `pk = :a AND pk = :n`, `#p = :a AND pk = :n` and
/// `pk = :a AND #s = :b AND sk = :n` with `:n` a number on an S key, and
/// `pk = :a AND pk = :b` with an unused `:z`, answer the
/// one-condition-per-key message; `pk = :n` alone answers the type).
#[test]
fn duplicate_reported_ahead_of_type_and_unused_value_checks() {
    let schema = [key("pk", KeyType::Hash), key("sk", KeyType::Range)];
    let names = names_of(&[("p", "pk"), ("s", "sk")]);
    let values: HashMap<String, AttributeValue> = [
        ("a", AttributeValue::S("alice".to_owned())),
        ("b", AttributeValue::S("bob".to_owned())),
        ("n", AttributeValue::N("1".to_owned())),
        ("z", AttributeValue::S("zed".to_owned())),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v))
    .collect();
    for expr in [
        "pk = :a AND pk = :n",
        "#p = :a AND pk = :n",
        "pk = :a AND #s = :b AND sk = :n",
        "pk = :a AND pk = :b",
    ] {
        assert_refused(
            parse_with(expr, &names, &values),
            ONE_CONDITION_PER_KEY_ERR,
            expr,
        );
    }
    let mut kc = parse_with("pk = :n", &names, &values).unwrap();
    assert_refused(
        kc.resolve_key_schema_with(&schema, &names, |_, value| match value {
            Expr::Placeholder(name) if name == "n" => Err(validation_err(TYPE_ERR)),
            _ => Ok(()),
        }),
        TYPE_ERR,
        "pk = :n",
    );
}

/// The service's text for a `contains` call in a key condition (measured
/// 2026-10-27 and 2026-11-11), and for an OR or a NOT (measured 2026-11-19).
const INVALID_OPERATOR: &str =
    "Invalid KeyConditionExpression: Invalid operator used in KeyConditionExpression";

/// `<>` and `contains` are refused after the duplicate check, and a
/// `begins_with` operand that is not a string or a binary value before it
/// (measured 2026-11-11, us-east-1, two sends each). Without a duplicate,
/// `<>` keeps the message it had, and `contains` gets the service's text.
#[test]
fn operators_and_operands_around_the_duplicate_check() {
    const BEGINS_WITH_N: &str = "Invalid KeyConditionExpression: Incorrect operand type \
                                 for operator or function; operator or function: \
                                 begins_with, operand type: N";
    let mut values = values_of(":a :b :c");
    values.insert("n".to_owned(), AttributeValue::N("1".to_owned()));
    let none = HashMap::new();
    for (expr, want) in [
        ("pk = :a AND pk <> :b", ONE_CONDITION_PER_KEY_ERR),
        ("pk = :a AND contains(pk, :b)", ONE_CONDITION_PER_KEY_ERR),
        ("pk = :a AND begins_with(sk, :n) AND sk = :b", BEGINS_WITH_N),
        ("pk = :a AND sk <> :b", NE_UNSUPPORTED),
        ("pk = :a AND :b <> sk", NE_UNSUPPORTED),
        ("pk = :a AND contains(sk, :b)", INVALID_OPERATOR),
    ] {
        assert_refused(parse_with(expr, &none, &values), want, expr);
    }
    // The map-less parse authorization reads refuses them too.
    for expr in ["pk = :a AND pk <> :b", "pk = :a AND contains(pk, :b)"] {
        let tokens = tokenize(expr).unwrap();
        assert!(parse_key_condition(&tokens).is_err(), "expr {expr}");
        assert!(
            key_condition_clause_operands(&tokens).is_err(),
            "expr {expr}"
        );
    }
}

/// Only `name <> :value`, `:value <> name` and `contains(name, :value)`,
/// with one top-level attribute, wait for the duplicate check. Any other
/// `<>` or `contains` clause is refused where the parser meets it, ahead
/// of a duplicate: `<>` with the message it gave before, and `contains`
/// with the text of the function refusal. The service's text for
/// `pk = :a AND contains(sk)` names the operand count (measured
/// 2026-11-11) and is not changed here.
#[test]
fn other_ne_and_contains_clauses_keep_their_refusal() {
    let values = values_of(":a :b :c");
    let none = HashMap::new();
    for (expr, want) in [
        ("pk = :a AND contains(sk)", INVALID_OPERATOR),
        ("pk = :a AND contains(pk)", INVALID_OPERATOR),
        ("pk = :a AND contains(sk, :b, :c)", INVALID_OPERATOR),
        ("pk = :a AND contains(:b, sk)", INVALID_OPERATOR),
        ("pk = :a AND contains(sk, sk)", INVALID_OPERATOR),
        ("pk = :a AND contains(pk.x, :b)", INVALID_OPERATOR),
        (
            "pk = :a AND CONTAINS(pk, :b)",
            "Invalid KeyConditionExpression: Invalid function name; function: CONTAINS",
        ),
        ("pk = :a AND pk <> pk", NE_UNSUPPORTED),
        ("pk = :a AND pk.x <> :b", NE_UNSUPPORTED),
        ("pk = :a AND :b <> pk.x", NE_UNSUPPORTED),
        ("pk = :a AND :b <> :c", NE_UNSUPPORTED),
    ] {
        assert_refused(parse_with(expr, &none, &values), want, expr);
    }
    // A `<>` with nothing after it.
    let tokens = tokenize("pk = :a AND pk <>").unwrap();
    assert_refused(
        parse_key_condition_with_maps(
            &tokens,
            "pk = :a AND pk <>",
            &ExpressionMaps::new(none, values),
        ),
        NE_UNSUPPORTED,
        "pk = :a AND pk <>",
    );
}

/// A `:value` or a `size` call of a path or a `:value` as the first operand
/// of `begins_with` is refused by its type, a `size` call as `N`, after an
/// undefined value written before it, and so is a second operand of the
/// wrong type. A `size` call of another `size` call is refused by `size` as
/// `N`. A string or a binary value is refused because the first
/// operand is not the key attribute, after every undefined value, with a
/// second condition on the sort key beside it, and at the place of the call
/// among the clauses (measured 2026-12-18, us-east-1, two sends each).
#[test]
fn begins_with_value_or_size_first_operand() {
    const OPERAND_TYPE_N: &str = "Invalid KeyConditionExpression: Incorrect operand type for \
                                  operator or function; operator or function: begins_with, \
                                  operand type: N";
    const SIZE_N: &str = "Invalid KeyConditionExpression: Incorrect operand type for operator \
                          or function; operator or function: size, operand type: N";
    const NOT_KEY_FIRST: &str = "Invalid condition in KeyConditionExpression: begins_with \
                                 operator must have the key attribute as its first operand";
    let mut values = values_of(":p :s :v");
    values.insert("n".to_owned(), AttributeValue::N("1".to_owned()));
    values.insert("b".to_owned(), AttributeValue::B(b"ab".to_vec()));
    let none = HashMap::new();
    let undefined_q = undefined_value("q");
    for (expr, want) in [
        ("pk = :p AND begins_with(:n, sk)", OPERAND_TYPE_N),
        ("pk = :p AND begins_with(size(sk), :v)", OPERAND_TYPE_N),
        ("pk = :p AND begins_with(:s, sk)", NOT_KEY_FIRST),
        ("pk = :p AND begins_with(:b, sk)", NOT_KEY_FIRST),
        ("pk = :q AND begins_with(:n, sk)", undefined_q.as_str()),
        ("begins_with(:s, sk) AND pk = :q", undefined_q.as_str()),
        ("pk = :p AND begins_with(:s, :n)", OPERAND_TYPE_N),
        ("pk = :p AND sk = :v AND begins_with(:s, sk)", NOT_KEY_FIRST),
        // The call is refused at its place among the clauses, and ahead of
        // `<>` and `contains` wherever they are written.
        ("pk <> :p AND begins_with(:s, sk)", NOT_KEY_FIRST),
        ("begins_with(:s, sk) AND pk <> :p", NOT_KEY_FIRST),
        ("contains(pk, :p) AND begins_with(:s, sk)", NOT_KEY_FIRST),
        ("begins_with(:s, sk) AND contains(pk, :p)", NOT_KEY_FIRST),
        (
            "pk = :p AND pk = :v AND begins_with(:s, sk)",
            ONE_CONDITION_PER_KEY_ERR,
        ),
        ("pk = :p AND begins_with(:s, sk) AND pk = :v", NOT_KEY_FIRST),
        ("begins_with(:s, sk) AND pk = :p AND pk = :v", NOT_KEY_FIRST),
        ("begins_with(:s, sk) AND pk.x = :p", NOT_KEY_FIRST),
        ("pk = :p AND begins_with(size(:v), :s)", OPERAND_TYPE_N),
        ("pk = :p AND begins_with(size(size(sk)), :v)", SIZE_N),
        ("pk = :p AND begins_with(size(size(:v)), :s)", SIZE_N),
        ("pk = :p AND begins_with(size(size(:n)), :s)", SIZE_N),
    ] {
        assert_refused(parse_with(expr, &none, &values), want, expr);
    }
}

/// A run of 150,000 `size` calls as the first operand of `begins_with`, with
/// the expression limits raised to let it through, is refused as two calls
/// are: for the fault of the inner call, or for the type N of the outer one.
#[test]
fn a_long_run_of_size_calls_is_refused_as_two_calls() {
    let mut values = values_of(":p :s");
    values.insert("b".to_owned(), AttributeValue::Bool(true));
    let maps = ExpressionMaps::new(HashMap::new(), values);
    let (open, close) = ("size(".repeat(150_000), ")".repeat(150_000));
    for (inner, code) in [("sk", "N"), (":s", "N"), (":b", "BOOL")] {
        let expr = format!("pk = :p AND begins_with({open}{inner}{close}, :s)");
        let tokens = crate::expression::tokenize_with_limit(&expr, 2_000_000).unwrap();
        assert_refused(
            parse_key_condition_with_maps(&tokens, &expr, &maps).and_then(|parsed| parsed),
            &format!(
                "Invalid KeyConditionExpression: Incorrect operand type for operator or \
                 function; operator or function: size, operand type: {code}"
            ),
            inner,
        );
    }
}

/// Authorization reads two conditions on one key attribute as a duplicate
/// when they are written before a `begins_with` whose first operand is a
/// `:value`, a nested path after the call included, and as no duplicate
/// when the call comes first. It reads two conditions on a nested path as
/// no duplicate.
#[test]
fn duplicate_beside_a_value_first_begins_with() {
    for (expr, want) in [
        ("begins_with(:s, sk) AND pk = :p AND pk = :v", false),
        ("pk = :p AND begins_with(:s, sk)", false),
        ("begins_with(:s, sk) AND pk.x = :p AND pk.x = :v", false),
        ("pk = :p AND pk = :v AND begins_with(:s, sk)", true),
        (
            "pk = :p AND pk = :v AND begins_with(:s, sk) AND pk.x = :p",
            true,
        ),
    ] {
        let tokens = tokenize(expr).unwrap();
        assert_eq!(
            has_duplicate_key_condition(&tokens, &HashMap::new()),
            want,
            "{expr}"
        );
    }
}

/// A key condition whose only fault is its shape passes the checks, and
/// its refusal comes inside `Ok`, for the engine to answer after the
/// table checks.
#[test]
fn the_shape_is_refused_after_the_checks() {
    let expr = "pk = :a AND sk > :b AND zz < :c";
    let tokens = tokenize(expr).unwrap();
    let maps = ExpressionMaps::new(HashMap::new(), values_of(expr));
    let shape = parse_key_condition_with_maps(&tokens, expr, &maps)
        .unwrap_or_else(|err| panic!("expr {expr} should pass the checks: {err:?}"));
    assert_refused(
        shape,
        "Invalid KeyConditionExpression: at most one non-equality condition is allowed",
        expr,
    );
}

#[test]
fn distinct_key_attributes_accepted_after_duplicate_check() {
    // One condition per key attribute passes the check and resolves under
    // the key schema the engine reads it with: the check is per attribute
    // name, not per clause count.
    let names = names_of(&[("p", "pk"), ("s", "sk")]);
    let pk_sk = [key("pk", KeyType::Hash), key("sk", KeyType::Range)];
    let two_hash = [
        key("pk1", KeyType::Hash),
        key("pk2", KeyType::Hash),
        key("sk", KeyType::Range),
    ];
    let two_by_two = [
        key("pk1", KeyType::Hash),
        key("pk2", KeyType::Hash),
        key("sk1", KeyType::Range),
        key("sk2", KeyType::Range),
    ];
    for (schema, expr) in [
        (&pk_sk[..], "pk = :a"),
        (&pk_sk[..], "pk = :a AND sk = :b"),
        (&pk_sk[..], "sk = :b AND pk = :a"),
        (&pk_sk[..], "pk = :a AND sk BETWEEN :b AND :c"),
        (&pk_sk[..], "pk = :a AND begins_with(sk, :b)"),
        (&pk_sk[..], "#p = :a AND #s = :b"),
        (&two_hash[..], "pk1 = :a AND pk2 = :b AND sk = :c"),
        (
            &two_by_two[..],
            "pk1 = :a AND pk2 = :b AND sk1 = :c AND sk2 = :d",
        ),
    ] {
        let mut kc = parse_request(expr, &names)
            .unwrap_or_else(|err| panic!("expr {expr} should parse: {err:?}"));
        kc.resolve_key_schema(schema, &names)
            .unwrap_or_else(|err| panic!("expr {expr} should resolve: {err:?}"));
    }
}

#[test]
fn a_number_where_an_operand_starts_answers_the_syntax_error() {
    // Measured 2026-11-24 (us-east-1) on Query, twice each.
    for (src, token, near) in [
        ("pk = 1", "1", "= 1"),
        ("pk = :v AND sk = 1", "1", "= 1"),
        ("pk = :v AND sk BETWEEN 1 AND 2", "1", "BETWEEN 1 AND"),
        ("pk = :v AND begins_with(sk, 1)", "1", ", 1)"),
        ("1 = pk", "1", "1 ="),
        ("pk = :v AND sk > 1", "1", "> 1"),
        ("pk = :v AND sk BETWEEN :v AND 2", "2", "AND 2"),
        ("pk = :v AND 1 = sk", "1", "AND 1 ="),
        ("1 = 1", "1", "1 ="),
        ("pk = 1 AND sk = 1", "1", "= 1 AND"),
        ("pk = 12 AND sk = 3", "12", "= 12 AND"),
        (":v = 1", "1", "= 1"),
        ("pk = :v AND :v > 1", "1", "> 1"),
        ("pk = :v AND begins_with(1, :v)", "1", "(1,"),
        ("pk = 007", "0", "= 00"),
        ("pk = 012", "0", "= 012"),
        ("pk = :v AND sk = 0123", "0", "= 0123"),
        ("0123 = pk", "0", "0123"),
        ("pk = 0 ", "0", "= 0 "),
        ("007 = pk", "0", "00"),
        ("pk = :v AND sk = 1  ", "1", "= 1  "),
    ] {
        assert_eq!(
            kce_msg(src),
            format!(
                "Invalid KeyConditionExpression: Syntax error; token: \"{token}\", near: \"{near}\""
            ),
            "{src:?}"
        );
    }
}

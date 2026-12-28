// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The semantic-pass tests. Each one names the request that pinned it.

use super::{validate_condition_semantics, validate_update_semantics};
use crate::error::DynamoDbError;
use crate::expression::kind::ExpressionKind;
use crate::expression::parser::parse_condition;
use crate::expression::parser_common::list_index_out_of_range;
use crate::expression::resolver::ExpressionMaps;
use crate::expression::tokenizer::tokenize;
use crate::expression::update_parser::parse_update_sections;
use crate::limits::LimitsConfig;
use crate::types::AttributeValue;
use std::collections::HashMap;

const U: &str = "Invalid UpdateExpression: ";
const C: &str = "Invalid ConditionExpression: ";

fn maps(names: &[(&str, &str)], values: &[(&str, AttributeValue)]) -> ExpressionMaps {
    ExpressionMaps::new(
        names
            .iter()
            .map(|(k, v)| (k.trim_start_matches('#').to_owned(), (*v).to_owned()))
            .collect::<HashMap<_, _>>(),
        values
            .iter()
            .map(|(k, v)| (k.trim_start_matches(':').to_owned(), v.clone()))
            .collect::<HashMap<_, _>>(),
    )
}

fn n() -> AttributeValue {
    AttributeValue::N("1".to_owned())
}
fn s() -> AttributeValue {
    AttributeValue::S("x".to_owned())
}
fn l() -> AttributeValue {
    AttributeValue::L(vec![])
}

fn update_err(expr: &str, m: &ExpressionMaps) -> String {
    let tokens = tokenize(expr).unwrap();
    let parsed =
        parse_update_sections(&tokens, expr, LimitsConfig::default().max_expression_depth).unwrap();
    match validate_update_semantics(&parsed, list_index_out_of_range(&tokens), m, true) {
        Ok(()) => "OK".to_owned(),
        Err(DynamoDbError::ValidationException(msg)) => msg,
        Err(other) => panic!("unexpected {other:?}"),
    }
}

fn condition_err(expr: &str, m: &ExpressionMaps) -> String {
    statement_condition_err(expr, m, false)
}

/// [`condition_err`], with the condition functions taken as operands when
/// `function_operands` is set, as for a `PartiQL` statement.
fn statement_condition_err(expr: &str, m: &ExpressionMaps, function_operands: bool) -> String {
    let tokens = tokenize(expr).unwrap();
    let parsed = parse_condition(&tokens).unwrap();
    let list_index = list_index_out_of_range(&tokens);
    match validate_condition_semantics(
        &parsed,
        list_index,
        m,
        ExpressionKind::Condition,
        function_operands,
    ) {
        Ok(()) => "OK".to_owned(),
        Err(DynamoDbError::ValidationException(msg)) => msg,
        Err(other) => panic!("unexpected {other:?}"),
    }
}

// Every expectation below is a response captured from Amazon DynamoDB
// on 2026-10-14 (issue #108 notes, probe-fix-round-*.py).

#[test]
fn update_refs_in_expression_order() {
    let m = maps(&[], &[(":v", n())]);
    assert_eq!(
        update_err("SET a = :q, #n = :v", &m),
        format!(
            "{U}An expression attribute value used in expression is not defined; attribute value: :q"
        )
    );
    assert_eq!(
        update_err("SET #n = :q", &m),
        format!(
            "{U}An expression attribute name used in the document path is not defined; attribute name: #n"
        )
    );
    // us-east-1, 2026-12-01 and 2026-12-09, each sent twice, on UpdateItem and
    // TransactWriteItems: an undefined reference comes ahead of a path conflict,
    // and a path's name ahead of a later value or of its own value.
    let value = |v: &str| {
        format!(
            "{U}An expression attribute value used in expression is not defined; attribute value: :{v}"
        )
    };
    let name = |v: &str| {
        format!(
            "{U}An expression attribute name used in the document path is not defined; attribute name: #{v}"
        )
    };
    assert_eq!(update_err("SET a.b = :q, a[0] = :v", &m), value("q"));
    assert_eq!(update_err("SET #u = :v, y = :q", &m), name("u"));
    assert_eq!(update_err("SET #u = #z", &m), name("u"));
    assert_eq!(update_err("SET x = :q + #z", &m), value("q"));
    // The undefined reference of a right operand is refused before the item
    // is read, whatever the type of the path on its left (measured for #2195,
    // and for `list_append` in the review of #1180).
    assert_eq!(update_err("SET a = s + :q", &m), value("q"));
    assert_eq!(update_err("SET l = list_append(s, :q)", &m), value("q"));
    assert_eq!(update_err("SET a = s + #z", &m), name("z"));
}

#[test]
fn repeated_section_after_its_own_actions() {
    let m = maps(&[], &[(":v", n()), (":s", s()), (":n", n())]);
    assert_eq!(
        update_err("SET a = :v SET b = :q", &m),
        format!(
            "{U}An expression attribute value used in expression is not defined; attribute value: :q"
        )
    );
    assert_eq!(
        update_err("SET a = :v SET b = :v ADD n :s", &m),
        format!("{U}The \"SET\" section can only be used once in an update expression;")
    );
    assert_eq!(
        update_err("ADD n :s ADD m :n", &m),
        format!(
            "{U}Incorrect operand type for operator or function; operator: ADD, operand type: STRING, typeSet: ALLOWED_FOR_ADD_OPERAND"
        )
    );
    assert_eq!(
        update_err("SET a = :n SET b = :s + :n", &m),
        format!(
            "{U}Incorrect operand type for operator or function; operator or function: +, operand type: S"
        )
    );
}

#[test]
fn function_names_are_case_sensitive() {
    let m = maps(&[], &[(":v", n())]);
    assert_eq!(
        update_err("SET x = IF_NOT_EXISTS(x, :v)", &m),
        format!("{U}Invalid function name; function: IF_NOT_EXISTS")
    );
    assert_eq!(
        update_err("SET x = foo(x, :v)", &m),
        format!("{U}Invalid function name; function: foo")
    );
    assert_eq!(
        update_err("SET x = attribute_exists(x)", &m),
        format!(
            "{U}The function is not allowed in an update expression; function: attribute_exists"
        )
    );
    assert_eq!(
        update_err("SET x = IF_NOT_EXISTS(x, :q)", &m),
        format!(
            "{U}An expression attribute value used in expression is not defined; attribute value: :q"
        )
    );
    assert_eq!(update_err("SET x = if_not_exists(x, :v)", &m), "OK");
}

#[test]
fn nested_list_append_before_its_siblings() {
    let m = maps(&[], &[(":a", l()), (":b", l()), (":n", n())]);
    assert_eq!(
        update_err("SET l = if_not_exists(list_append(:a, :b), :q)", &m),
        format!(
            "{U}The function is not allowed to be used this way in an expression; function: list_append"
        )
    );
    assert_eq!(
        update_err("SET l = if_not_exists(list_append(:q, :b), :a)", &m),
        format!(
            "{U}An expression attribute value used in expression is not defined; attribute value: :q"
        )
    );
    assert_eq!(
        update_err("SET l = list_append(:a, :a) + :n", &m),
        format!(
            "{U}The function is not allowed to be used this way in an expression; function: list_append"
        )
    );
    assert_eq!(
        update_err("SET l = list_append(if_not_exists(l, :a), :b)", &m),
        "OK"
    );
}

#[test]
fn operand_counts_and_document_path() {
    let m = maps(&[], &[(":a", l()), (":s", s())]);
    assert_eq!(
        update_err("SET a = if_not_exists(:a)", &m),
        format!(
            "{U}Incorrect number of operands for operator or function; operator or function: if_not_exists, number of operands: 1"
        )
    );
    assert_eq!(
        update_err("SET a = if_not_exists(a, :q, :q2)", &m),
        format!(
            "{U}An expression attribute value used in expression is not defined; attribute value: :q"
        )
    );
    assert_eq!(
        update_err("SET l = if_not_exists(:a, :a)", &m),
        format!(
            "{U}Operator or function requires a document path; operator or function: if_not_exists"
        )
    );
    assert_eq!(
        update_err("SET l = list_append(:s, :a)", &m),
        format!(
            "{U}Incorrect operand type for operator or function; operator or function: list_append, operand type: S"
        )
    );
}

#[test]
fn add_and_delete_operand_types() {
    let m = maps(
        &[],
        &[
            (":s", s()),
            (":n", n()),
            (":b", AttributeValue::B(vec![1])),
            (
                ":ss",
                AttributeValue::SS(std::iter::once("a".to_owned()).collect()),
            ),
            (":l", l()),
        ],
    );
    assert_eq!(
        update_err("ADD n :s", &m),
        format!(
            "{U}Incorrect operand type for operator or function; operator: ADD, operand type: STRING, typeSet: ALLOWED_FOR_ADD_OPERAND"
        )
    );
    assert_eq!(
        update_err("ADD n :b", &m),
        format!(
            "{U}Incorrect operand type for operator or function; operator: ADD, operand type: Binary, typeSet: ALLOWED_FOR_ADD_OPERAND"
        )
    );
    assert_eq!(
        update_err("DELETE s :n", &m),
        format!(
            "{U}Incorrect operand type for operator or function; operator: DELETE, operand type: NUMBER, typeSet: ALLOWED_FOR_DELETE_OPERAND"
        )
    );
    assert_eq!(
        update_err("DELETE s :l", &m),
        format!(
            "{U}Incorrect operand type for operator or function; operator: DELETE, operand type: LIST, typeSet: ALLOWED_FOR_DELETE_OPERAND"
        )
    );
    assert_eq!(update_err("ADD n :n, s :ss DELETE t :ss", &m), "OK");
    assert_eq!(
        update_err("ADD n :q", &m),
        format!(
            "{U}An expression attribute value used in expression is not defined; attribute value: :q"
        )
    );
}

#[test]
fn overlap_after_the_walk() {
    let m = maps(&[], &[(":v", n()), (":s", s())]);
    assert_eq!(
        update_err("SET a = :v, a.b = :v ADD n :s", &m),
        format!(
            "{U}Incorrect operand type for operator or function; operator: ADD, operand type: STRING, typeSet: ALLOWED_FOR_ADD_OPERAND"
        )
    );
    assert_eq!(
        update_err("SET a = :v, a.b = :v", &m),
        format!(
            "{U}Two document paths overlap with each other; must remove or rewrite one of these paths; path one: [a], path two: [a, b]"
        )
    );
    // The first path that overlaps an earlier one (measured 2026-11-12).
    assert_eq!(
        update_err("SET a = :v, b = :v, b.y = :v, a.x = :v", &m),
        format!(
            "{U}Two document paths overlap with each other; must remove or rewrite one of these paths; path one: [b], path two: [b, y]"
        )
    );
}

/// A list index above 2147483647 is refused where the walk reads its path,
/// with the index as written, the first one of the expression. Measured in
/// us-east-1 on 2026-11-13, 2026-11-14, 2026-11-17 and 2026-12-13, each
/// request twice.
#[test]
fn a_list_index_above_2147483647_is_refused_where_the_walk_reads_it() {
    let m = maps(&[], &[(":v", s())]);
    let range =
        |index: &str| format!("List index is not within the allowable range; index: [{index}]");
    let (u, c) = (
        |body: &str| format!("{U}{body}"),
        |body: &str| format!("{C}{body}"),
    );
    let foo = "Invalid function name; function: foo";
    let w = "An expression attribute value used in expression is not defined; attribute value: :w";
    let name =
        "An expression attribute name used in the document path is not defined; attribute name: #n";
    let update: fn(&str, &ExpressionMaps) -> String = update_err;
    let condition: fn(&str, &ExpressionMaps) -> String = condition_err;
    let rows = [
        (update, "SET l[2147483647] = :v", "OK".to_owned()),
        (update, "SET l[2147483648] = :v", u(&range("2147483648"))),
        (update, "SET x = l[2147483648]", u(&range("2147483648"))),
        (
            update,
            "SET a[1] = :v, l[99999999999] = :v, m[99999999999999] = :v",
            u(&range("99999999999")),
        ),
        (update, "SET l[2147483648] = :w", u(&range("2147483648"))),
        (update, "REMOVE l[2147483647]", "OK".to_owned()),
        (
            update,
            "REMOVE l[99999999999999999999]",
            u(&range("99999999999999999999")),
        ),
        (update, "ADD l[2147483648] :n", u(&range("2147483648"))),
        (update, "DELETE l[2147483648] :s", u(&range("2147483648"))),
        (update, "SET a = foo(:v), l[2147483648] = :v", u(foo)),
        (
            update,
            "SET a = :v SET b = :v REMOVE l[2147483648]",
            u("The \"SET\" section can only be used once in an update expression;"),
        ),
        (
            update,
            "SET l[2147483648] = foo(:v)",
            u(&range("2147483648")),
        ),
        (
            update,
            "SET l[2147483648] = :v, a = foo(:v)",
            u(&range("2147483648")),
        ),
        (
            update,
            "SET l[2147483648] = :v SET a = :v",
            u(&range("2147483648")),
        ),
        (
            update,
            "REMOVE l[2147483648] SET a = :v SET b = :v",
            u(&range("2147483648")),
        ),
        (update, "SET a = :w, l[2147483648] = :v", u(w)),
        (
            update,
            "SET a = list_append(l[2147483648], :v)",
            u(&range("2147483648")),
        ),
        (
            update,
            "SET a = foo(l[2147483648])",
            u(&range("2147483648")),
        ),
        (update, "SET #n[2147483648] = :v", u(name)),
        (update, "SET l[2147483648].#n = :v", u(&range("2147483648"))),
        (
            update,
            "SET a = foo(:v), l[99999999999999999999] = :v",
            u(foo),
        ),
        (condition, "l[2147483647] = :v", "OK".to_owned()),
        (condition, "l[2147483648] = :v", c(&range("2147483648"))),
        (
            condition,
            "attribute_exists(l[2147483648])",
            c(&range("2147483648")),
        ),
        (condition, "foo(a) AND l[2147483648] = :v", c(foo)),
        (condition, "foo(l[2147483648])", c(&range("2147483648"))),
        (
            condition,
            "l[2147483648] = :v AND foo(a)",
            c(&range("2147483648")),
        ),
        (
            condition,
            "attribute_exists(l[2147483648]) AND :w = :v",
            c(&range("2147483648")),
        ),
        (condition, "#n[2147483648] = :v", c(name)),
        (condition, ":w = l[2147483648]", c(w)),
    ];
    for (check, expr, expected) in rows {
        assert_eq!(check(expr, &m), expected, "{expr}");
    }
}

#[test]
fn condition_function_names_and_positions() {
    let m = maps(&[], &[(":v", s()), (":n", n())]);
    assert_eq!(
        condition_err("ATTRIBUTE_EXISTS(pk)", &m),
        format!("{C}Invalid function name; function: ATTRIBUTE_EXISTS")
    );
    assert_eq!(
        condition_err("foo(pk) AND bar(pk)", &m),
        format!("{C}Invalid function name; function: foo")
    );
    assert_eq!(
        condition_err("if_not_exists(a, :v) = :v", &m),
        format!(
            "{C}The function is not allowed in a condition expression; function: if_not_exists"
        )
    );
    assert_eq!(
        condition_err("attribute_exists(pk) = :v", &m),
        format!(
            "{C}The function is not allowed to be used this way in an expression; function: attribute_exists"
        )
    );
    assert_eq!(
        condition_err("size(pk)", &m),
        format!(
            "{C}The function is not allowed to be used this way in an expression; function: size"
        )
    );
    assert_eq!(
        condition_err("NOT size(pk)", &m),
        format!(
            "{C}The function is not allowed to be used this way in an expression; function: size"
        )
    );
    assert_eq!(
        condition_err("size(attribute_exists(pk)) > :n", &m),
        format!(
            "{C}The function is not allowed to be used this way in an expression; function: attribute_exists"
        )
    );
    // Measured 2026-12-18 in an UpdateItem ConditionExpression.
    assert_eq!(
        condition_err("contains(attribute_exists(pk), :n)", &m),
        format!(
            "{C}The function is not allowed to be used this way in an expression; function: attribute_exists"
        )
    );
    assert_eq!(
        condition_err("attribute_exists(size(pk))", &m),
        format!(
            "{C}Operator or function requires a document path; operator or function: attribute_exists"
        )
    );
    assert_eq!(
        condition_err("attribute_exists(:v)", &m),
        format!(
            "{C}Operator or function requires a document path; operator or function: attribute_exists"
        )
    );
    assert_eq!(
        condition_err("foo(#n)", &m),
        format!(
            "{C}An expression attribute name used in the document path is not defined; attribute name: #n"
        )
    );
    assert_eq!(
        condition_err(":q = #n", &m),
        format!(
            "{C}An expression attribute value used in expression is not defined; attribute value: :q"
        )
    );
    assert_eq!(
        condition_err("attribute_type(pk, :v) = :v", &m),
        format!(
            "{C}The function is not allowed to be used this way in an expression; function: attribute_type"
        )
    );
    assert_eq!(condition_err("size(pk) = size(pk)", &m), "OK");
    assert_eq!(condition_err("begins_with(:v, pk)", &m), "OK");
    assert_eq!(
        condition_err("size(pk) > :n AND attribute_exists(pk)", &m),
        "OK"
    );
}

/// `ExecuteStatement` on 2026-12-12: a condition function other than `size` is
/// a BOOL operand of a comparison, BETWEEN or IN, and its call gets the
/// checks of a condition first.
#[test]
fn condition_functions_as_statement_operands() {
    let m = maps(
        &[],
        &[
            (":v", s()),
            (":n", n()),
            (":t", AttributeValue::S("BOOL".to_owned())),
        ],
    );
    let bool_operand = |op: &str| {
        format!(
            "{C}Incorrect operand type for operator or function; operator or function: {op}, operand type: BOOL"
        )
    };
    for (expr, expected) in [
        // Measured 2026-12-18 (#2131): a call as an argument of `contains`,
        // or as the first argument of `attribute_type`, is the BOOL its
        // condition gives; `begins_with` and the second argument of
        // `attribute_type` refuse it as a BOOL. The argument of `size` keeps
        // the refusal of a call in operand position (#1434).
        ("contains(attribute_exists(a), :n)", "OK".to_owned()),
        ("contains(pk, attribute_not_exists(a))", "OK".to_owned()),
        (
            "contains(attribute_exists(a), attribute_exists(b))",
            "OK".to_owned(),
        ),
        ("attribute_type(attribute_exists(a), :t)", "OK".to_owned()),
        (
            "begins_with(pk, attribute_exists(a))",
            bool_operand("begins_with"),
        ),
        (
            "begins_with(attribute_exists(a), :v)",
            bool_operand("begins_with"),
        ),
        (
            "attribute_type(pk, attribute_exists(a))",
            bool_operand("attribute_type"),
        ),
        (
            "size(attribute_exists(a)) = :n",
            format!(
                "{C}The function is not allowed to be used this way in an expression; function: attribute_exists"
            ),
        ),
        ("pk = attribute_exists(a)", "OK".to_owned()),
        (
            "pk <> begins_with(a, :v) OR b IN (contains(a, :v), :v)",
            "OK".to_owned(),
        ),
        ("pk = size(a)", "OK".to_owned()),
        ("pk < attribute_exists(a)", bool_operand("<")),
        ("pk >= begins_with(a, :v)", bool_operand(">=")),
        (
            "n BETWEEN attribute_not_exists(a) AND :n",
            bool_operand("BETWEEN"),
        ),
        (
            "pk < attribute_exists(a, b)",
            format!(
                "{C}Incorrect number of operands for operator or function; operator or function: attribute_exists, number of operands: 2"
            ),
        ),
        (
            "pk = attribute_exists(:v)",
            format!(
                "{C}Operator or function requires a document path; operator or function: attribute_exists"
            ),
        ),
        (
            "pk = begins_with(a, :n)",
            format!(
                "{C}Incorrect operand type for operator or function; operator or function: begins_with, operand type: N"
            ),
        ),
    ] {
        assert_eq!(statement_condition_err(expr, &m, true), expected, "{expr}");
    }
}

#[test]
fn condition_operand_counts_and_types() {
    let m = maps(
        &[],
        &[
            (":n", n()),
            (":t", AttributeValue::S("S".to_owned())),
            (":xx", AttributeValue::S("XX".to_owned())),
            (":l", l()),
            (":b", AttributeValue::B(vec![1])),
            (":o", AttributeValue::Bool(true)),
            (":z", AttributeValue::Null),
        ],
    );
    assert_eq!(
        condition_err("attribute_exists(pk, pk)", &m),
        format!(
            "{C}Incorrect number of operands for operator or function; operator or function: attribute_exists, number of operands: 2"
        )
    );
    assert_eq!(
        condition_err("begins_with(pk)", &m),
        format!(
            "{C}Incorrect number of operands for operator or function; operator or function: begins_with, number of operands: 1"
        )
    );
    assert_eq!(
        condition_err("size(pk, pk) > :n", &m),
        format!(
            "{C}Incorrect number of operands for operator or function; operator or function: size, number of operands: 2"
        )
    );
    assert_eq!(
        condition_err("begins_with(pk, :n)", &m),
        format!(
            "{C}Incorrect operand type for operator or function; operator or function: begins_with, operand type: N"
        )
    );
    assert_eq!(
        condition_err("attribute_type(pk, :n)", &m),
        format!(
            "{C}Incorrect operand type for operator or function; operator or function: attribute_type, operand type: N"
        )
    );
    assert_eq!(
        condition_err("attribute_type(pk, :xx)", &m),
        format!(
            "{C}Invalid attribute type name found; type: XX, valid types: {{S,SS,N,NS,B,BS,BOOL,NULL,L,M}}"
        )
    );
    assert_eq!(
        condition_err("pk > :l", &m),
        format!(
            "{C}Incorrect operand type for operator or function; operator or function: >, operand type: L"
        )
    );
    assert_eq!(condition_err("attribute_type(pk, :t)", &m), "OK");
    // Measured on 2026-12-12 (#1861): a `:value` or a `size` call in either
    // operand of begins_with, the first operand first, and a second operand of
    // attribute_type that is not a `:value`.
    for (expr, function, code) in [
        ("begins_with(:n, pk)", "begins_with", "N"),
        ("begins_with(size(pk), :t)", "begins_with", "N"),
        ("begins_with(pk, size(pk))", "begins_with", "N"),
        ("begins_with(:l, :n)", "begins_with", "L"),
        ("attribute_type(pk, size(pk))", "attribute_type", "N"),
        (
            "attribute_type(:t, a.b)",
            "attribute_type",
            "{S,SS,N,NS,B,BS,BOOL,NULL,L,M,HD,DOUBLE,FLOAT,HDS,FS,DOUBLESET,DICT,DECIMAL,INT,\
             DECIMALSET,INTSET}",
        ),
        // Measured on 2026-12-18 (#1209): an N, BOOL or NULL `:value` or a
        // `size` call as the operand of size, ahead of the call around it.
        ("size(:n) = :n", "size", "N"),
        ("size(:o) = :n", "size", "BOOL"),
        ("size(:z) = :n", "size", "NULL"),
        ("size(size(pk)) = :n", "size", "N"),
        ("attribute_type(size(size(pk)), :t)", "size", "N"),
        ("begins_with(size(:n), :t)", "size", "N"),
        ("size(:o) < :l", "size", "BOOL"),
    ] {
        assert_eq!(
            condition_err(expr, &m),
            format!(
                "{C}Incorrect operand type for operator or function; operator or function: {function}, operand type: {code}"
            ),
            "{expr}"
        );
    }
    // Measured on 2026-12-12 (#1861): a B `:value` first operand is evaluated.
    assert_eq!(condition_err("begins_with(:b, pk)", &m), "OK");
    // Measured on 2026-12-18 (#1209): size of an S, L or B `:value` is
    // evaluated.
    for expr in ["size(:t) = :n", "size(:l) = :n", "size(:b) = :n"] {
        assert_eq!(condition_err(expr, &m), "OK", "{expr}");
    }
}

// us-east-1, 2026-12-12 and 2026-12-14, each sent twice: a first operand that
// is a document path repeated among the other operands once each `#name` is
// resolved, after the operands, their types, the operand count and the
// position of a function, in written order with two BETWEEN value bounds of
// two types or out of order. A value, a call, a prefix and a repeat among the
// other operands are evaluated.
#[test]
fn repeated_first_operand() {
    let m = maps(
        &[("#one", "a"), ("#two", "a"), ("#l", "leaf"), ("#m", "m")],
        &[
            (":v", s()),
            (":t", AttributeValue::Bool(true)),
            (":hi", AttributeValue::N("9".to_owned())),
            (":lo", n()),
            (":s", AttributeValue::S("z".to_owned())),
        ],
    );
    let repeat = |op: &str, path: &str| {
        format!(
            "{C}The first operand must be distinct from the remaining operands for this operator or function; operator: {op}, first operand: {path}"
        )
    };
    let undefined = format!(
        "{C}An expression attribute value used in expression is not defined; attribute value: :zz"
    );
    let count = |function: &str| {
        format!(
            "{C}Incorrect number of operands for operator or function; operator or function: {function}, number of operands: 3"
        )
    };
    let order = format!(
        "{C}The BETWEEN operator requires upper bound to be greater than or equal to lower bound; lower bound operand: AttributeValue: {{N:9}}, upper bound operand: AttributeValue: {{N:1}}"
    );
    for (expr, want) in [
        ("a = a", repeat("=", "[a]")),
        ("a <> a", repeat("<>", "[a]")),
        ("a < a", repeat("<", "[a]")),
        ("a <= a", repeat("<=", "[a]")),
        ("a > a", repeat(">", "[a]")),
        ("a >= a", repeat(">=", "[a]")),
        ("a BETWEEN a AND :v", repeat("BETWEEN", "[a]")),
        ("a BETWEEN :v AND a", repeat("BETWEEN", "[a]")),
        ("a IN (:v, a)", repeat("IN", "[a]")),
        ("begins_with(a, a)", repeat("begins_with", "[a]")),
        ("contains(a, #one)", repeat("contains", "[a]")),
        ("attribute_type(a, a)", repeat("attribute_type", "[a]")),
        ("m.child[1] = m.child[1]", repeat("=", "[m, child, [1]]")),
        ("#one = #two", repeat("=", "[a]")),
        ("m.#l = #m.leaf", repeat("=", "[m, leaf]")),
        ("NOT a = a", repeat("=", "[a]")),
        ("a = a AND b = :zz", repeat("=", "[a]")),
        ("b = :zz AND a = a", undefined.clone()),
        ("a IN (a, :zz)", undefined.clone()),
        ("a BETWEEN a AND :zz", undefined.clone()),
        (
            "b = contains(a, a)",
            format!(
                "{C}The function is not allowed to be used this way in an expression; function: contains"
            ),
        ),
        (
            "a BETWEEN a AND :t",
            format!(
                "{C}Incorrect operand type for operator or function; operator or function: BETWEEN, operand type: BOOL"
            ),
        ),
        ("contains(a, a, a)", count("contains")),
        ("begins_with(a, a, a)", count("begins_with")),
        ("attribute_type(a, a, a)", count("attribute_type")),
        ("score BETWEEN :hi AND :lo AND a = a", order.clone()),
        ("score BETWEEN :hi AND :lo OR a = a", order.clone()),
        ("score BETWEEN :hi AND :lo AND b = :zz", order.clone()),
        (
            "score BETWEEN :s AND :lo AND a = a",
            format!(
                "{C}The BETWEEN operator requires same data type for lower and upper bounds; lower bound operand: AttributeValue: {{S:z}}, upper bound operand: AttributeValue: {{N:1}}"
            ),
        ),
        ("a = a AND score BETWEEN :hi AND :lo", repeat("=", "[a]")),
        ("size(a) = size(a)", "OK".to_owned()),
        ("contains(:v, :v)", "OK".to_owned()),
        ("b BETWEEN a AND a", "OK".to_owned()),
        ("b IN (a, a)", "OK".to_owned()),
        ("m = m.leaf", "OK".to_owned()),
        ("m.child[0] = m.child[1]", "OK".to_owned()),
    ] {
        assert_eq!(condition_err(expr, &m), want, "{expr}");
    }
}

// Measured on Amazon DynamoDB on 2026-12-15 with Scan filters (#1943): an IN
// list holds at most 100 operands, counted as written, and the walk refuses a
// longer one after its operands and the nodes before it.
#[test]
fn in_list_operand_count() {
    let refs: Vec<String> = (0..150).map(|i| format!(":v{i}")).collect();
    let values: Vec<(&str, AttributeValue)> = refs
        .iter()
        .map(|r| (r.as_str(), s()))
        .chain([(":w", s())])
        .collect();
    let m = maps(&[("#s", "status")], &values);
    let list = |n: usize| refs[..n].join(", ");
    let count = |n: usize| {
        format!("{C}The IN operator is provided with too many operands; number of operands: {n}")
    };
    for (expr, want) in [
        (format!("#s IN ({})", list(100)), "OK".to_owned()),
        (format!("#s IN ({})", list(101)), count(101)),
        (format!("#s IN ({})", list(150)), count(150)),
        (format!("#s IN ({})", [":v0"; 101].join(", ")), count(101)),
        (format!("a IN (a, {})", list(100)), count(101)),
        (format!("#s IN ({}) AND #q = :w", list(101)), count(101)),
        (
            format!("#q = :w AND #s IN ({})", list(101)),
            format!(
                "{C}An expression attribute name used in the document path is not defined; attribute name: #q"
            ),
        ),
        (
            format!("#s IN ({}, :zz)", list(100)),
            format!(
                "{C}An expression attribute value used in expression is not defined; attribute value: :zz"
            ),
        ),
    ] {
        assert_eq!(condition_err(&expr, &m), want, "{expr}");
    }
}

fn key_condition_err(expr: &str) -> String {
    let tokens = tokenize(expr).unwrap();
    match crate::expression::parse_key_condition(&tokens) {
        Ok(_) => "OK".to_owned(),
        Err(DynamoDbError::ValidationException(msg)) => msg,
        Err(other) => panic!("unexpected {other:?}"),
    }
}

// Captured from Amazon DynamoDB on 2026-10-27: a condition function other than
// `size` and `begins_with` is not a key condition operator, `size` is a nested
// operation, and any other name (or `begins_with` in another case) is not a
// function.
#[test]
fn key_condition_function_names() {
    const K: &str = "Invalid KeyConditionExpression: ";
    for call in [
        "contains(sk, :v)",
        "attribute_exists(sk)",
        "attribute_not_exists(sk)",
        "attribute_type(sk, :t)",
    ] {
        assert_eq!(
            key_condition_err(&format!("pk = :p AND {call}")),
            format!("{K}Invalid operator used in KeyConditionExpression"),
            "{call}"
        );
    }
    assert_eq!(
        key_condition_err("contains(pk, :v) AND sk = :s"),
        format!("{K}Invalid operator used in KeyConditionExpression")
    );
    assert_eq!(
        key_condition_err("pk = :p AND size(sk) > :n"),
        format!("{K}KeyConditionExpressions cannot contain nested operations")
    );
    for name in ["foo", "Begins_With", "Contains"] {
        assert_eq!(
            key_condition_err(&format!("pk = :p AND {name}(sk, :v)")),
            format!("{K}Invalid function name; function: {name}"),
        );
    }
    assert_eq!(key_condition_err("pk = :p AND begins_with(sk, :v)"), "OK");
}

fn path(levels: usize) -> String {
    (1..levels).fold("a".to_owned(), |p, i| format!("{p}.b{i}"))
}

fn too_deep(prefix: &str, levels: usize) -> String {
    format!("{prefix}The document path has too many nesting levels; nesting levels: {levels}")
}

// A document path of more than 32 levels is refused first, once its names
// resolve and in written order, ahead of the value, function, operand, section
// and overlap checks; the syntax and an undefined name in the path or in a path
// written before it come first. The 32-level limit and the clause forms were
// measured on the service on 2026-12-07 and the order on 2026-12-08.
#[test]
fn update_path_levels_come_first_in_written_order() {
    let v = maps(&[], &[(":v", s())]);
    let deep = path(33);
    for clause in [
        format!("SET {deep} = :v"),
        format!("SET a = {deep}"),
        format!("REMOVE {deep}"),
        format!("ADD {deep} :v"),
        format!("DELETE {deep} :v"),
    ] {
        let v = maps(&[], &[(":v", AttributeValue::SS(["x".to_owned()].into()))]);
        assert_eq!(update_err(&clause, &v), too_deep(U, 33), "{clause}");
    }
    assert_eq!(update_err(&format!("SET {} = :v", path(32)), &v), "OK");
    // An index step is a level.
    assert_eq!(
        update_err(&format!("REMOVE {}[0][1]", path(31)), &v),
        too_deep(U, 33)
    );
    // The undefined name in the path, or in a path ahead of it, comes first.
    assert!(update_err(&format!("SET #zz.{deep} = :v"), &v).contains("attribute name: #zz"));
    assert!(update_err(&format!("SET #zz = :v, {deep} = :v"), &v).contains("attribute name: #zz"));
    // Nothing else is read before the count: a later name, an undefined value,
    // a repeated section, a function, an operand type and an overlap.
    for expr in [
        format!("SET {deep} = :zz"),
        format!("SET {deep} = :v, #zz = :v"),
        format!("SET {deep} = :v SET b = :v"),
        format!("SET {deep} = nosuchfn(:v)"),
        format!("SET {deep} = if_not_exists(list_append(:v, :v), :v)"),
        format!("SET {deep} = list_append(list_append(:v, :v), :v)"),
        format!("SET {deep} = :v + :v"),
        format!("SET {deep} = :v, #n = :v"),
        format!("SET q = :v, q = :v, {deep} = :v"),
        format!("SET q = :v, q.r = :v, {deep} = :v"),
        format!("REMOVE q, q, {deep}"),
        format!("REMOVE {deep} SET q = :v, q = :v"),
        format!("SET q = :v REMOVE q SET {deep} = :v"),
    ] {
        assert_eq!(update_err(&expr, &v), too_deep(U, 33), "{expr}");
    }
    // `#name` steps and a quoted `#name` count as levels too.
    let names = maps(&[("#n", "n")], &[(":v", s())]);
    let by_name = (1..33).fold("#n".to_owned(), |p, _| format!("{p}.#n"));
    assert_eq!(
        update_err(&format!("SET {by_name} = :zz"), &names),
        too_deep(U, 33)
    );
    assert_eq!(
        update_err(&format!("SET {by_name}.#n = :v"), &names),
        too_deep(U, 34)
    );
    let by_name_32 = (1..32).fold("#n".to_owned(), |p, _| format!("{p}.#n"));
    assert_eq!(update_err(&format!("SET {by_name_32} = :v"), &names), "OK");
    assert_eq!(
        update_err(&format!("SET {} = :v, z = :v", path(34)), &v),
        too_deep(U, 34)
    );
    // The first deep path in written order names its levels.
    assert_eq!(
        update_err(&format!("SET {} = :v, {deep} = :v", path(34)), &v),
        too_deep(U, 34)
    );
}

#[test]
fn condition_path_levels_come_first() {
    let v = maps(&[], &[(":v", s())]);
    let deep = path(33);
    assert_eq!(condition_err(&format!("{deep} = :v"), &v), too_deep(C, 33));
    assert_eq!(
        condition_err(&format!("attribute_exists({deep})"), &v),
        too_deep(C, 33)
    );
    assert_eq!(condition_err(&format!("{} = :v", path(32)), &v), "OK");
    assert!(condition_err(&format!("#zz.{deep} = :v"), &v).contains("attribute name: #zz"));
    assert!(
        condition_err(&format!("#zz = :v AND {deep} = :v"), &v).contains("attribute name: #zz")
    );
    // A later name or value, a function name, an operand count and a type are not read first.
    for expr in [
        format!("{deep} = :zz"),
        format!("{deep} = :v AND #zz = :v"),
        format!("{deep} = :v AND a = :zz"),
        format!("nosuch({deep})"),
        format!("attribute_exists({deep}, :v)"),
        format!("begins_with({deep}, :v, :v)"),
        format!("begins_with({deep}, a)"),
        format!("attribute_exists(a) = :v AND {deep} = :v"),
        format!("{deep} BETWEEN :v AND :zz"),
        format!("{deep} IN (:v, :zz)"),
    ] {
        assert_eq!(condition_err(&expr, &v), too_deep(C, 33), "{expr}");
    }
    let n = maps(&[], &[(":n", n())]);
    assert_eq!(
        condition_err(&format!("begins_with({deep}, :n)"), &n),
        too_deep(C, 33)
    );
    // A filter reads its names the same way.
    let tokens = tokenize(&format!("{deep} = :v AND #zz = :zz")).unwrap();
    let parsed = parse_condition(&tokens).unwrap();
    assert_eq!(
        validate_condition_semantics(&parsed, None, &v, ExpressionKind::Filter, false)
            .unwrap_err()
            .message(),
        too_deep("Invalid FilterExpression: ", 33)
    );
}

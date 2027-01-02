// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::expression::ast::{CompareOp, Expr, PathElement};
use crate::expression::tokenizer::tokenize;

fn parse(input: &str) -> Result<Expr, DynamoDbError> {
    let tokens = tokenize(input)?;
    parse_condition(&tokens)
}

#[test]
fn parse_simple_comparison() {
    let expr = parse("price > :min").unwrap();
    assert!(matches!(
        expr,
        Expr::Compare {
            op: CompareOp::Gt,
            ..
        }
    ));
}

#[test]
fn parse_and_expression() {
    let expr = parse("a = :v1 AND b = :v2").unwrap();
    assert!(matches!(expr, Expr::And(_, _)));
}

#[test]
fn parse_or_expression() {
    let expr = parse("a = :v1 OR b = :v2").unwrap();
    assert!(matches!(expr, Expr::Or(_, _)));
}

#[test]
fn parse_not_expression() {
    let expr = parse("NOT a = :v").unwrap();
    assert!(matches!(expr, Expr::Not(_)));
}

#[test]
fn parse_parenthesized_expression() {
    let expr = parse("(a = :v1 OR b = :v2) AND c = :v3").unwrap();
    assert!(matches!(expr, Expr::And(_, _)));
}

#[test]
fn parse_between_expression() {
    let expr = parse("price BETWEEN :lo AND :hi").unwrap();
    assert!(matches!(expr, Expr::Between { .. }));
}

#[test]
fn parse_in_expression() {
    let expr = parse("status IN (:a, :b, :c)").unwrap();
    if let Expr::In { list, .. } = &expr {
        assert_eq!(list.len(), 3);
    } else {
        panic!("Expected In expression");
    }
}

#[test]
fn parse_attribute_exists() {
    let expr = parse("attribute_exists(myattr)").unwrap();
    assert!(matches!(expr, Expr::Function { .. }));
}

#[test]
fn parse_attribute_not_exists() {
    let expr = parse("attribute_not_exists(#pk)").unwrap();
    if let Expr::Function { name, args } = &expr {
        assert_eq!(name, "attribute_not_exists");
        assert_eq!(args.len(), 1);
    } else {
        panic!("Expected Function expression");
    }
}

#[test]
fn parse_begins_with() {
    let expr = parse("begins_with(#n, :prefix)").unwrap();
    if let Expr::Function { name, args } = &expr {
        assert_eq!(name, "begins_with");
        assert_eq!(args.len(), 2);
    } else {
        panic!("Expected Function expression");
    }
}

#[test]
fn parse_contains() {
    let expr = parse("contains(tags, :tag)").unwrap();
    if let Expr::Function { name, .. } = &expr {
        assert_eq!(name, "contains");
    } else {
        panic!("Expected Function expression");
    }
}

#[test]
fn parse_size_in_comparison() {
    let expr = parse("size(mylist) > :limit").unwrap();
    if let Expr::Compare { left, op, .. } = &expr {
        assert!(matches!(op, CompareOp::Gt));
        assert!(matches!(left.as_ref(), Expr::Function { name, .. } if name == "size"));
    } else {
        panic!("Expected Compare expression with size function");
    }
}

#[test]
fn parse_nested_path() {
    let expr = parse("address.city = :city").unwrap();
    if let Expr::Compare { left, .. } = &expr {
        if let Expr::Path(elements) = left.as_ref() {
            assert_eq!(elements.len(), 2);
            assert_eq!(elements[0], PathElement::Attribute("address".into()));
            assert_eq!(elements[1], PathElement::Attribute("city".into()));
        } else {
            panic!("Expected Path expression");
        }
    } else {
        panic!("Expected Compare expression");
    }
}

#[test]
fn parse_list_index_path() {
    let expr = parse("items[0] = :v").unwrap();
    if let Expr::Compare { left, .. } = &expr {
        if let Expr::Path(elements) = left.as_ref() {
            assert_eq!(elements.len(), 2);
            assert_eq!(elements[1], PathElement::Index(0));
        } else {
            panic!("Expected Path expression");
        }
    } else {
        panic!("Expected Compare expression");
    }
}

#[test]
fn parse_all_comparators() {
    for (input, expected_op) in [
        ("a = :v", CompareOp::Eq),
        ("a <> :v", CompareOp::Ne),
        ("a < :v", CompareOp::Lt),
        ("a <= :v", CompareOp::Le),
        ("a > :v", CompareOp::Gt),
        ("a >= :v", CompareOp::Ge),
    ] {
        let expr = parse(input).unwrap();
        if let Expr::Compare { op, .. } = &expr {
            assert_eq!(*op, expected_op, "Failed for input: {input}");
        } else {
            panic!("Expected Compare for input: {input}");
        }
    }
}

#[test]
fn parse_empty_tokens_rejected() {
    let err = parse_condition(&[]).unwrap_err();
    assert!(matches!(err, DynamoDbError::ValidationException(_)));
}

#[test]
fn parse_trailing_tokens_rejected() {
    // An operand after a complete condition: measured 2026-10-25 (d11,
    // `#v = :v #v = :v` answers token "#v", near ":v #v =").
    let tokens = tokenize("a = :v b").unwrap();
    let err = parse_condition(&tokens).unwrap_err();
    assert!(matches!(err, DynamoDbError::ValidationException(msg)
        if msg == "Invalid ConditionExpression: Syntax error; token: \"b\", near: \":v b\""));
}

#[test]
fn parse_depth_limit_exceeded() {
    // Build deeply nested NOT NOT NOT ... a = :v
    let deep = "NOT ".repeat(200) + "a = :v";
    let tokens = tokenize(&deep).unwrap();
    let err = parse_condition_with_depth_limit(&tokens, 150).unwrap_err();
    assert!(
        matches!(err, DynamoDbError::ValidationException(msg) if msg.contains("depth exceeded"))
    );
}

#[test]
fn redundant_parens_rejected() {
    let cases = [
        "((a = :v))",
        "(((a = :v)))",
        "((a = :v AND b = :v2))",
        "((NOT (a = :v)))",
        "(a = :v) AND ((b = :v2))",
    ];
    for expr in cases {
        let tokens = tokenize(expr).unwrap();
        let err = parse_condition(&tokens).unwrap_err();
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg) if msg.contains("redundant parentheses")),
            "Expected redundant parens error for: {expr}, got: {err:?}"
        );
    }
}

#[test]
fn valid_parens_accepted() {
    let cases = [
        "(a = :v)",
        "(a = :v) AND (b = :v2)",
        "((a = :v) AND (b = :v2))",
        "(NOT (a = :v))",
    ];
    for expr in cases {
        let tokens = tokenize(expr).unwrap();
        assert!(
            parse_condition(&tokens).is_ok(),
            "Expected valid parse for: {expr}"
        );
    }
}

#[test]
fn redundant_parens_use_canonical_message() {
    for expr in [
        "((a = :v))",
        "(((a = :v)))",
        "((a = :v AND b = :v2))",
        "((NOT (a = :v)))",
    ] {
        let tokens = tokenize(expr).unwrap();
        let err = parse_condition(&tokens).unwrap_err();
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg)
                if msg == "Invalid ConditionExpression: The expression has redundant parentheses;"),
            "expr {expr}: got {err:?}"
        );
    }
}

#[test]
fn a_token_other_than_a_parenthesis_after_in_answers_the_syntax_error() {
    // Measured 2026-11-19 (us-east-1), probe cases in the first column.
    for (case, src, token, near) in [
        ("x17", "#v IN IN (:v)", "IN", "IN IN ("),
        ("i01", "#v IN :v", ":v", "IN :v"),
        ("i02", "#v IN", "<EOF>", "IN"),
    ] {
        let err = parse_condition_from(&tokenize(src).unwrap(), src, 150).unwrap_err();
        let want = format!(
            "Invalid ConditionExpression: Syntax error; token: \"{token}\", near: \"{near}\""
        );
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg) if *msg == want),
            "{case}: got {err:?}"
        );
    }
}

#[test]
fn the_classified_parse_tells_a_syntax_error_from_the_other_refusals() {
    // The syntax variant carries the service's wording; every other
    // refusal is the other variant with the parser's own text.
    for (src, token, near) in [
        ("#v = = :v", "=", "= = :v"),
        ("#v = :v AND", "<EOF>", "AND"),
        ("#v = :v #v = :v", "#v", ":v #v ="),
        ("= #v = :v", "=", "= #v"),
        ("#v IN :v", ":v", "IN :v"),
        // Measured 2026-12-24 (us-east-1), Scan and PutItem, each twice.
        ("#v", "<EOF>", "#v"),
        ("(#v = :v", "<EOF>", ":v"),
        ("#v = :v, #v = :v", ",", ":v, #v"),
        ("#v = :v )", ")", ":v )"),
        ("#v = :v :v", ":v", ":v :v"),
        ("#v IN (:v,, :v)", ",", ",, :v"),
        ("#v IN (:v", "<EOF>", ":v"),
        ("#v = (", "<EOF>", "("),
        ("#v = (:v", "<EOF>", ":v"),
        ("#v = (:v,", ",", ":v,"),
        ("size(", "<EOF>", "("),
        ("a b", "b", "a b"),
        ("a..b = :v", ".", "..b"),
        ("l[-1] = :v", "-", "[-1"),
        ("size() = :n", ")", "() ="),
        ("attribute_exists()", ")", "()"),
        ("some-name = :v", "-", "some-name"),
        ("attribute_not_exists((", "<EOF>", "("),
        ("1 = :v", "1", "1 ="),
        ("a = 1", "1", "= 1"),
        ("a.1 = :v", "1", ".1 ="),
        ("1", "1", "1"),
        ("(attribute_not_exists(n)", "<EOF>", ")"),
        ("a[0x1] = :v", "x1", "0x1]"),
        ("#v BETWEEN :v :v", ":v", ":v :v"),
        ("#v BETWEEN :v OR :v", "OR", ":v OR :v"),
        ("attribute_exists(pk AND", "AND", "pk AND"),
        ("status", "<EOF>", "status"),
        // Measured 2026-12-30 (us-east-1), Scan and PutItem, each twice.
        ("(a) AND #v = :v", "AND", ") AND #v"),
        ("NOT (a) AND #v = :v", "AND", ") AND #v"),
        ("a = :v AND (a)", "<EOF>", ")"),
        ("(a b) = :v", "b", "a b)"),
        ("1(a) = :v", "1", "1("),
        ("0(a) = :v", "0", "0("),
        ("a = :v AND 9(b)", "9", "AND 9("),
        ("1(status) = :v", "1", "1("),
        ("a b   ", "b", "a b   "),
        ("a b c  ", "b", "a b c"),
    ] {
        let fault = parse_condition_classified(&tokenize(src).unwrap(), src, 150).unwrap_err();
        let want = format!(
            "Invalid ConditionExpression: Syntax error; token: \"{token}\", near: \"{near}\""
        );
        assert!(
            matches!(&fault, ConditionFault::Syntax(DynamoDbError::ValidationException(msg))
                if *msg == want),
            "{src}: got {fault:?}"
        );
    }
    // Redundant parentheses come ahead of a reserved word on the service
    // (measured 2026-12-24), so they are the syntax variant.
    let src = "((#v = :v))";
    let fault = parse_condition_classified(&tokenize(src).unwrap(), src, 150).unwrap_err();
    assert!(
        matches!(&fault, ConditionFault::Syntax(DynamoDbError::ValidationException(msg))
            if msg == "Invalid ConditionExpression: The expression has redundant parentheses;"),
        "got {fault:?}"
    );
    // The service reads a parenthesised operand (#1507).
    let src = "#v = (:v)";
    let fault = parse_condition_classified(&tokenize(src).unwrap(), src, 150).unwrap_err();
    assert!(
        matches!(&fault, ConditionFault::Other(DynamoDbError::ValidationException(msg))
            if msg == "Invalid ConditionExpression: expected attribute path or value placeholder"),
        "got {fault:?}"
    );
    // Depth is the other variant too, with the depth limit of the call, for a
    // NOT and for a parenthesised operand.
    for src in ["NOT NOT #v = :v", "#v = ((:v)", "#v = ((:v"] {
        let fault = parse_condition_classified(&tokenize(src).unwrap(), src, 1).unwrap_err();
        assert!(
            matches!(&fault, ConditionFault::Other(DynamoDbError::ValidationException(msg))
                if msg == "Invalid ConditionExpression: expression nesting depth exceeded"),
            "{src}: got {fault:?}"
        );
    }
}

#[test]
fn a_parenthesised_operand_in_front_of_a_comparator_is_not_a_syntax_error() {
    // The service reads these (measured 2026-12-30), so a reserved word
    // elsewhere in the text answers first: the refusal is the other variant.
    for src in [
        "(a) = :v",
        "(:v) = a",
        "(size(a)) = :n",
        "(a) < :v",
        "(a) BETWEEN :v AND :v",
        "(a) IN (:v)",
        "size((a)) = :n",
        "attribute_exists((a))",
        "a IN ((:v))",
    ] {
        let fault = parse_condition_classified(&tokenize(src).unwrap(), src, 150);
        assert!(
            !matches!(fault, Err(ConditionFault::Syntax(_))),
            "{src}: got {fault:?}"
        );
    }
    // A group around a call is still a group.
    assert!(parse("(attribute_exists(a))").is_ok());
}

#[test]
fn redundant_parentheses_do_not_count_the_parenthesis_of_a_call_or_an_in_list() {
    // Measured 2026-12-30 (us-east-1), Scan, each twice.
    let message = |src: &str| {
        let fault = parse_condition_classified(&tokenize(src).unwrap(), src, 150).unwrap_err();
        DynamoDbError::from(fault).to_string()
    };
    for src in [
        "size(((a))) = :n",
        "a IN (((:v)))",
        "a IN (:v, ((:v)))",
        "((a)) = :v",
    ] {
        assert!(message(src).contains("redundant parentheses"), "{src}");
    }
    for src in ["size((a)) = :n", "attribute_exists((a))", "a IN ((:v))"] {
        assert!(!message(src).contains("redundant parentheses"), "{src}");
    }
}

/// `parse_condition_right_nested` nests each chain from the right and keeps
/// a parenthesized chain as one term; `parse_condition` keeps its balanced
/// tree.
#[test]
fn a_right_nested_parse_keeps_the_grouping_of_a_chain() {
    let right = |input: &str| parse_condition_right_nested(&tokenize(input).unwrap(), input, 150);
    let chain = right("a = :a AND b = :b AND c = :c").unwrap();
    assert_eq!(chain, right("a = :a AND (b = :b AND c = :c)").unwrap());
    assert_ne!(chain, right("(a = :a AND b = :b) AND c = :c").unwrap());
    assert_eq!(
        right("a = :a AND b = :b").unwrap(),
        right("(a = :a) AND b = :b").unwrap()
    );
    assert!(matches!(&chain, Expr::And(_, r) if matches!(**r, Expr::And(..))));
    let balanced = parse("a = :a AND b = :b AND c = :c").unwrap();
    assert!(matches!(&balanced, Expr::And(l, _) if matches!(**l, Expr::And(..))));
}

#[test]
fn a_number_where_an_operand_starts_answers_the_syntax_error() {
    // Measured 2026-11-24 (us-east-1) on FilterExpression, twice each. The
    // number is the token, or its first digit when it starts with `0`.
    for (src, token, near) in [
        ("#v = 1", "1", "= 1"),
        ("n > 0", "0", "> 0"),
        ("size(#v) > 0", "0", "> 0"),
        ("#v = :v AND #v = 1", "1", "= 1"),
        ("1 = #v", "1", "1 ="),
        ("1", "1", "1"),
        ("1(#v)", "1", "1("),
        ("1(#v) AND #v = :v", "1", "1("),
        ("NOT 1(#v)", "1", "NOT 1("),
        ("#v = :v AND 1(#v)", "1", "AND 1("),
        ("1(#v) = :v", "1", "1("),
        ("NOT 1 = #v", "1", "NOT 1 ="),
        ("(#v = 1)", "1", "= 1)"),
        ("#v = 1 AND", "1", "= 1 AND"),
        ("#v = 1abc", "1", "= 1abc"),
        ("#v BETWEEN 1 AND 2", "1", "BETWEEN 1 AND"),
        ("#v BETWEEN :v AND 2", "2", "AND 2"),
        ("#v IN (1)", "1", "(1)"),
        ("#v IN (:v, 1)", "1", ", 1)"),
        ("contains(#v, 1)", "1", ", 1)"),
        ("attribute_exists(1)", "1", "(1)"),
        ("size(1) > :v", "1", "(1)"),
        ("#v = 12 AND #v = :v", "12", "= 12 AND"),
        ("#v = 007", "0", "= 00"),
        ("#v = 01", "0", "= 01"),
        ("#v = 012", "0", "= 012"),
        ("#v = 0123", "0", "= 0123"),
        ("#v IN (:v, 012)", "0", ", 012"),
        ("#v = 0 ", "0", "= 0 "),
        ("0 = #v", "0", "0 ="),
        ("007 = #v", "0", "00"),
        ("#v = 1 ", "1", "= 1 "),
        ("#v = 1\t", "1", "= 1\t"),
    ] {
        let err = parse_condition_from(&tokenize(src).unwrap(), src, 150).unwrap_err();
        let want = format!(
            "Invalid ConditionExpression: Syntax error; token: \"{token}\", near: \"{near}\""
        );
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg) if *msg == want),
            "{src:?}: got {err:?}"
        );
    }
}

#[test]
fn a_number_in_brackets_is_still_a_list_index() {
    assert!(parse("#v[1] = :v").is_ok());
    assert!(parse("#v[0].a[12] = :v").is_ok());
}

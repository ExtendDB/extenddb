// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use super::super::ExpressionKind::{Filter, KeyCondition, Projection, Update};
use super::super::test_timeout::within;
use super::super::tokenizer::{Token, tokenize, tokenize_for};
use crate::error::DynamoDbError;

#[test]
fn redundant_parentheses_before_a_refused_character_are_reported_first() {
    // Measured 2026-12-24 in us-east-1, each request twice. `None` is the
    // syntax error at the `$` with the `near` text shown; every other row
    // answers the parentheses. All rows are checked before the assert, so one
    // run shows every row that differs.
    const PARENS: &str = "The expression has redundant parentheses;";
    let update: &[(&str, Option<&str>)] = &[
        ("SET a = ((:v)) $", None),
        ("SET a = ((:v))$", None),
        ("SET a = ((:v)) é", None),
        ("SET a = ((:v)) #", None),
        ("SET a = ((:v)) :", None),
        ("SET a = ((:v)) _x", None),
        ("SET a = ( (:v) ) $", None),
        ("SET a = (((:v))) $", None),
        ("SET a = ((:v)) :v $", None),
        ("SET a = ((:v)) SET b = :v $", None),
        ("SET a = ((:v)) , $", None),
        ("SET a = :w + (((:v)) $", None),
        ("SET a = ((:v)) + (:v $", None),
        ("SET a = (:v + ((:v)) $", None),
        ("SET a = ((((:v))) + :v $", None),
        ("SET a = (((:v)) - :v $", None),
        ("SET a = (((:v)) + $", None),
        ("SET a = :w + (((:v)) , b = :w $", None),
        ("SET a = ((:v)) , b = :w $", None),
        ("SET a = ((:v)) REMOVE b $", None),
        ("SET a = :v, b = ((:w)) $", None),
        ("SET a = list_append(:w, ((:v))) $", None),
        ("SET a = if_not_exists(b, ((:v))) $", None),
        ("SET a = ((:v)))) $", None),
        ("SET a = list_append(((b)), :v) $", None),
        ("SET a = if_not_exists(((a))) $", None),
        ("SET a = $ ((:v))", Some("= $ (")),
        ("SET a = ((:v) $)", Some(") $)")),
        ("SET a = (:v) $", Some(") $")),
        ("SET a = (((:v)) $", Some(") $")),
        ("SET a = ((((:v))) $", Some(") $")),
        ("SET a = :w, b = (((:v)) $", Some(") $")),
        ("SET a = if_not_exists((a), :v) $", Some(") $")),
        ("SET a = if_not_exists(((a)) $", Some(") $")),
        ("SET a = list_append(((b)), :v $", Some(":v $")),
    ];
    let condition: &[(&str, Option<&str>)] = &[
        ("((a = :v)) $", None),
        ("((a = :v)) AND $", None),
        ("((a = :v)) #", None),
        ("((a = :v)) :", None),
        ("a = (((:v)) #", None),
        ("(((a = :v)) $", None),
        ("NOT (((a = :v)) $", None),
        ("a = (((:v)) $", None),
        ("a < (((:v)) $", None),
        ("(a = ((:v)) $", None),
        ("((a)) = :v $", None),
        ("a IN (((:v)) $", None),
        ("a IN (:w, ((:v)) $", None),
        ("a BETWEEN ((:v)) AND :w $", None),
        ("a BETWEEN :v AND ((:w)) $", None),
        ("a BETWEEN :v AND ((:w)) @", None),
        ("a BETWEEN :v AND ((:w)) _x", None),
        ("a BETWEEN :v AND ((:w)) \u{e9}", None),
        ("a BETWEEN :v AND ((:w)) #", None),
        ("NOT a BETWEEN :v AND ((:w)) $", None),
        ("b = :w AND a BETWEEN :v AND ((:w)) $", None),
        ("a BETWEEN (:v) AND ((:w)) $", None),
        ("(a BETWEEN :v AND ((:w))) $", None),
        ("a BETWEEN :v AND ((:w)) AND b = :v $", None),
        ("a BETWEEN :v AND :w AND ((b = :v)) $", None),
        ("((a)) BETWEEN :v AND :w $", None),
        ("((a)) BETWEEN $", None),
        ("((a)) IN (:v) $", None),
        ("((a)) IN $", None),
        ("((a)) = $", None),
        ("((a)) <> :v $", None),
        ("((a)) < :v $", None),
        ("((a)) <= :v $", None),
        ("((a)) > :v $", None),
        ("((a)) >= :v $", None),
        ("(((a))) = :v $", None),
        ("(((a)) = :v $", None),
        ("((a <> :v)) $", None),
        ("((a IN (:v))) $", None),
        ("attribute_exists(((a))) $", None),
        ("((size(a))) $", None),
        ("((attribute_exists(a))) $", None),
        ("(((size(a))) AND $", None),
        ("(((size(a))) OR $", None),
        ("(((attribute_exists(a))) OR $", None),
        ("((((size(a)))) AND $", None),
        ("b = :v AND (((size(a))) AND $", None),
        ("NOT (((size(a))) AND $", None),
        ("(((size(a))) AND b = :v $", None),
        ("(((size(a))) AND #", None),
        ("(((contains(a, :v))) AND $", None),
        ("$ ((a = :v))", Some("$ (")),
        ("((a = :v) $", Some(") $")),
        ("attribute_exists((a)) $", Some(") $")),
        ("(attribute_exists((a))) $", Some(") $")),
        ("size((a)) = :v $", Some(":v $")),
        ("a IN ((:v)) $", Some(") $")),
        ("((a)) $", Some(") $")),
        ("((:v)) $", Some(") $")),
        ("( (a) ) $", Some(") $")),
        ("(((a)) $", Some(") $")),
        ("NOT ((a)) $", Some(") $")),
        ("a = :v AND ((b)) $", Some(") $")),
        ("a = :v OR ((b)) $", Some(") $")),
        ("a BETWEEN :v AND :w AND ((b)) $", Some(") $")),
        ("(((size(a))) $", Some(") $")),
        ("attribute_exists(((a)) $", Some(") $")),
        ("(((size(a)) AND $", Some("AND $")),
    ];
    let key: &[(&str, Option<&str>)] = &[
        ("((pk = :v)) $", None),
        ("(((pk = :v)) $", None),
        ("((pk = :v)) #", None),
        ("((pk = :v)) :", None),
        ("(pk = ((:v)) $", None),
        ("pk = :v AND sk BETWEEN :v AND ((:w)) $", None),
        ("pk = :v AND ((sk)) = :w $", None),
        ("pk = :v AND (((begins_with(sk, :w))) AND $", None),
        ("pk = :v AND (((begins_with(sk, :w))) $", Some(") $")),
        ("((pk)) $", Some(") $")),
        ("pk = :v AND begins_with((sk), :v) $", Some(") $")),
        ("pk = :v AND begins_with(((sk)), :v $", Some(":v $")),
    ];
    let body = |near: Option<&str>| match near {
        None => PARENS.to_owned(),
        Some(near) => format!("Syntax error; token: \"$\", near: \"{near}\""),
    };
    let mut wrong = Vec::new();
    let mut check = |got: String, want: String| {
        if got != want {
            wrong.push(format!("got {got:?}, want {want:?}"));
        }
    };
    for &(expr, near) in update {
        let got = message(tokenize_for(expr, 4096, Update));
        check(got, format!("Invalid UpdateExpression: {}", body(near)));
    }
    for &(expr, near) in condition {
        // The ConditionExpression tokenizer has no label; its caller adds it.
        check(message(tokenize(expr)), body(near));
        let got = message(tokenize_for(expr, 4096, Filter));
        check(got, format!("Invalid FilterExpression: {}", body(near)));
    }
    for &(expr, near) in key {
        let got = message(tokenize_for(expr, 4096, KeyCondition));
        check(
            got,
            format!("Invalid KeyConditionExpression: {}", body(near)),
        );
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_syntax_error_after_the_group_is_not_redundant_parentheses() {
    // The service answers the syntax error at the token after the group (at
    // the first `(` for the clause rows), which ExtendDB does not report
    // before the refused character (#2681, #2702). Measured 2026-12-31 in
    // us-east-1, each request twice. Only the parentheses answer is ruled out.
    let condition = [
        "((a)) AND b = :v $",
        "((a)) OR ((b)) $",
        "((a)) AND $",
        "((a)) OR $",
        "NOT ((a)) AND $",
        "a = :v AND ((b)) OR $",
        "((a.b)) AND $",
        "(((a)) AND $",
        "((a)) attribute_exists(b) $",
        "a BETWEEN (:v AND ((c))) $",
        "(((size(a))) NOT $",
        "(((size(a))) , $",
    ];
    let update = [
        "SET a = (((:v)) , b = :w $",
        "SET a = (((:v)) b $",
        "SET a = (((:v)) :w $",
        "SET a = ((((:v))) , b = :w $",
        "SET a = (((:v)) SET b = :w $",
        "SET a = (((:v)) REMOVE b $",
        "SET ((a)) = :v $",
        "SET a = :v, ((b)) = :w $",
        "REMOVE ((a)) $",
        "REMOVE a, ((b)) $",
        "ADD ((a)) :v $",
        "DELETE ((a)) :v $",
        "SET a = :v REMOVE ((b)) $",
    ];
    let mut got = Vec::new();
    for expr in condition {
        got.push((expr, message(tokenize(expr))));
        got.push((expr, message(tokenize_for(expr, 4096, Filter))));
    }
    for expr in update {
        got.push((expr, message(tokenize_for(expr, 4096, Update))));
    }
    let expr = "((pk)) AND sk = :w $";
    got.push((expr, message(tokenize_for(expr, 4096, KeyCondition))));
    let wrong: Vec<_> = got
        .iter()
        .filter(|(_, msg)| msg.contains("redundant parentheses"))
        .collect();
    assert!(wrong.is_empty(), "{wrong:?}");
}

#[test]
fn the_prefix_check_is_linear() {
    // 262143 nested pairs around `a`, then `$`: every inner pair is a doubled
    // group. One pass takes less than a second on a loaded host. A check that
    // walks back the run of `(` for each group takes minutes here.
    let depth = 262_143;
    let expr = format!("{}a{} $", "(".repeat(depth), ")".repeat(depth));
    let msg = within(Duration::from_secs(60), "the nested pairs", move || {
        message(tokenize_for(&expr, usize::MAX, Filter))
    });
    assert!(msg.contains("token: \"$\""), "{msg}");
}

#[test]
fn a_projection_refusal_is_not_redundant_parentheses() {
    // The service answers both with a syntax error at the first `(`
    // (measured 2026-12-24, #2701). ExtendDB answers the `$`, as main does.
    // Only the parentheses answer is ruled out here.
    for expr in ["((a)) $", "a, ((b)) $"] {
        let err = message(tokenize_for(expr, 4096, Projection));
        assert!(!err.contains("redundant parentheses"), "{expr}: {err}");
    }
}

fn message(result: Result<Vec<Token>, DynamoDbError>) -> String {
    match result {
        Err(DynamoDbError::ValidationException(msg)) => msg,
        other => panic!("expected a ValidationException, got {other:?}"),
    }
}

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the first refusal in written order among the empty bags,
//! the calls and the number sets with a member twice (#886).

use super::*;
use crate::partiql::values::{EMPTY_BAG, check_condition_values_in, check_written_values};

fn repeated(list: &str, path: &str) -> String {
    format!(
        "One or more parameter values were invalid: Input collection [{list}] contains \
         duplicates! under {path}"
    )
}

/// The refusal the statement gets once the parser has read it: the parser's
/// own, or the check of the literals the engine makes after it.
fn first_refusal(sql: &str) -> String {
    match parse(sql) {
        Err(e) => e.message,
        Ok(stmt) => check_condition_values_in(&stmt, sql)
            .and_then(|()| check_written_values(&stmt, sql))
            .unwrap_err(),
    }
}

#[test]
fn a_repeated_number_set_written_before_an_empty_bag_in_the_condition_comes_first() {
    for (set, list) in [("<<1.50, 1.5>>", "1.50, 1.5"), ("<<1, 1.0>>", "1, 1.0")] {
        for sql in [
            format!("SELECT * FROM \"tbl\" WHERE pk = 'h' AND v = {set} AND w = <<>>"),
            format!("DELETE FROM \"tbl\" WHERE pk = 'h' AND v = {set} AND w = <<>>"),
            format!("UPDATE \"tbl\" SET a = 1 WHERE pk = 'h' AND v = {set} AND w = <<>>"),
        ] {
            assert_eq!(first_refusal(&sql), repeated(list, "root"), "{sql}");
        }
        let sql = format!("SELECT * FROM \"tbl\" WHERE pk = 'h' AND v = [{set}, <<>>]");
        assert_eq!(first_refusal(&sql), repeated(list, "root[0]"), "{sql}");
        // Written the other way round, the bag is first.
        let sql = format!("SELECT * FROM \"tbl\" WHERE pk = 'h' AND w = <<>> AND v = {set}");
        assert_eq!(first_refusal(&sql), EMPTY_BAG, "{sql}");
    }
}

#[test]
fn a_call_as_an_insert_value_is_refused_ahead_of_an_empty_bag_in_its_arguments() {
    for call in ["size", "upper", "attribute_exists"] {
        let sql = format!("INSERT INTO \"tbl\" VALUE {{'pk': 'i', 'v': {call}(<<>>)}}");
        let column = sql.find(call).unwrap() + 1;
        assert_eq!(
            first_refusal(&sql),
            format!(
                "Unsupported data type: {call} under key root at 1:{column}:{}",
                call.len()
            ),
            "{sql}"
        );
    }
    // An empty bag written before the call still comes first.
    let sql = "INSERT INTO \"tbl\" VALUE {'pk': 'i', 'w': <<>>, 'v': size(1)}";
    assert_eq!(first_refusal(sql), EMPTY_BAG);
}

#[test]
fn a_repeated_number_set_written_before_an_empty_bag_in_an_insert_comes_first() {
    for tail in ["'x': [?]", "'v': 1"] {
        let sql = format!(
            "INSERT INTO \"tbl\" VALUE {{'pk': 'i', 'v': <<1.50, 1.5>>, 'w': <<>>, {tail}}}"
        );
        assert_eq!(first_refusal(&sql), repeated("1.50, 1.5", "root"), "{sql}");
    }
}

#[test]
fn a_repeated_number_set_in_a_set_value_is_listed_as_written() {
    for (value, list) in [
        ("<<1.50, 1.5>>", "1.50, 1.5"),
        ("<<-1e2, -100>>", "-1E+2, -100"),
        ("list_append(l, <<2, 2.0, 1>>)", "2, 2.0, 1"),
    ] {
        let sql = format!("UPDATE \"tbl\" SET a = {value}, w = -b WHERE pk = 'h'");
        assert_eq!(first_refusal(&sql), repeated(list, "root"), "{sql}");
    }
}

#[test]
fn a_negative_zero_written_before_an_empty_bag_in_a_set_clause_comes_first() {
    let sql = "UPDATE \"tbl\" SET w = -b, x = -0.0, v = <<>> WHERE pk = 'h'";
    let message = first_refusal(sql);
    assert!(
        message.starts_with("Negative zero decimal is not supported"),
        "{message}"
    );
}

#[test]
fn a_bad_returning_clause_is_a_syntax_error_ahead_of_an_empty_bag_a_call_or_a_repeated_set() {
    let element = "Statement wasn't well formed, can't be processed: Expected ( MODIFIED | ALL ) \
                   ( NEW | OLD ) in each returning element.";
    let key = "WHERE pk = 'h' AND sk = 's'";
    for sql in [
        format!("UPDATE \"tbl\" SET a = <<>> {key} RETURNING BOGUS"),
        format!("UPDATE \"tbl\" SET a = <<>> {key} RETURNING ALL NEWX *"),
        format!("UPDATE \"tbl\" SET a = size(m) {key} RETURNING BOGUS"),
        format!("UPDATE \"tbl\" SET a = <<1, 1.0>> {key} RETURNING BOGUS"),
        format!("DELETE FROM \"tbl\" {key} AND w = <<>> RETURNING BOGUS"),
        format!("UPDATE \"tbl\" SET a = -b {key} AND w = <<>> RETURNING BOGUS"),
    ] {
        assert_eq!(first_refusal(&sql), element, "{sql}");
    }
}

#[test]
fn an_insert_call_is_refused_when_a_refusal_follows_an_empty_bag_in_its_arguments() {
    for args in ["<<>>, <<'a','a'>>", "<<>>, <<1,'a'>>"] {
        let sql = format!("INSERT INTO \"tbl\" VALUE {{'pk': 'i', 'v': size({args})}}");
        let column = sql.find("size").unwrap() + 1;
        assert_eq!(
            first_refusal(&sql),
            format!("Unsupported data type: size under key root at 1:{column}:4"),
            "{sql}"
        );
    }
}

#[test]
fn an_insert_call_is_refused_by_name_when_its_arguments_are_refused() {
    // Measured 2026-12-29: each is `Unsupported data type: size under key
    // root`, and `list_append(l, [-b])` names the call too.
    for args in ["<<'a','a'>>", "<<1,'a'>>", "<<'a','a'>>, -0.0", "{'k': -b}"] {
        let sql = format!("INSERT INTO \"tbl\" VALUE {{'pk': 'i', 'v': size({args})}}");
        let column = sql.find("size").unwrap() + 1;
        assert_eq!(
            first_refusal(&sql),
            format!("Unsupported data type: size under key root at 1:{column}:4"),
            "{sql}"
        );
    }
}

#[test]
fn a_bag_and_a_number_rule_in_a_set_clause_come_in_written_order() {
    let key = "WHERE pk = 'h' AND sk = 's'";
    // A number that breaks the item number rule, written first, is the engine's.
    let rule_first = first_refusal(&format!(
        "UPDATE \"tbl\" SET b = 1E+200, a = <<>>, c = size(m) {key}"
    ));
    assert_ne!(rule_first, EMPTY_BAG, "{rule_first}");
    // A bag written first is reported, whatever follows it.
    for tail in [
        "b = 1E+200, c = -0.0",
        "b = 1E+200, c = size(m)",
        "b = 1E+200, c = -d",
    ] {
        let sql = format!("UPDATE \"tbl\" SET a = <<>>, {tail} {key}");
        assert_eq!(first_refusal(&sql), EMPTY_BAG, "{sql}");
    }
}

#[test]
fn a_number_rule_written_before_an_empty_bag_in_an_insert_keeps_the_later_refusals() {
    // The head's answers, not measured on the service: the engine reports the
    // number that breaks the rule, so the bag written after it is not first.
    let sql = "INSERT INTO \"tbl\" VALUE {'pk': 'i', 'x': 1E+200, 'y': <<>>, 'z': [?]}";
    assert_eq!(
        first_refusal(sql),
        "Unsupported data type: Parameter under key root[0] at 1:67:1"
    );
    // Measured 2026-12-29: `{'v': 1e126, 'w': <<'a','a'>>}` gets the overflow.
    let sql = "INSERT INTO \"tbl\" VALUE {'pk': 'i', 'x': 1E+200, 'y': <<>>, 'z': <<'a','a'>>}";
    assert!(first_refusal(sql).starts_with("Number overflow"), "{sql}");
    // Written the other way round, the bag is first.
    let sql = "INSERT INTO \"tbl\" VALUE {'pk': 'i', 'y': <<>>, 'x': 1E+200, 'z': [?]}";
    assert_eq!(first_refusal(sql), EMPTY_BAG);
}

#[test]
fn a_sign_before_a_bag_member_that_is_not_a_number_is_refused_at_the_sign() {
    // Measured 2026-12-29: `<<-b>>` is the bag type text at the sign, a sign
    // after a member names `Neg` or `Pos`, and a bag cut short after the
    // sign is a syntax error.
    let sql = "INSERT INTO \"tbl\" VALUE {'pk': 'i', 'v': <<-b>>}";
    let column = sql.find("-b").unwrap() + 1;
    assert_eq!(
        first_refusal(sql),
        format!(
            "Unsupported data type in Bag. DynamoDB only supports either numbers or strings in bags at 1:{column}:1"
        )
    );
    for (members, name) in [("1, -b", "Neg"), ("'a', +b", "Pos")] {
        let sql = format!("INSERT INTO \"tbl\" VALUE {{'pk': 'i', 'v': <<{members}>>}}");
        let column = sql.find(['-', '+']).unwrap() + 1;
        assert_eq!(
            first_refusal(&sql),
            format!("Unsupported data type: {name} under key root at 1:{column}:1"),
            "{sql}"
        );
    }
    assert!(
        first_refusal("INSERT INTO \"tbl\" VALUE {'pk': 'i', 'v': <<-)>>}")
            .contains("Unexpected term")
    );
}

#[test]
fn arithmetic_on_a_literal_that_is_not_a_number_is_refused_by_the_parse() {
    // Measured 2026-12-29: the operand type comes ahead of a sign written
    // after it, and the parse reports it so that the caller's permissions
    // are not checked first.
    let operand =
        "Incorrect operand type for operator or function; operator or function: +, operand type: S";
    let key = "WHERE pk = 'h' AND sk = 's'";
    for sql in [format!("UPDATE \"tbl\" SET a = 'x' + 1, w = -b {key}")] {
        match parse(&sql) {
            Err(e) => assert_eq!(e.message, operand, "{sql}"),
            Ok(_) => panic!("{sql} parsed"),
        }
    }
    // A bag refusal written after it, and a rule number, come first.
    let sql = format!("UPDATE \"tbl\" SET a = 'x' + 1, w = <<'a','a'>> {key}");
    assert!(first_refusal(&sql).contains("[a, a] contains duplicates"));
}

#[test]
fn a_returning_clause_that_cannot_end_the_statement_comes_after_a_bag_refusal() {
    let sql = "UPDATE \"tbl\" SET a = <<1,1>> WHERE pk = 'h' AND sk = 's' RETURNING ALL OLD a";
    assert!(
        first_refusal(sql).contains("contains duplicates"),
        "{}",
        first_refusal(sql)
    );
    let sql = "UPDATE \"tbl\" SET a = <<1,1>> RETURNING ALL OLD a";
    assert!(
        first_refusal(sql).contains("contains duplicates"),
        "{}",
        first_refusal(sql)
    );
}

#[test]
fn a_bag_the_parse_reads_past_does_not_reach_the_engine_as_an_empty_set() {
    let sql = "INSERT INTO \"tbl\" VALUE {'pk': 'i', 'z': 1E+200, 'a': <<1, 1>>}";
    let Ok(_) = parse(sql) else {
        panic!("a number before the bag is left to the engine");
    };
}

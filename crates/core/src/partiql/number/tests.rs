// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the number rules of a statement's literals and parameters.

use super::*;
use crate::partiql::ast::Statement;
use crate::partiql::parse;
use crate::partiql::values::{check_condition_values_in, check_written_values};

fn problem(text: &str) -> Option<NumberProblem> {
    check_number(text).err()
}

#[test]
fn an_exponent_outside_32_bits_cannot_be_converted() {
    for text in [
        "1e2147483648",
        "1e99999999999",
        "-1e99999999999",
        "1e-99999999999",
        "1E+2147483648",
    ] {
        assert_eq!(problem(text), Some(NumberProblem::Unconvertible), "{text}");
    }
}

#[test]
fn a_scale_outside_32_bits_cannot_be_converted() {
    // The scale is the digits after the point less the exponent.
    assert_eq!(problem("1e-2147483648"), Some(NumberProblem::Unconvertible));
    assert_eq!(
        problem("1.5e-2147483647"),
        Some(NumberProblem::Unconvertible)
    );
}

/// Precision minus scale of 2147483647 or more gets the underflow text, and
/// 2147483646 the overflow text (measured on 2026-12-14, as a parameter and
/// as a literal, twice each).
#[test]
fn the_largest_exponent_wraps_to_an_underflow() {
    let forty = "1234567890123456789012345678901234567890";
    for (text, expected) in [
        ("1e2147483647".to_owned(), NumberProblem::Underflow),
        ("-1e2147483647".to_owned(), NumberProblem::Underflow),
        ("1e2147483646".to_owned(), NumberProblem::Underflow),
        ("-1e2147483646".to_owned(), NumberProblem::Underflow),
        (
            format!("{}E2147483608", &forty[..39]),
            NumberProblem::Underflow,
        ),
        (format!("{forty}E2147483607"), NumberProblem::Underflow),
        ("1e2147483645".to_owned(), NumberProblem::Overflow),
        (format!("{forty}E2147483606"), NumberProblem::Overflow),
    ] {
        assert_eq!(problem(&text), Some(expected), "{text}");
    }
}

#[test]
fn the_magnitude_range_matches_the_item_rules() {
    assert_eq!(problem("1e126"), Some(NumberProblem::Overflow));
    assert_eq!(problem("1e-131"), Some(NumberProblem::Underflow));
    assert_eq!(
        problem("9.9999999999999999999999999999999999999E+125"),
        None
    );
    assert_eq!(problem("1E-130"), None);
    assert_eq!(problem("0.1E-129"), None);
    assert_eq!(problem("0.01E-129"), Some(NumberProblem::Underflow));
}

#[test]
fn significant_digits_ignore_leading_and_trailing_zeros() {
    let digits39 = "123456789012345678901234567890123456789";
    assert_eq!(problem(digits39), Some(NumberProblem::TooManyDigits));
    assert_eq!(problem(&digits39[..38]), None);
    assert_eq!(problem(&format!("000{}", &digits39[..38])), None);
    assert_eq!(problem(&format!("1{}", "0".repeat(60))), None);
    assert_eq!(problem(&format!("0.{}", &digits39[..38])), None);
}

/// The magnitude range comes before the digit count (measured on 2026-11-23,
/// each as a parameter, twice; the `forty` rows with E86, E87, E-169 and
/// E-170 on 2026-12-14).
#[test]
fn the_magnitude_range_comes_before_the_digit_count() {
    let forty = "1234567890123456789012345678901234567890";
    let digits39 = &forty[..39];
    for (text, expected) in [
        (format!("{forty}E200"), NumberProblem::Overflow),
        (format!("-{forty}E200"), NumberProblem::Overflow),
        (format!("{forty}E-200"), NumberProblem::Underflow),
        (forty.to_owned(), NumberProblem::TooManyDigits),
        (format!("{digits39}E87"), NumberProblem::TooManyDigits),
        (format!("{digits39}E88"), NumberProblem::Overflow),
        (format!("{digits39}E-168"), NumberProblem::TooManyDigits),
        (format!("{digits39}E-169"), NumberProblem::Underflow),
        // `forty` ends in a zero, which the magnitude counts and the digit
        // count does not.
        (format!("{forty}E86"), NumberProblem::TooManyDigits),
        (format!("{forty}E87"), NumberProblem::Overflow),
        (format!("{forty}E-169"), NumberProblem::TooManyDigits),
        (format!("{forty}E-170"), NumberProblem::Underflow),
        (format!("{forty}E2147483600"), NumberProblem::Overflow),
        (format!("{forty}E2147483647"), NumberProblem::Underflow),
    ] {
        assert_eq!(problem(&text), Some(expected), "{text}");
    }
}

#[test]
fn zero_without_an_exponent_is_accepted_at_any_scale() {
    let long = format!("0.{}", "0".repeat(200));
    for text in ["0", "-0", "0.000", long.as_str(), "-.000"] {
        assert_eq!(problem(text), None, "{text}");
    }
}

#[test]
fn zero_with_an_exponent_is_range_checked() {
    for text in ["0E125", "0.0E126", "0E-130", "0e0", "000e-5", "-0E-130"] {
        assert_eq!(problem(text), None, "{text}");
    }
    for text in ["0E126", "0.0E200", "-0E126", "0e999", "0E2147483645"] {
        assert_eq!(problem(text), Some(NumberProblem::Overflow), "{text}");
    }
    // Measured 2026-12-07: the normalized exponent wraps in 32 bits.
    for text in [
        "0E2147483647",
        "0E2147483646",
        "0.0E2147483647",
        "000e2147483647",
    ] {
        assert_eq!(problem(text), Some(NumberProblem::Underflow), "{text}");
    }
    for text in ["0E-131", "0.0E-130", "0e-500", "-0E-131"] {
        assert_eq!(problem(text), Some(NumberProblem::Underflow), "{text}");
    }
}

#[test]
fn a_zero_of_19_characters_is_read_as_a_zero_at_any_exponent() {
    let at = |n: usize| format!("0.{}", "0".repeat(n));
    // The 18 and 19 character pair, at either end of the range.
    for text in ["0000000000000E-131", "0.000000000000E140"] {
        assert_eq!(text.len(), 18);
        assert!(!is_zero_past_the_scale(text), "{text}");
    }
    assert_eq!(
        problem("0000000000000E-131"),
        Some(NumberProblem::Underflow)
    );
    assert_eq!(problem("0.000000000000E140"), Some(NumberProblem::Overflow));
    for text in [
        "00000000000000E-131",
        "0.0000000000000E140",
        "0.000000000000E-119",
        "0.0000000000E-12345",
    ] {
        assert_eq!(text.len(), 19);
        assert!(is_zero_past_the_scale(text), "{text}");
        assert_eq!(problem(text), None, "{text}");
        assert_eq!(literal_text(text.to_owned()).0, "0.0", "{text}");
    }
    // Without an exponent, at 130 and 131 fraction digits and beyond.
    for n in [130, 131, 140, 200] {
        assert!(is_zero_past_the_scale(&at(n)), "{n}");
        assert_eq!(literal_text(at(n)).0, "0.0", "{n}");
    }
    assert!(is_zero_past_the_scale(&format!("-{}", at(140))));
    assert!(is_zero_past_the_scale(&format!(".{}", "0".repeat(131))));
    assert!(!is_zero_past_the_scale(&format!("{}1", at(131))));
    assert!(!is_zero_past_the_scale("0"));
    // An exponent that does not fit in 32 bits stays unconvertible.
    assert!(!is_zero_past_the_scale("0.0000000000000E2147483648"));
}

#[test]
fn the_lexer_reads_a_zero_past_the_scale_as_a_decimal_zero() {
    use crate::partiql::lexer::{TokenKind, lex};
    let zero = format!("0.{}", "0".repeat(131));
    let tokens = lex(&format!(
        "n = {zero} AND m = .{} AND k = 1.5",
        "0".repeat(140)
    ))
    .unwrap();
    let numbers: Vec<&str> = tokens
        .iter()
        .filter_map(|t| match &t.kind {
            TokenKind::Number(text) => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(numbers, ["0.0", "0.0", "1.5"]);
}

#[test]
fn forms_the_decimal_reader_accepts() {
    // Leading exponent zeros are skipped while more than ten digits remain.
    for text in [
        "+1",
        ".5",
        "5.",
        "-.5e1",
        "1.e5",
        "1e+5",
        "1E05",
        "1e00000000005",
        "1e0000000000005",
    ] {
        assert_eq!(problem(text), None, "{text}");
    }
}

#[test]
fn forms_the_decimal_reader_refuses() {
    for text in [
        "",
        "abc",
        " 1",
        "1 ",
        ".",
        "+",
        "-",
        "1e",
        "1e+",
        "1e-",
        "1.2.3",
        "1e5e5",
        "1e5.5",
        "0x10",
        "+-1",
        "Infinity",
        "NaN",
        "1_000",
        "e5",
        "1e12345678901",
    ] {
        assert_eq!(
            problem(text),
            Some(NumberProblem::Unconvertible),
            "{text:?}"
        );
    }
}

#[test]
fn parameter_messages_echo_the_text_unless_empty() {
    assert_eq!(
        parameter_message("1e99999999999", NumberProblem::Unconvertible),
        "The parameter cannot be converted to a numeric value: 1e99999999999"
    );
    assert_eq!(
        parameter_message("", NumberProblem::Unconvertible),
        "The parameter cannot be converted to a numeric value"
    );
    assert_eq!(
        parameter_message("1e2147483647", NumberProblem::Underflow),
        UNDERFLOW_MESSAGE
    );
    assert_eq!(
        parameter_message("1e126", NumberProblem::Overflow),
        OVERFLOW_MESSAGE
    );
}

/// The literals of a parsed statement against the rules, by the walks the
/// server runs: the condition's literals, then the written values.
fn walks(stmt: &Statement, sql: &str) -> Result<(), String> {
    check_condition_values_in(stmt, sql)?;
    check_written_values(stmt, sql)
}

/// The refusal of the statement `sql`: the parser's, or else the walks'.
fn err(sql: &str) -> String {
    match parse(sql) {
        Err(e) => e.message,
        Ok(stmt) => walks(&stmt, sql).unwrap_err(),
    }
}

/// Whether `sql` parses and its literals pass the walks.
fn passes(sql: &str) -> bool {
    parse(sql).is_ok_and(|stmt| walks(&stmt, sql).is_ok())
}

#[test]
fn an_unconvertible_literal_is_a_parse_error_with_nothing_after_the_colon() {
    for sql in [
        "SELECT * FROM \"t\" WHERE pk = 1e2147483648",
        "SELECT * FROM \"t\" WHERE pk = 1e99999999999",
        "SELECT * FROM \"t\" WHERE pk = 1.5e-2147483647",
        "INSERT INTO \"t\" VALUE {'pk': 1e99999999999}",
    ] {
        assert_eq!(
            err(sql),
            "Statement wasn't well formed, can't be processed: ",
            "{sql}"
        );
    }
}

#[test]
fn a_literal_that_breaks_a_rule_names_its_position() {
    assert_eq!(
        err("SELECT * FROM \"t\" WHERE pk = 1e126"),
        format!("{OVERFLOW_MESSAGE} under root")
    );
    assert_eq!(
        err("SELECT * FROM \"t\" WHERE pk = 1e-131"),
        format!("{UNDERFLOW_MESSAGE} under root")
    );
    assert_eq!(
        err("SELECT * FROM \"t\" WHERE pk = 123456789012345678901234567890123456789"),
        format!("{TOO_MANY_DIGITS_MESSAGE} under root")
    );
    assert_eq!(
        err("INSERT INTO \"t\" VALUE {'pk': 1, 'm': {'x': 1e126}}"),
        format!("{OVERFLOW_MESSAGE} under root.x")
    );
    assert_eq!(
        err("INSERT INTO \"t\" VALUE {'pk': 1, 'l': [1, 1e126]}"),
        format!("{OVERFLOW_MESSAGE} under root[1]")
    );
    assert_eq!(
        err("UPDATE \"t\" SET a = 1e-131 WHERE pk = 1"),
        format!("{UNDERFLOW_MESSAGE} under root")
    );
    assert_eq!(
        err("INSERT INTO \"t\" VALUE {'pk': 1, 'm': {'x': [{'y': 1e126}]}}"),
        format!("{OVERFLOW_MESSAGE} under root.x[0].y")
    );
}

/// A literal of forty or 39 digits names the magnitude fault (measured on
/// 2026-11-23 and 2026-12-14, twice each).
#[test]
fn a_literal_names_the_magnitude_before_the_digit_count() {
    let forty = "1234567890123456789012345678901234567890";
    let over = |path: &str| format!("{OVERFLOW_MESSAGE} under {path}");
    let under = |path: &str| format!("{UNDERFLOW_MESSAGE} under {path}");
    let set = |value: &str| format!("UPDATE \"t\" SET n = {value} WHERE pk = 'k'");
    for (sql, expected) in [
        (set(&format!("{forty}E200")), over("root")),
        (set(&format!("{forty}E-200")), under("root")),
        (set(forty), format!("{TOO_MANY_DIGITS_MESSAGE} under root")),
        (set(&format!("{}E88", &forty[..39])), over("root")),
        (set(&format!("{{'x': {forty}E200}}")), over("root.x")),
        (set(&format!("[{forty}E-200]")), under("root[0]")),
        (set(&format!("<<{forty}E200>>")), over("root")),
        (
            format!("INSERT INTO \"t\" VALUE {{'pk': 'k', 'n': {forty}E200}}"),
            over("root"),
        ),
        (
            format!("SELECT * FROM \"t\" WHERE pk = 'k' AND n = {forty}E-200"),
            under("root"),
        ),
        // ExtendDB's answer, not the service's: DynamoDB rounds these two
        // literals to 38 digits, 1E-130, and accepts them (measured
        // 2026-12-14; #1931). `main` gave them the digit count text.
        (set(&format!("{}E-169", "9".repeat(39))), under("root")),
        (set(&format!("{}E-170", "9".repeat(40))), under("root")),
    ] {
        assert_eq!(err(&sql), expected, "{sql}");
    }
}

#[test]
fn a_literal_in_a_set_add_or_set_delete_bag_names_root() {
    for function in ["set_add", "set_delete"] {
        for (literal, message) in [
            ("1e126", OVERFLOW_MESSAGE),
            ("1e-131", UNDERFLOW_MESSAGE),
            (
                "123456789012345678901234567890123456789",
                TOO_MANY_DIGITS_MESSAGE,
            ),
        ] {
            let sql =
                format!("UPDATE \"t\" SET ns = {function}(ns, <<1, {literal}>>) WHERE pk = 1");
            assert_eq!(err(&sql), format!("{message} under root"), "{sql}");
        }
        let sql = format!("UPDATE \"t\" SET ns = {function}(ns, <<1e99999999999>>) WHERE pk = 1");
        assert_eq!(
            err(&sql),
            "Statement wasn't well formed, can't be processed: ",
            "{sql}"
        );
    }
    assert!(passes(
        "UPDATE \"t\" SET ns = set_add(ns, <<1, 9.9E125>>) WHERE pk = 1"
    ));
}

#[test]
fn literals_in_range_pass() {
    assert!(passes(
        "UPDATE \"t\" SET a = 9.9E125, b = [1e-130, {'c': 5}] WHERE pk = 1 AND n BETWEEN 1 AND 2",
    ));
}

#[test]
fn a_zero_with_a_point_or_an_exponent_is_a_zero_decimal() {
    for text in [
        "0.0", ".0", "0.", "00.0", "0.00", "0e0", "0E-3", "0.0e0", "-0.0", "+0e5",
    ] {
        assert!(is_zero_decimal(text), "{text}");
    }
    for text in ["0", "00", "-0", "0.5", "1.0", "1e0", "10e-1", ".", ""] {
        assert!(!is_zero_decimal(text), "{text}");
    }
}

/// The refusal of a negative zero decimal at `path`, the number `number`
/// being its first occurrence in `sql` from byte `from` on.
fn negative_zero(sql: &str, number: &str, path: &str, from: usize) -> String {
    let column = sql[from..].find(number).unwrap() + from + 1;
    negative_zero_refusal(path, &format!("1:{column}:{}", number.len()))
}

#[test]
fn a_negative_zero_decimal_is_refused_at_the_number_after_its_signs() {
    let insert = |value: &str| format!("INSERT INTO \"t\" VALUE {{'pk':'a','x':{value}}}");
    for (value, number, path) in [
        ("-0.0", "0.0", "root"),
        ("- 0.0", "0.0", "root"),
        ("- -0.0", "0.0", "root"),
        ("- - -0.0", "0.0", "root"),
        ("+-0.0", "0.0", "root"),
        ("-+0.0", "0.0", "root"),
        ("-00.0", "00.0", "root"),
        ("-0.00", "0.00", "root"),
        ("-.0", ".0", "root"),
        ("-0.", "0.", "root"),
        ("-0E-3", "0E-3", "root"),
        ("-0.0e0", "0.0e0", "root"),
        ("[-0.0]", "0.0", "root[0]"),
        ("{'y':-0.0}", "0.0", "root.y"),
        ("<<-0.0, 1>>", "0.0", "root"),
    ] {
        let sql = insert(value);
        let from = sql.find("'x'").unwrap();
        assert_eq!(err(&sql), negative_zero(&sql, number, path, from), "{sql}");
    }
    // A key attribute too: the parse refuses it ahead of the key type check.
    let sql = "INSERT INTO \"t\" VALUE {'pk':-0.0,'sk':'b'}";
    assert_eq!(err(sql), negative_zero(sql, "0.0", "root", 0));
    let update = |value: &str| format!("UPDATE \"t\" SET x = {value} WHERE pk = 'a'");
    for (value, number, path) in [
        ("-0e0", "0e0", "root"),
        ("-(0.0)", "0.0", "root"),
        ("(-0.0)", "0.0", "root"),
        ("-(-0.0)", "0.0", "root"),
        ("+(-0.0)", "0.0", "root"),
        ("-(+0.0)", "0.0", "root"),
        ("{'y': -0.0}", "0.0", "root.y"),
        ("[1, -0.0]", "0.0", "root[1]"),
        ("set_add(x, <<-0.0>>)", "0.0", "root"),
    ] {
        let sql = update(value);
        assert_eq!(err(&sql), negative_zero(&sql, number, path, 0), "{sql}");
    }
    let select = |condition: &str| format!("SELECT * FROM \"t\" WHERE pk = 'a' AND {condition}");
    for (condition, number, path) in [
        ("x = -0.0", "0.0", "root"),
        ("x = -0e0", "0e0", "root"),
        ("x = - -0.0", "0.0", "root"),
        ("x = -+0.0", "0.0", "root"),
        ("x IN [-0.0]", "0.0", "root"),
        ("x = [-0.0]", "0.0", "root[0]"),
    ] {
        let sql = select(condition);
        assert_eq!(err(&sql), negative_zero(&sql, number, path, 0), "{sql}");
    }
}

#[test]
fn a_zero_with_no_minus_sign_or_written_as_an_integer_is_taken() {
    for sql in [
        "INSERT INTO \"t\" VALUE {'pk':'a','x':-0,'y':+0.0}",
        "SELECT * FROM \"t\" WHERE pk = 'a' AND x = -0",
    ] {
        assert!(passes(sql), "{sql}");
    }
}

#[test]
fn a_negative_zero_decimal_comes_in_statement_order_with_the_number_rules() {
    let overflow = |path: &str| format!("{OVERFLOW_MESSAGE} under {path}");
    let insert = |value: &str| format!("INSERT INTO \"t\" VALUE {{'pk':'a',{value}}}");
    // In a value, the number written first is reported.
    assert_eq!(err(&insert("'x':1e126,'y':-0.0")), overflow("root"));
    let sql = insert("'x':-0.0,'y':1e126");
    assert_eq!(err(&sql), negative_zero(&sql, "0.0", "root", 0));
    // The members of a map in the order they are written, not by name.
    let sql = insert("'x':{'b':-0.0,'a':1e126}");
    assert_eq!(err(&sql), negative_zero(&sql, "0.0", "root.b", 0));
    assert_eq!(err(&insert("'x':{'y':1e126},'z':-0.0")), overflow("root.y"));
    // Of two zeros, the first.
    let sql = insert("'x':-0.0,'y':-0.0");
    assert_eq!(err(&sql), negative_zero(&sql, "0.0", "root", 0));
    let update =
        |sets: &str, condition: &str| format!("UPDATE \"t\" SET {sets} WHERE pk = 'a'{condition}");
    let sql = update("x = -0.0, y = 1e126", "");
    assert_eq!(err(&sql), negative_zero(&sql, "0.0", "root", 0));
    assert_eq!(err(&update("x = 1e126, y = -0.0", "")), overflow("root"));
    // The condition's numbers come first.
    assert_eq!(err(&update("x = -0.0", " AND a = 1e126")), overflow("root"));
    let select = |condition: &str| format!("SELECT * FROM \"t\" WHERE pk = 'a' AND {condition}");
    assert_eq!(err(&select("a = 1e126 AND b = -0.0")), overflow("root"));
    let sql = select("a = -0.0 AND b = 1e126");
    assert_eq!(err(&sql), negative_zero(&sql, "0.0", "root", 0));
}

#[test]
fn a_member_reads_as_zero_past_the_scale_and_as_its_normalized_text_otherwise() {
    for zero in [
        "0",
        "00000000000000E-131",
        "0.0",
        &format!("0.{}", "0".repeat(131)),
    ] {
        assert_eq!(member_value(zero), "0", "{zero}");
    }
    assert_eq!(member_value("1.50"), "1.5");
    assert_eq!(member_value("00042"), "42");
    // Not a number: the text stays as written, for another check to refuse.
    assert_eq!(member_value("abc"), "abc");
}

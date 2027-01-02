// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the answers for a reserved word where a term or a name starts.

use crate::partiql::{Statement, parse};

const WF: &str = "Statement wasn't well formed, can't be processed: ";

fn wf(reason: &str) -> String {
    format!("{WF}{reason}")
}

/// The parse failure, or the projection refusal a SELECT carries, or
/// "parsed".
fn answer(sql: &str) -> String {
    match parse(sql) {
        Err(e) => e.message,
        Ok(Statement::Select(s)) => s.projection_error.unwrap_or_else(|| "parsed".to_owned()),
        Ok(_) => "parsed".to_owned(),
    }
}

/// A word's answers in the four measured positions: a condition, the
/// argument of attribute_exists, a SET target and a projection.
fn positions(word: &str) -> [String; 4] {
    [
        answer(&format!("SELECT * FROM \"tbl\" WHERE {word} = 1")),
        answer(&format!(
            "SELECT * FROM \"tbl\" WHERE attribute_exists({word})"
        )),
        answer(&format!("UPDATE \"tbl\" SET {word} = 1 WHERE pk = 'a'")),
        answer(&format!("SELECT {word} FROM \"tbl\"")),
    ]
}

fn in_select_list(word: &str) -> String {
    wf(&format!(
        "Expected identifier or an expression but found unexpected keyword '{word}' in a select list."
    ))
}

#[test]
fn a_reserved_word_in_the_four_positions() {
    let keyword = wf("Unexpected keyword");
    let operator = wf("Unexpected operator");
    let term = wf("Unexpected term");
    let simple = wf("Expected identifier for simple path");
    let manipulation = wf("Expected data manipulation");
    let date = wf("Expected date string followed by the keyword DATE, found SYMBOL");
    let time = wf(
        "Expected time string followed by the keyword TIME OR TIME WITH TIME ZONE, found SYMBOL",
    );
    let cases: Vec<(&str, [String; 4])> = vec![
        ("order", [keyword.clone(), keyword.clone(), simple.clone(), keyword.clone()]),
        ("INNER", [keyword.clone(), keyword.clone(), simple.clone(), keyword.clone()]),
        ("count", [keyword.clone(), keyword.clone(), simple.clone(), keyword.clone()]),
        ("insert", [keyword.clone(), keyword.clone(), simple.clone(), keyword.clone()]),
        ("and", [operator.clone(), operator.clone(), simple.clone(), operator.clone()]),
        ("between", [operator.clone(), operator.clone(), simple.clone(), operator.clone()]),
        ("as", [term.clone(), term.clone(), simple.clone(), term.clone()]),
        ("desc", [term.clone(), term.clone(), simple.clone(), term.clone()]),
        ("not", [operator.clone(), term.clone(), simple.clone(), manipulation.clone()]),
        ("case", [operator.clone(), term.clone(), simple.clone(), manipulation.clone()]),
        ("pivot", [operator.clone(), term.clone(), simple.clone(), manipulation.clone()]),
        ("select", [operator.clone(), term.clone(), simple.clone(), in_select_list("select")]),
        ("from", [operator.clone(), term.clone(), simple.clone(), in_select_list("from")]),
        ("all", [keyword.clone(), keyword.clone(), simple.clone(), in_select_list("from")]),
        ("distinct", [keyword.clone(), keyword.clone(), simple.clone(), in_select_list("from")]),
        ("value", [keyword.clone(), keyword.clone(), simple.clone(), manipulation.clone()]),
        ("where", [keyword.clone(), keyword.clone(), simple.clone(), in_select_list("where")]),
        (
            "delete",
            [
                wf("Expected FROM after DELETE"),
                wf("Expected FROM after DELETE"),
                simple.clone(),
                in_select_list("delete"),
            ],
        ),
        ("set", [simple.clone(), simple.clone(), simple.clone(), in_select_list("set")]),
        ("update", [simple.clone(), simple.clone(), simple.clone(), in_select_list("update")]),
        ("remove", [simple.clone(), simple.clone(), simple.clone(), in_select_list("remove")]),
        (
            "exec",
            [
                wf("Keyword = only expected at the top level in the query"),
                wf("Expected RIGHT_PAREN"),
                simple.clone(),
                wf("Expected FROM after SELECT list"),
            ],
        ),
        ("date", [date.clone(), date.clone(), simple.clone(), date.clone()]),
        ("time", [time.clone(), time.clone(), simple.clone(), wf("Expected WITH keyword")]),
        (
            "cast",
            [
                wf("Missing left parenthesis after cast"),
                wf("Missing left parenthesis after cast"),
                simple.clone(),
                wf("Missing left parenthesis after cast"),
            ],
        ),
        (
            "nullif",
            [
                wf("Missing left parenthesis after nullif"),
                wf("Missing left parenthesis after nullif"),
                simple.clone(),
                wf("Missing left parenthesis after nullif"),
            ],
        ),
        (
            "trim",
            [
                wf("Expected LEFT_PAREN"),
                wf("Expected LEFT_PAREN"),
                simple.clone(),
                wf("Expected LEFT_PAREN"),
            ],
        ),
        (
            "values",
            [
                wf("Expected LEFT_PAREN for row value constructor"),
                wf("Expected LEFT_PAREN for row value constructor"),
                simple.clone(),
                wf("Expected LEFT_PAREN for row value constructor"),
            ],
        ),
        (
            "create",
            [
                wf("Unexpected token following CREATE"),
                wf("Unexpected token following CREATE"),
                simple.clone(),
                wf("Unexpected token following CREATE"),
            ],
        ),
        (
            "drop",
            [
                wf("Unexpected token following DROP"),
                wf("Unexpected token following DROP"),
                simple.clone(),
                wf("Unexpected token following DROP"),
            ],
        ),
        (
            "missing",
            [
                "MISSING must be compared using IS operator".to_owned(),
                "MISSING must be compared using IS operator".to_owned(),
                simple.clone(),
                "Unexpected path component at 1:8:7".to_owned(),
            ],
        ),
        (
            "null",
            [
                "parsed".to_owned(),
                "Operator or function requires a document path; operator or function: attribute_exists"
                    .to_owned(),
                simple.clone(),
                "Unexpected path component at 1:8:4".to_owned(),
            ],
        ),
        (
            "false",
            [
                "parsed".to_owned(),
                "Operator or function requires a document path; operator or function: attribute_exists"
                    .to_owned(),
                simple.clone(),
                "Unexpected path component at 1:8:5".to_owned(),
            ],
        ),
    ];
    for (word, expected) in cases {
        assert_eq!(positions(word), expected, "{word}");
    }
}

#[test]
fn a_word_the_service_does_not_reserve_is_a_name_everywhere() {
    for word in ["year", "partition", "leading", "upsert", "timezone_hour"] {
        assert_eq!(
            positions(word),
            ["parsed", "parsed", "parsed", "parsed"],
            "{word}"
        );
    }
}

#[test]
fn a_reserved_word_where_a_from_source_starts() {
    for (word, expected) in [
        ("where", wf("Unexpected keyword")),
        ("count", wf("Unexpected keyword")),
        ("as", wf("Unexpected term")),
        ("and", wf("Unexpected operator")),
        ("set", wf("Expected identifier for simple path")),
        ("select", in_select_list("where")),
        ("null", "Unexpected from source".to_owned()),
    ] {
        assert_eq!(
            answer(&format!("SELECT * FROM {word} WHERE pk = 'p'")),
            expected,
            "{word}"
        );
    }
    for word in [
        "where", "value", "select", "inner", "as", "and", "null", "set",
    ] {
        assert_eq!(
            answer(&format!("DELETE FROM {word} WHERE pk = 'p'")),
            wf("Expected identifier for simple path"),
            "{word}"
        );
    }
}

#[test]
fn the_forms_that_take_an_expression_report_the_next_token() {
    // FROM-led form with a WHERE and no data manipulation.
    assert_eq!(
        answer("SELECT case FROM \"tbl\" WHERE pk = 'p'"),
        wf("Expected data manipulation")
    );
    // EXEC reads to the end of its arguments; the next clause is checked.
    assert_eq!(
        answer("SELECT exec FROM \"tbl\" WHERE pk = 'p'"),
        wf("Expected FROM after SELECT list")
    );
    assert_eq!(
        answer("SELECT * FROM \"tbl\" WHERE pk = 'p' AND exec = 1"),
        wf("Keyword = only expected at the top level in the query")
    );
}

/// The words measured as an INSERT key and value on 2026-12-29, by the text
/// both get.
const LITERAL_WORDS: [(&str, &[&str]); 9] = [
    (
        "Unexpected operator",
        &[
            "and",
            "between",
            "except",
            "in",
            "intersect",
            "is",
            "like",
            "or",
            "union",
        ],
    ),
    (
        "Unexpected term",
        &[
            "as", "asc", "at", "by", "case", "desc", "first", "for", "from", "last", "not",
            "pivot", "select",
        ],
    ),
    ("Unexpected token following CREATE", &["create"]),
    ("Unexpected token following DROP", &["drop"]),
    ("Expected FROM after DELETE", &["delete"]),
    (
        "Expected LEFT_PAREN",
        &["date_add", "date_diff", "extract", "substring", "trim"],
    ),
    (
        "Expected identifier for simple path",
        &["remove", "set", "update"],
    ),
    ("Expected LEFT_PAREN for row value constructor", &["values"]),
    (
        "Unexpected keyword",
        &[
            "absolute",
            "action",
            "add",
            "assertion",
            "count",
            "index",
            "insert",
            "into",
            "order",
            "size",
            "table",
            "value",
            "where",
            "zone",
        ],
    ),
];

#[test]
fn a_reserved_word_as_an_insert_key_or_value() {
    let item =
        |member: &str| format!("INSERT INTO \"tbl\" VALUE {{'pk': 'p', 'sk': 's', {member}}}");
    let mut cases: Vec<(String, String)> = LITERAL_WORDS
        .iter()
        .flat_map(|(text, words)| words.iter().map(move |w| ((*w).to_owned(), wf(text))))
        .collect();
    for w in [
        "can_cast",
        "can_lossless_cast",
        "cast",
        "coalesce",
        "nullif",
    ] {
        cases.push((
            w.to_owned(),
            wf(&format!("Missing left parenthesis after {w}")),
        ));
    }
    cases.push((
        "date".to_owned(),
        wf("Expected date string followed by the keyword DATE, found SYMBOL"),
    ));
    cases.push((
        "time".to_owned(),
        wf("Expected time string followed by the keyword TIME OR TIME WITH TIME ZONE, found SYMBOL"),
    ));
    for (word, expected) in cases {
        let word = if word.len() % 2 == 0 {
            word.to_uppercase()
        } else {
            word
        };
        assert_eq!(answer(&item(&format!("{word}: 1"))), expected, "key {word}");
        assert_eq!(
            answer(&item(&format!("'v': {word}"))),
            expected,
            "value {word}"
        );
    }
}

#[test]
fn a_reserved_word_in_a_nested_literal() {
    for (word, expected) in [
        ("index", wf("Unexpected keyword")),
        ("and", wf("Unexpected operator")),
        (
            "values",
            wf("Expected LEFT_PAREN for row value constructor"),
        ),
        ("not", wf("Unexpected term")),
        ("INDEX", wf("Unexpected keyword")),
        ("AND", wf("Unexpected operator")),
        (
            "Values",
            wf("Expected LEFT_PAREN for row value constructor"),
        ),
    ] {
        for statement in [
            format!("INSERT INTO \"tbl\" VALUE {{'pk': 'p', 'm': {{{word}: 1}}}}"),
            format!("INSERT INTO \"tbl\" VALUE {{'pk': 'p', 'm': {{'a': {word}}}}}"),
            format!("INSERT INTO \"tbl\" VALUE {{'pk': 'p', 'l': [{word}]}}"),
            format!("INSERT INTO \"tbl\" VALUE {{'pk': 'p', 'b': <<{word}>>}}"),
            format!("INSERT INTO \"tbl\" VALUE {{{word}: 1, 'pk': 'p'}}"),
            format!("INSERT INTO \"tbl\" VALUE {{'pk': 'a', 'pk': 'b', {word}: 1}}"),
            format!("UPDATE \"tbl\" SET v = {{{word}: 1}} WHERE pk = 'p'"),
            format!("UPDATE \"tbl\" SET v = {{'a': {word}}} WHERE pk = 'p'"),
            format!("SELECT * FROM \"tbl\" WHERE pk = 'p' AND v = {{{word}: 1}}"),
        ] {
            assert_eq!(answer(&statement), expected, "{statement}");
        }
    }
    // A keyword before a path step or an index is still the keyword.
    for statement in [
        "INSERT INTO \"tbl\" VALUE {'pk': 'p', 'v': count.a}",
        "INSERT INTO \"tbl\" VALUE {'pk': 'p', 'v': index[0]}",
    ] {
        assert_eq!(answer(statement), wf("Unexpected keyword"), "{statement}");
    }
}

/// `not not` with no operand after it reads the first NOT as a term word, as
/// the service does (measured 2026-12-29: "Unexpected term" for both).
#[test]
fn not_not_without_an_operand_is_a_term_error() {
    for member in ["'v': not not}", "'v': [not not]"] {
        let statement = format!("INSERT INTO \"tbl\" VALUE {{'pk': 'p', 'sk': 's', {member}}}");
        assert_eq!(answer(&statement), wf("Unexpected term"), "{member}");
    }
}

/// The forms the literal rule leaves with the answer they had before: EXEC,
/// NOT before an operand (including `true`, `false`, `null`, `missing`, `not`
/// and `exec`), a call, and the four literal words.
#[test]
fn the_words_the_literal_rule_leaves_alone() {
    let item =
        |member: &str| format!("INSERT INTO \"tbl\" VALUE {{'pk': 'p', 'sk': 's', {member}}}");
    let value = wf("Expected a literal value");
    for form in [
        "exec",
        "EXEC",
        "not 1",
        "NOT x",
        "not true",
        "not false",
        "not null",
        "not missing",
        "not not 1",
        "not exec",
        "missing",
    ] {
        assert_eq!(
            answer(&item(&format!("'v': {form}"))),
            value,
            "value {form}"
        );
    }
    assert_eq!(
        answer(&item("'v': count(1)")),
        "Unsupported data type: count under key root at 1:53:5",
        "value count(1)"
    );
    for form in ["exec", "not 1", "not true", "true", "null", "missing"] {
        let got = answer(&item(&format!("{form}: 1")));
        assert!(
            got.contains("Tuple keys must be of type String. Actual type: Id under root"),
            "key {form}: {got}"
        );
    }
}

#[test]
fn ion_type_names() {
    use super::ion_type_name;
    assert_eq!(ion_type_name("1"), "INT");
    assert_eq!(ion_type_name("-12"), "INT");
    assert_eq!(ion_type_name("1.5"), "DECIMAL");
    assert_eq!(ion_type_name("1e0"), "FLOAT");
    assert_eq!(ion_type_name("\"a\""), "STRING");
    assert_eq!(ion_type_name("{a: 1}"), "STRUCT");
    assert_eq!(ion_type_name("[1]"), "LIST");
    assert_eq!(ion_type_name("abc"), "SYMBOL");
    assert_eq!(ion_type_name("0x1F"), "INT");
    assert_eq!(ion_type_name("-0b101"), "INT");
    assert_eq!(ion_type_name("nan"), "FLOAT");
    assert_eq!(ion_type_name("+inf"), "FLOAT");
}

// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for backtick literals inside an INSERT value and for the DATE,
//! TIME and STRUCT keyword forms.

use super::*;

const INSERT: &str = "INSERT INTO \"t\" VALUE {'pk': 'a', 'v': ";

fn insert(value: &str) -> String {
    err(&format!("{INSERT}{value}}}"))
}

#[test]
fn a_backtick_literal_in_an_insert_value_names_its_type_and_path() {
    assert_eq!(
        insert("`1.5d0`"),
        "Ion Literals are not supported: DECIMAL under key root at 1:40:7"
    );
    assert_eq!(
        insert("{'a': [`null.int`]}"),
        "Ion Literals are not supported: INT under key root.a[0] at 1:47:10"
    );
    assert_eq!(
        insert("<<1, `x`>>"),
        "Ion Literals are not supported: SYMBOL under key root at 1:45:3"
    );
}

#[test]
fn a_backtick_literal_that_is_not_one_ion_value_does_not_lex() {
    for value in ["`a-b`", "`1 2`", "`[1`", "``"] {
        assert_eq!(insert(value), WF, "{value}");
        assert_eq!(insert(&format!("{value} 'x'")), WF, "{value}");
    }
}

#[test]
fn a_bag_names_its_first_member_that_is_not_a_number_or_a_string() {
    // Measured 2026-12-30 (columns here are for the table "t").
    let bag =
        "Unsupported data type in Bag. DynamoDB only supports either numbers or strings in bags";
    assert_eq!(insert("<<`[1]`, 1>>"), format!("{bag} at 1:42:5"));
    assert_eq!(insert("<<`2020T`>>"), format!("{bag} at 1:42:7"));
    assert_eq!(insert("<<-`\"a\"`>>"), format!("{bag} at 1:42:1"));
    assert_eq!(
        insert("<<`1e0`>>"),
        "Ion Literals are not supported: FLOAT under key root at 1:42:5"
    );
    assert_eq!(
        insert("<<1, `[1]`>>"),
        "Ion Literals are not supported: LIST under key root at 1:45:5"
    );
    assert_eq!(
        insert("<<`\"a\"`, `[1]`>>"),
        "Ion Literals are not supported: STRING under key root at 1:42:5"
    );
}

#[test]
fn a_sign_before_a_number_in_backticks_is_read() {
    assert_eq!(
        insert("-`1`"),
        "Ion Literals are not supported: INT under key root at 1:41:3"
    );
    assert_eq!(
        insert("- -`1.5`"),
        "Ion Literals are not supported: DECIMAL under key root at 1:43:5"
    );
    assert_eq!(
        insert("[+`1e0`]"),
        "Ion Literals are not supported: FLOAT under key root[0] at 1:42:5"
    );
}

#[test]
fn an_unmatched_parameter_before_the_literal_is_refused_first() {
    let refusal = |sql: &str| parse_for_request(sql, &[]).unwrap_err().message;
    let sql = |value: &str| format!("INSERT INTO \"ttt\" VALUE {value}");
    for value in [
        "{'pk': ?, 'a': `1`}",
        "{'pk': ?, 'a': <<`[1]`>>}",
        "{'pk': ?, 'pk': `1`}",
    ] {
        assert_eq!(refusal(&sql(value)), PARAMETER_COUNT_MISMATCH, "{value}");
    }
    assert_eq!(
        refusal(&sql("{'a': `1`, 'pk': ?}")),
        "Ion Literals are not supported: INT under key root at 1:31:3"
    );
}

#[test]
fn a_repeated_name_is_refused_after_its_own_value() {
    assert_eq!(
        insert("2, 'v': `1`"),
        "Ion Literals are not supported: INT under key root at 1:48:3"
    );
    assert_eq!(
        insert("2, 'v': 3, 'm': `1`"),
        "Duplicate keys in tuple. Key: v under root at 1:43:3"
    );
    assert_eq!(
        insert("{'b': 1, 'b': `1`}"),
        "Ion Literals are not supported: INT under key root.b at 1:54:3"
    );
}

#[test]
fn a_keyword_form_gets_its_syntax_error() {
    let date = |found: &str| {
        wf(&format!(
            "Expected date string followed by the keyword DATE, found {found}"
        ))
    };
    let time = |found: &str| {
        wf(&format!(
            "Expected time string followed by the keyword TIME OR TIME WITH TIME ZONE, found {found}"
        ))
    };
    let wrong = [
        ("date ?", date("INT")),
        ("date 7", date("INT")),
        ("date 1.5", date("DECIMAL")),
        ("date 1e0", date("DECIMAL")),
        ("date FALSE", date("BOOL")),
        ("date missing", date("NULL")),
        ("date `\"s\"`", date("STRING")),
        ("date x", date("SYMBOL")),
        ("date -1", date("SYMBOL")),
        ("time(1)", time("SYMBOL")),
        ("time(0) ?", time("INT")),
        ("time(01) ?", time("INT")),
        ("time with time zone ?", time("INT")),
        ("[time ?]", time("INT")),
        (
            "time(10)",
            wf("Expected integer value between 0 and 9 for precision"),
        ),
        (
            "time(-1)",
            wf("Expected integer value between 0 and 9 for precision"),
        ),
        (
            "time(1.5)",
            wf("Expected integer value between 0 and 9 for precision"),
        ),
        ("time(1 2)", wf("Expected RIGHT_PAREN")),
        ("time with ?", wf("Expected TIME keyword")),
        ("time(1) with time ?", wf("Expected ZONE keyword")),
        ("time(1) select", wf("Expected WITH keyword")),
        ("struct(1)", wf("Unexpected keyword")),
        ("tuple()", wf("Unexpected keyword")),
        ("{'a': timestamp(?)}", wf("Unexpected keyword")),
    ]
    .into_iter()
    .filter(|(value, want)| insert(value) != *want)
    .map(|(value, want)| format!("{value}: want {want:?}, got {:?}", insert(value)))
    .collect::<Vec<_>>();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_keyword_form_in_a_set_value_names_the_found_type() {
    assert_eq!(
        err("UPDATE \"t\" SET v = time(2) 5 WHERE pk = 'a'"),
        wf("Expected time string followed by the keyword TIME OR TIME WITH TIME ZONE, found INT")
    );
    assert_eq!(
        err("SELECT * FROM \"t\" WHERE pk = 'a' AND v = date `[1]`"),
        wf("Expected date string followed by the keyword DATE, found LIST")
    );
}

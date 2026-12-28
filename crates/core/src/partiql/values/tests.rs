// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::partiql::parse;

const NOT_ALLOWED: &str = "The function is not allowed in an update expression; function: ";

fn written(sql: &str) -> Result<(), String> {
    check_written_values(&parse(sql).expect("the statement parses"), sql)
}

/// The answer of the parse and then of the walk of the written values: a set
/// written with a member's text twice is refused by the parse, one that
/// repeats only a value by the walk.
fn parsed_then_written(sql: &str) -> Result<(), String> {
    let stmt = parse(sql).map_err(|e| e.message)?;
    check_written_values(&stmt, sql)
}

fn condition_values(sql: &str) -> Result<(), String> {
    check_condition_values_in(&parse(sql).expect("the statement parses"), sql)
}

/// An UPDATE that sets `a` to `value`, which starts at column 22.
fn update(value: &str) -> String {
    format!("UPDATE \"tbl\" SET a = {value} WHERE pk = 'h' AND sk = 's'")
}

#[test]
fn a_condition_function_in_a_set_value_is_refused_by_name() {
    for (call, name) in [
        ("attribute_exists(m)", "attribute_exists"),
        ("attribute_not_exists(m)", "attribute_not_exists"),
        ("attribute_type(m, 'M')", "attribute_type"),
        ("begins_with(m, 'x')", "begins_with"),
        ("contains(m, 'x')", "contains"),
        ("size(m)", "size"),
        ("SIZE(m)", "size"),
        ("size(m, 1)", "size"),
        ("size()", "size"),
        ("attribute_exists('x')", "attribute_exists"),
        ("size(m) + 1", "size"),
        ("1 + size(m)", "size"),
        ("if_not_exists(a, size(m))", "size"),
        ("(size(m))", "size"),
    ] {
        assert_eq!(
            written(&update(call)),
            Err(format!("{NOT_ALLOWED}{name}")),
            "{call}"
        );
    }
}

#[test]
fn any_other_call_is_unrecognized_at_its_name() {
    for (call, message) in [
        ("upper(m)", "Unrecognized function: upper at 1:22:5"),
        ("UPPER(m)", "Unrecognized function: upper at 1:22:5"),
        ("lower(m)", "Unrecognized function: lower at 1:22:5"),
        ("exists(m)", "Unrecognized function: exists at 1:22:6"),
        (
            "char_length(m)",
            "Unrecognized function: char_length at 1:22:11",
        ),
        (
            "substring(m, 1)",
            "Unrecognized function: substring at 1:22:9",
        ),
        ("trim(m)", "Unrecognized function: trim at 1:22:4"),
        ("foo(m)", "Unrecognized function: foo at 1:22:3"),
        (
            "if_not_exists(a, set_add(ss, <<'b'>>))",
            "Unrecognized function: set_add at 1:39:7",
        ),
        ("(upper(m))", "Unrecognized function: upper at 1:23:5"),
        ("upper()", "Unrecognized function: upper at 1:22:5"),
    ] {
        assert_eq!(written(&update(call)), Err(message.to_owned()), "{call}");
    }
}

#[test]
fn the_keyword_calls_are_unsupported_tokens() {
    for (call, message) in [
        (
            "count(m)",
            "Unsupported token in expression: count at 1:22:5",
        ),
        (
            "COUNT(m)",
            "Unsupported token in expression: count at 1:22:5",
        ),
        (
            "count(m, 1)",
            "Unsupported token in expression: count at 1:22:5",
        ),
        ("sum(m)", "Unsupported token in expression: sum at 1:22:3"),
        ("avg(m)", "Unsupported token in expression: avg at 1:22:3"),
        ("min(m)", "Unsupported token in expression: min at 1:22:3"),
        ("max(m)", "Unsupported token in expression: max at 1:22:3"),
        (
            "nullif(1, m)",
            "Unsupported token in expression: UNKNOWN at 1:22:6",
        ),
        (
            "coalesce(m, 1)",
            "Unsupported token in expression: UNKNOWN at 1:30:1",
        ),
        (
            "coalesce(1, m)",
            "Unsupported token in expression: UNKNOWN at 1:30:1",
        ),
    ] {
        assert_eq!(written(&update(call)), Err(message.to_owned()), "{call}");
    }
}

#[test]
fn the_update_functions_take_two_operands_and_a_first_path() {
    for value in [
        "if_not_exists(a, 7)",
        "IF_NOT_EXISTS(a, 7)",
        "if_not_exists(m.k, 7)",
        "if_not_exists(l[0], 7)",
        "list_append(l, [3])",
        "list_append([1], l)",
        "list_append([1], [2])",
        "if_not_exists(a, if_not_exists(b, 1))",
        "list_append(if_not_exists(l, []), [3])",
        "if_not_exists(q, list_append(l, [3]))",
        "if_not_exists(a, 0) + if_not_exists(b, 0)",
        "if_not_exists(a, a + 1)",
        "(a + 1) + 1",
    ] {
        assert_eq!(written(&update(value)), Ok(()), "{value}");
    }
    let operands = |name: &str, count: usize| {
        format!(
            "Incorrect number of operands for operator or function; operator or function: \
             {name}, number of operands: {count}"
        )
    };
    let path = "Operator or function requires a document path; operator or function: \
                if_not_exists"
        .to_owned();
    for (value, message) in [
        ("if_not_exists(m)", operands("if_not_exists", 1)),
        ("if_not_exists(1)", operands("if_not_exists", 1)),
        ("if_not_exists(a, 1, 2)", operands("if_not_exists", 3)),
        ("if_not_exists(1, 2, 3)", operands("if_not_exists", 3)),
        ("if_not_exists()", operands("if_not_exists", 0)),
        ("list_append(l)", operands("list_append", 1)),
        ("list_append(l, [1], [2])", operands("list_append", 3)),
        ("list_append()", operands("list_append", 0)),
        ("if_not_exists(1, a)", path.clone()),
        ("if_not_exists(1, 2)", path),
    ] {
        assert_eq!(written(&update(value)), Err(message), "{value}");
    }
}

#[test]
fn a_call_is_met_after_its_arguments() {
    assert_eq!(
        written(&update("size(upper(m))")),
        Err("Unrecognized function: upper at 1:27:5".to_owned())
    );
    assert_eq!(
        written(&update("upper(size(m))")),
        Err(format!("{NOT_ALLOWED}size"))
    );
    assert_eq!(
        written(&update("if_not_exists(upper(m))")),
        Err("Unrecognized function: upper at 1:36:5".to_owned())
    );
    assert_eq!(
        written(&update("if_not_exists(size(m))")),
        Err(format!("{NOT_ALLOWED}size"))
    );
    assert_eq!(
        written(&update("if_not_exists(a, upper(m))")),
        Err("Unrecognized function: upper at 1:39:5".to_owned())
    );
    for value in ["size(1e126)", "if_not_exists(a, 1e126)"] {
        assert_eq!(
            written(&update(value)),
            Err(
                "Number overflow. Attempting to store a number with magnitude larger than \
                 supported range under root"
                    .to_owned()
            ),
            "{value}"
        );
    }
    assert_eq!(
        written(&update("upper(<<1, 1.0>>)")),
        Err(
            "One or more parameter values were invalid: Input collection [1, 1.0] contains \
             duplicates! under root"
                .to_owned()
        )
    );
}

#[test]
fn the_values_are_met_in_the_order_written() {
    for (value, first) in [
        (
            "upper(m), b = size(m)",
            "Unrecognized function: upper at 1:22:5",
        ),
        ("size(m), b = upper(m)", NOT_ALLOWED),
        (
            "upper(m), b = lower(m)",
            "Unrecognized function: upper at 1:22:5",
        ),
        ("size(m), b = 1e126", NOT_ALLOWED),
        ("upper(m), b = 1e126", "Unrecognized function"),
        ("1e126, b = size(m)", "Number overflow"),
        ("size(m), v = <<>>", NOT_ALLOWED),
        ("<<>>, b = size(m)", EMPTY_BAG),
        ("<<>>, b = upper(m)", EMPTY_BAG),
        (
            "<<1, 1.0>>, b = size(m)",
            "One or more parameter values were invalid",
        ),
        ("size(m), b = <<1, 1.0>>", NOT_ALLOWED),
        (
            "<<1, 1.0>>, w = <<>>",
            "One or more parameter values were invalid",
        ),
        ("<<>>, w = <<1, 1.0>>", EMPTY_BAG),
        (
            "<<1, 1.0>>, b = 1e126",
            "One or more parameter values were invalid",
        ),
        ("1e126, w = <<1, 1.0>>", "Number overflow"),
    ] {
        let refusal = written(&update(value)).unwrap_err();
        assert!(refusal.starts_with(first), "{value}: {refusal}");
    }
}

#[test]
fn a_set_add_assignment_keeps_its_place() {
    let set_add_first =
        "UPDATE \"tbl\" SET ns = set_add(ns, <<1, 1.0>>), a = size(m) WHERE pk = 'h'";
    assert!(
        written(set_add_first)
            .unwrap_err()
            .starts_with("One or more parameter values were invalid: Input collection [1, 1.0]")
    );
    let set_add_after =
        "UPDATE \"tbl\" SET a = size(m), ns = set_add(ns, <<1, 1.0>>) WHERE pk = 'h'";
    assert_eq!(written(set_add_after), Err(format!("{NOT_ALLOWED}size")));
    let nested_after_whole = "UPDATE \"tbl\" SET ss = set_add(ss, <<'b'>>), a = \
                              if_not_exists(a, set_add(ss, <<'c'>>)) WHERE pk = 'h'";
    assert_eq!(
        written(nested_after_whole),
        Err("Unrecognized function: set_add at 1:66:7".to_owned())
    );
    let bag_after_set_add = "UPDATE \"tbl\" SET ss = set_add(ss, <<'b'>>), v = <<>> WHERE pk = 'h'";
    assert_eq!(written(bag_after_set_add), Err(EMPTY_BAG.to_owned()));
}

#[test]
fn a_call_is_named_where_it_is_written() {
    for (sql, message) in [
        (
            "UPDATE \"tbl\"\n  SET a = upper(m)\n  WHERE pk = 'h' AND sk = 's'",
            "Unrecognized function: upper at 2:11:5",
        ),
        (
            "FROM \"tbl\" WHERE pk = 'h' AND sk = 's' SET a = upper(m)",
            "Unrecognized function: upper at 1:48:5",
        ),
        (
            "UPDATE \"tbl\" SET x = 1 SET a = upper(m) WHERE pk = 'h'",
            "Unrecognized function: upper at 1:32:5",
        ),
        (
            "UPDATE \"tbl\" SET a = upper(m) REMOVE x WHERE pk = 'h'",
            "Unrecognized function: upper at 1:22:5",
        ),
        (
            "UPDATE \"tbl\" SET pk = 'z', a = upper(m) WHERE pk = 'h'",
            "Unrecognized function: upper at 1:32:5",
        ),
        (
            "UPDATE \"tbl\" SET a = upper(upper(m)) WHERE pk = 'h'",
            "Unrecognized function: upper at 1:28:5",
        ),
    ] {
        assert_eq!(written(sql), Err(message.to_owned()), "{sql}");
    }
}

#[test]
fn an_empty_bag_is_refused_wherever_it_is_written() {
    for sql in [
        "INSERT INTO \"tbl\" VALUE {'pk': 'a', 'v': <<>>}",
        "INSERT INTO \"tbl\" VALUE {'pk': 'a', 'm': {'x': <<>>}}",
        "INSERT INTO \"tbl\" VALUE {'pk': 'a', 'l': [<<>>]}",
        "INSERT INTO \"tbl\" VALUE {'pk': 'a', 'm': {'y': [{'x': <<>>}]}}",
        "INSERT INTO \"tbl\" VALUE {'pk': <<>>}",
        "INSERT INTO \"tbl\" VALUE {'sk': 's', 'v': <<>>}",
        "UPDATE \"tbl\" SET v = <<>> WHERE pk = 'h'",
        "UPDATE \"tbl\" SET v = {'x': <<>>} WHERE pk = 'h'",
        "UPDATE \"tbl\" SET v = [<<>>] WHERE pk = 'h'",
        "UPDATE \"tbl\" SET v = if_not_exists(v, <<>>) WHERE pk = 'h'",
        "UPDATE \"tbl\" SET l = list_append(l, [<<>>]) WHERE pk = 'h'",
        "UPDATE \"tbl\" SET v = <<>> + 1 WHERE pk = 'h'",
        "UPDATE \"tbl\" SET a = upper({'x': <<>>}) WHERE pk = 'h'",
        "UPDATE \"tbl\" SET pk = <<>> WHERE pk = 'h'",
    ] {
        assert_eq!(written(sql), Err(EMPTY_BAG.to_owned()), "{sql}");
    }
    for sql in [
        "UPDATE \"tbl\" SET a = 2 WHERE pk = 'h' AND v = <<>>",
        "UPDATE \"tbl\" SET a = 2 WHERE pk = 'h' AND v IN (<<>>, 1)",
        "UPDATE \"tbl\" SET a = 2 WHERE pk = 'h' AND contains(ss, <<>>)",
        "DELETE FROM \"tbl\" WHERE pk = 'h' AND v = <<>>",
        "SELECT * FROM \"tbl\" WHERE pk = <<>>",
        "SELECT * FROM \"tbl\" WHERE v = <<>>",
        "EXISTS(SELECT * FROM \"tbl\" WHERE pk = 'h' AND v = <<>>)",
    ] {
        assert_eq!(condition_values(sql), Err(EMPTY_BAG.to_owned()), "{sql}");
    }
    assert_eq!(
        written("UPDATE \"tbl\" SET v = <<'a', 'b'>> WHERE pk = 'h'"),
        Ok(())
    );
}

#[test]
fn the_condition_and_the_written_values_are_checked_apart() {
    let sql = "UPDATE \"tbl\" SET a = size(m) WHERE pk = 'h' AND v = <<>>";
    assert_eq!(condition_values(sql), Err(EMPTY_BAG.to_owned()));
    assert_eq!(written(sql), Err(format!("{NOT_ALLOWED}size")));
    let sql = "UPDATE \"tbl\" SET v = <<>> WHERE pk = 'h' AND w = <<1, 1.0>>";
    assert!(
        condition_values(sql)
            .unwrap_err()
            .starts_with("One or more parameter values were invalid")
    );
    assert_eq!(written(sql), Err(EMPTY_BAG.to_owned()));
}

#[test]
fn a_number_set_with_two_equal_members_is_refused_at_its_path() {
    for (sql, list, path) in [
        (
            "INSERT INTO \"tbl\" VALUE {'pk': 'a', 'v': <<1, 1.0>>}",
            "1, 1.0",
            "root",
        ),
        (
            "INSERT INTO \"tbl\" VALUE {'pk': 'a', 'm': {'v': <<1, 1.0>>}}",
            "1, 1.0",
            "root.v",
        ),
        (
            "UPDATE \"tbl\" SET v = [<<1, 1.0>>] WHERE pk = 'h'",
            "1, 1.0",
            "root[0]",
        ),
        (
            "UPDATE \"tbl\" SET v = {'x': <<1, 1.0>>} WHERE pk = 'h'",
            "1, 1.0",
            "root.x",
        ),
        (
            "UPDATE \"tbl\" SET v = <<100, 1e2>> WHERE pk = 'h'",
            "100, 1E+2",
            "root",
        ),
        (
            "UPDATE \"tbl\" SET v = <<0, 0.0>> WHERE pk = 'h'",
            "0, 0.0",
            "root",
        ),
        (
            "UPDATE \"tbl\" SET v = <<-1, -1.0>> WHERE pk = 'h'",
            "-1, -1.0",
            "root",
        ),
        (
            "UPDATE \"tbl\" SET ss = set_add(ss, <<1, 1.0>>) WHERE pk = 'h'",
            "1, 1.0",
            "root",
        ),
        (
            "UPDATE \"tbl\" SET a = if_not_exists(q, <<1, 1.0>>) WHERE pk = 'h'",
            "1, 1.0",
            "root",
        ),
    ] {
        assert_eq!(
            written(sql),
            Err(format!(
                "One or more parameter values were invalid: Input collection [{list}] \
                 contains duplicates! under {path}"
            )),
            "{sql}"
        );
    }
    let sql = "SELECT * FROM \"tbl\" WHERE pk = 'h' AND v IN (<<1, 1.0>>)";
    assert_eq!(
        condition_values(sql),
        Err(
            "One or more parameter values were invalid: Input collection [1, 1.0] contains \
             duplicates! under root"
                .to_owned()
        )
    );
    assert_eq!(
        written("UPDATE \"tbl\" SET v = <<1, 1.5, 10>> WHERE pk = 'h'"),
        Ok(())
    );
}

/// The members a number set refusal lists come in the order written, not in
/// the order of their texts, as decimals, for a set that parses with two
/// members of one value (measured 2026-12-07).
#[test]
fn a_number_set_refusal_lists_the_members_in_the_order_written() {
    for (members, list) in [
        ("<<1.50, 1.5>>", "1.50, 1.5"),
        ("<<-1e2, -100>>", "-1E+2, -100"),
        ("<<12e3, 12000>>", "1.2E+4, 12000"),
        ("<<2, 1, 1.0>>", "2, 1, 1.0"),
        ("<<0.0, -0>>", "0.0, 0"),
    ] {
        let sql = format!("UPDATE \"tbl\" SET v = {members} WHERE pk = 'h'");
        assert_eq!(
            written(&sql),
            Err(format!(
                "One or more parameter values were invalid: Input collection [{list}] \
                 contains duplicates! under root"
            )),
            "{sql}"
        );
    }
}

/// Two sets of one map that repeat a value are refused in the order written,
/// not the order of the map's names (measured 2026-12-08).
#[test]
fn the_first_written_number_set_of_a_map_is_the_one_refused() {
    for sql in [
        "UPDATE \"tbl\" SET v = {'z': <<1.0, 1>>, 'a': <<1, 1.0>>} WHERE pk = 'h'",
        "UPDATE \"tbl\" SET v = {'z': <<1.0, 1>>, 'a': {'x': <<1, 1.0>>}} WHERE pk = 'h'",
    ] {
        assert_eq!(
            written(sql),
            Err(
                "One or more parameter values were invalid: Input collection [1.0, 1] \
                 contains duplicates! under root.z"
                    .to_owned()
            ),
            "{sql}"
        );
    }
}

/// A set written with a member twice is refused at its path (measured
/// 2026-12-07 for numbers, 2026-11-02 for strings).
#[test]
fn a_set_with_a_member_written_twice_is_refused_at_its_path() {
    for (sql, list, path) in [
        (
            "UPDATE \"t\" SET v = <<1, 1>> WHERE pk = 'h'",
            "1, 1",
            "root",
        ),
        (
            "UPDATE \"t\" SET v = <<+1, 1>> WHERE pk = 'h'",
            "1, 1",
            "root",
        ),
        (
            "INSERT INTO \"t\" VALUE {'pk':'a','v':<<1, 1>>}",
            "1, 1",
            "root",
        ),
        (
            "INSERT INTO \"t\" VALUE {'pk':'a','m':{'v':<<1, 1>>}}",
            "1, 1",
            "root.v",
        ),
        (
            "INSERT INTO \"t\" VALUE {'pk':'a','v':[<<2, 1, 1>>]}",
            "2, 1, 1",
            "root[0]",
        ),
        (
            "INSERT INTO \"t\" VALUE {'pk':'a','v':<<1e2, 1e2>>}",
            "1E+2, 1E+2",
            "root",
        ),
    ] {
        assert_eq!(
            parsed_then_written(sql),
            Err(format!(
                "One or more parameter values were invalid: Input collection [{list}] \
                 contains duplicates! under {path}"
            )),
            "{sql}"
        );
    }
    for sql in [
        "INSERT INTO \"t\" VALUE {'pk':'a','s':<<'a','a'>>}",
        "UPDATE \"t\" SET ss = set_add(ss, <<'a', 'a'>>) WHERE pk = 'p'",
    ] {
        assert_eq!(
            parsed_then_written(sql),
            Err(
                "One or more parameter values were invalid: Input collection [a, a] \
                 contains duplicates."
                    .to_owned()
            ),
            "{sql}"
        );
    }
}

/// A set written with a member twice is refused where the walk meets it, in
/// the order written, so an earlier written set wins over it and over the
/// set that repeats an equal value (measured 2026-12-15).
#[test]
fn a_set_written_with_a_member_twice_is_met_in_the_order_written() {
    let refused = |list: &str, path: &str| {
        Err(format!(
            "One or more parameter values were invalid: Input collection [{list}] \
             contains duplicates! under {path}"
        ))
    };
    let key = "pk = 'h' AND sk = 's'";
    for (sql, path) in [
        (
            "UPDATE \"tbl\" SET v = {'z': <<1.0, 1>>, 'a': <<2, 2>>} WHERE pk = 'h'",
            "root.z",
        ),
        (
            "INSERT INTO \"tbl\" VALUE {'pk':'a','m':{'z': <<1.0, 1>>, 'a': <<2, 2>>}}",
            "root.z",
        ),
        (
            "UPDATE \"tbl\" SET v = <<1.0, 1>>, w = <<2, 2>> WHERE pk = 'h'",
            "root",
        ),
        (
            "INSERT INTO \"tbl\" VALUE {'pk':'a','v':<<1.0, 1>>,'w':<<2, 2>>}",
            "root",
        ),
    ] {
        assert_eq!(parsed_then_written(sql), refused("1.0, 1", path), "{sql}");
    }
    let sql = format!(
        "UPDATE \"tbl\" SET a = 1 WHERE {key} AND m = {{'k': <<1.0, 1>>, 'j': <<1, 1.0>>}}"
    );
    assert_eq!(condition_values(&sql), refused("1.0, 1", "root.k"), "{sql}");
    let sql = format!(
        "UPDATE \"tbl\" SET a = <<5, 5>> WHERE {key} AND m = {{'z': <<1.0, 1>>, 'a': <<2, 2>>}}"
    );
    assert_eq!(
        condition_values(&sql).and_then(|()| parsed_then_written(&sql)),
        refused("1.0, 1", "root.z"),
        "{sql}"
    );
    let sql = "UPDATE \"tbl\" SET v = {'z': <<'x', 'x'>>, 'a': <<'y', 'y'>>} WHERE pk = 'h'";
    assert_eq!(
        parsed_then_written(sql),
        Err(
            "One or more parameter values were invalid: Input collection [x, x] \
             contains duplicates."
                .to_owned()
        )
    );
}

/// Two maps at one path with the same names are each read in their own
/// written order (measured by the reviewer on PR #2235, 2026-12-17).
#[test]
fn two_maps_with_the_same_names_at_one_path_are_each_met_in_their_written_order() {
    let refused = |list: &str, path: &str| {
        Err(format!(
            "One or more parameter values were invalid: Input collection [{list}] \
             contains duplicates! under {path}"
        ))
    };
    let key = "pk = 'h' AND sk = 's'";
    let maps = "{'z': 1, 'a': 2}, w = {'a': <<3, 3.0>>, 'z': <<4, 4.0>>}";
    let sql = format!("UPDATE \"tbl\" SET v = {maps} WHERE {key}");
    assert_eq!(written(&sql), refused("3, 3.0", "root.a"), "{sql}");
    let sql = format!(
        "UPDATE \"tbl\" SET a = 1 WHERE {key} AND m = {{'z': 1, 'a': 2}} \
         AND n = {{'a': <<3, 3.0>>, 'z': <<4, 4.0>>}}"
    );
    assert_eq!(condition_values(&sql), refused("3, 3.0", "root.a"), "{sql}");
    let sql = "INSERT INTO \"tbl\" VALUE {'pk': 'a', 'v': {'z': 1, 'a': 2}, \
               'w': {'a': <<3, 3.0>>, 'z': <<4, 4.0>>}}";
    assert_eq!(written(sql), refused("3, 3.0", "root.a"), "{sql}");
}

/// A set without a repeat is not refused for a repeating set at another
/// path that has the same members (an answer of this head, not measured on
/// the service).
#[test]
fn a_set_is_refused_for_its_own_repeat_not_for_one_at_another_path() {
    let sql = "UPDATE \"tbl\" SET v = {'a': <<1, 2>>, 'b': <<1, 1.0, 2>>} WHERE pk = 'h'";
    assert_eq!(
        written(sql),
        Err(
            "One or more parameter values were invalid: Input collection [1, 1.0, 2] \
             contains duplicates! under root.b"
                .to_owned()
        )
    );
}

/// The checks the walk makes on an earlier written member come ahead of a
/// later set that repeats a value (measured 2026-12-15).
#[test]
fn a_member_written_ahead_of_a_repeating_set_is_checked_first() {
    for (value, refusal) in [
        (
            "{'z': <<1.0, 1, 1e200>>, 'a': <<2, 2.0>>}",
            "Number overflow. Attempting to store a number with magnitude larger than \
             supported range under root.z",
        ),
        ("{'b': <<>>, 'z': <<1.0, 1>>, 'a': <<1, 1.0>>}", EMPTY_BAG),
    ] {
        let sql = format!("UPDATE \"tbl\" SET v = {value} WHERE pk = 'h'");
        let refused = written(&sql).expect_err("the statement is refused");
        assert!(
            refused.contains(refusal.split(" under ").next().unwrap()),
            "{sql}: {refused}"
        );
        assert!(!refused.contains("duplicates"), "{sql}: {refused}");
    }
}

/// The refused set lists its own members in the order written: the WHERE
/// condition's sets are checked ahead of the SET values', and an earlier set
/// in the text with the same members in another order is not the one refused
/// (measured 2026-12-08).
#[test]
fn a_refused_set_lists_its_own_order_not_that_of_an_earlier_set() {
    let key = "pk = 'h' AND sk = 's'";
    for (tail, list) in [
        (
            format!("SET a = <<1.0, 1>> WHERE {key} AND b = <<1, 1.0>>"),
            "1, 1.0",
        ),
        (
            format!("SET v = <<1.50, 1.5>> WHERE {key} AND w = <<1.5, 1.50>>"),
            "1.5, 1.50",
        ),
        (
            format!("SET a = <<2, 1.0, 1>> WHERE {key} AND v IN [<<1, 1.0, 2>>]"),
            "1, 1.0, 2",
        ),
        (
            format!("SET a = <<1, 1.0>> WHERE {key} AND b = <<1.0, 1>>"),
            "1.0, 1",
        ),
        (
            format!("SET a = 1 WHERE {key} AND v = <<1.50, 1.5>>"),
            "1.50, 1.5",
        ),
    ] {
        let sql = format!("UPDATE \"tbl\" {tail}");
        assert_eq!(
            condition_values(&sql).and_then(|()| written(&sql)),
            Err(format!(
                "One or more parameter values were invalid: Input collection [{list}] \
                 contains duplicates! under root"
            )),
            "{sql}"
        );
    }
}

/// A sign, parentheses and a `+` are not members of the set they are in.
#[test]
fn a_refused_set_lists_its_members_as_the_parser_reads_them() {
    for (set, list) in [
        ("SET a = <<- -1.0, 1>>", "1.0, 1"),
        ("SET a = <<(1.0), 1>>", "1.0, 1"),
        ("SET a = <<+1.0, 1>>", "1.0, 1"),
        ("SET a = <<-(5)>>, b = <<1.0, 1>>", "1.0, 1"),
        ("SET a = <<-(1.0), -1>>", "-1.0, -1"),
        ("SET a = <<-+1.0, -1>>", "-1.0, -1"),
    ] {
        let sql = format!("UPDATE \"tbl\" {set} WHERE pk = 'h'");
        assert_eq!(
            written(&sql),
            Err(format!(
                "One or more parameter values were invalid: Input collection [{list}] \
                 contains duplicates! under root"
            )),
            "{sql}"
        );
    }
}

#[test]
fn a_number_is_listed_as_the_decimal_it_reads_as() {
    for (text, decimal) in [
        ("1", "1"),
        ("1.0", "1.0"),
        ("1.50", "1.50"),
        ("100", "100"),
        ("1e2", "1E+2"),
        ("1E2", "1E+2"),
        ("12e3", "1.2E+4"),
        ("1.0e1", "10"),
        ("0.001", "0.001"),
        ("1e-3", "0.001"),
        ("0.0000001", "1E-7"),
        ("1e-7", "1E-7"),
        ("007", "7"),
        ("-1e2", "-1E+2"),
        ("-100", "-100"),
        ("0", "0"),
        ("0.0", "0.0"),
        (".5", "0.5"),
        ("5.", "5"),
        ("+1", "1"),
    ] {
        assert_eq!(decimal_text(text), decimal, "{text}");
    }
}

#[test]
fn the_set_tokens_list_the_assignments_and_the_calls() {
    let tokens = SetTokens::read(
        "UPDATE \"t\" SET a = upper(m), ss = set_add(ss, <<'b'>>) REMOVE r SET b = \
         coalesce(m, 1) WHERE pk = size(x)",
    );
    assert_eq!(tokens.members, vec![false, true, false]);
    let calls: Vec<(&str, &str, &str)> = tokens
        .calls
        .iter()
        .map(|c| (c.name.as_str(), c.at.as_str(), c.paren_at.as_str()))
        .collect();
    assert_eq!(
        calls,
        vec![
            ("upper", "1:20:5", "1:25:1"),
            ("coalesce", "1:73:8", "1:81:1")
        ]
    );
}

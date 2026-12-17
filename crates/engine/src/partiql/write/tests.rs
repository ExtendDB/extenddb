// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the write executor.

use super::*;
use extenddb_core::types::{AttributeDefinition, KeySchemaElement, KeyType};

/// A pk(N)/sk(S) table.
fn number_string_table() -> TableKeyInfo {
    let key = |name: &str, key_type| KeySchemaElement {
        attribute_name: name.to_owned(),
        key_type,
    };
    let definition = |name: &str, attribute_type| AttributeDefinition {
        attribute_name: name.to_owned(),
        attribute_type,
    };
    TableKeyInfo {
        table_name: "t".to_owned(),
        key_schema: vec![key("pk", KeyType::Hash), key("sk", KeyType::Range)],
        attribute_definitions: vec![
            definition("pk", ScalarAttributeType::N),
            definition("sk", ScalarAttributeType::S),
        ],
        ..TableKeyInfo::default()
    }
}

fn key_type_answer(key: &Value) -> Option<String> {
    common::check_key_types(key.as_object().unwrap(), &number_string_table())
        .err()
        .map(|e| e.message().to_owned())
}

fn overlap_answer(sql: &str) -> Option<String> {
    match extenddb_core::partiql::parse(sql).unwrap() {
        Statement::Update(update) => check_overlapping_paths(&update, true).err(),
        other => panic!("expected an UPDATE, got {other:?}"),
    }
}

#[test]
fn arithmetic_on_a_string_within_the_operator_count_is_translated_on_a_request_thread() {
    // A literal, or a `?` bound to a value, that is not a number leaves the
    // operator count unreported (see the parser's `walk`), so the statement
    // reaches the translation past the count. The first two hold 479
    // operators: 300 nested calls, the `+` and 178 nested calls, which the
    // length limit holds. The third is the deepest the parser lets through:
    // 300 nested calls, each the left operand of a `+ 1`, round the string.
    // In the next two the innermost of those calls is a `list_append` whose
    // first operand is the deepest literal the parser lets through, or a `?`
    // bound to a value as deep as a request may give. The next two hold the
    // string in 300 groups, each the left operand of a `+ 1` or the right
    // operand of a `1 +`. The last puts an operator in a SET value before the
    // `?` 32 deep: the parser bounds the operators of the value that holds
    // the string on their own, and the translation of that value starts at
    // its root. The translation refuses the string at its operator, on a
    // thread with the 2 MiB stack of a server worker thread.
    let calls = |n: usize| format!("{}1{}", "if_not_exists(a,".repeat(n), ")".repeat(n));
    let beside = |string: &str| {
        format!(
            "UPDATE \"tbl\" SET x = {}, y = {string} + a, z = {} WHERE pk = 'p'",
            calls(300),
            calls(178)
        )
    };
    let update = |value: &str| format!("UPDATE \"tbl\" SET y = {value} WHERE pk = 'p'");
    let calls_before = |n: usize, inner: &str| {
        let value = (0..n).fold(inner.to_owned(), |v, _| {
            format!("if_not_exists(b, {v}) + 1")
        });
        update(&value)
    };
    let in_last_call = |list: &str| calls_before(299, &format!("list_append({list}, 'x' + 1) + 1"));
    // A list and a map in turn, 32 deep, a list outermost. The literal ends in
    // an empty map, and the value in a string.
    let literal = (0..31).rev().fold("{}".to_owned(), |inner, depth: usize| {
        if depth.is_multiple_of(2) {
            format!("[{inner}]")
        } else {
            format!("{{'a': {inner}}}")
        }
    });
    let value = (0..32)
        .rev()
        .fold(AttributeValue::S("x".to_owned()), |inner, depth: usize| {
            if depth.is_multiple_of(2) {
                AttributeValue::L(vec![inner])
            } else {
                AttributeValue::M([("a".to_owned(), inner)].into())
            }
        });
    let deepest = calls_before(300, "'x' + 1");
    let groups = format!("{}'x'{} + 1", "(".repeat(300), " + 1)".repeat(300));
    let right = format!("{}'x' + 1{}", "1 + (".repeat(300), ")".repeat(300));
    for (form, sql, params) in [
        ("a literal", beside("'x'"), Vec::new()),
        (
            "a `?`",
            beside("?"),
            vec![AttributeValue::S("x".to_owned())],
        ),
        ("calls before a `+ 1`", deepest, Vec::new()),
        ("a literal 32 deep", in_last_call(&literal), Vec::new()),
        ("a `?` 32 deep", in_last_call("?"), vec![value.clone()]),
        ("groups before a `+ 1`", update(&groups), Vec::new()),
        ("groups after a `1 +`", update(&right), Vec::new()),
        (
            "a `?` 32 deep after an operator",
            in_last_call("?").replace(" SET y", " SET x = a + 1, y"),
            vec![value],
        ),
    ] {
        assert!(sql.len() <= extenddb_core::partiql::parser::MAX_STATEMENT_LENGTH);
        let answer = std::thread::Builder::new()
            .stack_size(2 << 20)
            .spawn(move || {
                let statement =
                    extenddb_core::partiql::parser::parse_for_execute_statement(&sql, &params)
                        .unwrap();
                crate::partiql::check_statement(&statement, &params, &sql).unwrap();
                let Statement::Update(update) = &statement else {
                    panic!("expected an UPDATE");
                };
                let mut builder = ExprBuilder::default();
                update
                    .sets
                    .iter()
                    .try_for_each(|action| builder.operand(&action.value, &params).map(drop))
                    .map_err(|e| e.message().to_owned())
            })
            .unwrap()
            .join()
            .unwrap();
        assert_eq!(
            answer,
            Err(
                "Incorrect operand type for operator or function; operator or function: +, \
                 operand type: S"
                    .to_owned()
            ),
            "{form}"
        );
    }
}

#[test]
fn a_deep_write_condition_is_written_for_the_classic_parser() {
    let condition_of = |sql: &str| match extenddb_core::partiql::parse(sql).unwrap() {
        Statement::Update(update) => update.where_clause.unwrap(),
        other => panic!("expected an UPDATE, got {other:?}"),
    };
    // 99 levels of NOT and AND hold 298 operators, within the service's
    // 300; written as nested as the statement, the text passed the
    // classic parser's 150 levels.
    let deep = "NOT (a = 1 AND ".repeat(99) + "a = 1" + &")".repeat(99);
    let condition = condition_of(&format!("UPDATE \"t\" SET q = 1 WHERE {deep}"));
    let text = std::thread::Builder::new()
        .stack_size(128 << 10)
        .spawn(move || ExprBuilder::default().condition(&condition, &[]).unwrap())
        .unwrap()
        .join()
        .unwrap();
    let wrapped = format!("attribute_exists(#pk) AND ({text})");
    let limits = extenddb_core::limits::LimitsConfig::default();
    assert!(crate::expression_helpers::parse_condition_expr_with(&wrapped, &limits, true).is_ok());
    // An OR at the top is left for the caller to put in parentheses.
    let or = condition_of("UPDATE \"t\" SET q = 1 WHERE a = 1 OR NOT (b = 1 OR c = 2)");
    assert_eq!(
        ExprBuilder::default().condition(&or, &[]).unwrap(),
        "#n0 = :v0 OR NOT #n1 = :v1 AND NOT #n2 = :v2"
    );
}

/// The classic tokenizer refuses a name that starts with `_` written in an
/// expression. A `PartiQL` statement keeps its answer: its names reach the
/// classic parser as `#name` placeholders.
#[test]
fn a_partiql_name_that_starts_with_an_underscore_is_written_as_a_placeholder() {
    let sql = "UPDATE \"t\" SET q = 1 WHERE _x = 1 AND a._b = 2";
    let condition = match extenddb_core::partiql::parse(sql).unwrap() {
        Statement::Update(update) => update.where_clause.unwrap(),
        other => panic!("expected an UPDATE, got {other:?}"),
    };
    let text = ExprBuilder::default().condition(&condition, &[]).unwrap();
    assert!(!text.contains('_'), "{text}");
    let limits = extenddb_core::limits::LimitsConfig::default();
    assert!(crate::expression_helpers::parse_condition_expr_with(&text, &limits, true).is_ok());
}

#[test]
fn update_paths_that_overlap_are_refused_naming_the_later_one_first() {
    for (assignments, one, two) in [
        ("SET q = 1, q = 2", "[q]", "[q]"),
        ("SET q = 1 REMOVE q", "[q]", "[q]"),
        ("SET m = {'a': 1}, m.a = 2", "[m, a]", "[m]"),
        (
            "SET ss = set_add(ss, <<'b'>>), ss = set_add(ss, <<'c'>>)",
            "[ss]",
            "[ss]",
        ),
        (
            "SET ss = 'plain', ss = set_add(ss, <<'b'>>)",
            "[ss]",
            "[ss]",
        ),
        ("SET ss = set_delete(ss, <<'a'>>) REMOVE ss", "[ss]", "[ss]"),
    ] {
        let sql = format!("UPDATE \"t\" {assignments} WHERE pk = 'a'");
        assert_eq!(
            overlap_answer(&sql),
            Some(format!(
                "Two document paths overlap with each other; must remove or rewrite one \
                 of these paths; path one: {one}, path two: {two}"
            )),
            "{sql}"
        );
    }
    assert!(overlap_answer("UPDATE \"t\" SET l[0] = 1, l = [2] WHERE pk = 'a'").is_some());
}

#[test]
fn update_paths_that_name_one_element_two_ways_conflict() {
    for (assignments, one, two) in [
        ("SET a.b = 1, a[0] = 2", "[a, [0]]", "[a, b]"),
        ("SET a[0] = 2, a.b = 1", "[a, b]", "[a, [0]]"),
        ("SET m.x.b = 1 REMOVE m.x[3]", "[m, x, [3]]", "[m, x, b]"),
        ("SET a[1].b = 1, a.c = 2", "[a, c]", "[a, [1], b]"),
    ] {
        let sql = format!("UPDATE \"t\" {assignments} WHERE pk = 'a'");
        assert_eq!(
            overlap_answer(&sql),
            Some(format!(
                "Two document paths conflict with each other; must remove or rewrite one \
                 of these paths; path one: {one}, path two: {two}"
            )),
            "{sql}"
        );
    }
    // Paths that part at two members, or at two elements, do not.
    assert_eq!(
        overlap_answer("UPDATE \"t\" SET a.b = 1, a.c[0] = 2 WHERE pk = 'a'"),
        None
    );
    assert_eq!(
        overlap_answer("UPDATE \"t\" SET a[0].b = 1, a[1] = 2 WHERE pk = 'a'"),
        None
    );
}

#[test]
fn update_paths_that_do_not_overlap_pass() {
    for assignments in [
        "SET m.a = 1, m.b = 2",
        "SET l[0] = 1, l[1] = 2",
        "SET a = 1 REMOVE b",
        "SET ab = 1, a = 2",
        "SET ss = set_add(ss, <<'b'>>), ns = set_delete(ns, <<1>>)",
    ] {
        let sql = format!("UPDATE \"t\" {assignments} WHERE pk = 'a'");
        assert_eq!(overlap_answer(&sql), None, "{sql}");
    }
}

#[test]
fn a_write_key_of_the_wrong_type_names_the_sort_key_first() {
    let message = |name: &str| {
        Some(format!(
            "Key attribute's data type should match its data type in table's schema: Key {name}"
        ))
    };
    assert_eq!(
        key_type_answer(&json!({"pk": {"N": "1"}, "sk": {"S": "a"}})),
        None
    );
    assert_eq!(
        key_type_answer(&json!({"pk": {"S": "a"}, "sk": {"S": "a"}})),
        message("pk")
    );
    assert_eq!(
        key_type_answer(&json!({"pk": {"N": "1"}, "sk": {"N": "1"}})),
        message("sk")
    );
    assert_eq!(
        key_type_answer(&json!({"sk": {"N": "1"}, "pk": {"S": "a"}})),
        message("sk")
    );
    assert_eq!(
        key_type_answer(&json!({"pk": {"S": "a"}, "sk": {"N": "1"}})),
        message("sk")
    );
}

/// The key and residual count a write's WHERE gives on the pk/sk table,
/// or its refusal.
fn write_key_answer(condition: &str) -> Result<(Value, usize), String> {
    let sql = format!("DELETE FROM \"t\" WHERE {condition}");
    let Statement::Delete(delete) = extenddb_core::partiql::parse(&sql).unwrap() else {
        panic!("expected a DELETE");
    };
    split_key_where(&delete.where_clause, "pk", Some("sk"), &[])
        .map(|(key, residual)| (Value::Object(key), residual.len()))
        .map_err(|e| e.message().to_owned())
}

#[test]
fn a_write_key_equality_may_have_the_value_on_either_side() {
    let key = json!({"pk": {"N": "1"}, "sk": {"S": "x"}});
    for (condition, residual) in [
        ("pk = 1 AND sk = 'x'", 0),
        ("1 = pk AND 'x' = sk", 0),
        ("pk = 1 AND pk = 1 AND sk = 'x'", 0),
        ("pk = 1 AND sk = 'x' AND 'x' = sk", 0),
        ("pk = 1 AND sk = 'x' AND sk <> 'y'", 1),
        ("pk = 1 AND sk = 'x' AND sk = a", 1),
    ] {
        assert_eq!(
            write_key_answer(condition),
            Ok((key.clone(), residual)),
            "{condition}"
        );
    }
}

#[test]
fn a_write_key_equal_to_itself_is_refused_before_the_key_rule() {
    // The parse refuses a repeated first operand in a DELETE and in an
    // UPDATE, so the key equality refusal is never reached.
    for sql in [
        "DELETE FROM \"t\" WHERE pk = pk",
        "UPDATE \"t\" SET x = 1 WHERE pk = 'a' AND a = a",
    ] {
        let message = extenddb_core::partiql::parse(sql).unwrap_err().message;
        assert!(
            message.starts_with("The first operand must be distinct"),
            "{sql}: {message}"
        );
    }
}

#[test]
fn a_write_key_with_two_values_is_refused_naming_the_key() {
    let multiple = |name: &str| {
        Err(format!(
            "Multiple conditions on same key {name}. Only single item Update/Insert/Delete \
             are supported"
        ))
    };
    assert_eq!(
        write_key_answer("pk = 'a' AND 1 = pk AND sk = 'x'"),
        multiple("pk")
    );
    assert_eq!(
        write_key_answer("pk = 'a' AND sk = 'x' AND sk = 'y'"),
        multiple("sk")
    );
    assert_eq!(
        write_key_answer("pk = 'a' AND sk > 'x'"),
        Err("Where clause does not contain a mandatory equality on all key attributes".to_owned())
    );
}

/// The condition a token retry compares an `UPDATE` statement's `WHERE` by:
/// the key equality left out, the chain nested from the left as the
/// statement nests it, `NOT` and `IS NOT MISSING` as written.
#[test]
fn a_where_is_compared_without_its_key_and_as_written() {
    // The compared form of `WHERE <where_text>`, and the attribute that each
    // of its name placeholders names.
    let compared_where = |where_text: &str| {
        let sql = format!("UPDATE \"t\" SET c = 'z' WHERE {where_text}");
        let Statement::Update(update) = extenddb_core::partiql::parse(&sql).unwrap() else {
            panic!("an UPDATE");
        };
        let where_clause = update.where_clause.as_ref().unwrap();
        let common::WhereKey::Pinned { residual, .. } =
            common::where_key(where_clause, "pk", None, &[])
        else {
            panic!("a pinned key");
        };
        let mut builder = ExprBuilder::default();
        let compared = builder
            .compared(where_clause, Some(&residual), &[])
            .unwrap();
        (compared, Value::Object(builder.names))
    };
    let compared = |condition: &str| compared_where(&format!("pk = 'k' AND {condition}")).0;
    for (condition, want) in [
        (
            "a = 'x' AND b = 'y' AND n = 5",
            "((#n0 = :v0 AND #n1 = :v1) AND #n2 = :v2)",
        ),
        (
            "a = 'x' AND (b = 'y' AND n = 5)",
            "(#n0 = :v0 AND (#n1 = :v1 AND #n2 = :v2))",
        ),
        (
            "(a = 'x' OR b = 'q' OR n = 1)",
            "((#n0 = :v0 OR #n1 = :v1) OR #n2 = :v2)",
        ),
        ("a IS NOT MISSING", "NOT attribute_not_exists(#n0)"),
        ("NOT a IS MISSING", "NOT attribute_not_exists(#n0)"),
        ("NOT zz IS NOT MISSING", "NOT NOT attribute_not_exists(#n0)"),
        ("NOT (a = 'x' AND b = 'y')", "NOT (#n0 = :v0 AND #n1 = :v1)"),
        (
            "(a = 'x') = TRUE",
            "(:equal_true = :equal_true AND #n0 = :v0)",
        ),
        (
            "(a = 'q') <> false",
            "(:not_equal_false = :not_equal_false AND #n0 = :v0)",
        ),
        (
            "(a = 'x') = TRUE = FALSE",
            "(:equal_false = :equal_false AND :equal_true = :equal_true AND #n0 = :v0)",
        ),
    ] {
        assert_eq!(compared(condition).as_deref(), Some(want), "{condition}");
    }
    // The key equality between other terms is left out, and not the first
    // term in its place.
    let (text, names) = compared_where("a = 'x' AND pk = 'k' AND b = 'y' AND n = 5");
    assert_eq!(
        text.as_deref(),
        Some("((#n0 = :v0 AND #n1 = :v1) AND #n2 = :v2)")
    );
    assert_eq!(
        names,
        serde_json::json!({"#n0": "a", "#n1": "b", "#n2": "n"})
    );
    assert_eq!(compared_where("pk = 'k'").0, None);
}

#[test]
fn an_update_path_of_more_than_32_levels_is_refused_naming_its_levels() {
    let path =
        |levels: usize| (1..levels).fold("a".to_owned(), |path, step| format!("{path}.b{step}"));
    let answer = |clauses: &str| overlap_answer(&format!("UPDATE \"t\" {clauses} WHERE pk = 'a'"));
    let too_deep = |levels: usize| {
        Some(format!(
            "The document path has too many nesting levels; nesting levels: {levels}"
        ))
    };
    let overlap = |message: Option<String>| {
        message.is_some_and(|message| message.starts_with("Two document paths overlap"))
    };
    assert_eq!(answer(&format!("SET {} = 1", path(32))), None);
    assert_eq!(answer(&format!("REMOVE {}", path(32))), None);
    assert_eq!(answer(&format!("SET {} = 1", path(33))), too_deep(33));
    assert_eq!(answer(&format!("REMOVE {}", path(41))), too_deep(41));
    // An index step is a level too.
    assert_eq!(answer(&format!("SET {}[0][1] = 1", path(31))), too_deep(33));
    assert_eq!(answer(&format!("SET {}[0] = 1", path(31))), None);
    // A path in a SET value counts, and so does one in the WHERE.
    assert_eq!(answer(&format!("SET z = {}", path(33))), too_deep(33));
    assert_eq!(
        overlap_answer(&format!(
            "UPDATE \"t\" SET z = 1 WHERE pk = 'a' AND {} = 1",
            path(33)
        )),
        too_deep(33)
    );
    // The targets are taken in the order they are written, not SET, then
    // set_add, then REMOVE.
    assert_eq!(
        answer(&format!("REMOVE {} SET z{} = 1", path(35), &path(33)[1..])),
        too_deep(35)
    );
    assert_eq!(
        answer(&format!("SET z{} = 1 REMOVE {}", &path(33)[1..], path(35))),
        too_deep(33)
    );
    assert_eq!(
        answer(&format!("REMOVE {} SET q = 1, q = 2", path(33))),
        too_deep(33)
    );
    assert!(overlap(answer(&format!(
        "REMOVE q SET q = 1 SET {} = 1",
        path(33)
    ))));
    assert!(overlap(answer(&format!(
        "SET q = 1, q = 2, {} = 1",
        path(34)
    ))));
    assert_eq!(
        answer(&format!("SET q = 1, {} = 1, q = 2", path(34))),
        too_deep(34)
    );
}

#[test]
fn a_quoted_name_and_an_index_step_are_levels() {
    let quoted = |levels: usize| {
        (1..levels).fold("\"a\"".to_owned(), |path, step| {
            format!("{path}.\"b{step}\"")
        })
    };
    let answer = |clauses: &str| overlap_answer(&format!("UPDATE \"t\" {clauses} WHERE pk = 'a'"));
    let too_deep = |levels: usize| {
        Some(format!(
            "The document path has too many nesting levels; nesting levels: {levels}"
        ))
    };
    assert_eq!(answer(&format!("SET {} = 1", quoted(32))), None);
    assert_eq!(answer(&format!("SET {} = 1", quoted(33))), too_deep(33));
    assert_eq!(answer(&format!("REMOVE {}", quoted(34))), too_deep(34));
    assert_eq!(answer(&format!("SET {}[0] = 1", quoted(33))), too_deep(34));
    assert_eq!(answer(&format!("SET z = {}", quoted(33))), too_deep(33));
}

#[test]
fn a_statement_short_of_parameters_gets_the_count_refusal_before_the_levels() {
    let deep = (1..33).fold("a".to_owned(), |path, step| format!("{path}.b{step}"));
    let sql = format!("UPDATE \"t\" SET {deep} = ? WHERE pk = 'a'");
    let Statement::Update(update) = extenddb_core::partiql::parse(&sql).unwrap() else {
        panic!("expected an UPDATE");
    };
    assert_eq!(check_overlapping_paths(&update, false), Ok(()));
    assert!(check_overlapping_paths(&update, true).is_err());
}

#[test]
fn a_wide_update_is_checked_without_comparing_each_prefix_again() {
    // 2,600 paths: comparing every prefix of the list with itself made the
    // check cubic (28 s in a debug build); each path is now compared once
    // with the paths ahead of it. The bound leaves room for a slow debug build.
    let targets: Vec<String> = (0..2600).map(|i| format!("x{i:04}=1")).collect();
    let sql = format!("UPDATE \"t\" SET {} WHERE pk = 'a'", targets.join(","));
    let Statement::Update(update) = extenddb_core::partiql::parse(&sql).unwrap() else {
        panic!("expected an UPDATE");
    };
    let started = std::time::Instant::now();
    assert_eq!(check_overlapping_paths(&update, true), Ok(()));
    assert!(
        started.elapsed() < std::time::Duration::from_secs(5),
        "took {:?}",
        started.elapsed()
    );
}

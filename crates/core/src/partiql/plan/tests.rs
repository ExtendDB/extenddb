// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the reading of a WHERE clause.

use std::time::Duration;

use super::*;
use crate::expression::test_timeout::within;
use crate::partiql::ast::Statement;
use crate::partiql::parse;

fn where_of(sql: &str) -> WhereExpr {
    match parse(sql).unwrap() {
        Statement::Select(s) => s.where_clause.unwrap(),
        _ => panic!("not a select"),
    }
}

const KEYS: KeyNames<'static> = KeyNames {
    partition: "pk",
    sort: Some("sk"),
    table: None,
    global: false,
};

const HASH_ONLY: KeyNames<'static> = KeyNames {
    partition: "pk",
    sort: None,
    table: None,
    global: false,
};

/// A global index on gk and gs of the pk/sk table.
const GLOBAL: KeyNames<'static> = KeyNames {
    partition: "gk",
    sort: Some("gs"),
    table: Some(("pk", Some("sk"))),
    global: true,
};

/// A global index on pk and gs of the pk/sk table.
const PK_GLOBAL: KeyNames<'static> = KeyNames {
    partition: "pk",
    sort: Some("gs"),
    table: Some(("pk", Some("sk"))),
    global: true,
};

/// A local index on pk and lsk of the pk/sk table.
const LOCAL: KeyNames<'static> = KeyNames {
    partition: "pk",
    sort: Some("lsk"),
    table: Some(("pk", Some("sk"))),
    global: false,
};

fn literal(op: &Operand) -> Option<AttributeValue> {
    match op {
        Operand::Literal(v) => Some(v.clone()),
        _ => None,
    }
}

fn select(condition: &str) -> String {
    format!("SELECT * FROM \"t\" WHERE {condition}")
}

/// The reads of a WHERE as (partition, sort condition kind, filter
/// length) and whether every disjunct reads by key.
fn reading(condition: &str, keys: KeyNames<'_>) -> (Vec<String>, bool) {
    let w = where_of(&select(condition));
    let analysis = WhereAnalysis::new(&w, keys, &literal);
    let reads = analysis
        .reads()
        .iter()
        .map(|read| {
            let value = |op: &Operand| match literal(op) {
                Some(AttributeValue::S(s)) => s,
                Some(AttributeValue::N(n)) => n,
                other => format!("{other:?}"),
            };
            let sort = match &read.sort {
                None => String::new(),
                Some(SortCondition::Compare(op, v)) => format!(" sk {op:?} {}", value(v)),
                Some(SortCondition::Between(l, h)) => {
                    format!(" sk between {} {}", value(l), value(h))
                }
                Some(SortCondition::BeginsWith(p)) => format!(" sk begins {}", value(p)),
            };
            format!("{}{sort} +{}", value(read.partition), read.filter.len())
        })
        .collect();
    (reads, analysis.is_keyed())
}

#[test]
fn a_disjunct_reads_by_key_with_one_partition_equality() {
    assert_eq!(reading("pk = 'a'", KEYS), (vec!["a +0".to_owned()], true));
    assert_eq!(
        reading("pk = 'a' AND pk = 'a' AND x = 1", KEYS),
        (vec!["a +1".to_owned()], true)
    );
    assert_eq!(
        reading("'a' = pk", HASH_ONLY),
        (vec!["a +0".to_owned()], true)
    );
    for condition in [
        "pk = 'a' AND pk = 'b'",
        "pk = 'a' AND pk = 1",
        "pk = 1 AND pk > 'a'",
        "pk = 1 AND NOT pk = 'a'",
        "pk = 'a' AND pk <> 1",
        "pk = 'a' AND size(pk) = 1",
        "pk = 'a' AND attribute_exists(pk)",
        "pk > 'a'",
        "begins_with(pk, 'a')",
        "pk BETWEEN 'a' AND 'b'",
        "sk = 1",
        "x = 1",
        "NOT (pk = 1 AND sk = 1)",
        "pk = a",
        // The partition key compared with another attribute by an operator
        // other than `=` is a predicate on the key.
        "pk = 'a' AND pk < a",
        "pk = 'a' AND pk <> a",
        "pk = 'a' AND pk < sk",
        "pk = 'a' AND pk >= a.b",
        "pk = 'a' AND pk BETWEEN a AND 'z'",
        "pk = 'a' AND pk BETWEEN 'a' AND b",
        "pk = 'a' AND begins_with(pk, a)",
    ] {
        assert_eq!(reading(condition, KEYS), (vec![], false), "{condition}");
    }
}

#[test]
fn the_sort_key_holds_one_key_condition_or_nothing() {
    for (condition, read) in [
        ("pk = 'a' AND sk = 'x'", "a sk Eq x +0"),
        ("pk = 'a' AND sk > 'x'", "a sk Gt x +0"),
        ("pk = 'a' AND 'x' < sk", "a sk Gt x +0"),
        ("pk = 'a' AND 'x' >= sk", "a sk Le x +0"),
        ("pk = 'a' AND sk BETWEEN 'x' AND 'y'", "a sk between x y +0"),
        ("pk = 'a' AND begins_with(sk, 'x')", "a sk begins x +0"),
        ("pk = 'a' AND sk = 'x' AND 'x' = sk", "a sk Eq x +0"),
        ("1 = sk AND 'a' = pk", "a sk Eq 1 +0"),
        // A key compared with a path, or a path into a key, is a filter.
        ("pk = 'a' AND sk = 1 AND sk = a", "a sk Eq 1 +1"),
        ("pk = 'a' AND sk.x = 1", "a +1"),
        // So is a key compared with a path by an operator of a key condition
        // or with a function, and another attribute compared with a key.
        ("pk = 'a' AND sk > a", "a +1"),
        ("pk = 'a' AND sk > pk", "a +1"),
        ("pk = 'a' AND sk BETWEEN 'a' AND a", "a +1"),
        ("pk = 'a' AND begins_with(sk, a)", "a +1"),
        ("pk = 'a' AND sk <> size(a)", "a +1"),
        ("pk = 'a' AND pk < size(a)", "a +1"),
        ("pk = 'a' AND pk BETWEEN a AND size(b)", "a +1"),
        ("pk = 'a' AND a <> sk", "a +1"),
        ("pk = 'a' AND a > pk", "a +1"),
    ] {
        assert_eq!(
            reading(condition, KEYS),
            (vec![read.to_owned()], true),
            "{condition}"
        );
    }
    for condition in [
        "pk = 'a' AND sk = 'x' AND sk = 1",
        "pk = 'a' AND sk < 1 AND sk > 0",
        "pk = 'a' AND sk > 'a' AND sk = 1",
        "pk = 'a' AND begins_with(sk, 'x') AND sk = 1",
        "pk = 'a' AND begins_with(sk, 'x') AND begins_with(sk, 'y')",
        "pk = 'a' AND sk = 1 AND NOT sk = 'y'",
        "pk = 'a' AND sk = 1 AND contains(sk, 'x')",
        "pk = 'a' AND sk = 1 AND attribute_exists(sk)",
        "pk = 'a' AND sk = 1 AND sk <> 'y'",
        "pk = 'a' AND sk = 1 AND sk IS NOT MISSING",
        "pk = 'a' AND size(sk) = 1",
        "pk = 'a' AND NOT sk IN ['1', '3']",
        "pk = 'a' AND NOT sk BETWEEN 'a' AND 'b'",
        // An IN with a path in its list is one more predicate on the key.
        "pk = 'a' AND sk IN [a]",
        "pk = 'a' AND sk IN ['x', a]",
        "pk = 'a' AND pk IN [a]",
        // So is the sort key compared with another attribute by `<>`.
        "pk = 'a' AND sk <> a",
        "pk = 'a' AND sk <> pk",
        "pk = 'a' AND sk <> a.b",
        "pk = 'a' AND sk <> a[0]",
        // So is contains with the sort key or a value first.
        "pk = 'a' AND contains(sk, a)",
        "pk = 'a' AND contains('x', sk)",
    ] {
        assert_eq!(reading(condition, KEYS), (vec![], false), "{condition}");
    }
}

#[test]
fn a_key_condition_compared_with_a_boolean_is_read_by_key() {
    // The read, and whether it returns nothing: the literal alone decides.
    let reads = |condition: &str, keys: KeyNames<'_>| {
        let w = where_of(&select(condition));
        let analysis = WhereAnalysis::new(&w, keys, &literal);
        let nothing: Vec<bool> = analysis
            .reads()
            .iter()
            .map(KeyRead::returns_nothing)
            .collect();
        (reading(condition, keys), nothing)
    };
    let one = |read: &str| (vec![read.to_owned()], true);
    for (condition, keys, read, nothing) in [
        ("pk = 'a' = false", HASH_ONLY, one("a +0"), vec![true]),
        ("pk = 'a' <> false", HASH_ONLY, one("a +0"), vec![true]),
        ("pk = 'a' <> true", HASH_ONLY, one("a +0"), vec![false]),
        ("pk = 'a' = true", HASH_ONLY, one("a +0"), vec![false]),
        ("'a' = pk = false", KEYS, one("a +0"), vec![true]),
        ("(pk = 'a') = false", KEYS, one("a +0"), vec![true]),
        (
            "pk = 'a' AND sk = 'x' = false",
            KEYS,
            one("a sk Eq x +0"),
            vec![true],
        ),
        (
            "pk = 'a' AND sk > 'x' <> true",
            KEYS,
            one("a sk Gt x +0"),
            vec![false],
        ),
        (
            "(pk = 'a' AND sk = 'x') <> true",
            KEYS,
            one("a sk Eq x +0"),
            vec![false],
        ),
        ("pk = 'a' <> true AND n = 1", KEYS, one("a +1"), vec![false]),
        ("pk = 'a' = false AND n = 1", KEYS, one("a +1"), vec![true]),
        (
            "pk = 'a' = false AND sk = 'x'",
            KEYS,
            one("a sk Eq x +0"),
            vec![true],
        ),
        (
            "pk = 'a' AND pk = 'a' = false",
            KEYS,
            one("a +0"),
            vec![true],
        ),
        (
            "pk = 'a' = false OR pk = 'b'",
            KEYS,
            (vec!["a +0".to_owned(), "b +0".to_owned()], true),
            vec![true, false],
        ),
        (
            "pk = 'a' <> true OR pk = 'b'",
            KEYS,
            (vec!["a +0".to_owned(), "b +0".to_owned()], true),
            vec![false, false],
        ),
    ] {
        assert_eq!(reads(condition, keys), (read, nothing), "{condition}");
    }
    // A condition that is no key condition keeps its meaning: an IN, a NOT,
    // two comparisons with false, a filter, and another partition value.
    for condition in [
        "pk IN ['a'] <> true",
        "pk IN ['a'] = false",
        "NOT pk = 'a'",
        "pk = 'a' = false = false",
        "pk = 'b' AND pk = 'a' = false",
    ] {
        assert_eq!(reading(condition, KEYS), (vec![], false), "{condition}");
    }
    assert_eq!(
        reading("pk = 'a' AND n = 1 <> true", KEYS),
        (vec!["a +1".to_owned()], true)
    );
}

#[test]
fn a_key_condition_compared_with_a_boolean_is_written_by_its_literal() {
    let keyed = |condition: &str| keyed_condition(&where_of(&select(condition)), KEYS);
    let pk_a = where_of(&select("pk = 'a'"));
    // Compared with true: the key condition itself.
    assert_eq!(keyed("pk = 'a' <> true"), pk_a);
    assert_eq!(keyed("pk = 'a' = true"), pk_a);
    // Compared with false: the key condition and its negation, which no item
    // passes.
    let never = WhereExpr::And(
        Box::new(pk_a.clone()),
        Box::new(WhereExpr::Not(Box::new(pk_a.clone()))),
    );
    assert_eq!(keyed("pk = 'a' <> false"), never);
    assert_eq!(
        keyed("pk = 'a' = false OR n = 1"),
        WhereExpr::Or(Box::new(never), Box::new(where_of(&select("n = 1"))))
    );
    // Anything else is left as it is.
    let w = where_of(&select("pk IN ['a'] <> true"));
    assert_eq!(keyed_condition(&w, KEYS), w);
}

#[test]
fn a_not_over_an_and_or_an_or_stays_in_the_filter() {
    for (condition, read) in [
        ("pk = 'a' AND NOT (sk = 'x' AND a = 1)", "a +1"),
        ("pk = 'a' AND NOT (sk = 'x' OR a = 1)", "a +1"),
        ("pk = 'a' AND NOT NOT (sk = 'x' AND a = 1)", "a +1"),
        (
            "pk = 'a' AND sk = 'y' AND NOT (pk = 'b' AND a = 1)",
            "a sk Eq y +1",
        ),
        ("pk = 'a' AND NOT (a = 1 AND b = 2)", "a +1"),
    ] {
        assert_eq!(
            reading(condition, KEYS),
            (vec![read.to_owned()], true),
            "{condition}"
        );
    }
    // A NOT over one condition on a key makes a scan.
    for condition in [
        "pk = 'a' AND NOT (sk = 'x')",
        "pk = 'a' AND NOT NOT sk = 'x'",
    ] {
        assert_eq!(reading(condition, KEYS), (vec![], false), "{condition}");
    }
}

#[test]
fn key_values_are_ordered_by_bytes_or_by_number() {
    let s = |v: &str| AttributeValue::S(v.to_owned());
    let n = |v: &str| AttributeValue::N(v.to_owned());
    let compare_key_values = |a: &AttributeValue, b: &AttributeValue| {
        Bound::from_value(a)?.compare(&Bound::from_value(b)?)
    };
    assert_eq!(compare_key_values(&s("a"), &s("zz")), Some(Ordering::Less));
    assert_eq!(
        compare_key_values(&s("b"), &s("a")),
        Some(Ordering::Greater)
    );
    assert_eq!(
        compare_key_values(&n("10"), &n("9")),
        Some(Ordering::Greater)
    );
    assert_eq!(
        compare_key_values(&n("1.0"), &n("1")),
        Some(Ordering::Equal)
    );
    assert_eq!(
        compare_key_values(
            &AttributeValue::B(vec![0xff]),
            &AttributeValue::B(vec![0x01, 0x02])
        ),
        Some(Ordering::Greater)
    );
    assert_eq!(compare_key_values(&s("1"), &n("1")), None);
}

#[test]
fn disjuncts_are_read_in_order_until_the_first_scan() {
    for (condition, reads, keyed) in [
        ("a = 1 OR pk = 1", vec![], false),
        ("pk = 1 OR a = 1", vec!["1 +0"], false),
        ("pk = 'a' OR a = 1 OR pk = 1", vec!["a +0"], false),
        ("pk = 'a' OR pk = 1 OR a = 1", vec!["a +0", "1 +0"], false),
        ("pk = 'a' AND (pk = 1 OR a = 1)", vec![], false),
        (
            "pk = 'a' AND (a = 1 OR sk = 1)",
            vec!["a +1", "a sk Eq 1 +0"],
            true,
        ),
        ("pk = 'a' AND (sk = 'x' OR a = 1) AND sk = 1", vec![], false),
        (
            "pk IN [1, 'b'] AND sk = 1",
            vec!["1 sk Eq 1 +0", "b sk Eq 1 +0"],
            true,
        ),
        (
            "pk = 'a' AND sk IN ['x', 'y']",
            vec!["a sk Eq x +0", "a sk Eq y +0"],
            true,
        ),
        (
            "(pk = 1 AND sk = 'x') OR (pk = 'b' AND sk = 1)",
            vec!["1 sk Eq x +0", "b sk Eq 1 +0"],
            true,
        ),
        ("pk = 'a' OR sk = 1", vec!["a +0"], false),
        (
            "pk = 'a' AND sk = 'x' OR sk = 1",
            vec!["a sk Eq x +0"],
            false,
        ),
        // A key attribute after another attribute does not split an OR; a key
        // attribute compared with an attribute or a function does.
        ("pk = 'a' AND (b = c OR a = sk)", vec!["a +1"], true),
        ("pk = 'a' AND (a = sk OR b = c)", vec!["a +1"], true),
        (
            "pk = 'a' AND (b = c OR (b = 1 AND a = sk))",
            vec!["a +1"],
            true,
        ),
        ("pk = 'a' AND (b = c OR sk = a)", vec!["a +1", "a +1"], true),
        (
            "pk = 'a' AND (b = c OR size(a) = sk)",
            vec!["a +1", "a +1"],
            true,
        ),
        (
            "pk = 'a' AND (b = c OR contains(size(a), sk))",
            vec!["a +1", "a +1"],
            true,
        ),
        ("pk = 'a' AND (b = c OR sk <> a)", vec!["a +1"], false),
        ("pk = 'a' AND (b = c OR pk < a)", vec!["a +1"], false),
        // So does a key attribute under a NOT, and the OR stays in the filter.
        ("pk = 'a' AND (NOT sk = 'x' OR a = sk)", vec!["a +1"], true),
        // A negated sort key outside a NOT splits it, and makes a scan
        // (measured 2026-12-20: `pk = 'P' AND (sk <> '1' OR x = 0)` runs).
        ("pk = 'a' AND (sk <> 's0' OR x = 0)", vec![], false),
        // An OR with no key attribute on either side is one condition.
        ("pk = 'a' AND (x = 1 OR y = 2)", vec!["a +1"], true),
        // A negated sort key outside an OR kept whole makes its disjunct a
        // scan.
        ("pk = 'P' OR pk = 'P' AND NOT sk = '1'", vec!["P +0"], false),
    ] {
        let reads: Vec<String> = reads.into_iter().map(str::to_owned).collect();
        assert_eq!(reading(condition, KEYS), (reads, keyed), "{condition}");
    }
    // In the first disjunct, a negated sort key makes the statement a scan.
    for condition in [
        "pk = 'P' AND NOT sk = '1' OR pk = 'P' AND sk = '2'",
        "pk = 'P' AND sk <> '1' OR pk = 'P' AND sk = '2'",
        "pk = 'P' AND NOT begins_with(sk, 'x') OR pk = 'P' AND sk = '2'",
        "pk = 'P' AND NOT sk IN ['1', '3'] OR pk = 'P' AND sk = '2'",
        "pk = 'P' AND NOT sk > '5' OR pk = 'P' AND sk = '2'",
        "pk = 'P' AND NOT (sk = '1') OR pk = 'P' AND sk = '2'",
    ] {
        assert_eq!(reading(condition, KEYS), (vec![], false), "{condition}");
    }
}

#[test]
fn the_shared_filter_is_the_conditions_beside_the_keys() {
    let shared = |condition: &str| {
        let w = where_of(&select(condition));
        WhereAnalysis::new(&w, KEYS, &literal)
            .shared_filter()
            .map(|f| f.len())
    };
    assert_eq!(shared("pk IN ['a', 'b'] AND x = 1 AND y = 2"), Some(2));
    assert_eq!(shared("(pk = 'a' AND x = 1) OR pk = 'b'"), Some(0));
    assert_eq!(shared("pk = 'a' AND (x = 1 OR y = 2)"), Some(1));
    assert_eq!(shared("pk = 'a' AND x = 1 OR y = 1"), None);
}

#[test]
fn a_key_against_a_path_or_into_a_key_is_named_in_the_filter() {
    let refusal = |condition: &str, keys: KeyNames<'_>| {
        let w = where_of(&select(condition));
        let analysis = WhereAnalysis::new(&w, keys, &literal);
        let filter = analysis.shared_filter().expect(condition);
        scalar_key_refusal(&filter, keys).or_else(|| filter_key_refusal(&filter, keys))
    };
    let path = |key: &str| {
        Some(format!(
            "Filter Expression can only contain non-primary key attributes: Primary key \
             attribute: {key}"
        ))
    };
    let scalar = |key: &str| {
        Some(format!(
            "Key attributes must be scalars; list random access '[]' and map lookup '.' \
             are not allowed: Key {key}"
        ))
    };
    // Nine ORs `(NOT sk = 's<i>' OR x = <i>)` beside `pk = 'a'`.
    let nine: Vec<String> = (0..9)
        .map(|i| format!("(NOT sk = 's{i}' OR x = {i})"))
        .collect();
    let nine = format!("pk = 'a' AND {}", nine.join(" AND "));
    for (condition, want) in [
        ("pk = 'a' AND sk = a", path("sk")),
        ("pk = 'a' AND a = sk", path("sk")),
        ("pk = 'a' AND sk = 'x' AND sk = a", path("sk")),
        ("pk = 'a' AND a = 'x' AND sk = a", path("sk")),
        ("pk = 'a' AND sk = pk", path("sk")),
        ("pk = 'a' AND pk = a", path("pk")),
        ("pk = 'a' AND sk <> size(a)", path("sk")),
        ("pk = 'a' AND pk BETWEEN a AND size(b)", path("pk")),
        // A key attribute after another attribute, alone or in an OR kept
        // whole; naming both keys, the OR names the sort key.
        ("pk = 'a' AND a <> sk", path("sk")),
        ("pk = 'a' AND a > pk", path("pk")),
        ("pk = 'a' AND (b = c OR a = sk)", path("sk")),
        ("pk = 'a' AND (b = c OR a = pk)", path("pk")),
        ("pk = 'a' AND (a = pk OR a = sk)", path("sk")),
        ("pk = 'a' AND (b = c OR (b = 1 AND a = sk))", path("sk")),
        ("pk = 'a' AND contains(a, sk)", path("sk")),
        ("pk = 'a' AND (b = c OR contains(a, sk))", path("sk")),
        ("pk = 'a' AND contains(a, pk)", path("pk")),
        ("pk = 'a' AND contains(a.b, sk)", path("sk")),
        ("pk = 'a' AND contains(size(a), sk)", path("sk")),
        ("pk = 'a' AND contains(size(a), pk)", path("pk")),
        // Such an OR that reads a path into a key gets the refusal of the path.
        ("pk = 'a' AND (sk.x = 1 OR a = sk)", scalar("sk")),
        ("pk = 'a' AND (b = c OR a.b = sk)", path("sk")),
        ("pk = 'a' AND (b = c OR begins_with(a, sk))", path("sk")),
        ("pk = 'a' AND (b = c OR a BETWEEN sk AND 'z')", path("sk")),
        ("pk = 'a' AND (b = c OR a IN [sk])", path("sk")),
        ("pk = 'a' AND sk.x = 1", scalar("sk")),
        ("pk = 'a' AND sk[0] = 1", scalar("sk")),
        ("pk = 'a' AND a = 1", None),
        ("pk = 'a' AND NOT (sk = 'x' AND a = 1)", path("sk")),
        ("pk = 'a' AND NOT (a = 1 OR pk = 'b')", path("pk")),
        // A NOT over one condition with a key attribute, or a path into one,
        // after another attribute, as without it.
        ("pk = 'a' AND NOT a = sk", path("sk")),
        ("pk = 'a' AND NOT a = sk.x", path("sk")),
        // Under a NOT over an AND or an OR, a path into a key attribute
        // gets the filter refusal.
        ("pk = 'a' AND NOT (a = 1 AND sk.x = 1)", path("sk")),
        ("pk = 'a' AND NOT (sk.q = 1 AND n = 1)", path("sk")),
        ("pk = 'a' AND NOT (n = 1 OR sk[0] = 1)", path("sk")),
        ("pk = 'a' AND NOT (pk.q = 1 AND n = 1)", path("pk")),
        ("pk = 'a' AND NOT (a = 1 AND b = 2)", None),
        // Naming both keys, it names the sort key.
        ("pk = 'a' AND NOT (sk.q = 1 AND pk = b)", path("sk")),
        ("pk = 'a' AND NOT (pk = b AND sk.q = 1)", path("sk")),
        // An OR that tests a key attribute only under a NOT.
        ("pk = 'a' AND (NOT sk = 's0' OR x = 0)", path("sk")),
        (
            "pk = 'a' AND (NOT sk = 's0' OR x = 0) AND (NOT sk = 's1' OR x = 1)",
            path("sk"),
        ),
        (nine.as_str(), path("sk")),
        ("pk = 'a' AND (x = 0 OR NOT sk = 's0')", path("sk")),
        ("pk = 'a' AND (NOT sk > 's0' OR x = 0)", path("sk")),
        (
            "pk = 'a' AND (NOT begins_with(sk, 's') OR x = 0)",
            path("sk"),
        ),
        ("pk = 'a' AND (NOT sk = 's0' OR NOT sk = 's1')", path("sk")),
        ("pk = 'a' AND (NOT pk = 'b' OR x = 0)", path("pk")),
    ] {
        assert_eq!(refusal(condition, KEYS), want, "{condition}");
    }
    assert_eq!(refusal("pk = 'a' AND a = pk", HASH_ONLY), path("pk"));
    assert_eq!(refusal("pk = 'a' AND pk.x = 1", HASH_ONLY), scalar("pk"));
    // One key for the whole filter, whatever the term order: the sort key on
    // a table and a local index, the partition key on a global index.
    for (condition, keys, want) in [
        (
            "pk = 'a' AND b = pk AND (b = c OR a = sk)",
            KEYS,
            path("sk"),
        ),
        (
            "pk = 'a' AND (b = c OR b = pk) AND a = sk",
            KEYS,
            path("sk"),
        ),
        ("pk = 'a' AND a BETWEEN pk AND sk", KEYS, path("sk")),
        ("pk = 'a' AND a IN [pk, sk]", KEYS, path("sk")),
        (
            "pk = 'a' AND b = pk AND (b = c OR a = lsk)",
            LOCAL,
            path("lsk"),
        ),
        ("gk = 'g' AND (a = gk OR b = gs)", GLOBAL, path("gk")),
        ("gk = 'g' AND (b = gs OR a = gk)", GLOBAL, path("gk")),
        (
            "gk = 'g' AND (b = c OR a = gs) AND b = gk",
            GLOBAL,
            path("gk"),
        ),
        ("gk = 'g' AND (b = c OR a IN [gk, gs])", GLOBAL, path("gk")),
        ("gk = 'g' AND (b = c OR a = gs)", GLOBAL, path("gs")),
        ("pk = 'a' AND (b = gs OR a = pk)", PK_GLOBAL, path("pk")),
        ("pk = 'a' AND (b = c OR a = gs)", PK_GLOBAL, path("gs")),
        // A key of the index compared with a path into a key of its table
        // stays in the filter.
        ("gk = 'g' AND gk < pk.x", GLOBAL, path("gk")),
        ("gk = 'g' AND gs <> sk.x", GLOBAL, path("gs")),
        // A key of its table, or a function of one, first in contains is
        // another attribute on an index.
        ("gk = 'g' AND contains(pk, gs)", GLOBAL, path("gs")),
        ("gk = 'g' AND contains(size(pk), gs)", GLOBAL, path("gs")),
        ("gk = 'g' AND contains(size(a), gs)", GLOBAL, path("gs")),
        ("pk = 'a' AND lsk <> sk.x", LOCAL, path("lsk")),
        // ORs that test a key attribute under a NOT (measured 2026-12-20).
        (
            "pk = 'a' AND (NOT pk = 'v' OR x = 0) AND (NOT sk = 'w' OR x = 0)",
            KEYS,
            path("sk"),
        ),
        (
            "pk = 'a' AND (NOT sk = 'w' OR x = 0) AND (NOT pk = 'v' OR x = 0)",
            KEYS,
            path("sk"),
        ),
        (
            "pk = 'a' AND (NOT pk = 'v' OR NOT sk = 'w')",
            KEYS,
            path("sk"),
        ),
        ("pk = 'a' AND (NOT sk = 's0' OR a = sk)", KEYS, path("sk")),
        ("pk = 'a' AND (a = sk OR NOT sk = 's0')", KEYS, path("sk")),
        (
            "pk = 'a' AND (x = 1 OR NOT (sk = 's0' AND x = 0))",
            KEYS,
            path("sk"),
        ),
        (
            "pk = 'a' AND (x = 1 OR (NOT sk = 's0') = true)",
            KEYS,
            path("sk"),
        ),
        ("pk = 'a' AND (NOT lsk = 'l1' OR x = 0)", LOCAL, path("lsk")),
        (
            "pk = 'a' AND (NOT pk = 'v' OR x = 0) AND (NOT lsk = 'w' OR x = 0)",
            LOCAL,
            path("lsk"),
        ),
        ("gk = 'g' AND (NOT gs = 's1' OR x = 0)", GLOBAL, path("gs")),
        (
            "gk = 'g' AND (NOT gs = 's1' OR NOT gk = 'h')",
            GLOBAL,
            path("gk"),
        ),
        (
            "gk = 'g' AND (NOT gk = 'h' OR NOT gs = 's1')",
            GLOBAL,
            path("gk"),
        ),
        (
            "gk = 'g' AND (NOT gs = 'w' OR x = 0) AND (NOT gk = 'v' OR x = 0)",
            GLOBAL,
            path("gk"),
        ),
        (
            "pk = 'a' AND (NOT gs = 's1' OR NOT pk = 'q')",
            PK_GLOBAL,
            path("pk"),
        ),
        // With a path into the key, the refusal of the path.
        (
            "pk = 'a' AND (NOT sk = 's0' OR sk.q = 1)",
            KEYS,
            scalar("sk"),
        ),
        (
            "pk = 'a' AND (NOT lsk = 'l1' OR lsk.q = 1)",
            LOCAL,
            scalar("lsk"),
        ),
        (
            "gk = 'g' AND (NOT gs = 's1' OR gs.q = 1)",
            GLOBAL,
            scalar("gs"),
        ),
    ] {
        assert_eq!(refusal(condition, keys), want, "{condition}");
    }
}

/// `<name> IN [<prefix>1, ..., <prefix><n>, <last>...]`.
fn in_list(name: &str, prefix: &str, n: usize, last: &[&str]) -> String {
    let values: Vec<String> = (1..=n)
        .map(|i| format!("'{prefix}{i}'"))
        .chain(last.iter().map(|v| format!("'{v}'")))
        .collect();
    format!("{name} IN [{}]", values.join(", "))
}

#[test]
fn a_scan_for_a_key_compared_with_an_attribute_keeps_its_partition_values() {
    // The distinct values, in statement order.
    let partitions = |condition: &str| {
        let w = where_of(&select(condition));
        let analysis = WhereAnalysis::new(&w, KEYS, &literal);
        analysis.scan_partitions().map(|values| {
            let mut out: Vec<String> = Vec::new();
            for value in values {
                if let Some(AttributeValue::S(s)) = literal(value)
                    && !out.contains(&s)
                {
                    out.push(s);
                }
            }
            out
        })
    };
    let values = |values: &[&str]| Some(values.iter().map(|v| (*v).to_owned()).collect());
    let groups = ["(pk = 'b' OR pk = 'b')"; 11].join(" AND ");
    for (condition, want) in [
        (
            "pk = 'b' AND sk = 'x' AND sk <> a".to_owned(),
            values(&["b"]),
        ),
        ("pk = 'a' AND pk < a".to_owned(), values(&["a"])),
        (
            "(pk = 'a' AND sk <> a) OR pk = 'b'".to_owned(),
            values(&["a", "b"]),
        ),
        (
            "pk IN ['a', 'b'] AND begins_with(pk, a)".to_owned(),
            values(&["a", "b"]),
        ),
        // Past the listed disjuncts: 2048 of them, all on partition b.
        (
            format!("pk = 'b' AND sk = 'x' AND sk <> a AND {groups}"),
            values(&["b"]),
        ),
        // A read by key, and a scan for any other reason, have none.
        ("pk = 'a' AND sk = 'x'".to_owned(), None),
        ("pk = 'a' AND sk <> 'z'".to_owned(), None),
        ("pk = 'a' AND sk <> a AND sk <> 'z'".to_owned(), None),
        ("a = 1 AND sk <> a".to_owned(), None),
        ("(pk = 'a' AND sk <> a) OR b = 1".to_owned(), None),
        ("pk = 'a' AND pk = 'b' AND sk <> a".to_owned(), None),
    ] {
        assert_eq!(partitions(&condition), want, "{condition}");
    }
    // 34 x 32 disjuncts: the 32 of b, placed last, are past the first 1024.
    let condition = format!(
        "{} AND {} AND sk <> a",
        in_list("pk", "a", 33, &["b"]),
        in_list("sk", "x", 32, &[])
    );
    let found = partitions(&condition).unwrap();
    assert_eq!(found.len(), 34);
    assert_eq!(found.last().map(String::as_str), Some("b"));
}

/// `pk = 'p' AND E`, where `E` is `samesk = sk` wrapped `depth` times by
/// `level`.
fn nested(depth: usize, level: impl Fn(&str) -> String) -> String {
    let inner = (0..depth).fold("samesk = sk".to_owned(), |e, _| level(&e));
    format!("pk = 'p' AND {inner}")
}

#[test]
fn an_or_nested_in_an_or_is_read_once_per_level() {
    // The role of an OR asks the role of the OR nested in it. Asked twice
    // per level, the time doubled with each level. These are the deepest
    // the operator limit admits.
    within(Duration::from_secs(60), "the nested ORs", || {
        for condition in [
            nested(59, |e| format!("(a = b OR ({e}) = true OR samesk = sk)")),
            nested(99, |e| format!("(({e}) = true OR samesk = sk)")),
        ] {
            let w = where_of(&select(&condition));
            let analysis = WhereAnalysis::new(&w, KEYS, &literal);
            let read = analysis.single().expect("read by key");
            assert_eq!(
                filter_key_refusal(&read.filter, KEYS),
                Some(
                    "Filter Expression can only contain non-primary key attributes: Primary key \
                     attribute: sk"
                        .to_owned()
                )
            );
        }
    });
}

#[test]
fn a_path_into_a_key_is_refused_anywhere_in_the_where() {
    let refusal = |condition: &str| {
        let w = where_of(&select(condition));
        WhereAnalysis::new(&w, KEYS, &literal).path_into_key_refusal(KEYS)
    };
    let scalar = |key: &str| Some(scalar_message(key));
    for (condition, want) in [
        // In a scan, and in a disjunct read by key after one.
        ("sk.x = 1", scalar("sk")),
        ("x = 1 OR (pk = 'a' AND sk.x = 1)", scalar("sk")),
        // In the filter of a disjunct read by key.
        ("pk = 'a' AND sk.x = 1", scalar("sk")),
        ("(pk = 'a' AND sk.x = 1) OR x = 1", scalar("sk")),
        ("pk = 'a' AND pk[0] = 1", scalar("pk")),
        // The disjuncts read by key come first, then statement order.
        ("(pk = 'a' OR sk.x = 1) AND pk.y = 1", scalar("pk")),
        ("x = 1 OR sk.x = 1 OR pk.y = 1", scalar("sk")),
        // Under a NOT over an AND or an OR it is the filter refusal's.
        ("pk = 'a' AND NOT (sk.q = 1 AND n = 1)", None),
        ("pk = 'a' AND sk = 'x'", None),
        ("x = 1 OR sk = a", None),
        // After another attribute that a comparison, BETWEEN, IN,
        // begins_with or contains tests, it gets a later refusal; tested
        // itself, or after a value, it is refused here.
        ("note = sk.x", None),
        ("note BETWEEN sk.x AND 'z'", None),
        ("note IN [sk.x]", None),
        ("begins_with(note, sk.x)", None),
        ("contains(note, sk.x)", None),
        ("sk.x = note", scalar("sk")),
        ("'x' = sk.x", scalar("sk")),
        // Under a NOT, as without it.
        ("NOT note = sk.x", None),
        ("pk = 'a' AND NOT note IN [sk.x]", None),
    ] {
        assert_eq!(refusal(condition), want, "{condition}");
    }
}

#[test]
fn disjuncts_are_read_by_partition_then_by_where_their_range_starts() {
    let order = |condition: &str, keys: KeyNames<'_>| {
        let w = where_of(&select(condition));
        let analysis = WhereAnalysis::new(&w, keys, &literal);
        let mut reads: Vec<(usize, &KeyRead<'_>)> = analysis.reads().iter().enumerate().collect();
        reads.sort_by(|a, b| read_order(a.1, b.1, &literal));
        reads.into_iter().map(|(i, _)| i).collect::<Vec<_>>()
    };
    assert_eq!(order("pk IN ['c', 'a', 'b']", HASH_ONLY), vec![1, 2, 0]);
    assert_eq!(order("pk IN [10, 9, 100]", HASH_ONLY), vec![1, 0, 2]);
    assert_eq!(
        order("(pk = 'b' AND sk = 'x') OR (pk = 'a' AND sk > 'a')", KEYS),
        vec![1, 0]
    );
    assert_eq!(
        order(
            "(pk = 'a' AND sk > 'y') OR (pk = 'a' AND sk = 'x') OR (pk = 'a' AND sk < 'b')",
            KEYS
        ),
        vec![2, 1, 0]
    );
    assert_eq!(
        order("pk = 'b' OR (pk = 'a' AND sk BETWEEN 'x' AND 'y')", KEYS),
        vec![1, 0]
    );
    // Values of two types keep statement order.
    assert_eq!(order("pk = 'b' OR pk = 1", HASH_ONLY), vec![0, 1]);
}

#[test]
fn a_write_condition_pins_a_key_written_either_way_round() {
    let equality = |condition: &str| {
        let w = where_of(&select(condition));
        key_equality(&w, KEYS).map(|e| match e {
            KeyEquality::Partition(v) => ("pk", literal(v)),
            KeyEquality::Sort(v) => ("sk", literal(v)),
        })
    };
    let s = |v: &str| Some(AttributeValue::S(v.to_owned()));
    assert_eq!(equality("pk = 'a'"), Some(("pk", s("a"))));
    assert_eq!(equality("'a' = pk"), Some(("pk", s("a"))));
    assert_eq!(equality("'x' = sk"), Some(("sk", s("x"))));
    // A comparison with a boolean that keeps the condition is the condition.
    assert_eq!(equality("pk = 'a' = true"), Some(("pk", s("a"))));
    assert_eq!(equality("pk = 'a' <> false"), Some(("pk", s("a"))));
    for condition in [
        "sk > 'x'",
        "pk <> 'a'",
        "pk = a",
        "x = 'a'",
        "pk IN ['a']",
        "pk = 'a' = false",
        "pk = 'a' <> true",
    ] {
        assert_eq!(equality(condition), None, "{condition}");
    }
}

#[test]
fn values_are_the_same_by_value() {
    let n = |v: &str| Operand::Literal(AttributeValue::N(v.to_owned()));
    let s = |v: &str| Operand::Literal(AttributeValue::S(v.to_owned()));
    assert!(same_value(&n("1"), &n("1.0"), &literal));
    assert!(!same_value(&n("1"), &s("1"), &literal));
    assert!(same_value(
        &Operand::Parameter(0),
        &Operand::Parameter(0),
        &literal
    ));
    assert!(!same_value(
        &Operand::Parameter(0),
        &Operand::Parameter(1),
        &literal
    ));
}

#[test]
fn a_call_operand_with_a_key_attribute_as_an_argument_is_found() {
    for (condition, names_key) in [
        ("pk = 'p' AND b = begins_with(sk, 's1')", true),
        ("pk = 'p' AND b IN [contains(sk, '2')]", true),
        ("NOT (b <> attribute_exists(pk))", true),
        ("pk = 'p' OR b = attribute_type(sk, 'S')", true),
        ("pk = attribute_exists(a)", false),
        ("sk = begins_with(a, 'x')", false),
        ("b = size(sk)", false),
        ("begins_with(sk, 's1') AND contains(pk, 'p')", false),
    ] {
        let expr = where_of(&select(condition));
        assert_eq!(
            call_operand_names_key(&expr, KEYS),
            names_key,
            "{condition}"
        );
    }
    let expr = where_of(&select("b = begins_with(sk, 's1')"));
    assert!(!call_operand_names_key(&expr, HASH_ONLY));
}

mod overlap;

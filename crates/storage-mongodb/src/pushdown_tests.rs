// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use extenddb_core::expression::PathElement;
use std::collections::HashMap;

fn maps_with(values: &[(&str, AttributeValue)]) -> ExpressionMaps {
    let mut m = HashMap::new();
    for (k, v) in values {
        m.insert((*k).to_string(), v.clone());
    }
    ExpressionMaps::new(HashMap::new(), m)
}

fn path(name: &str) -> Expr {
    Expr::Path(vec![PathElement::Attribute(name.to_string())])
}

fn aliased_maps(resolved_name: &str, value: AttributeValue) -> ExpressionMaps {
    let mut names = HashMap::new();
    names.insert("name".to_owned(), resolved_name.to_owned());
    let mut values = HashMap::new();
    values.insert(":value".to_owned(), value);
    ExpressionMaps::new(names, values)
}

#[test]
fn attribute_exists_is_pushable() {
    let expr = Expr::Function {
        name: "attribute_exists".into(),
        args: vec![path("a")],
    };
    assert_eq!(is_pushable(&expr, &maps_with(&[])), Pushable::Yes);
}

#[test]
fn a_call_as_the_first_operand_is_not_pushable() {
    let maps = maps_with(&[
        (":t", AttributeValue::S("BOOL".into())),
        (":s", AttributeValue::S("x".into())),
    ]);
    for (name, value) in [("attribute_type", ":t"), ("contains", ":s")] {
        let expr = Expr::Function {
            name: name.into(),
            args: vec![
                Expr::Function {
                    name: "attribute_exists".into(),
                    args: vec![path("a")],
                },
                Expr::Placeholder(value.into()),
            ],
        };
        assert_eq!(
            is_pushable(&expr, &maps),
            Pushable::No("first operand not a document path"),
            "{name}"
        );
    }
}

#[test]
fn dotted_attribute_alias_is_not_pushable() {
    let expr = Expr::Compare {
        left: Box::new(path("#name")),
        op: CompareOp::Eq,
        right: Box::new(Expr::Placeholder(":value".into())),
    };
    let maps = aliased_maps("a.b", AttributeValue::S("value".into()));

    assert_eq!(
        is_pushable(&expr, &maps),
        Pushable::No("literal attribute name contains '.'")
    );
}

#[test]
fn dotted_attribute_alias_in_function_is_not_pushable() {
    let expr = Expr::Function {
        name: "attribute_exists".into(),
        args: vec![path("#name")],
    };
    let maps = aliased_maps("a.b", AttributeValue::S("unused".into()));

    assert!(!is_pushable(&expr, &maps).is_yes());
}

#[test]
fn dollar_prefixed_attribute_in_condition_is_not_pushable() {
    let expr = Expr::Compare {
        left: Box::new(path("$foo")),
        op: CompareOp::Eq,
        right: Box::new(Expr::Placeholder(":value".into())),
    };
    let maps = maps_with(&[(":value", AttributeValue::S("value".into()))]);

    assert_eq!(
        is_pushable(&expr, &maps),
        Pushable::No("literal attribute name begins with '$'")
    );
}

#[test]
fn nul_attribute_name_is_not_pushable() {
    // The stored field name is the escaped form in a marked document,
    // so a raw path on a name containing U+0000 would not match; must
    // fall back.
    let expr = Expr::Compare {
        left: Box::new(path("a\u{0}b")),
        op: CompareOp::Eq,
        right: Box::new(Expr::Placeholder(":value".into())),
    };
    let maps = maps_with(&[(":value", AttributeValue::S("value".into()))]);

    assert_eq!(
        is_pushable(&expr, &maps),
        Pushable::No("literal attribute name contains U+0000 or U+0001")
    );
}

#[test]
fn control_character_attribute_alias_is_not_pushable() {
    for resolved in ["a\u{0}b", "a\u{1}b"] {
        let expr = Expr::Compare {
            left: Box::new(path("#name")),
            op: CompareOp::Eq,
            right: Box::new(Expr::Placeholder(":value".into())),
        };
        let maps = aliased_maps(resolved, AttributeValue::S("value".into()));

        assert_eq!(
            is_pushable(&expr, &maps),
            Pushable::No("literal attribute name contains U+0000 or U+0001"),
            "{resolved:?}"
        );
    }
}

#[test]
fn nested_document_path_without_literal_dot_remains_pushable() {
    let expr = Expr::Compare {
        left: Box::new(Expr::Path(vec![
            PathElement::Attribute("a".into()),
            PathElement::Attribute("b".into()),
        ])),
        op: CompareOp::Eq,
        right: Box::new(Expr::Placeholder(":value".into())),
    };
    let maps = maps_with(&[(":value", AttributeValue::S("value".into()))]);

    assert_eq!(is_pushable(&expr, &maps), Pushable::Yes);
}

#[test]
fn size_is_not_pushable() {
    let expr = Expr::Function {
        name: "size".into(),
        args: vec![path("a")],
    };
    assert!(!is_pushable(&expr, &maps_with(&[])).is_yes());
}

#[test]
fn number_operand_is_not_pushable() {
    let expr = Expr::Compare {
        left: Box::new(path("a")),
        op: CompareOp::Eq,
        right: Box::new(Expr::Placeholder(":n".into())),
    };
    let maps = maps_with(&[(":n", AttributeValue::N("42".into()))]);
    assert!(!is_pushable(&expr, &maps).is_yes());
}

#[test]
fn field_vs_field_is_not_pushable() {
    // Both operands are plain fields whose runtime types are unknown at
    // compile time. Pushing $expr would compare tagged subdocuments
    // (lexical for Numbers), so this must fall back to the in-Rust
    // evaluator — for every comparator, not just ordering ones.
    for op in [
        CompareOp::Eq,
        CompareOp::Ne,
        CompareOp::Lt,
        CompareOp::Le,
        CompareOp::Gt,
        CompareOp::Ge,
    ] {
        let expr = Expr::Compare {
            left: Box::new(path("counter_a")),
            op,
            right: Box::new(path("counter_b")),
        };
        assert!(
            !is_pushable(&expr, &maps_with(&[])).is_yes(),
            "Field vs Field must not be pushable for {op:?}"
        );
    }
}

#[test]
fn string_equality_is_pushable() {
    let expr = Expr::Compare {
        left: Box::new(path("a")),
        op: CompareOp::Eq,
        right: Box::new(Expr::Placeholder(":s".into())),
    };
    let maps = maps_with(&[(":s", AttributeValue::S("x".into()))]);
    assert_eq!(is_pushable(&expr, &maps), Pushable::Yes);
}

#[test]
fn binary_equality_is_pushable() {
    let expr = Expr::Compare {
        left: Box::new(path("a")),
        op: CompareOp::Eq,
        right: Box::new(Expr::Placeholder(":b".into())),
    };
    let maps = maps_with(&[(":b", AttributeValue::B(vec![0, 1, 2]))]);
    assert_eq!(is_pushable(&expr, &maps), Pushable::Yes);
}

#[test]
fn binary_ordering_is_not_pushable() {
    let expr = Expr::Compare {
        left: Box::new(path("a")),
        op: CompareOp::Lt,
        right: Box::new(Expr::Placeholder(":b".into())),
    };
    let maps = maps_with(&[(":b", AttributeValue::B(vec![0]))]);
    assert!(!is_pushable(&expr, &maps).is_yes());
}

#[test]
fn not_attribute_exists_is_pushable() {
    let expr = Expr::Not(Box::new(Expr::Function {
        name: "attribute_exists".into(),
        args: vec![path("a")],
    }));
    assert_eq!(is_pushable(&expr, &maps_with(&[])), Pushable::Yes);
}

#[test]
fn not_around_comparison_is_not_pushable() {
    let expr = Expr::Not(Box::new(Expr::Compare {
        left: Box::new(path("a")),
        op: CompareOp::Eq,
        right: Box::new(Expr::Placeholder(":s".into())),
    }));
    let maps = maps_with(&[(":s", AttributeValue::S("x".into()))]);
    assert!(!is_pushable(&expr, &maps).is_yes());
}

#[test]
fn and_of_two_pushable_is_pushable() {
    let expr = Expr::And(
        Box::new(Expr::Function {
            name: "attribute_exists".into(),
            args: vec![path("a")],
        }),
        Box::new(Expr::Function {
            name: "attribute_exists".into(),
            args: vec![path("b")],
        }),
    );
    assert_eq!(is_pushable(&expr, &maps_with(&[])), Pushable::Yes);
}

#[test]
fn and_taints_on_either_side() {
    let expr = Expr::And(
        Box::new(Expr::Function {
            name: "attribute_exists".into(),
            args: vec![path("a")],
        }),
        Box::new(Expr::Function {
            name: "size".into(),
            args: vec![path("b")],
        }),
    );
    assert!(!is_pushable(&expr, &maps_with(&[])).is_yes());
}

/// `#v = :s OR #v = :s OR ...` with `terms` terms, nested to the left: the
/// depth of `terms - 1` levels that parenthesized nesting gives. The parser
/// joins a chain into a balanced tree.
fn or_chain(terms: usize) -> Expr {
    let term = || Expr::Compare {
        left: Box::new(path("v")),
        op: CompareOp::Eq,
        right: Box::new(Expr::Placeholder(":s".into())),
    };
    (1..terms).fold(term(), |acc, _| Expr::Or(Box::new(acc), Box::new(term())))
}

#[test]
fn logical_nesting_past_the_limit_is_not_pushable() {
    let maps = maps_with(&[(":s", AttributeValue::S("x".into()))]);
    // 65 terms nest 64 levels and are pushed down; 66 terms nest 65 levels
    // and are not. Literal values, so a change of `MAX_LOGICAL_DEPTH` fails
    // here.
    assert_eq!(is_pushable(&or_chain(65), &maps), Pushable::Yes);
    assert_eq!(
        is_pushable(&or_chain(66), &maps),
        Pushable::No("AND, OR and NOT nest deeper than a MongoDB filter allows")
    );
    // 150 terms nest 149 levels, as 149 levels of parentheses do.
    assert!(!is_pushable(&or_chain(150), &maps).is_yes());
    // 99 terms nest 98 levels. Depth 98 is the first at which MongoDB refuses
    // a chain of `contains` leaves (a chain of equality leaves runs at depth
    // 98 and is refused at 99), so it is refused whatever the limit is set to.
    assert!(!is_pushable(&or_chain(99), &maps).is_yes());
    // Depth is the deeper side's: the NOT on the left makes a depth-1 side,
    // the 64-term chain on the right nests 63 levels, and the AND above it
    // makes 64.
    let not_wrapped = Expr::And(
        Box::new(Expr::Not(Box::new(Expr::Function {
            name: "attribute_exists".into(),
            args: vec![path("a")],
        }))),
        Box::new(or_chain(64)),
    );
    assert_eq!(logical_depth(&not_wrapped), 64);
    // NOT counts as a level: 65 terms nest 64 levels, and the NOT makes 65.
    assert_eq!(logical_depth(&Expr::Not(Box::new(or_chain(65)))), 65);
}

#[test]
fn between_is_not_pushable() {
    let expr = Expr::Between {
        operand: Box::new(path("a")),
        low: Box::new(Expr::Placeholder(":lo".into())),
        high: Box::new(Expr::Placeholder(":hi".into())),
    };
    let maps = maps_with(&[
        (":lo", AttributeValue::S("a".into())),
        (":hi", AttributeValue::S("z".into())),
    ]);
    // BETWEEN is currently non-pushable pending analyzer coverage;
    // this test locks in that decision.
    assert!(!is_pushable(&expr, &maps).is_yes());
}

// ── D-M6 exclusion tests ────────────────────────────────────────
//
// The condition compiler in `condition.rs` has latent correctness
// bugs on numeric operands, set/list/map equality, mixed-type IN
// lists, and unvalidated attribute_type tags. The A5 analyzer is
// supposed to keep every one of those input shapes out of the
// pushdown path. These tests lock in that boundary so a future
// widening of the compiler doesn't accidentally admit a buggy
// shape without the analyzer being updated.

#[test]
fn numeric_compare_is_not_pushable() {
    // Numeric operands would compile to BSON string comparisons —
    // the analyzer must reject.
    let maps = maps_with(&[(":n", AttributeValue::N("42".into()))]);
    let expr = Expr::Compare {
        left: Box::new(path("a")),
        op: CompareOp::Lt,
        right: Box::new(Expr::Placeholder(":n".into())),
    };
    assert!(!is_pushable(&expr, &maps).is_yes());
}

#[test]
fn in_is_not_pushable() {
    // IN with mixed-type list uses the first literal's type for
    // all entries — analyzer must reject entirely.
    let maps = maps_with(&[
        (":a", AttributeValue::S("x".into())),
        (":b", AttributeValue::N("1".into())),
    ]);
    let expr = Expr::In {
        operand: Box::new(path("a")),
        list: vec![
            Expr::Placeholder(":a".into()),
            Expr::Placeholder(":b".into()),
        ],
    };
    assert!(!is_pushable(&expr, &maps).is_yes());
}

#[test]
fn set_equality_is_not_pushable() {
    // Eq/Ne on SS/NS/BS compiles to Bson::Null in the compiler.
    // Analyzer classifies as `un-inferrable operand kind` and
    // must reject.
    let ss: std::collections::BTreeSet<String> =
        ["a".to_owned(), "b".to_owned()].into_iter().collect();
    let maps = maps_with(&[(":s", AttributeValue::SS(ss))]);
    let expr = Expr::Compare {
        left: Box::new(path("tags")),
        op: CompareOp::Eq,
        right: Box::new(Expr::Placeholder(":s".into())),
    };
    assert!(!is_pushable(&expr, &maps).is_yes());
}

#[test]
fn attribute_type_valid_tag_is_pushable() {
    // "S" is a valid DDB type tag — analyzer admits.
    let expr = Expr::Function {
        name: "attribute_type".to_owned(),
        args: vec![path("a"), Expr::Placeholder(":t".into())],
    };
    let maps = maps_with(&[(":t", AttributeValue::S("S".into()))]);
    assert!(is_pushable(&expr, &maps).is_yes());
}

#[test]
fn attribute_type_invalid_tag_is_not_pushable() {
    // An arbitrary string as the tag is refused so the compiler
    // never assembles `field.$evil` mongo path fragments.
    let expr = Expr::Function {
        name: "attribute_type".to_owned(),
        args: vec![path("a"), Expr::Placeholder(":t".into())],
    };
    let maps = maps_with(&[(":t", AttributeValue::S("$ne".into()))]);
    assert!(!is_pushable(&expr, &maps).is_yes());
}

fn function_on(name: &str, value: &str) -> Pushable {
    let expr = Expr::Function {
        name: name.into(),
        args: vec![path("v"), Expr::Placeholder(":s".into())],
    };
    is_pushable(
        &expr,
        &maps_with(&[(":s", AttributeValue::S(value.into()))]),
    )
}

#[test]
fn a_string_holding_u0000_is_not_pushed_as_a_regex() {
    // MongoDB refuses a `$regex` holding U+0000 with error 2 (#2577).
    assert_eq!(
        function_on("begins_with", "a\0b"),
        Pushable::No("begins_with prefix MongoDB cannot match as a regex")
    );
    assert_eq!(
        function_on("contains", "a\0b"),
        Pushable::No("contains string MongoDB cannot match as a regex")
    );
}

#[test]
fn a_regex_longer_than_mongodb_accepts_is_not_pushed() {
    // The bound is 16,384 bytes, the longest `$regex` every supported
    // MongoDB release accepts (#2577). `begins_with` adds the `^` anchor, and
    // each escaped `.` takes two bytes.
    let a = |n| "a".repeat(n);
    let dots = |n| ".".repeat(n);
    assert_eq!(function_on("begins_with", &a(16_383)), Pushable::Yes);
    assert_eq!(
        function_on("begins_with", &a(16_384)),
        Pushable::No("begins_with prefix MongoDB cannot match as a regex")
    );
    assert_eq!(function_on("contains", &a(16_384)), Pushable::Yes);
    assert_eq!(
        function_on("contains", &a(16_385)),
        Pushable::No("contains string MongoDB cannot match as a regex")
    );
    assert_eq!(function_on("contains", &dots(8_192)), Pushable::Yes);
    assert_eq!(
        function_on("contains", &dots(8_193)),
        Pushable::No("contains string MongoDB cannot match as a regex")
    );
}

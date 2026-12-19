// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::expression::parser::parse_condition;
use crate::expression::resolver::ExpressionMaps;
use crate::expression::test_timeout::within_10_s;
use crate::expression::tokenizer::tokenize;
use std::collections::HashMap;

fn eval(
    expr_str: &str,
    item: &BTreeMap<String, AttributeValue>,
    names: HashMap<String, String>,
    values: HashMap<String, AttributeValue>,
) -> Result<bool, DynamoDbError> {
    let tokens = tokenize(expr_str)?;
    let expr = parse_condition(&tokens)?;
    let maps = ExpressionMaps::new(names, values);
    evaluate_condition(&expr, item, &maps)
}

fn simple_item() -> BTreeMap<String, AttributeValue> {
    let mut item = BTreeMap::new();
    item.insert("name".into(), AttributeValue::S("Alice".into()));
    item.insert("age".into(), AttributeValue::N("30".into()));
    item.insert("active".into(), AttributeValue::Bool(true));
    item
}

#[test]
fn string_equality_true() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::S("Alice".into()));
    assert!(eval("name = :v", &item, HashMap::new(), values).unwrap());
}

#[test]
fn string_equality_false() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::S("Bob".into()));
    assert!(!eval("name = :v", &item, HashMap::new(), values).unwrap());
}

/// Live (eu-north-1, 2026-11-21, each Scan twice): a FilterExpression tells
/// apart numbers that share a binary64 value. Only the SearchVectors inline
/// filters compare at binary64.
#[test]
fn numbers_compare_exactly_past_binary64() {
    for (price, bound) in [
        (
            "99999999999999999999999999999999999999",
            "99999999999999999999999999999999999998",
        ),
        ("9007199254740993", "9007199254740992"),
    ] {
        let mut item = BTreeMap::new();
        item.insert("Price".into(), AttributeValue::N(price.into()));
        let values: HashMap<String, AttributeValue> =
            [("v".to_owned(), AttributeValue::N(bound.into()))].into();
        assert!(
            eval("Price > :v", &item, HashMap::new(), values).unwrap(),
            "{price} > {bound}"
        );
    }
}

#[test]
fn numeric_greater_than() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::N("25".into()));
    assert!(eval("age > :v", &item, HashMap::new(), values).unwrap());
}

#[test]
fn numeric_less_than_false() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::N("25".into()));
    assert!(!eval("age < :v", &item, HashMap::new(), values).unwrap());
}

#[test]
fn and_both_true() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("n".into(), AttributeValue::S("Alice".into()));
    values.insert("a".into(), AttributeValue::N("25".into()));
    assert!(eval("name = :n AND age > :a", &item, HashMap::new(), values).unwrap());
}

#[test]
fn and_one_false() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("n".into(), AttributeValue::S("Bob".into()));
    values.insert("a".into(), AttributeValue::N("25".into()));
    assert!(!eval("name = :n AND age > :a", &item, HashMap::new(), values).unwrap());
}

#[test]
fn or_one_true() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("n".into(), AttributeValue::S("Bob".into()));
    values.insert("a".into(), AttributeValue::N("25".into()));
    assert!(eval("name = :n OR age > :a", &item, HashMap::new(), values).unwrap());
}

#[test]
fn not_inverts() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::S("Bob".into()));
    assert!(eval("NOT name = :v", &item, HashMap::new(), values).unwrap());
}

#[test]
fn attribute_exists_present() {
    let item = simple_item();
    assert!(
        eval(
            "attribute_exists(name)",
            &item,
            HashMap::new(),
            HashMap::new()
        )
        .unwrap()
    );
}

#[test]
fn attribute_exists_absent() {
    let item = simple_item();
    assert!(
        !eval(
            "attribute_exists(missing)",
            &item,
            HashMap::new(),
            HashMap::new()
        )
        .unwrap()
    );
}

#[test]
fn attribute_not_exists_absent() {
    let item = simple_item();
    assert!(
        eval(
            "attribute_not_exists(missing)",
            &item,
            HashMap::new(),
            HashMap::new()
        )
        .unwrap()
    );
}

/// A condition function other than `size` that the semantic pass takes as
/// an operand (a `PartiQL` WHERE) is the BOOL its condition gives.
#[test]
fn a_condition_function_operand_is_its_bool() {
    let item = simple_item();
    let values = HashMap::from([
        ("p".to_owned(), AttributeValue::S("Al".into())),
        ("t".to_owned(), AttributeValue::S("N".into())),
    ]);
    for (expr, expected) in [
        ("active = attribute_exists(name)", true),
        ("active = attribute_not_exists(name)", false),
        ("active <> begins_with(name, :p)", false),
        ("active IN (attribute_type(age, :t), :p)", true),
        ("age = attribute_exists(name)", false),
        ("nope <> contains(name, :p)", true),
    ] {
        let result = eval(expr, &item, HashMap::new(), values.clone());
        assert_eq!(result.unwrap(), expected, "{expr}");
    }
}

#[test]
fn begins_with_true() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("p".into(), AttributeValue::S("Ali".into()));
    assert!(eval("begins_with(name, :p)", &item, HashMap::new(), values).unwrap());
}

#[test]
fn begins_with_false() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("p".into(), AttributeValue::S("Bob".into()));
    assert!(!eval("begins_with(name, :p)", &item, HashMap::new(), values).unwrap());
}

#[test]
fn begins_with_rejects_number_operand() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("p".into(), AttributeValue::N("1".into()));
    let result = eval("begins_with(name, :p)", &item, HashMap::new(), values);
    assert!(result.is_err());
    let msg = result.unwrap_err().to_string();
    assert!(msg.contains("operand type: N"));
}

#[test]
fn contains_string_substring() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("s".into(), AttributeValue::S("lic".into()));
    assert!(eval("contains(name, :s)", &item, HashMap::new(), values).unwrap());
}

#[test]
fn contains_binary_substring() {
    // Binary CONTAINS is a contiguous byte-substring check, mirroring String.
    let mut item = BTreeMap::new();
    item.insert("blob".into(), AttributeValue::B(b"hello".to_vec()));

    let check = |sub: &[u8]| {
        let mut values = HashMap::new();
        values.insert("s".into(), AttributeValue::B(sub.to_vec()));
        eval("contains(blob, :s)", &item, HashMap::new(), values).unwrap()
    };

    assert!(check(b"ell"), "contiguous substring should match");
    assert!(check(b"lo"), "suffix should match");
    assert!(check(b"hello"), "full value should match");
    assert!(check(b""), "empty operand matches any binary");
    assert!(!check(b"hlo"), "non-contiguous bytes must not match");
    assert!(!check(b"xyz"), "absent bytes must not match");
    assert!(
        !check(b"hellox"),
        "operand longer than value must not match"
    );
}

#[test]
fn between_in_range() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("lo".into(), AttributeValue::N("20".into()));
    values.insert("hi".into(), AttributeValue::N("40".into()));
    assert!(eval("age BETWEEN :lo AND :hi", &item, HashMap::new(), values).unwrap());
}

#[test]
fn between_out_of_range() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("lo".into(), AttributeValue::N("31".into()));
    values.insert("hi".into(), AttributeValue::N("40".into()));
    assert!(!eval("age BETWEEN :lo AND :hi", &item, HashMap::new(), values).unwrap());
}

/// Bounds of different types or with the lower above the upper are refused
/// whatever the item holds. A legacy `Expected` condition reaches the
/// evaluator without the semantic walk, so this is its only bounds check.
/// Measured 2026-11-12: PutItem with `Expected` `n BETWEEN [5, 1]` answers
/// ValidationException on a missing and on an existing item.
#[test]
fn between_bounds_at_fault_are_refused_for_every_item() {
    let bounds = |lo: AttributeValue, hi: AttributeValue| {
        HashMap::from([("lo".to_owned(), lo), ("hi".to_owned(), hi)])
    };
    for (values, want) in [
        (
            bounds(AttributeValue::N("5".into()), AttributeValue::N("1".into())),
            "Invalid ConditionExpression: The BETWEEN operator requires upper bound to be \
             greater than or equal to lower bound; lower bound operand: AttributeValue: {N:5}, \
             upper bound operand: AttributeValue: {N:1}",
        ),
        (
            bounds(AttributeValue::N("1".into()), AttributeValue::S("a".into())),
            "Invalid ConditionExpression: The BETWEEN operator requires same data type for \
             lower and upper bounds; lower bound operand: AttributeValue: {N:1}, upper bound \
             operand: AttributeValue: {S:a}",
        ),
    ] {
        for item in [simple_item(), BTreeMap::new()] {
            match eval(
                "age BETWEEN :lo AND :hi",
                &item,
                HashMap::new(),
                values.clone(),
            ) {
                Err(DynamoDbError::ValidationException(msg)) => assert_eq!(msg, want),
                other => panic!("{want}: {other:?}"),
            }
        }
    }
}

/// A Binary bound shows as `B:` and the base64 of its bytes, as DynamoDB
/// shows it for ConditionExpression, FilterExpression and
/// SearchConditionExpression (eu-north-1, 2026-11-25, each request twice:
/// `Tag BETWEEN :a AND :b` with `:a` `{"B": "Ag=="}` and `:b` `{"B": "AQ=="}`,
/// and with `:a` `{"B": "AQ=="}` and `:b` `{"S": "x"}`).
#[test]
fn between_bound_faults_show_binary_bounds_in_base64() {
    let item = simple_item();
    let bin = |b: &[u8]| AttributeValue::B(b.to_vec());
    let cases = [
        (
            bin(&[2]),
            bin(&[1]),
            "Invalid ConditionExpression: The BETWEEN operator requires upper bound to be \
             greater than or equal to lower bound; lower bound operand: AttributeValue: \
             {B:Ag==}, upper bound operand: AttributeValue: {B:AQ==}",
        ),
        (
            bin(&[1]),
            AttributeValue::S("x".into()),
            "Invalid ConditionExpression: The BETWEEN operator requires same data type for \
             lower and upper bounds; lower bound operand: AttributeValue: {B:AQ==}, upper \
             bound operand: AttributeValue: {S:x}",
        ),
    ];
    for (lo, hi, want) in cases {
        let values = HashMap::from([("a".to_owned(), lo), ("b".to_owned(), hi)]);
        let err = eval("Tag BETWEEN :a AND :b", &item, HashMap::new(), values).unwrap_err();
        assert!(
            matches!(&err, DynamoDbError::ValidationException(m) if m == want),
            "{err:?}"
        );
    }
}

#[test]
fn in_expression_match() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("a".into(), AttributeValue::S("Alice".into()));
    values.insert("b".into(), AttributeValue::S("Bob".into()));
    assert!(eval("name IN (:a, :b)", &item, HashMap::new(), values).unwrap());
}

#[test]
fn in_expression_no_match() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("a".into(), AttributeValue::S("Bob".into()));
    values.insert("b".into(), AttributeValue::S("Carol".into()));
    assert!(!eval("name IN (:a, :b)", &item, HashMap::new(), values).unwrap());
}

#[test]
fn missing_attribute_comparison_returns_false() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::S("x".into()));
    assert!(!eval("missing = :v", &item, HashMap::new(), values).unwrap());
}

#[test]
fn name_ref_resolution() {
    let item = simple_item();
    let mut names = HashMap::new();
    names.insert("n".into(), "name".into());
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::S("Alice".into()));
    assert!(eval("#n = :v", &item, names, values).unwrap());
}

#[test]
fn size_function_in_comparison() {
    let mut item = BTreeMap::new();
    item.insert("data".into(), AttributeValue::S("hello".into()));
    let mut values = HashMap::new();
    values.insert("sz".into(), AttributeValue::N("3".into()));
    assert!(eval("size(data) > :sz", &item, HashMap::new(), values).unwrap());
}

#[test]
fn size_function_uses_utf16_code_units() {
    // "é" = 1 UTF-16 code unit, "𝄞" = 2 UTF-16 code units (surrogate pair) → total 3
    let mut item = BTreeMap::new();
    item.insert("s".into(), AttributeValue::S("é𝄞".into()));
    let mut values = HashMap::new();
    values.insert("n".into(), AttributeValue::N("3".into()));
    assert!(eval("size(s) = :n", &item, HashMap::new(), values).unwrap());
}

#[test]
fn attribute_type_check() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("t".into(), AttributeValue::S("S".into()));
    assert!(eval("attribute_type(name, :t)", &item, HashMap::new(), values).unwrap());
}

#[test]
fn nested_map_path() {
    let mut inner = BTreeMap::new();
    inner.insert("city".into(), AttributeValue::S("NYC".into()));
    let mut item = BTreeMap::new();
    item.insert("address".into(), AttributeValue::M(inner));
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::S("NYC".into()));
    assert!(eval("address.city = :v", &item, HashMap::new(), values).unwrap());
}

#[test]
fn contains_in_string_set() {
    let mut item = BTreeMap::new();
    let mut set = std::collections::BTreeSet::new();
    set.insert("red".into());
    set.insert("blue".into());
    item.insert("colors".into(), AttributeValue::SS(set));
    let mut values = HashMap::new();
    values.insert("c".into(), AttributeValue::S("red".into()));
    assert!(eval("contains(colors, :c)", &item, HashMap::new(), values).unwrap());
}

#[test]
fn contains_in_list() {
    let mut item = BTreeMap::new();
    item.insert(
        "tags".into(),
        AttributeValue::L(vec![
            AttributeValue::S("a".into()),
            AttributeValue::S("b".into()),
        ]),
    );
    let mut values = HashMap::new();
    values.insert("t".into(), AttributeValue::S("a".into()));
    assert!(eval("contains(tags, :t)", &item, HashMap::new(), values).unwrap());
}

#[test]
fn ne_on_missing_attribute_is_true() {
    let item = BTreeMap::new();
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::S("anything".into()));
    assert!(
        eval(
            "#a <> :v",
            &item,
            HashMap::from([("a".into(), "missing".into())]),
            values
        )
        .unwrap()
    );
}

#[test]
fn eq_on_missing_attribute_is_false() {
    let item = BTreeMap::new();
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::S("anything".into()));
    assert!(
        !eval(
            "#a = :v",
            &item,
            HashMap::from([("a".into(), "missing".into())]),
            values
        )
        .unwrap()
    );
}

#[test]
fn lt_on_missing_attribute_is_false() {
    let item = BTreeMap::new();
    let mut values = HashMap::new();
    values.insert("v".into(), AttributeValue::S("anything".into()));
    assert!(
        !eval(
            "#a < :v",
            &item,
            HashMap::from([("a".into(), "missing".into())]),
            values
        )
        .unwrap()
    );
}

#[test]
fn ne_both_missing_is_true() {
    let item = BTreeMap::new();
    let names = HashMap::from([("a".into(), "x".into()), ("b".into(), "y".into())]);
    assert!(eval("#a <> #b", &item, names, HashMap::new()).unwrap());
}

#[test]
fn eq_both_missing_is_false() {
    let item = BTreeMap::new();
    let names = HashMap::from([("a".into(), "x".into()), ("b".into(), "y".into())]);
    assert!(!eval("#a = #b", &item, names, HashMap::new()).unwrap());
}

#[test]
fn size_of_missing_attribute_returns_false() {
    // DynamoDB: size(nonexistent) causes the comparison to evaluate to false
    // (the item is skipped), not to return 0.
    let item = simple_item(); // has "name", "age", "active" — no "missing"
    let mut values = HashMap::new();
    values.insert("zero".into(), AttributeValue::N("0".into()));
    // size(missing) = :zero should be false (not true)
    assert!(!eval("size(missing) = :zero", &item, HashMap::new(), values).unwrap());
}

#[test]
fn size_of_missing_attribute_lt_returns_false() {
    let item = simple_item();
    let mut values = HashMap::new();
    values.insert("one".into(), AttributeValue::N("1".into()));
    // size(missing) < :one should be false
    assert!(!eval("size(missing) < :one", &item, HashMap::new(), values).unwrap());
}

#[test]
fn size_of_number_attribute_yields_no_value() {
    // size() is unsupported for Number: DynamoDB yields no value, so the
    // comparison is false (never a ValidationException).
    let item = simple_item(); // age is N:30
    let mut values = HashMap::new();
    values.insert("zero".into(), AttributeValue::N("0".into()));
    assert!(!eval("size(age) > :zero", &item, HashMap::new(), values).unwrap());
}

#[test]
fn size_of_bool_attribute_yields_no_value() {
    // size() is unsupported for Bool: yields no value, comparison false.
    let item = simple_item(); // active is BOOL:true
    let mut values = HashMap::new();
    values.insert("zero".into(), AttributeValue::N("0".into()));
    assert!(!eval("size(active) > :zero", &item, HashMap::new(), values).unwrap());
}

#[test]
fn size_of_null_attribute_yields_no_value() {
    // size() is unsupported for Null: yields no value, comparison false.
    let mut item = BTreeMap::new();
    item.insert("nu".into(), AttributeValue::Null);
    let mut values = HashMap::new();
    values.insert("zero".into(), AttributeValue::N("0".into()));
    assert!(!eval("size(nu) > :zero", &item, HashMap::new(), values).unwrap());
}

/// Evaluate `expr_str` on another thread and return its answer, or fail the
/// test after 10 seconds.
fn eval_within_10_s(
    expr_str: &'static str,
    item: BTreeMap<String, AttributeValue>,
    values: HashMap<String, AttributeValue>,
) -> Result<bool, DynamoDbError> {
    within_10_s(&format!("`{expr_str}`"), move || {
        eval(expr_str, &item, HashMap::new(), values)
    })
}

/// A number with millions of digits, in a placeholder or in the item, is not
/// parsed as written: bigdecimal's parse is quadratic in the digit count, and
/// neither the placeholders nor a stored item are checked for numbers on
/// every path before a comparison. Such a number is not one the service can
/// store, and only `<>` is true for it.
#[test]
fn a_number_with_millions_of_digits_is_not_parsed() {
    let long = format!("1{}", "0".repeat(2_000_000));
    let item = BTreeMap::from([("n".to_owned(), AttributeValue::N("1".to_owned()))]);
    let values = HashMap::from([("v".to_owned(), AttributeValue::N(long.clone()))]);
    assert!(!eval_within_10_s("n < :v", item.clone(), values.clone()).unwrap());
    assert!(eval_within_10_s("n <> :v", item, values).unwrap());

    let item = BTreeMap::from([("n".to_owned(), AttributeValue::N(long))]);
    let values = HashMap::from([("v".to_owned(), AttributeValue::N("1".to_owned()))]);
    assert!(!eval_within_10_s("n > :v", item, values).unwrap());
}

/// A legacy `BETWEEN` bound with millions of trailing zeros is read through
/// the number check, at its value, and not parsed as written.
#[test]
fn a_bound_with_millions_of_trailing_zeros_compares_at_its_value() {
    let long = AttributeValue::N(format!("1.{}", "0".repeat(2_000_000)));
    let one = AttributeValue::N("1".to_owned());
    let order = within_10_s("a long bound", move || compare_orderable(&long, &one));
    assert_eq!(order, Some(Ordering::Equal));
}

/// A placeholder refused when the maps are built stays refused: a filter
/// does not read its text again for each item it compares.
#[test]
fn a_refused_placeholder_is_read_once_per_request() {
    let long = format!("1{}", "0".repeat(2_000_000));
    let matched = within_10_s("100 items against one refused placeholder", move || {
        let tokens = tokenize("n < :v").unwrap();
        let expr = parse_condition(&tokens).unwrap();
        let values = HashMap::from([("v".to_owned(), AttributeValue::N(long))]);
        let maps = ExpressionMaps::new(HashMap::new(), values);
        // The refusal is recorded, whatever the build's speed.
        assert_eq!(maps.get_parsed_numeric("v"), Some(ParsedNumber::Refused));
        (0..100)
            .map(|i| BTreeMap::from([("n".to_owned(), AttributeValue::N(i.to_string()))]))
            .filter(|item| evaluate_condition(&expr, item, &maps).unwrap())
            .count()
    });
    assert_eq!(matched, 0);
}

/// A stored number the service cannot store, as an older release could
/// store it, compares as a value of another type does: only `<>` is true, so
/// `<>` and `NOT (... = ...)` agree.
#[test]
fn a_stored_number_out_of_range_compares_only_as_not_equal() {
    for stored in ["1E126", "12345678901234567890123456789012345678901", "abc"] {
        let item = BTreeMap::from([("n".to_owned(), AttributeValue::N(stored.to_owned()))]);
        for (expr, expected) in [
            ("n = :v", false),
            ("n <> :v", true),
            ("NOT (n = :v)", true),
            ("n > :v", false),
            ("n < :v", false),
            ("n IN (:v)", false),
            ("n BETWEEN :v AND :v", false),
        ] {
            let values = HashMap::from([("v".to_owned(), AttributeValue::N("0".to_owned()))]);
            assert_eq!(
                eval(expr, &item, HashMap::new(), values).unwrap(),
                expected,
                "{expr}, n = {stored}"
            );
        }
    }
}

/// A number the service can store still compares numerically, in any
/// spelling.
#[test]
fn numbers_in_any_spelling_compare_by_value() {
    let item = BTreeMap::from([("n".to_owned(), AttributeValue::N("150".to_owned()))]);
    for (expr, v) in [
        ("n = :v", "1.5E2"),
        ("n = :v", "+150.00"),
        ("n < :v", "1E125"),
        ("n > :v", "1E-130"),
    ] {
        let values = HashMap::from([("v".to_owned(), AttributeValue::N(v.to_owned()))]);
        assert!(
            eval(expr, &item, HashMap::new(), values).unwrap(),
            "{expr} with :v = {v}"
        );
    }
}

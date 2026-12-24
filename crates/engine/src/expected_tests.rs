// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Tests of the legacy `Expected` desugaring.

use super::*;
use extenddb_core::types::ConditionalOperator;

fn make_expected(
    comparison_operator: Option<&str>,
    attribute_value_list: Option<Vec<AttributeValue>>,
    value: Option<AttributeValue>,
) -> ExpectedAttributeValue {
    ExpectedAttributeValue {
        value,
        exists: None,
        comparison_operator: comparison_operator.map(String::from),
        attribute_value_list,
    }
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_owned())
}

fn n(v: &str) -> AttributeValue {
    AttributeValue::N(v.to_owned())
}

fn ss(v: &str) -> AttributeValue {
    AttributeValue::SS([v.to_owned()].into())
}

fn desugar_tested(tested: ExpectedAttributeValue) -> Result<(Expr, ExpressionMaps), DynamoDbError> {
    let mut expected = HashMap::new();
    expected.insert("tested".to_owned(), tested);
    desugar_expected(&expected, ConditionalOperator::And)
}

fn message(result: Result<(Expr, ExpressionMaps), DynamoDbError>) -> String {
    match result {
        Err(DynamoDbError::ValidationException(text)) => text,
        other => panic!("expected a ValidationException, got {other:?}"),
    }
}

/// The texts measured in us-east-1 for an entry `tested` of a PutItem,
/// UpdateItem or DeleteItem: a wrong number of values (2026-11-13,
/// 2026-11-14 and 2026-11-17, and NOT_NULL with a one-value list on
/// 2026-12-13), both `Value` and `AttributeValueList` (2026-11-17), and
/// neither (2026-11-14). A wrong number of values of a type the operator
/// does not take gets the count text (2026-12-12 and 2026-12-14).
#[test]
fn refused_entries_get_the_measured_text() {
    const PREFIX: &str = "1 validation error detected: One or more parameter values were invalid: ";
    const BOTH: &str = "Value and AttributeValueList cannot be used together for Attribute: tested";
    const NEITHER: &str = "Value or AttributeValueList must be used with ComparisonOperator: EQ for Attribute: tested";
    let count = |op: &str| format!("Invalid number of argument(s) for the {op} ComparisonOperator");
    let two = || Some(vec![s("READY"), s("OTHER")]);
    let mut rows: Vec<(ExpectedAttributeValue, String)> = vec![
        (make_expected(Some("EQ"), Some(vec![]), None), count("EQ")),
        (make_expected(Some("EQ"), two(), None), count("EQ")),
        (make_expected(Some("NE"), two(), None), count("NE")),
        (make_expected(Some("IN"), Some(vec![]), None), count("IN")),
        (
            make_expected(Some("BETWEEN"), None, Some(s("READY"))),
            count("BETWEEN"),
        ),
        (
            make_expected(Some("BETWEEN"), Some(vec![s("x")]), None),
            count("BETWEEN"),
        ),
        (
            make_expected(Some("BETWEEN"), Some(vec![s("A"), s("M"), s("Z")]), None),
            count("BETWEEN"),
        ),
        (
            make_expected(Some("NULL"), None, Some(s("READY"))),
            count("NULL"),
        ),
        (
            make_expected(Some("NULL"), Some(vec![s("READY")]), None),
            count("NULL"),
        ),
        (
            make_expected(Some("NOT_NULL"), None, Some(s("READY"))),
            count("NOT_NULL"),
        ),
        (
            make_expected(Some("NOT_NULL"), Some(vec![s("READY")]), None),
            count("NOT_NULL"),
        ),
        (
            make_expected(Some("EQ"), Some(vec![s("READY")]), Some(s("READY"))),
            BOTH.to_owned(),
        ),
        (
            make_expected(Some("EQ"), Some(vec![]), Some(s("READY"))),
            BOTH.to_owned(),
        ),
        (
            make_expected(Some("NOT_NULL"), Some(vec![s("READY")]), Some(s("READY"))),
            BOTH.to_owned(),
        ),
        (make_expected(Some("EQ"), None, None), NEITHER.to_owned()),
        // An unknown operator gets the text of its value shape first
        // (measured 2026-11-17).
        (
            make_expected(Some("FOO"), None, None),
            "Value or AttributeValueList must be used with ComparisonOperator: FOO for Attribute: tested".to_owned(),
        ),
        (
            make_expected(Some("FOO"), Some(vec![s("READY")]), Some(s("READY"))),
            BOTH.to_owned(),
        ),
        (make_expected(Some("GT"), Some(vec![ss("a"), ss("b")]), None), count("GT")),
        (
            make_expected(Some("BETWEEN"), Some(vec![AttributeValue::Bool(true)]), None),
            count("BETWEEN"),
        ),
        (
            make_expected(Some("BEGINS_WITH"), Some(vec![n("1"), n("2")]), None),
            count("BEGINS_WITH"),
        ),
    ];
    for op in [
        "LE",
        "LT",
        "GE",
        "GT",
        "BEGINS_WITH",
        "CONTAINS",
        "NOT_CONTAINS",
    ] {
        rows.push((make_expected(Some(op), Some(vec![]), None), count(op)));
        rows.push((make_expected(Some(op), two(), None), count(op)));
    }
    for (tested, want) in rows {
        let label = format!("{tested:?}");
        let got = message(desugar_tested(tested));
        assert_eq!(got, format!("{PREFIX}{want}"), "{label}");
    }
}

/// An `AttributeValueList` with no `ComparisonOperator` gets its own text
/// alone and beside `Exists`, whatever the types of its values, and the
/// text for both fields beside a `Value`, also with an empty list. Both
/// come ahead of the nesting check of the list's values (measured
/// 2026-12-16 on `PutItem`, `UpdateItem` and `DeleteItem`), and ahead of a
/// number that does not parse (measured 2026-12-18). The values the
/// request parser refuses (#2339) never reach this check.
#[test]
fn a_list_without_an_operator_gets_the_measured_text() {
    const ONLY: &str = "1 validation error detected: One or more parameter values were invalid: AttributeValueList can only be used with a ComparisonOperator for Attribute: tested";
    const BOTH: &str = "1 validation error detected: One or more parameter values were invalid: Value and AttributeValueList cannot be used together for Attribute: tested";
    let exists = |exists, tested| ExpectedAttributeValue {
        exists: Some(exists),
        ..tested
    };
    let list = |values| make_expected(None, Some(values), None);
    let both = |values| make_expected(None, Some(values), Some(s("READY")));
    let mut deep = s("leaf");
    for _ in 0..33 {
        deep = AttributeValue::M(std::collections::BTreeMap::from([("n".to_owned(), deep)]));
    }
    let rows = [
        (list(vec![s("READY")]), ONLY),
        (list(vec![]), ONLY),
        (list(vec![s("READY"), n("1")]), ONLY),
        (list(vec![deep.clone()]), ONLY),
        (exists(true, list(vec![deep.clone()])), ONLY),
        (list(vec![n("abc")]), ONLY),
        (exists(true, list(vec![n("abc")])), ONLY),
        (exists(false, list(vec![s("READY")])), ONLY),
        (both(vec![deep]), BOTH),
        (both(vec![]), BOTH),
        (exists(true, both(vec![s("READY")])), BOTH),
        (exists(false, both(vec![s("READY")])), BOTH),
    ];
    for (tested, want) in rows {
        let label = format!("{tested:?}");
        assert_eq!(message(desugar_tested(tested)), want, "{label}");
    }
}

/// A field fault in `z` comes ahead of a value fault in `a`: a type the
/// operator does not take, values of two types, an inverted `BETWEEN`
/// range, a value beside `NOT_NULL` or a number that does not parse
/// (measured 2026-12-14 on `PutItem`, `UpdateItem` and `DeleteItem`,
/// 2026-12-16 for an `AttributeValueList` with no `ComparisonOperator`,
/// and 2026-12-18 for the number). `Exists` beside a
/// `ComparisonOperator` comes ahead of a `Value` beside an
/// `AttributeValueList` (2026-12-16). The `Exists` faults and the empty
/// entry were measured on 2026-12-24.
#[test]
fn a_field_fault_comes_ahead_of_a_value_fault_in_another_entry() {
    const PREFIX: &str = "1 validation error detected: One or more parameter values were invalid: ";
    let value_faults = [
        make_expected(Some("GT"), Some(vec![ss("a")]), None),
        make_expected(Some("IN"), Some(vec![s("x"), n("1")]), None),
        make_expected(Some("BETWEEN"), Some(vec![n("9"), n("1")]), None),
        make_expected(Some("NOT_NULL"), Some(vec![s("x")]), None),
        make_expected(Some("EQ"), Some(vec![n("abc")]), None),
    ];
    let field_faults = [
        (
            ExpectedAttributeValue {
                exists: Some(true),
                ..make_expected(Some("EQ"), Some(vec![s("x")]), None)
            },
            format!(
                "{PREFIX}Exists and ComparisonOperator cannot be used together for Attribute: z"
            ),
        ),
        (
            ExpectedAttributeValue {
                exists: Some(false),
                ..make_expected(None, None, Some(s("x")))
            },
            format!("{PREFIX}Value cannot be used when Exists is false for Attribute: z"),
        ),
        (
            ExpectedAttributeValue {
                exists: Some(true),
                ..make_expected(None, None, None)
            },
            format!("{PREFIX}Value must be provided when Exists is true for Attribute: z"),
        ),
        (
            make_expected(None, None, None),
            format!("{PREFIX}Value must be provided when Exists is null for Attribute: z"),
        ),
        (
            make_expected(Some("EQ"), Some(vec![s("x")]), Some(s("x"))),
            format!(
                "{PREFIX}Value and AttributeValueList cannot be used together for Attribute: z"
            ),
        ),
        (
            make_expected(Some("EQ"), None, None),
            format!(
                "{PREFIX}Value or AttributeValueList must be used with ComparisonOperator: EQ for Attribute: z"
            ),
        ),
        (
            make_expected(None, Some(vec![s("x")]), None),
            format!(
                "{PREFIX}AttributeValueList can only be used with a ComparisonOperator for Attribute: z"
            ),
        ),
        (
            ExpectedAttributeValue {
                exists: Some(true),
                ..make_expected(Some("EQ"), Some(vec![s("x")]), Some(s("x")))
            },
            format!(
                "{PREFIX}Exists and ComparisonOperator cannot be used together for Attribute: z"
            ),
        ),
    ];
    for a in &value_faults {
        for (z, want) in &field_faults {
            let expected =
                HashMap::from([("a".to_owned(), a.clone()), ("z".to_owned(), z.clone())]);
            let got = message(desugar_expected(&expected, ConditionalOperator::And));
            assert_eq!(&got, want, "a: {a:?}, z: {z:?}");
        }
    }
}

/// A wrong entry is refused beside a valid one, with no `ConditionalOperator`
/// (measured 2026-11-14): the two-entry PutItem of #1042.
#[test]
fn wrong_entry_beside_a_valid_one_is_refused() {
    let mut expected = HashMap::new();
    expected.insert(
        "a".to_owned(),
        make_expected(Some("BETWEEN"), Some(vec![s("x")]), None),
    );
    expected.insert(
        "b".to_owned(),
        make_expected(Some("EQ"), Some(vec![s("y")]), None),
    );
    assert_eq!(
        message(desugar_expected(&expected, ConditionalOperator::And)),
        format!(
            "1 validation error detected: {}",
            invalid_argument_count("BETWEEN")
        )
    );
}

/// The shapes that desugar. The service applied EQ, NE and IN with a
/// `Value` and BETWEEN with two values on 2026-11-14, and NOT_NULL with an
/// empty list or no field on 2026-11-17; NULL with no field was refused by
/// its condition on the seeded item (2026-11-17). NULL with an empty list
/// passed the value checks to the table lookup on 2026-12-13. One value
/// with the other operators, a list with IN and a one-value list with EQ
/// are the operators' documented shape.
#[test]
fn accepted_entries_desugar() {
    let one = |v: &str| Some(vec![s(v)]);
    let rows = vec![
        make_expected(Some("EQ"), None, Some(s("READY"))),
        make_expected(Some("EQ"), one("READY"), None),
        make_expected(Some("NE"), None, Some(s("READY"))),
        make_expected(Some("IN"), None, Some(s("READY"))),
        make_expected(Some("IN"), Some(vec![s("a"), s("b"), s("c")]), None),
        make_expected(Some("BETWEEN"), Some(vec![s("a"), s("z")]), None),
        make_expected(Some("LE"), one("z"), None),
        make_expected(Some("LT"), one("z"), None),
        make_expected(Some("GE"), one("a"), None),
        make_expected(Some("GT"), one("a"), None),
        make_expected(Some("BEGINS_WITH"), one("R"), None),
        make_expected(Some("CONTAINS"), one("R"), None),
        make_expected(Some("NOT_CONTAINS"), one("x"), None),
        make_expected(Some("NULL"), None, None),
        make_expected(Some("NULL"), Some(vec![]), None),
        make_expected(Some("NOT_NULL"), None, None),
        make_expected(Some("NOT_NULL"), Some(vec![]), None),
    ];
    for tested in rows {
        let label = format!("{tested:?}");
        let result = desugar_tested(tested);
        assert!(result.is_ok(), "{label}: {result:?}");
    }
}

fn exists_false() -> ExpectedAttributeValue {
    ExpectedAttributeValue {
        value: None,
        exists: Some(false),
        comparison_operator: None,
        attribute_value_list: None,
    }
}

/// Entries whose values the service sizes as an item's: 100 bytes for the
/// two strings, 16 for a 30-digit number (its text is 30), 10 for the
/// binary, 9 for the list, 7 for the map. Their names are 10 bytes.
fn valued_entries() -> (HashMap<String, ExpectedAttributeValue>, usize) {
    let s = |t: &str| AttributeValue::S(t.to_owned());
    let mut entries = HashMap::new();
    entries.insert(
        "v".to_owned(),
        make_expected(Some("EQ"), None, Some(s(&"y".repeat(50)))),
    );
    entries.insert(
        "w".to_owned(),
        make_expected(
            Some("BETWEEN"),
            Some(vec![s(&"a".repeat(25)), s(&"b".repeat(25))]),
            None,
        ),
    );
    entries.insert(
        "x".to_owned(),
        make_expected(None, None, Some(AttributeValue::N("1".repeat(30)))),
    );
    entries.insert(
        "y".to_owned(),
        make_expected(
            Some("EQ"),
            Some(vec![AttributeValue::B(b"0123456789".to_vec())]),
            None,
        ),
    );
    entries.insert(
        "z1".to_owned(),
        make_expected(
            Some("EQ"),
            Some(vec![AttributeValue::L(vec![
                s("ab"),
                AttributeValue::N("1".to_owned()),
            ])]),
            None,
        ),
    );
    entries.insert(
        "z2".to_owned(),
        make_expected(
            Some("EQ"),
            Some(vec![AttributeValue::M(std::collections::BTreeMap::from([
                ("k".to_owned(), s("ab")),
            ]))]),
            None,
        ),
    );
    entries.insert("é".to_owned(), exists_false());
    (entries, 10 + 50 + 50 + 16 + 10 + 9 + 7)
}

/// An `Expected` map whose names and values total `total` bytes.
fn expected_of_size(total: usize) -> HashMap<String, ExpectedAttributeValue> {
    let (mut entries, used) = valued_entries();
    let rest = total - used;
    let count = rest / 8 - 1;
    for i in 0..count {
        entries.insert(format!("n{i:07}"), exists_false());
    }
    entries.insert("r".repeat(rest - count * 8), exists_false());
    entries
}

#[test]
fn expected_size_counts_names_and_values_up_to_the_item_limit() {
    let limits = LimitsConfig::default();
    assert_eq!(limits.max_item_size_bytes, 409_600);
    let at_limit = expected_of_size(409_600);
    assert!(validate_expected_size(Some(&at_limit), &limits).is_ok());
    let over = expected_of_size(409_601);
    match validate_expected_size(Some(&over), &limits) {
        Err(DynamoDbError::ValidationException(msg)) => {
            assert_eq!(msg, "Item size has exceeded the maximum allowed size");
        }
        other => panic!("expected the size refusal, got {other:?}"),
    }
    assert!(validate_expected_size(None, &limits).is_ok());
}

#[test]
fn value_shorthand_without_comparison_operator() {
    // Legacy shorthand: Value only (no ComparisonOperator) → EQ.
    let mut expected = HashMap::new();
    expected.insert(
        "attr".to_owned(),
        make_expected(None, None, Some(AttributeValue::N("42".to_owned()))),
    );
    let result = desugar_expected(&expected, ConditionalOperator::And);
    assert!(result.is_ok());
}

/// A field fault in entry `z` gets the answer it gets alone when entry `a`
/// holds a value nested 33 levels (measured 2026-12-14 on `PutItem`,
/// `UpdateItem` and `DeleteItem`, each request twice), `{"Exists": true}`
/// with no `Value` included (2026-12-24).
#[test]
fn a_field_fault_comes_ahead_of_a_deep_value_in_another_entry() {
    let mut deep = s("leaf");
    for _ in 0..33 {
        deep = AttributeValue::M(std::collections::BTreeMap::from([("a".to_owned(), deep)]));
    }
    let deep_entry = make_expected(None, None, Some(deep));
    assert_eq!(
        message(desugar_tested(deep_entry.clone())),
        "1 validation error detected: Nesting Levels have exceeded supported limits: \
         Attributes in the item have nested levels beyond supported limit"
    );
    let exists = |exists, tested| ExpectedAttributeValue {
        exists: Some(exists),
        ..tested
    };
    let faults = [
        exists(false, make_expected(None, None, Some(s("1")))),
        exists(true, make_expected(Some("EQ"), Some(vec![s("1")]), None)),
        exists(true, make_expected(None, None, None)),
        make_expected(None, None, None),
        make_expected(None, Some(vec![s("1")]), None),
        make_expected(Some("EQ"), Some(vec![s("1")]), Some(s("1"))),
        make_expected(Some("EQ"), None, None),
    ];
    for fault in faults {
        let label = format!("{fault:?}");
        let alone = HashMap::from([("z".to_owned(), fault.clone())]);
        let beside = HashMap::from([
            ("a".to_owned(), deep_entry.clone()),
            ("z".to_owned(), fault),
        ]);
        assert_eq!(
            message(desugar_expected(&beside, ConditionalOperator::And)),
            message(desugar_expected(&alone, ConditionalOperator::And)),
            "{label}"
        );
    }
}

/// The numbers of each value, then its depth, one value after another in
/// list order (measured 2026-12-18 on `PutItem`, `UpdateItem` and
/// `DeleteItem`, each request twice). The service reads two entries in no
/// fixed order; here they are read in name order.
#[test]
fn each_value_gets_its_number_check_then_its_depth_check() {
    const NEST: &str = "1 validation error detected: Nesting Levels have exceeded supported limits: \
         Attributes in the item have nested levels beyond supported limit";
    let number = |text: &str| {
        format!(
            "1 validation error detected: The parameter cannot be converted to a numeric value: {text}"
        )
    };
    let deep = |leaf: AttributeValue| {
        let mut value = leaf;
        for _ in 0..33 {
            value = AttributeValue::M(std::collections::BTreeMap::from([("n".to_owned(), value)]));
        }
        value
    };
    let in_list = |values: Vec<AttributeValue>| make_expected(Some("IN"), Some(values), None);
    let rows = [
        (in_list(vec![deep(s("leaf")), n("bob")]), NEST.to_owned()),
        (in_list(vec![n("bob"), deep(s("leaf"))]), number("bob")),
        (
            in_list(vec![n("1"), deep(s("leaf")), n("bob")]),
            NEST.to_owned(),
        ),
        (
            make_expected(None, None, Some(deep(n("bob")))),
            number("bob"),
        ),
        (
            ExpectedAttributeValue {
                exists: Some(true),
                ..make_expected(None, None, Some(n("bob")))
            },
            number("bob"),
        ),
        (
            make_expected(Some("EQ"), None, Some(n("bob"))),
            number("bob"),
        ),
    ];
    for (tested, want) in rows {
        let label = format!("{tested:?}");
        assert_eq!(message(desugar_tested(tested)), want, "{label}");
    }
    let two = HashMap::from([
        ("b".to_owned(), make_expected(None, None, Some(n("abc")))),
        ("a".to_owned(), make_expected(None, None, Some(n("xyz")))),
    ]);
    assert_eq!(
        message(desugar_expected(&two, ConditionalOperator::And)),
        number("xyz")
    );
    // An unknown operator in `a` is refused after the number and depth
    // checks of the values of a later entry. The service answered either
    // entry (2026-12-18, eight sends of each request per operation). A later
    // value of 32 maps or 32 lists passes the depth check, and the operator
    // is refused with the enum text of the operator, as on the service
    // (2026-12-19, four sends of each request per operation).
    let bob = || make_expected(None, None, Some(n("bob")));
    let (mut maps_32, mut lists_32) = (s("leaf"), s("leaf"));
    for _ in 0..32 {
        maps_32 = AttributeValue::M([("n".to_owned(), maps_32)].into());
        lists_32 = AttributeValue::L(vec![lists_32]);
    }
    let unknown = format!(
        "1 validation error detected: {}",
        unknown_operator("FOO", "a")
    );
    for (op, later, shape, entry, want) in [
        ("FOO", "b", "N bob", bob(), number("bob")),
        ("FOO", "z", "N bob", bob(), number("bob")),
        ("eq", "b", "N bob", bob(), number("bob")),
        (
            "FOO",
            "b",
            "IN [M33, N bob]",
            in_list(vec![deep(s("leaf")), n("bob")]),
            NEST.to_owned(),
        ),
        (
            "FOO",
            "b",
            "M33",
            make_expected(None, None, Some(deep(s("leaf")))),
            NEST.to_owned(),
        ),
        (
            "FOO",
            "b",
            "M32",
            make_expected(None, None, Some(maps_32)),
            unknown.clone(),
        ),
        (
            "FOO",
            "b",
            "L32",
            make_expected(None, None, Some(lists_32)),
            unknown.clone(),
        ),
    ] {
        let two = HashMap::from([
            (
                "a".to_owned(),
                make_expected(Some(op), Some(vec![s("x")]), None),
            ),
            (later.to_owned(), entry),
        ]);
        let got = message(desugar_expected(&two, ConditionalOperator::And));
        assert_eq!(got, want, "{op} beside {later}: {shape}");
    }
}

/// The enum text of an unknown `ComparisonOperator` in the entry `attr`.
fn unknown_operator(op: &str, attr: &str) -> String {
    format!(
        "Value '{op}' at 'expected.{attr}.member.comparisonOperator' failed to satisfy constraint: \
         Member must satisfy enum value set: [IN, NULL, BETWEEN, LT, NOT_CONTAINS, EQ, GT, NOT_NULL, NE, LE, BEGINS_WITH, GE, CONTAINS]"
    )
}

#[path = "expected_field_tests.rs"]
mod field_texts;

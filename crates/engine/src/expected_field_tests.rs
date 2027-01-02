// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Tests of the texts of the field faults of a legacy `Expected` entry.

use super::*;

/// The `Exists` faults, the empty entry and an unknown `ComparisonOperator`
/// of an entry `tested`, measured in us-east-1 on 2026-12-24 on `PutItem`,
/// `UpdateItem` and `DeleteItem`, on a table that holds the item and on one
/// that does not exist, each request twice. `Exists` true with no `Value`
/// is refused whether the item holds the attribute or not.
#[test]
fn exists_faults_empty_entry_and_unknown_operator_get_the_measured_text() {
    const PREFIX: &str = "1 validation error detected: One or more parameter values were invalid: ";
    let exists = |exists, tested| ExpectedAttributeValue {
        exists: Some(exists),
        ..tested
    };
    let rows = [
        (
            exists(
                true,
                make_expected(Some("EQ"), Some(vec![s("READY")]), None),
            ),
            format!(
                "{PREFIX}Exists and ComparisonOperator cannot be used together for Attribute: tested"
            ),
        ),
        (
            exists(false, make_expected(Some("NULL"), None, None)),
            format!(
                "{PREFIX}Exists and ComparisonOperator cannot be used together for Attribute: tested"
            ),
        ),
        (
            make_expected(None, None, None),
            format!("{PREFIX}Value must be provided when Exists is null for Attribute: tested"),
        ),
        (
            exists(false, make_expected(None, None, Some(s("READY")))),
            format!("{PREFIX}Value cannot be used when Exists is false for Attribute: tested"),
        ),
        (
            exists(false, make_expected(None, None, Some(n("abc")))),
            format!("{PREFIX}Value cannot be used when Exists is false for Attribute: tested"),
        ),
        (
            exists(true, make_expected(None, None, None)),
            format!("{PREFIX}Value must be provided when Exists is true for Attribute: tested"),
        ),
        (
            make_expected(Some("FOO"), Some(vec![s("READY")]), None),
            format!(
                "1 validation error detected: {}",
                unknown_operator("FOO", "tested")
            ),
        ),
        (
            make_expected(Some("BOGUS"), None, Some(s("READY"))),
            format!(
                "1 validation error detected: {}",
                unknown_operator("BOGUS", "tested")
            ),
        ),
        (
            make_expected(Some("eq"), Some(vec![s("READY")]), None),
            format!(
                "1 validation error detected: {}",
                unknown_operator("eq", "tested")
            ),
        ),
    ];
    for (tested, want) in rows {
        let label = format!("{tested:?}");
        assert_eq!(message(desugar_tested(tested)), want, "{label}");
    }
    // `Exists` true with no `Value` in `a` comes ahead of an unknown
    // operator in `b`, and in `z` ahead of a number in `a`.
    let two = HashMap::from([
        (
            "a".to_owned(),
            exists(true, make_expected(None, None, None)),
        ),
        (
            "b".to_owned(),
            make_expected(Some("FOO"), Some(vec![s("x")]), None),
        ),
    ]);
    assert_eq!(
        message(desugar_expected(&two, ConditionalOperator::And)),
        format!("{PREFIX}Value must be provided when Exists is true for Attribute: a")
    );
    let two = HashMap::from([
        ("a".to_owned(), make_expected(None, None, Some(n("abc")))),
        (
            "z".to_owned(),
            exists(true, make_expected(None, None, None)),
        ),
    ]);
    assert_eq!(
        message(desugar_expected(&two, ConditionalOperator::And)),
        format!("{PREFIX}Value must be provided when Exists is true for Attribute: z")
    );
}

/// In the older form an entry's value nested past the limit comes ahead of a
/// field fault in a later entry, and a field fault comes ahead of the depth
/// of its own value and of a later entry's. The entries come in Java
/// `HashMap` order: `a` before `z`, `d` before `ca`, `q` before `b`, and `d`
/// before `ca` and `b`, which share a bucket and keep the request's order
/// (measured 2026-12-24 and 2026-12-31 on `PutItem`,
/// `UpdateItem` and `DeleteItem` with values of 62 maps, each request twice).
#[test]
fn the_older_form_puts_an_earlier_deep_value_ahead_of_a_field_fault() {
    const PREFIX: &str = "1 validation error detected: One or more parameter values were invalid: ";
    const NEST: &str = "1 validation error detected: Nesting Levels have exceeded supported limits: \
         Attributes in the item have nested levels beyond supported limit";
    let mut deep = s("leaf");
    for _ in 0..62 {
        deep = AttributeValue::M([("a".to_owned(), deep)].into());
    }
    let exists = |exists, tested| ExpectedAttributeValue {
        exists: Some(exists),
        ..tested
    };
    let deep_entry = make_expected(None, None, Some(deep.clone()));
    let deep_list = make_expected(Some("EQ"), Some(vec![deep.clone()]), None);
    let empty = make_expected(None, None, None);
    let answer = |entries: &[(&str, &ExpectedAttributeValue)]| {
        let entries: Vec<_> = entries
            .iter()
            .map(|(name, entry)| ((*name).to_owned(), (*entry).clone()))
            .collect();
        let map: HashMap<_, _> = entries.iter().cloned().collect();
        let err = desugar_expected(&map, ConditionalOperator::And).expect_err("refused");
        message(Err(older_form_expected_fault(&entries, err)))
    };
    for (z, text) in [
        (
            exists(true, empty.clone()),
            "Value must be provided when Exists is true for Attribute: z",
        ),
        (
            empty.clone(),
            "Value must be provided when Exists is null for Attribute: z",
        ),
        (
            exists(false, make_expected(None, None, Some(s("x")))),
            "Value cannot be used when Exists is false for Attribute: z",
        ),
    ] {
        assert_eq!(
            answer(&[("a", &deep_entry), ("z", &z)]),
            NEST,
            "{z:?} after a deep value"
        );
        assert_eq!(
            answer(&[("a", &z), ("z", &deep_entry)]),
            format!("{PREFIX}{}", text.replace(": z", ": a")),
            "{z:?} before"
        );
    }
    let own = exists(false, make_expected(None, None, Some(deep.clone())));
    assert_eq!(
        answer(&[("a", &own)]),
        format!("{PREFIX}Value cannot be used when Exists is false for Attribute: a")
    );
    // An earlier `AttributeValueList` of 62 maps comes ahead too.
    assert_eq!(answer(&[("a", &deep_list), ("z", &empty)]), NEST);
    assert_eq!(
        answer(&[("z", &deep_list), ("a", &empty)]),
        format!("{PREFIX}Value must be provided when Exists is null for Attribute: a")
    );
    // Hash order, where it differs from name order.
    let exists_true = exists(true, empty.clone());
    let deep_true = exists(true, make_expected(None, None, Some(deep)));
    for (entries, text) in [
        (
            vec![("ca", &deep_entry), ("d", &empty)],
            "Value must be provided when Exists is null for Attribute: d",
        ),
        (vec![("d", &deep_entry), ("ca", &empty)], ""),
        (vec![("d", &deep_entry), ("ca", &exists_true)], ""),
        (
            vec![("ca", &deep_entry), ("d", &exists_true)],
            "Value must be provided when Exists is true for Attribute: d",
        ),
        (
            vec![("b", &deep_true), ("q", &empty)],
            "Value must be provided when Exists is null for Attribute: q",
        ),
        (vec![("b", &exists_true), ("q", &deep_true)], ""),
        (
            vec![("b", &deep_entry), ("ca", &empty), ("d", &empty)],
            "Value must be provided when Exists is null for Attribute: d",
        ),
        (
            vec![("ca", &exists_true), ("b", &empty), ("d", &deep_entry)],
            "",
        ),
    ] {
        let expected = if text.is_empty() {
            NEST.to_owned()
        } else {
            format!("{PREFIX}{text}")
        };
        assert_eq!(answer(&entries), expected, "{entries:?}");
    }
    // An error that is not a field fault stays as it is.
    let other = DynamoDbError::ValidationException("other".to_owned());
    let after = vec![("a".to_owned(), deep_entry), ("z".to_owned(), empty)];
    assert_eq!(
        message(Err(older_form_expected_fault(&after, other))),
        "other"
    );
}

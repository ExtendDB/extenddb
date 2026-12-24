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

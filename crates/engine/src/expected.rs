// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Legacy `Expected` parameter desugaring.
//!
//! Converts the pre-expression `Expected` map into a `ConditionExpression` AST
//! and `ExpressionMaps`. This allows the storage layer to use a single code path
//! for both legacy and expression-based conditions.

use std::collections::HashMap;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{CompareOp, Expr, ExpressionMaps, PathElement};
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{
    AttributeValue, ConditionalOperator, ExpectedAttributeValue, attribute_value_size,
};
use extenddb_core::validation::number::operations::single_write;

/// Desugar a legacy `Expected` map into a condition expression AST and maps.
///
/// `DynamoDB` rejects requests that specify both `Expected` and `ConditionExpression`.
/// The caller must enforce this before calling this function.
///
/// # Errors
///
/// Returns `ValidationException` for invalid `Expected` entries.
pub fn desugar_expected(
    expected: &HashMap<String, ExpectedAttributeValue>,
    conditional_operator: ConditionalOperator,
) -> Result<(Expr, ExpressionMaps), DynamoDbError> {
    if expected.is_empty() {
        return Err(DynamoDbError::ValidationException(
            "Expected must not be empty".to_owned(),
        ));
    }

    let mut conditions = Vec::new();
    let mut value_map = HashMap::new();
    let mut placeholder_counter = 0u32;

    // Sort by attribute name for deterministic condition ordering.
    let mut sorted_entries: Vec<_> = expected.iter().collect();
    sorted_entries.sort_by_key(|(name, _)| *name);

    // The service answers a shape fault in one entry ahead of a value fault
    // in another (measured 2026-12-14, us-east-1).
    for (attr_name, expected_val) in &sorted_entries {
        check_shape(attr_name, expected_val)?;
    }

    for (attr_name, expected_val) in sorted_entries {
        let path = Expr::Path(vec![PathElement::Attribute(attr_name.clone())]);

        let condition = desugar_one(
            &path,
            expected_val,
            &mut value_map,
            &mut placeholder_counter,
        )?;
        conditions.push(condition);
    }

    let combined = combine_conditions(conditions, conditional_operator);
    let maps = ExpressionMaps::new(HashMap::new(), value_map);

    Ok((combined, maps))
}

/// Refuse an `Expected` map larger than the item size limit.
///
/// The service sizes the map as it sizes an item: the UTF-8 bytes of every
/// attribute name, plus the size of every `Value` and `AttributeValueList`
/// member under the item sizing rules. A PutItem, UpdateItem or DeleteItem
/// whose map exceeds `max_item_size_bytes` is refused after the table lookup
/// and the key checks, and before the condition is evaluated (measured
/// 2026-12-11, us-east-1). `ScanFilter` and `QueryFilter` have no such limit.
///
/// # Errors
///
/// Returns `ValidationException` when the map exceeds `max_item_size_bytes`.
pub fn validate_expected_size(
    expected: Option<&HashMap<String, ExpectedAttributeValue>>,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    let mut size = 0usize;
    for (name, entry) in expected.into_iter().flatten() {
        size += name.len();
        size += entry.value.iter().map(attribute_value_size).sum::<usize>();
        size += entry
            .attribute_value_list
            .iter()
            .flatten()
            .map(attribute_value_size)
            .sum::<usize>();
        if size > limits.max_item_size_bytes {
            return Err(DynamoDbError::ValidationException(
                "Item size has exceeded the maximum allowed size".to_owned(),
            ));
        }
    }
    Ok(())
}

/// The text `DynamoDB` gives a `ComparisonOperator` with the wrong number of values.
fn invalid_argument_count(op: &str) -> String {
    format!(
        "One or more parameter values were invalid: Invalid number of argument(s) for the {op} ComparisonOperator"
    )
}

/// The text of an entry with a `Value` and an `AttributeValueList`, up to the
/// attribute name.
pub const VALUE_AND_LIST: &str = "One or more parameter values were invalid: Value and AttributeValueList cannot be used together for Attribute: ";

/// The text of an entry with an `AttributeValueList` and no
/// `ComparisonOperator`, up to the attribute name.
pub const LIST_WITHOUT_OPERATOR: &str = "One or more parameter values were invalid: AttributeValueList can only be used with a ComparisonOperator for Attribute: ";

/// The checks of the fields an entry holds, in this order: `Exists` beside a
/// `ComparisonOperator`; a `Value` beside an `AttributeValueList`; an
/// `AttributeValueList` with no `ComparisonOperator`, beside `Exists` or not,
/// whatever the types of its values; `Exists` false beside a `Value`; neither
/// a `Value` nor a `ComparisonOperator`; and a `ComparisonOperator` beside
/// neither when it takes values. The service checks the two
/// `AttributeValueList` cases in this place (measured 2026-12-16 on `PutItem`,
/// `UpdateItem` and `DeleteItem`). Here a value in the list that the request
/// parser refuses (`{}`, a value with two types, an empty set; #2339) gets its
/// own refusal first.
fn check_shape(attr_name: &str, expected: &ExpectedAttributeValue) -> Result<(), DynamoDbError> {
    if expected.exists.is_some() && expected.comparison_operator.is_some() {
        return Err(DynamoDbError::ValidationException(
            "One or more parameter values were invalid: Exists and ComparisonOperator cannot be used together"
                .to_owned(),
        ));
    }
    match (&expected.attribute_value_list, &expected.value) {
        (Some(_), Some(_)) => {
            return Err(single_write(format!("{VALUE_AND_LIST}{attr_name}")));
        }
        (Some(_), None) if expected.comparison_operator.is_none() => {
            return Err(single_write(format!("{LIST_WITHOUT_OPERATOR}{attr_name}")));
        }
        _ => {}
    }
    if let Some(exists) = expected.exists {
        if !exists && expected.value.is_some() {
            return Err(DynamoDbError::ValidationException(
                "One or more parameter values were invalid: Value cannot be used when Exists is set to false"
                    .to_owned(),
            ));
        }
        return Ok(());
    }
    let Some(op_str) = expected.comparison_operator.as_deref() else {
        if expected.value.is_none() {
            return Err(DynamoDbError::ValidationException(
                "One or more parameter values were invalid: Value or ComparisonOperator must be specified"
                    .to_owned(),
            ));
        }
        return Ok(());
    };
    match (&expected.attribute_value_list, &expected.value) {
        (None, None) if !matches!(op_str, "NULL" | "NOT_NULL") => Err(single_write(format!(
            "One or more parameter values were invalid: Value or AttributeValueList must be used with ComparisonOperator: {op_str} for Attribute: {attr_name}"
        ))),
        _ => Ok(()),
    }
}

/// A `ValidationException` of a check of an `Expected` value, with the prefix
/// `PutItem`, `UpdateItem` and `DeleteItem` give its text. Any other error
/// stays as it is.
fn prefixed(err: DynamoDbError) -> DynamoDbError {
    match err {
        DynamoDbError::ValidationException(text) => single_write(text),
        other => other,
    }
}

/// The number and nesting checks of an `Expected` value, with the prefix
/// `PutItem`, `UpdateItem` and `DeleteItem` give their texts: the value's
/// numbers, then its depth (measured 2026-12-12 and 2026-12-18).
fn check_value(value: &AttributeValue) -> Result<(), DynamoDbError> {
    extenddb_core::validation::number::operations::expected_value(value)?;
    extenddb_core::validation::validate_expression_value_nesting_depth(value).map_err(prefixed)
}

/// Desugar a single `ExpectedAttributeValue` into a condition expression.
///
/// The `Value` of an entry, and every value of an entry with a
/// `ComparisonOperator` whatever the operator, may hold 32 nested maps or
/// lists, one more than an item attribute. A deeper value is refused with the
/// nesting text after the field checks of every entry ([`check_shape`]) and
/// ahead of the operator and value count checks of its own entry. The refusal
/// comes before the table lookup, so a table that does not exist gets it too
/// (measured 2026-12-12 on `PutItem`, `UpdateItem` and `DeleteItem`). The text
/// carries the `1 validation error detected: ` prefix ([`check_value`]).
///
/// The numbers of each value are read right before its depth, one value after
/// another in list order: a value of 33 maps or lists ahead of a number that
/// does not parse gets the nesting text, and a number inside such a value gets
/// the number text. So the numbers also come after the field checks of every
/// entry, and after the `ConditionalOperator`, `ExpressionAttributeValues`,
/// `ExpressionAttributeNames`, table name and `AttributeUpdates` action checks
/// that the handlers run first (measured 2026-12-18 on `PutItem`, `UpdateItem`
/// and `DeleteItem`, on a table that does not exist).
/// The service sends the text alone when the members of the request that the
/// operation reads are 128 JSON levels deep or more (measured 2026-12-14), and
/// the server's handler removes the prefix there.
#[allow(clippy::too_many_lines)]
fn desugar_one(
    path: &Expr,
    expected: &ExpectedAttributeValue,
    values: &mut HashMap<String, AttributeValue>,
    counter: &mut u32,
) -> Result<Expr, DynamoDbError> {
    // Case 1: Exists = true/false
    if let Some(exists) = expected.exists {
        // Exists: true + Value → EQ comparison (legacy shorthand)
        if exists && let Some(val) = &expected.value {
            check_value(val)?;
            let placeholder = next_placeholder(counter);
            values.insert(placeholder.clone(), val.clone());
            return Ok(Expr::Compare {
                left: Box::new(path.clone()),
                op: CompareOp::Eq,
                right: Box::new(Expr::Placeholder(placeholder)),
            });
        }
        let fn_name = if exists {
            "attribute_exists"
        } else {
            "attribute_not_exists"
        };
        return Ok(Expr::Function {
            name: fn_name.to_owned(),
            args: vec![path.clone()],
        });
    }

    // Case 2: Value shorthand (no ComparisonOperator) → EQ
    if expected.comparison_operator.is_none()
        && let Some(val) = &expected.value
    {
        check_value(val)?;
        let placeholder = next_placeholder(counter);
        values.insert(placeholder.clone(), val.clone());
        return Ok(Expr::Compare {
            left: Box::new(path.clone()),
            op: CompareOp::Eq,
            right: Box::new(Expr::Placeholder(placeholder)),
        });
    }

    // Case 3: ComparisonOperator. `Value` counts as a list of one (the Java
    // SDK sends `Value` for Expected conditions on set attributes,
    // REQ-DATA-013), an empty list as zero values, and NULL and NOT_NULL take
    // zero values (measured in us-east-1 on 2026-11-14 and 2026-11-17).
    let Some(op_str) = expected.comparison_operator.as_deref() else {
        return Err(DynamoDbError::ValidationException(
            "One or more parameter values were invalid: Value or ComparisonOperator must be specified"
                .to_owned(),
        ));
    };
    let value_as_list;
    let vals: &[AttributeValue] = match (expected.attribute_value_list.as_deref(), &expected.value)
    {
        (Some(list), _) => list,
        (None, Some(v)) => {
            value_as_list = [v.clone()];
            &value_as_list
        }
        (None, None) => &[],
    };
    vals.iter().try_for_each(check_value)?;
    let count_ok = match op_str {
        "EQ" | "NE" | "LE" | "LT" | "GE" | "GT" | "BEGINS_WITH" | "CONTAINS" | "NOT_CONTAINS" => {
            vals.len() == 1
        }
        "BETWEEN" => vals.len() == 2,
        "IN" => !vals.is_empty(),
        "NULL" | "NOT_NULL" => vals.is_empty(),
        other => {
            return Err(DynamoDbError::ValidationException(format!(
                "One or more parameter values were invalid: unknown ComparisonOperator: {other}"
            )));
        }
    };
    if !count_ok {
        return Err(single_write(invalid_argument_count(op_str)));
    }
    // The value checks of `ScanFilter` follow the value count above, as on
    // the service: a type the operator does not take, values of two types,
    // and a `BETWEEN` range whose lower bound is above its upper bound. The
    // service sends each after `1 validation error detected: `, also for a
    // table that does not exist (measured 2026-12-12 and 2026-12-13 on
    // PutItem, UpdateItem and DeleteItem). The count above is the only count
    // check of an entry.
    crate::legacy_filter::validate_legacy_values(op_str, vals).map_err(prefixed)?;

    match op_str {
        "EQ" | "NE" | "LE" | "LT" | "GE" | "GT" => {
            let op = match op_str {
                "EQ" => CompareOp::Eq,
                "NE" => CompareOp::Ne,
                "LE" => CompareOp::Le,
                "LT" => CompareOp::Lt,
                "GE" => CompareOp::Ge,
                "GT" => CompareOp::Gt,
                _ => unreachable!(),
            };
            let placeholder = next_placeholder(counter);
            values.insert(placeholder.clone(), vals[0].clone());
            Ok(Expr::Compare {
                left: Box::new(path.clone()),
                op,
                right: Box::new(Expr::Placeholder(placeholder)),
            })
        }
        "BETWEEN" => {
            let p_low = next_placeholder(counter);
            let p_high = next_placeholder(counter);
            values.insert(p_low.clone(), vals[0].clone());
            values.insert(p_high.clone(), vals[1].clone());
            Ok(Expr::Between {
                operand: Box::new(path.clone()),
                low: Box::new(Expr::Placeholder(p_low)),
                high: Box::new(Expr::Placeholder(p_high)),
            })
        }
        "BEGINS_WITH" => {
            let placeholder = next_placeholder(counter);
            values.insert(placeholder.clone(), vals[0].clone());
            Ok(Expr::Function {
                name: "begins_with".to_owned(),
                args: vec![path.clone(), Expr::Placeholder(placeholder)],
            })
        }
        "CONTAINS" => {
            let placeholder = next_placeholder(counter);
            values.insert(placeholder.clone(), vals[0].clone());
            Ok(Expr::Function {
                name: "contains".to_owned(),
                args: vec![path.clone(), Expr::Placeholder(placeholder)],
            })
        }
        "NOT_CONTAINS" => {
            let placeholder = next_placeholder(counter);
            values.insert(placeholder.clone(), vals[0].clone());
            Ok(not_contains(path, placeholder))
        }
        "IN" => {
            let list: Vec<Expr> = vals
                .iter()
                .map(|v| {
                    let p = next_placeholder(counter);
                    values.insert(p.clone(), v.clone());
                    Expr::Placeholder(p)
                })
                .collect();
            Ok(Expr::In {
                operand: Box::new(path.clone()),
                list,
            })
        }
        "NOT_NULL" => Ok(Expr::Function {
            name: "attribute_exists".to_owned(),
            args: vec![path.clone()],
        }),
        "NULL" => Ok(Expr::Function {
            name: "attribute_not_exists".to_owned(),
            args: vec![path.clone()],
        }),
        _ => unreachable!(),
    }
}

/// Combine multiple conditions with AND or OR.
fn combine_conditions(conditions: Vec<Expr>, op: ConditionalOperator) -> Expr {
    let join = match op {
        ConditionalOperator::And => Expr::And,
        ConditionalOperator::Or => Expr::Or,
    };
    Expr::join_balanced(conditions, join).expect("an empty Expected is refused before this")
}

/// Generate a unique placeholder name for desugared values.
fn next_placeholder(counter: &mut u32) -> String {
    let name = format!("__expected_{counter}");
    *counter += 1;
    name
}

/// The legacy `NOT_CONTAINS` condition (`Expected`, `ScanFilter` and
/// `QueryFilter`): `attribute_exists(path) AND NOT contains(path, value)`. A
/// missing attribute fails it, where the expression `NOT contains(path, :v)`
/// holds of a missing attribute (measured 2026-12-11).
pub(crate) fn not_contains(path: &Expr, placeholder: String) -> Expr {
    let exists = Expr::Function {
        name: "attribute_exists".to_owned(),
        args: vec![path.clone()],
    };
    let contains = Expr::Function {
        name: "contains".to_owned(),
        args: vec![path.clone(), Expr::Placeholder(placeholder)],
    };
    Expr::And(Box::new(exists), Box::new(Expr::Not(Box::new(contains))))
}

#[cfg(test)]
#[path = "not_contains_tests.rs"]
mod not_contains_tests;

#[cfg(test)]
mod tests {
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

    fn desugar_tested(
        tested: ExpectedAttributeValue,
    ) -> Result<(Expr, ExpressionMaps), DynamoDbError> {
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
        const PREFIX: &str =
            "1 validation error detected: One or more parameter values were invalid: ";
        const BOTH: &str =
            "Value and AttributeValueList cannot be used together for Attribute: tested";
        const NEITHER: &str = "Value or AttributeValueList must be used with ComparisonOperator: EQ for Attribute: tested";
        let count =
            |op: &str| format!("Invalid number of argument(s) for the {op} ComparisonOperator");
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
    /// entry get the texts of #1077.
    #[test]
    fn a_field_fault_comes_ahead_of_a_value_fault_in_another_entry() {
        const PREFIX: &str =
            "1 validation error detected: One or more parameter values were invalid: ";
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
                "One or more parameter values were invalid: Exists and ComparisonOperator cannot be used together".to_owned(),
            ),
            (
                ExpectedAttributeValue {
                    exists: Some(false),
                    ..make_expected(None, None, Some(s("x")))
                },
                "One or more parameter values were invalid: Value cannot be used when Exists is set to false".to_owned(),
            ),
            (
                make_expected(None, None, None),
                "One or more parameter values were invalid: Value or ComparisonOperator must be specified".to_owned(),
            ),
            (
                make_expected(Some("EQ"), Some(vec![s("x")]), Some(s("x"))),
                format!("{PREFIX}Value and AttributeValueList cannot be used together for Attribute: z"),
            ),
            (
                make_expected(Some("EQ"), None, None),
                format!("{PREFIX}Value or AttributeValueList must be used with ComparisonOperator: EQ for Attribute: z"),
            ),
            (
                make_expected(None, Some(vec![s("x")]), None),
                format!("{PREFIX}AttributeValueList can only be used with a ComparisonOperator for Attribute: z"),
            ),
            (
                ExpectedAttributeValue {
                    exists: Some(true),
                    ..make_expected(Some("EQ"), Some(vec![s("x")]), Some(s("x")))
                },
                "One or more parameter values were invalid: Exists and ComparisonOperator cannot be used together".to_owned(),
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
    /// `UpdateItem` and `DeleteItem`, each request twice). The service also
    /// answers `{"Exists": true}` with no `Value` first, which the engine
    /// does not refuse (#1077).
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
                value =
                    AttributeValue::M(std::collections::BTreeMap::from([("n".to_owned(), value)]));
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
    }
}

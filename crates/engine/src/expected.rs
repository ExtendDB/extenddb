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
use extenddb_core::validation::number::operations::{expected_value, single_write};

use crate::older_form::COMPARISON_OPERATORS;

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

    for (i, (attr_name, expected_val)) in sorted_entries.iter().enumerate() {
        // An entry with an unknown `ComparisonOperator` is refused after the
        // number and depth checks of the values of the entries after it
        // ([`check_value`]). The service answered its text for the operator
        // or the fault of a value of another entry, from one request to the
        // next: the number text, or the nesting text for a value of 33 levels
        // (measured 2026-12-18). The engine's text for the operator is not
        // the service's (#1077), so the fault of the value is the answer that
        // matches.
        if expected_val
            .comparison_operator
            .as_deref()
            .is_some_and(|op| !COMPARISON_OPERATORS.contains(&op))
        {
            for (_, later) in &sorted_entries[i + 1..] {
                later
                    .value
                    .iter()
                    .chain(later.attribute_value_list.iter().flatten())
                    .try_for_each(check_value)?;
            }
        }
        let path = Expr::Path(vec![PathElement::Attribute((*attr_name).clone())]);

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
/// numbers, then its depth (measured 2026-12-12 and 2026-12-18). The service
/// keeps this order while the members of the request that the operation reads
/// are under 128 JSON levels deep. From 128 levels it checks the depth of a
/// value ahead of its numbers (measured 2026-12-18, #1858).
fn check_value(value: &AttributeValue) -> Result<(), DynamoDbError> {
    expected_value(value)?;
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
/// the number text while the request is under 128 JSON levels deep
/// ([`check_value`]). So the numbers also come after the field checks of every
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
#[path = "expected_tests.rs"]
mod tests;

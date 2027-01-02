// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Legacy filter parameter desugaring.
//!
//! Converts pre-expression parameters (`KeyConditions`, `QueryFilter`, `ScanFilter`)
//! into expression-based equivalents.

use std::cmp::Ordering;
use std::collections::HashMap;

use extenddb_core::error::{DynamoDbError, missed_range_element};
use extenddb_core::expression::{
    CompareOp, Expr, ExpressionMaps, KeyCondition, PathElement, SortKeyCondition,
    attribute_type_code, compare_orderable,
};
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, Condition, ConditionalOperator, KeySchemaElement, KeyType,
    ScalarAttributeType,
};
use extenddb_core::validation::validate_no_empty_key_value;

/// Desugar legacy `KeyConditions` into a `KeyCondition` struct and expression maps.
///
/// A key schema with several HASH or several RANGE attributes is handed to
/// `desugar_multipart_key_conditions`, and the engine classifies its result
/// with that schema's rules. On any other key schema this runs the checks
/// that need the key schema, in the order the service applies them (measured
/// 2026-10-24 on S/S, S/N, hash-only and GSI key schemas):
///
/// 1. the keys are walked in schema order; an absent hash key answers
///    `Query condition missed key schema element: <hash>`, a present key whose
///    value type differs from its `AttributeDefinitions` type answers
///    `One or more parameter values were invalid: Condition parameter type
///    does not match schema type`, and a hash key with an operator other than
///    `EQ` answers `Query key condition not supported` (the type is checked
///    first: `pk LT N` on an S key names the type);
/// 2. a condition on an attribute outside the key schema is left out here;
///    [`refuse_non_key_entry`] refuses it after the Select checks, which the
///    service reports first. More conditions than key attributes are refused
///    by the caller with the count message before this runs.
///
/// The Query handler runs [`validate_key_conditions`] before the table
/// lookup, so every entry has passed the value checks and the non-indexable
/// refusal when this runs. An empty key value is reported later, after the
/// Select checks ([`reject_empty_key_values`]).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub fn desugar_key_conditions(
    conditions: &HashMap<String, Condition>,
    key_schema: &[KeySchemaElement],
    attribute_definitions: &[AttributeDefinition],
) -> Result<(KeyCondition, ExpressionMaps), DynamoDbError> {
    let hash_count = key_schema
        .iter()
        .filter(|ks| ks.key_type == KeyType::Hash)
        .count();
    let range_count = key_schema.len() - hash_count;
    if hash_count > 1 || range_count > 1 {
        let key_schema_pairs: Vec<(String, bool)> = key_schema
            .iter()
            .map(|ks| (ks.attribute_name.clone(), ks.key_type == KeyType::Hash))
            .collect();
        return desugar_multipart_key_conditions(conditions, &key_schema_pairs);
    }

    let hash_attr = key_schema
        .iter()
        .find(|ks| ks.key_type == KeyType::Hash)
        .map(|ks| ks.attribute_name.as_str())
        .ok_or_else(|| {
            DynamoDbError::ValidationException("No hash key in key schema".to_owned())
        })?;
    let range_attr = key_schema
        .iter()
        .find(|ks| ks.key_type == KeyType::Range)
        .map(|ks| ks.attribute_name.as_str());

    let hash_cond = conditions.get(hash_attr).ok_or_else(|| {
        DynamoDbError::ValidationException(format!(
            "Query condition missed key schema element: {hash_attr}"
        ))
    })?;
    check_key_schema_type(hash_attr, hash_cond, attribute_definitions)?;
    if hash_cond.comparison_operator != "EQ" {
        return Err(DynamoDbError::ValidationException(
            "Query key condition not supported".to_owned(),
        ));
    }
    let range_cond = range_attr.and_then(|name| conditions.get(name).map(|cond| (name, cond)));
    if let Some((name, cond)) = range_cond {
        check_key_schema_type(name, cond, attribute_definitions)?;
    }

    // The desugared names hold a `.`, which a request placeholder cannot, so no
    // value of the request replaces one of them in the map the filter reads.
    let mut values = HashMap::new();
    let pk_placeholder = "kc.pk".to_owned();
    values.insert(
        pk_placeholder.clone(),
        hash_cond.attribute_value_list[0].clone(),
    );

    let pk_path = vec![PathElement::Attribute(hash_attr.to_owned())];
    let pk_value = Expr::Placeholder(pk_placeholder.clone());

    let sk_condition = match range_cond {
        Some((name, cond)) => Some(desugar_sk_condition(cond, name, &mut values)?),
        None => None,
    };

    let maps = ExpressionMaps::new(HashMap::new(), values);

    Ok((
        KeyCondition {
            pk_path,
            pk_value,
            sk_condition,
            extra_pk_conditions: Vec::new(),
            extra_sk_conditions: Vec::new(),
        },
        maps,
    ))
}

/// Refuse an entry of legacy `KeyConditions` on an attribute outside a
/// one-HASH key schema with the missed-element message for the RANGE
/// attribute, the first absent key (measured 2026-12-14). The Query handler
/// calls it after the Select checks and after [`desugar_key_conditions`]
/// found the HASH entry, and has already refused a count over the key
/// attributes.
///
/// # Errors
///
/// Returns `ValidationException` for such an entry.
pub fn refuse_non_key_entry(
    conditions: &HashMap<String, Condition>,
    key_schema: &[KeySchemaElement],
) -> Result<(), DynamoDbError> {
    if conditions
        .keys()
        .any(|name| key_schema.iter().all(|ks| ks.attribute_name != *name))
    {
        return Err(DynamoDbError::ValidationException(missed_range_element(
            key_schema,
        )));
    }
    Ok(())
}

/// Refuse a key condition value whose type is not the key's
/// `AttributeDefinitions` type (measured 2026-10-24: `pk EQ N`, `EQ B`, `EQ
/// BOOL` on an S key, `sk EQ S` and `BEGINS_WITH S` on an N key, every range
/// operator, GSI keys; the message names no attribute). A key with no
/// definition is left to the storage layer, as before.
fn check_key_schema_type(
    attr_name: &str,
    cond: &Condition,
    attribute_definitions: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    let Some(expected) = attribute_definitions
        .iter()
        .find(|ad| ad.attribute_name == attr_name)
        .map(|ad| ad.attribute_type)
    else {
        return Ok(());
    };
    let mismatch = cond.attribute_value_list.iter().any(|value| {
        !matches!(
            (expected, value),
            (ScalarAttributeType::S, AttributeValue::S(_))
                | (ScalarAttributeType::N, AttributeValue::N(_))
                | (ScalarAttributeType::B, AttributeValue::B(_))
        )
    });
    if mismatch {
        return Err(DynamoDbError::ValidationException(format!(
            "{INVALID_PARAMS}Condition parameter type does not match schema type"
        )));
    }
    Ok(())
}

/// Operators the service refuses on any key condition entry, whichever key
/// the entry names, with `Attempted conditional constraint is not an
/// indexable operation` (measured 2026-10-23 on the range key and 2026-10-24
/// on the hash key: `pk NE`, `pk IN`, `pk NULL`, `pk NOT_NULL`, `pk
/// CONTAINS`).
const NON_INDEXABLE: [&str; 6] = ["NE", "NULL", "NOT_NULL", "CONTAINS", "NOT_CONTAINS", "IN"];

/// The refusal of a key condition entry with an operator in [`NON_INDEXABLE`].
fn not_indexable() -> DynamoDbError {
    DynamoDbError::ValidationException(format!(
        "{INVALID_PARAMS}Attempted conditional constraint is not an indexable operation"
    ))
}

/// Request-time checks for legacy `KeyConditions`: [`validate_legacy_conditions`]
/// on every entry, then the non-indexable operator refusal on every entry.
/// Both ran before the table lookup on the service: a non-indexable operator
/// was named ahead of the Select checks that are themselves reported on a
/// table that does not exist, ahead of a missing or surplus key schema
/// element, and ahead of a schema type mismatch on another entry (measured
/// 2026-10-24).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub fn validate_key_conditions(
    conditions: &HashMap<String, Condition>,
) -> Result<(), DynamoDbError> {
    validate_legacy_conditions(conditions, "keyConditions")?;
    if conditions
        .values()
        .any(|cond| NON_INDEXABLE.contains(&cond.comparison_operator.as_str()))
    {
        return Err(not_indexable());
    }
    Ok(())
}

/// Refuse an empty `S` or `B` value on a key of the queried table or index:
/// `One or more parameter values are not valid. The AttributeValue for a key
/// attribute cannot contain an empty string value. Key: <name>` (`binary` for
/// `B`). Measured 2026-10-24 for every range operator and both `BETWEEN`
/// bounds, and 2026-11-12 on a GSI with HASH `h1`, `h2` and RANGE `r1`, `r2`
/// and on a B/B table. The service reports it after the key schema checks and
/// the Select checks, and before a `QueryFilter` on a key, on every key
/// schema. When several keys hold an empty value the service names any one of
/// them (the same request named `pk` or `sk` from one send to the next); this
/// names the first in key schema order.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` naming the key attribute.
pub fn reject_empty_key_values(
    conditions: &HashMap<String, Condition>,
    key_schema: &[KeySchemaElement],
) -> Result<(), DynamoDbError> {
    for ks in key_schema {
        if let Some(cond) = conditions.get(&ks.attribute_name) {
            for value in &cond.attribute_value_list {
                validate_no_empty_key_value(&ks.attribute_name, value)?;
            }
        }
    }
    Ok(())
}

/// Refuse a legacy `QueryFilter` entry on a key attribute of the queried
/// table or index: `QueryFilter can only contain non-primary key attributes:
/// Primary key attribute: <name>`, the hash key named first (measured
/// 2026-10-24: table keys on a table query, index keys on a GSI query; table
/// keys pass on a GSI query and index keys pass on a table query). The
/// service reports it after the table and index lookup, the key schema and
/// empty key value checks and the Select checks, and before the key value
/// size check, the `ExclusiveStartKey` check and `Select=ALL_ATTRIBUTES` on a
/// GSI whose projection is not `ALL` (measured 2026-11-12), so the caller runs
/// it after the empty key value check.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` naming the key attribute.
pub fn reject_query_filter_on_key(
    filter: &HashMap<String, Condition>,
    key_schema: &[KeySchemaElement],
) -> Result<(), DynamoDbError> {
    let hash_first = key_schema
        .iter()
        .filter(|ks| ks.key_type == KeyType::Hash)
        .chain(key_schema.iter().filter(|ks| ks.key_type == KeyType::Range));
    for ks in hash_first {
        if filter.contains_key(&ks.attribute_name) {
            return Err(DynamoDbError::ValidationException(format!(
                "QueryFilter can only contain non-primary key attributes: Primary key attribute: {}",
                ks.attribute_name
            )));
        }
    }
    Ok(())
}

fn desugar_sk_condition(
    cond: &Condition,
    range_name: &str,
    values: &mut HashMap<String, AttributeValue>,
) -> Result<SortKeyCondition, DynamoDbError> {
    let path = vec![PathElement::Attribute(range_name.to_owned())];
    match cond.comparison_operator.as_str() {
        "EQ" | "LE" | "LT" | "GE" | "GT" => {
            let placeholder = "kc.sk".to_owned();
            values.insert(placeholder.clone(), cond.attribute_value_list[0].clone());
            let op = match cond.comparison_operator.as_str() {
                "EQ" => CompareOp::Eq,
                "LE" => CompareOp::Le,
                "LT" => CompareOp::Lt,
                "GE" => CompareOp::Ge,
                "GT" => CompareOp::Gt,
                _ => unreachable!(),
            };
            Ok(SortKeyCondition::Compare {
                path,
                op,
                value: Expr::Placeholder(placeholder),
            })
        }
        "BETWEEN" => {
            let lo_placeholder = "kc.sk_lo".to_owned();
            let hi_placeholder = "kc.sk_hi".to_owned();
            values.insert(lo_placeholder.clone(), cond.attribute_value_list[0].clone());
            values.insert(hi_placeholder.clone(), cond.attribute_value_list[1].clone());
            Ok(SortKeyCondition::Between {
                path,
                low: Expr::Placeholder(lo_placeholder),
                high: Expr::Placeholder(hi_placeholder),
            })
        }
        "BEGINS_WITH" => {
            let placeholder = "kc.sk".to_owned();
            values.insert(placeholder.clone(), cond.attribute_value_list[0].clone());
            Ok(SortKeyCondition::BeginsWith {
                path,
                prefix: Expr::Placeholder(placeholder),
            })
        }
        // validate_key_conditions refused every other operator at request time.
        _ => Err(not_indexable()),
    }
}

/// Desugar legacy `KeyConditions` on a key schema with several HASH or several
/// RANGE attributes into the same `KeyCondition` shape the expression parser
/// produces, so `KeyCondition::resolve_multipart` classifies both forms by one
/// rule (measured on the service 2026-10-21: `KeyConditions` on such an index
/// answer the same refusals as the equivalent `KeyConditionExpression`).
fn desugar_multipart_key_conditions(
    conditions: &HashMap<String, Condition>,
    key_schema: &[(String, bool)],
) -> Result<(KeyCondition, ExpressionMaps), DynamoDbError> {
    let mut values = HashMap::new();
    let mut equalities: Vec<(Vec<PathElement>, Expr)> = Vec::new();
    let mut non_equalities: Vec<(String, SortKeyCondition)> = Vec::new();

    // Key-schema attributes first, in key-schema order, then any other name,
    // so placeholder numbering and clause order are deterministic.
    let mut ordered: Vec<&String> = key_schema
        .iter()
        .map(|(name, _)| name)
        .filter(|name| conditions.contains_key(*name))
        .collect();
    let mut others: Vec<&String> = conditions
        .keys()
        .filter(|name| !key_schema.iter().any(|(k, _)| k == *name))
        .collect();
    others.sort();
    ordered.extend(others);

    for (i, attr) in ordered.into_iter().enumerate() {
        let cond = &conditions[attr];
        if cond.comparison_operator == "EQ" {
            if cond.attribute_value_list.len() != 1 {
                return Err(DynamoDbError::ValidationException(
                    "Query key condition must have exactly one value for EQ".to_owned(),
                ));
            }
            let placeholder = format!("kc.eq{i}");
            values.insert(placeholder.clone(), cond.attribute_value_list[0].clone());
            equalities.push((
                vec![PathElement::Attribute(attr.clone())],
                Expr::Placeholder(placeholder),
            ));
        } else {
            let mut own_values = HashMap::new();
            let sk = desugar_sk_condition(cond, attr, &mut own_values)?;
            // Rename this condition's placeholders so two non-equalities
            // cannot collide on `kc.sk`.
            let sk = rename_placeholders(sk, &own_values, &format!("kc.ne{i}_"), &mut values);
            non_equalities.push((attr.clone(), sk));
        }
    }

    let hash_attrs: Vec<&str> = key_schema
        .iter()
        .filter(|(_, is_hash)| *is_hash)
        .map(|(name, _)| name.as_str())
        .collect();
    let range_attrs: Vec<&str> = key_schema
        .iter()
        .filter(|(_, is_hash)| !*is_hash)
        .map(|(name, _)| name.as_str())
        .collect();

    // Two non-equalities: the service names the RANGE attributes before the
    // last conditioned one that lack an equality (measured: `h EQ, a GT,
    // b GT` is `RANGE key attributes a must have equality conditions
    // specified in the query because a condition is present on key attribute
    // b`).
    if non_equalities.len() > 1 {
        let conditioned: Vec<usize> = conditions
            .keys()
            .filter_map(|name| range_attrs.iter().position(|r| r == name))
            .collect();
        if let Some(&last) = conditioned.iter().max() {
            let without_eq: Vec<&str> = range_attrs[..last]
                .iter()
                .enumerate()
                .filter(|(_, attr)| {
                    conditions
                        .get(**attr)
                        .is_none_or(|c| c.comparison_operator != "EQ")
                })
                .map(|(_, attr)| *attr)
                .collect();
            if !without_eq.is_empty() {
                return Err(DynamoDbError::ValidationException(format!(
                    "RANGE key attributes {} must have equality conditions specified in the \
                     query because a condition is present on key attribute {}",
                    without_eq.join(", "),
                    range_attrs[last]
                )));
            }
        }
        return Err(DynamoDbError::ValidationException(
            "Query key condition not supported".to_owned(),
        ));
    }

    let Some((pk_path, pk_value)) = equalities.first().cloned() else {
        // No equality at all: every HASH attribute lacks one.
        return Err(DynamoDbError::ValidationException(format!(
            "HASH key attributes {} must have equality conditions specified in the query",
            hash_attrs.join(", ")
        )));
    };
    let extra_pk_conditions = equalities.into_iter().skip(1).collect();
    let sk_condition = non_equalities.into_iter().next().map(|(_, sk)| sk);

    Ok((
        KeyCondition {
            pk_path,
            pk_value,
            sk_condition,
            extra_pk_conditions,
            extra_sk_conditions: Vec::new(),
        },
        ExpressionMaps::new(HashMap::new(), values),
    ))
}

/// Move `own_values` into `values` under `prefix`-ed names and rewrite the
/// condition's placeholders to match.
fn rename_placeholders(
    sk: SortKeyCondition,
    own_values: &HashMap<String, AttributeValue>,
    prefix: &str,
    values: &mut HashMap<String, AttributeValue>,
) -> SortKeyCondition {
    let mut rename = |expr: Expr| -> Expr {
        match expr {
            Expr::Placeholder(name) => {
                let new_name = format!("{prefix}{name}");
                if let Some(v) = own_values.get(&name) {
                    values.insert(new_name.clone(), v.clone());
                }
                Expr::Placeholder(new_name)
            }
            other => other,
        }
    };
    match sk {
        SortKeyCondition::Compare { path, op, value } => SortKeyCondition::Compare {
            path,
            op,
            value: rename(value),
        },
        SortKeyCondition::Between { path, low, high } => SortKeyCondition::Between {
            path,
            low: rename(low),
            high: rename(high),
        },
        SortKeyCondition::BeginsWith { path, prefix: p } => SortKeyCondition::BeginsWith {
            path,
            prefix: rename(p),
        },
    }
}

/// Desugar legacy `QueryFilter` or `ScanFilter` into a condition expression AST.
///
/// Each entry maps an attribute name to a Condition with `ComparisonOperator` and values.
/// Multiple entries are combined with the `ConditionalOperator` (default AND).
pub fn desugar_filter(
    filter: &HashMap<String, Condition>,
    conditional_operator: ConditionalOperator,
    field: &str,
) -> Result<(Expr, ExpressionMaps), DynamoDbError> {
    if filter.is_empty() {
        return Err(DynamoDbError::ValidationException(
            "Filter must not be empty".to_owned(),
        ));
    }

    let mut conditions = Vec::new();
    let mut value_map: HashMap<String, AttributeValue> = HashMap::new();
    let mut counter = 0u32;

    let mut sorted_entries: Vec<_> = filter.iter().collect();
    sorted_entries.sort_by_key(|(name, _)| *name);

    for (attr_name, cond) in sorted_entries {
        let path = Expr::Path(vec![PathElement::Attribute(attr_name.clone())]);
        let member = format!("{field}.{attr_name}");
        let expr =
            desugar_one_filter_condition(&path, cond, &member, &mut value_map, &mut counter)?;
        conditions.push(expr);
    }

    let join = match conditional_operator {
        ConditionalOperator::And => Expr::And,
        ConditionalOperator::Or => Expr::Or,
    };
    let combined =
        Expr::join_balanced(conditions, join).expect("an empty filter is refused before this");

    let maps = ExpressionMaps::new(HashMap::new(), value_map);
    Ok((combined, maps))
}

const INVALID_PARAMS: &str = "One or more parameter values were invalid: ";

fn refuse(text: &str) -> Result<(), DynamoDbError> {
    Err(DynamoDbError::ValidationException(format!(
        "{INVALID_PARAMS}{text}"
    )))
}

/// Validate one legacy condition (`ScanFilter`, `QueryFilter` or
/// `KeyConditions` entry) the way the service does at request time, before
/// the table is looked up and before any row is read, with its messages
/// (measured 2026-10-23 and 2026-10-24 on empty tables). In order:
///
/// 1. every `N` in the value list, including inside `NS`, `L` and `M`, is a
///    valid number once each Unicode decimal digit of the Basic Multilingual
///    Plane is read as the digit it stands for (`The parameter cannot be
///    converted to a numeric value: <value>`, with those digits read, or the
///    overflow, underflow and 38-digit messages; no prefix; see
///    `condition_values`);
/// 2. the operator is one of the thirteen (`Value '<op>' at
///    '<field>.<attribute>.member.comparisonOperator' failed to satisfy
///    constraint: Member must satisfy enum value set: [...]`, with no
///    `validation error detected` prefix, measured 2026-12-24);
/// 3. the value count fits the operator: none for `NULL` and `NOT_NULL`, two
///    for `BETWEEN`, one or more for `IN`, one otherwise (`Invalid number of
///    argument(s) for the <op> ComparisonOperator`);
/// 4. the first value's type is one the operator takes: `EQ` and `NE` take
///    every type, `BEGINS_WITH` takes `S` and `B`, `CONTAINS` and
///    `NOT_CONTAINS` take `S`, `N`, `B`, `BOOL` and `NULL`, the ordering
///    operators, `BETWEEN` and `IN` take `S`, `N` and `B` (`ComparisonOperator
///    <op> is not valid for <type> AttributeValue type`);
/// 5. every value has the first value's type (`AttributeValues inside
///    AttributeValueList must be of same type`);
/// 6. a `BETWEEN` lower bound is not above its upper bound (`The BETWEEN
///    condition was provided a range where the lower bound is greater than
///    the upper bound`).
///
/// Step 1 was measured ahead of each of steps 2 to 6 (unknown operator, two
/// values, one value for NULL, mixed types, BEGINS_WITH N, inverted range).
/// The order of step 3 against step 4 within one condition was not measured;
/// each was measured against a well-formed other.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text,
/// prefixed `One or more parameter values were invalid: ` for steps 2 to 6.
pub fn validate_legacy_condition(
    operator: &str,
    values: &[AttributeValue],
    member: &str,
) -> Result<(), DynamoDbError> {
    check_condition_numbers(values)?;
    check_condition_operator(operator, values, member)
}

fn check_condition_numbers(values: &[AttributeValue]) -> Result<(), DynamoDbError> {
    extenddb_core::validation::number::operations::condition_values(
        values,
        crate::decimal_digits::fold_decimal_digits,
    )
}

/// Steps 2 to 6 of [`validate_legacy_condition`].
fn check_condition_operator(
    operator: &str,
    values: &[AttributeValue],
    member: &str,
) -> Result<(), DynamoDbError> {
    let count_ok = match operator {
        "NULL" | "NOT_NULL" => values.is_empty(),
        "BETWEEN" => values.len() == 2,
        "IN" => !values.is_empty(),
        "EQ" | "NE" | "LE" | "LT" | "GE" | "GT" | "CONTAINS" | "NOT_CONTAINS" | "BEGINS_WITH" => {
            values.len() == 1
        }
        _ => {
            return Err(DynamoDbError::ValidationException(format!(
                "Value '{operator}' at '{member}.member.comparisonOperator' failed to satisfy \
                 constraint: {}",
                crate::enum_constraint(crate::older_form::COMPARISON_OPERATORS)
            )));
        }
    };
    if !count_ok {
        return refuse(&format!(
            "Invalid number of argument(s) for the {operator} ComparisonOperator"
        ));
    }
    validate_legacy_values(operator, values)
}

/// Steps 4 to 6 of [`validate_legacy_condition`], for a condition whose value
/// count fits its operator. A legacy `Expected` entry runs only these steps:
/// the handlers read its numbers, and `desugar_one` checks its operator and
/// its value count first.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text,
/// prefixed `One or more parameter values were invalid: `.
pub fn validate_legacy_values(
    operator: &str,
    values: &[AttributeValue],
) -> Result<(), DynamoDbError> {
    let Some(first) = values.first() else {
        return Ok(());
    };
    let scalar = matches!(
        first,
        AttributeValue::S(_) | AttributeValue::N(_) | AttributeValue::B(_)
    );
    let type_ok = match operator {
        "EQ" | "NE" => true,
        "BEGINS_WITH" => matches!(first, AttributeValue::S(_) | AttributeValue::B(_)),
        "CONTAINS" | "NOT_CONTAINS" => {
            scalar || matches!(first, AttributeValue::Bool(_) | AttributeValue::Null)
        }
        _ => scalar,
    };
    if !type_ok {
        return refuse(&format!(
            "ComparisonOperator {operator} is not valid for {} AttributeValue type",
            attribute_type_code(first)
        ));
    }
    if values
        .iter()
        .any(|v| attribute_type_code(v) != attribute_type_code(first))
    {
        return refuse("AttributeValues inside AttributeValueList must be of same type");
    }
    if operator == "BETWEEN"
        && let [low, high] = values
        && compare_orderable(low, high) == Some(Ordering::Greater)
    {
        return refuse(
            "The BETWEEN condition was provided a range where the lower bound is greater than the upper bound",
        );
    }
    Ok(())
}

/// Run [`validate_legacy_condition`] over every entry of a legacy condition
/// map, in attribute name order, so `KeyConditions` can be checked before the
/// table is looked up (the service refuses a bad `QueryFilter` value before it
/// reports a missing table; a bad `KeyConditions` value was measured ahead of
/// every key schema error).
///
/// # Errors
///
/// The first entry's error, in attribute name order.
pub fn validate_legacy_conditions(
    conditions: &HashMap<String, Condition>,
    field: &str,
) -> Result<(), DynamoDbError> {
    let mut names: Vec<&String> = conditions.keys().collect();
    names.sort();
    for name in names {
        let cond = &conditions[name];
        validate_legacy_condition(
            &cond.comparison_operator,
            &cond.attribute_value_list,
            &format!("{field}.{name}"),
        )?;
    }
    Ok(())
}

fn desugar_one_filter_condition(
    path: &Expr,
    cond: &Condition,
    member: &str,
    values: &mut HashMap<String, AttributeValue>,
    counter: &mut u32,
) -> Result<Expr, DynamoDbError> {
    // A filter value may nest 32 levels, one more than an item attribute. Each
    // value in list order gets its number check, then its depth check, ahead
    // of the next value and of the operator (measured 2026-12-10).
    cond.attribute_value_list.iter().try_for_each(|value| {
        check_condition_numbers(std::slice::from_ref(value))?;
        extenddb_core::validation::validate_expression_value_nesting_depth(value)
    })?;
    check_condition_operator(
        &cond.comparison_operator,
        &cond.attribute_value_list,
        member,
    )?;
    match cond.comparison_operator.as_str() {
        "EQ" | "NE" | "LE" | "LT" | "GE" | "GT" => {
            let placeholder = format!("_f{counter}");
            *counter += 1;
            values.insert(placeholder.clone(), cond.attribute_value_list[0].clone());
            let op = match cond.comparison_operator.as_str() {
                "EQ" => CompareOp::Eq,
                "NE" => CompareOp::Ne,
                "LE" => CompareOp::Le,
                "LT" => CompareOp::Lt,
                "GE" => CompareOp::Ge,
                "GT" => CompareOp::Gt,
                _ => unreachable!(),
            };
            Ok(Expr::Compare {
                op,
                left: Box::new(path.clone()),
                right: Box::new(Expr::Placeholder(placeholder)),
            })
        }
        "BETWEEN" => {
            let lo = format!("_f{counter}");
            *counter += 1;
            let hi = format!("_f{counter}");
            *counter += 1;
            values.insert(lo.clone(), cond.attribute_value_list[0].clone());
            values.insert(hi.clone(), cond.attribute_value_list[1].clone());
            Ok(Expr::Between {
                operand: Box::new(path.clone()),
                low: Box::new(Expr::Placeholder(lo)),
                high: Box::new(Expr::Placeholder(hi)),
            })
        }
        "BEGINS_WITH" => {
            let placeholder = format!("_f{counter}");
            *counter += 1;
            values.insert(placeholder.clone(), cond.attribute_value_list[0].clone());
            Ok(Expr::Function {
                name: "begins_with".to_owned(),
                args: vec![path.clone(), Expr::Placeholder(placeholder)],
            })
        }
        "CONTAINS" => {
            let placeholder = format!("_f{counter}");
            *counter += 1;
            values.insert(placeholder.clone(), cond.attribute_value_list[0].clone());
            Ok(Expr::Function {
                name: "contains".to_owned(),
                args: vec![path.clone(), Expr::Placeholder(placeholder)],
            })
        }
        "NOT_CONTAINS" => {
            let placeholder = format!("_f{counter}");
            *counter += 1;
            values.insert(placeholder.clone(), cond.attribute_value_list[0].clone());
            Ok(crate::expected::not_contains(path, placeholder))
        }
        "NULL" => Ok(Expr::Function {
            name: "attribute_not_exists".to_owned(),
            args: vec![path.clone()],
        }),
        "NOT_NULL" => Ok(Expr::Function {
            name: "attribute_exists".to_owned(),
            args: vec![path.clone()],
        }),
        "IN" => {
            let placeholders: Vec<Expr> = cond
                .attribute_value_list
                .iter()
                .map(|v| {
                    let placeholder = format!("_f{counter}");
                    *counter += 1;
                    values.insert(placeholder.clone(), v.clone());
                    Expr::Placeholder(placeholder)
                })
                .collect();
            Ok(Expr::In {
                operand: Box::new(path.clone()),
                list: placeholders,
            })
        }
        // check_condition_operator refused every other operator above.
        _ => Err(DynamoDbError::ValidationException(format!(
            "{INVALID_PARAMS}Invalid comparison operator"
        ))),
    }
}

#[cfg(test)]
#[path = "legacy_filter_tests.rs"]
mod tests;
